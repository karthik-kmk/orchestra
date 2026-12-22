"""Isolated test-only claims. All result decisions use the production handler."""

import asyncio
import os
import json
from uuid import UUID, uuid4
from datetime import datetime, UTC
from unittest.mock import patch
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from sqlalchemy.ext.asyncio import AsyncSession
from orchestra_api.config import Settings
from orchestra_api.repositories.identity import engine
from orchestra_common.sql import Queries
from orchestra_common.messaging import Publisher, broker
from orchestra_contracts import events as ev
from orchestra_orchestrator.config import Settings as EngineSettings
from orchestra_orchestrator.main import database
from orchestra_orchestrator.main import create_app
import httpx
from orchestra_orchestrator.services.dispatch import batch
from orchestra_orchestrator.consumers.events import GROUPS, handle, process, consume


async def scenario(api, admin, operator, version, sdk, request, credential, routes):
    settings = Settings()
    public = engine(settings)
    cfg = EngineSettings(
        db_password=os.environ["ORCHESTRATOR_PASSWORD"],
        kafka_service_password=os.environ["ENGINE_KAFKA_PASSWORD"],
    )
    db = database(cfg)
    key = cfg.claim_proof_key.get_secret_value().encode()
    options = broker(cfg.kafka, "orchestrator", cfg.kafka_service_password)
    publisher = Publisher(
        public, "api", broker(settings.kafka, "api", settings.kafka_service_password)
    )
    body = {"workflow_version_id": version["id"]}
    headers = {**operator, "Idempotency-Key": str(uuid4())}

    async def submit():
        return (await api("POST", "executions", 202, auth=headers, json=body)).json()

    async def get(path):
        return (await api("GET", path)).json()

    await api(
        "POST",
        "schedules",
        403,
        auth=operator,
        json={
            "id": str(uuid4()),
            "name": "denied",
            "workflow_version_id": version["id"],
            "schedule_type": "CRON",
            "cron_expression": "* * * * *",
            "overlap_policy": "ALLOW",
            "misfire_policy": "SKIP",
        },
    )
    await api("GET", "schedules", auth=operator)
    await api("GET", "overview", 401, auth={})
    stats = await get("overview")
    assert (
        stats["counts"]["workflows"] >= 1 and stats["counts"]["active_executions"] == 0
    )
    await api("GET", "executions", 401, auth={})
    await api("POST", "executions", 422, auth=headers, json={**body, "inputs": []})
    if os.getenv("TEST_INTERRUPTION"):
        print("PAUSE_BROKER", flush=True)
        assert input().strip() == "paused"
    ack, replay = await asyncio.gather(submit(), submit())
    assert ack == replay
    assert (await get("overview"))["counts"]["active_executions"] == 1
    run = ack["id"]
    path = "executions/" + run
    await api(
        "POST", "executions", 409, auth=headers, json={**body, "inputs": {"a": 1}}
    )
    assert (await get(path))["counts"]["total"] == 0
    assert (await get("executions?status=PENDING"))["items"][0]["id"] == run
    (first,) = await publisher.claim()
    if os.getenv("TEST_INTERRUPTION"):
        print("RESTORE_BROKER", flush=True)

    async def deliver(message, topic=ev.COMMANDS):
        async with AsyncSession(db) as session:
            await handle(session, topic, 0, 0, json.dumps(message).encode(), key)

    async def read(topic, producer, count):
        async with AIOKafkaConsumer(
            topic,
            **options,
            group_id=GROUPS[topic],
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        ) as consumer:
            for _ in range(count):
                record = await asyncio.wait_for(consumer.getone(), 20)
                await process(db, consumer, producer, record, key)

    async with (
        AIOKafkaProducer(**publisher.options, acks="all") as sender,
        AIOKafkaProducer(**options, acks="all") as output,
    ):
        await sender.send_and_wait(
            ev.COMMANDS, json.dumps(first["envelope"]).encode(), key=run.encode()
        )
        async with AsyncSession(public) as session, session.begin():
            await Queries(session).execute(
                "update messaging.api_outbox set claim_expires_at=now()-interval '1 second' where id=:id",
                id=first["id"],
            )
        (second,) = await publisher.claim()
        assert first["id"] == second["id"] and not await publisher.finish(first, True)
        await publisher.publish(sender, second)
        await sender.send_and_wait(ev.COMMANDS, b"malformed", key=run.encode())
        with patch(
            "orchestra_orchestrator.services.execution.enqueue",
            side_effect=RuntimeError("rollback"),
        ):
            try:
                await read(ev.COMMANDS, output, 1)
            except RuntimeError as exc:
                assert str(exc) == "rollback"
            else:
                raise AssertionError
        assert (await get(path))["status"] == "PENDING"
        async with AsyncSession(db) as session:
            assert not await Queries(session).one(
                "select event_id from messaging.orchestrator_processed_events where event_id=:id",
                id=first["id"],
            )
            assert not await Queries(session).rows(
                "select id from messaging.orchestrator_outbox"
            )

        await asyncio.gather(
            deliver(first["envelope"]),
            deliver(first["envelope"] | {"event_id": str(uuid4())}),
        )
        await read(ev.COMMANDS, output, 1)
        poisoned = first["envelope"] | dict(
            event_id=str(uuid4()), payload={"secret": "must-never-escape"}
        )
        await sender.send_and_wait(
            ev.COMMANDS, json.dumps(poisoned).encode(), key=run.encode()
        )
        await sender.send_and_wait(
            ev.COMMANDS, json.dumps(first["envelope"]).encode(), key=run.encode()
        )
        with patch.object(output, "send_and_wait", wraps=output.send_and_wait) as sent:
            await read(ev.COMMANDS, output, 4)
            assert sent.await_count == 2
            unknown, known = [json.loads(call.args[1]) for call in sent.await_args_list]
            assert all(
                call.args[0] == ev.DLQ and b"must-never-escape" not in call.args[1]
                for call in sent.await_args_list
            )
            assert (
                unknown["organization_id"] is None
                and unknown["payload"]["original_envelope"] is None
            )
            assert known["organization_id"] == poisoned["organization_id"]
            assert (
                known["causation_id"] == poisoned["event_id"]
                and known["payload"]["original_key"] == run
            )
            print(
                "DLQ verified",
                unknown["payload"]["source_offset"],
                known["payload"]["source_offset"],
                flush=True,
            )
        assert len((await get("executions"))["items"]) == 1
        assert (await get(path))["counts"]["ready"] == 1
        assert await batch(db) == 0
        print(
            "Pending, replay, rollback, reclaimed publication, duplicate starts, restart and quarantine passed",
            flush=True,
        )
        from worker_integration import real_runs

        await real_runs(api, admin, path, get, publisher)
        request.update(registration_id=str(uuid4()), concurrency=2)
        registered = await sdk.http.post("workers/register", json=request)
        assert registered.status_code == 201, registered.status_code
        sid = UUID(request["registration_id"])
        assert (await get(path))["status"] == "SUCCEEDED"
        history = await get(path + "/events?limit=2")
        assert history["has_more"]
        older = await get(path + "/events?limit=2&cursor=" + history["next_cursor"])
        four = history["items"] + older["items"]
        assert len({item["id"] for item in four}) == 4
        assert four[0]["event_type"] == "workflow.succeeded"
        stamps = [
            (datetime.fromisoformat(item["created_at"]), int(item["id"]))
            for item in four
        ]
        assert stamps == sorted(stamps, reverse=True)
        await api(
            "GET",
            path + "/events?type=task.skipped&cursor=" + history["next_cursor"],
            400,
        )
        assert (
            await get(
                "executions?from=2000-01-01T00:00:00Z&workflow_version_id="
                + version["id"]
            )
        )["items"][0]["id"] == run
        assert (await get(path))["counts"]["succeeded"] == 4
        assert await submit() == ack
        await api("POST", path + "/cancel", 409, json={})
        rerun = (
            await api(
                "POST",
                path + "/rerun",
                202,
                auth={**admin, "Idempotency-Key": "again"},
                json={},
            )
        ).json()
        other = "executions/" + rerun["id"]
        await api("POST", other + "/cancel", 202, json={})
        rows = await publisher.claim()
        for row in sorted(rows, key=lambda x: x["event_type"]):
            await deliver(row["envelope"])
            await deliver(row["envelope"])
        assert (await get(other))["status"] == "CANCELLED"
        await api("POST", other + "/cancel", 200, json={})
        for mode in ("before", "race", "after"):
            await heartbeat(sdk, sid)
            new = (
                await api(
                    "POST",
                    path + "/rerun",
                    202,
                    auth={**admin, "Idempotency-Key": mode},
                    json={},
                )
            ).json()
            target = "executions/" + new["id"]
            (start,) = await publisher.claim()
            await deliver(start["envelope"])
            await api("POST", target + "/cancel", 202, json={})
            (cancel,) = await publisher.claim()
            if mode == "after":
                assert await batch(db) == 1
            if mode == "race":
                await asyncio.gather(batch(db), deliver(cancel["envelope"]))
            else:
                await deliver(cancel["envelope"])
            assert await batch(db) == 0
            assert (await get(target))["counts"]["cancelled"] == 4
        with patch.dict(
            os.environ,
            DB_PASSWORD=os.environ["ORCHESTRATOR_PASSWORD"],
            KAFKA_SERVICE_PASSWORD=os.environ["ENGINE_KAFKA_PASSWORD"],
        ):
            private = create_app()
        client = httpx.AsyncClient(
            transport=httpx.ASGITransport(private),
            base_url="http://orchestrator/internal/v1/attempts/",
            headers={"Authorization": "Bearer " + credential["token"]},
        )

        async def claim(sid, attempt):
            body = dict(worker_session_id=str(sid), dispatch_generation="1")
            url = attempt + "/claim"
            assert (
                await client.post(url, json=body | {"dispatch_generation": "2"})
            ).status_code == 409
            assert (
                await client.post(
                    url,
                    json=body,
                    headers={"Authorization": "Bearer " + os.environ["STANDARD_TOKEN"]},
                )
            ).status_code == 403
            r = await client.post(url, json=body)
            assert r.status_code == 200, r.status_code
            assert (await client.post(url, json=body)).json() == r.json()
            owner = dict(worker_session_id=str(sid), fencing_token="1")
            renew = attempt + "/renew-lease"
            assert (
                await client.post(renew, json=owner | {"fencing_token": "2"})
            ).status_code == 409
            renewed = await client.post(renew, json=owner)
            assert renewed.status_code == 200, renewed.status_code
            assert datetime.fromisoformat(
                renewed.json()["lease_expires_at"]
            ) <= datetime.fromisoformat(r.json()["deadline_at"])
            return r.json()

        for mode in ("retry", "failed", "running-cancel"):
            await heartbeat(sdk, sid)
            new = (
                await api(
                    "POST",
                    path + "/rerun",
                    202,
                    auth={**admin, "Idempotency-Key": mode},
                    json={},
                )
            ).json()
            target = "executions/" + new["id"]
            (start,) = await publisher.claim()
            await deliver(start["envelope"])
            assert await batch(db, 1) == 1
            (task,) = (await get(target + "/tasks?status=DISPATCHED"))["items"]
            (attempt,) = (await get(target + "/tasks/" + task["id"] + "/attempts"))[
                "items"
            ]
            a = await claim(sid, attempt["id"])
            owner = dict(
                task_execution_id=task["id"],
                attempt_id=attempt["id"],
                worker_session_id=str(sid),
                fencing_token="1",
                claim_proof=a["claim_proof"],
                finished_at=datetime.now(UTC).isoformat(),
            )

            async def report(kind, **extra):
                await deliver(
                    start["envelope"]
                    | dict(
                        event_id=str(uuid4()),
                        producer="worker",
                        event_type="task." + kind,
                        payload=owner | extra,
                    ),
                    ev.RESULTS,
                )

            valid = owner.copy()
            for bad in ({"claim_proof": "invalid"}, {"fencing_token": "2"}):
                owner.update(bad)
                await report("succeeded", output=[1])
                owner.update(valid)
                assert (await get(target))["counts"]["running"] == 1
            if mode == "running-cancel":
                await api("POST", target + "/cancel", 202, json={})
                (cancel,) = await publisher.claim()
                await deliver(cancel["envelope"])
                await report("succeeded", output=[1])
                assert (await get(target))["status"] == "CANCELLING"
                await report("cancelled", reason="requested")
                assert (await get(target))["status"] == "CANCELLED"
            elif mode == "failed":
                await report("succeeded", output="bad schema")
                state = await get(target)
                assert state["status"] == "FAILED" and state["counts"]["skipped"] == 3
            else:
                await report(
                    "failed",
                    error={
                        "classification": "RETRYABLE",
                        "code": "TRANSIENT",
                        "message": "retry",
                    },
                )
                (waiting,) = (await get(target + "/tasks?status=RETRY_WAIT"))["items"]
                assert waiting["next_retry_at"] and waiting["attempt_count"] == 1
                await api("POST", target + "/cancel", 202, json={})
                (cancel,) = await publisher.claim()
                await deliver(cancel["envelope"])
                assert (await get(target))["status"] == "CANCELLED"
            historical = dict(worker_session_id=str(sid), fencing_token="1")
            terminal = await client.post(
                attempt["id"] + "/renew-lease", json=historical
            )
            assert (
                terminal.status_code == 409
                and terminal.json()["code"] == "ATTEMPT_TERMINAL"
                and terminal.json()["accepted_result"]
            )
            entry = dict(
                sequence_number="0",
                level="INFO",
                message="password=never-echo",
                emitted_at=datetime.now(UTC).isoformat(),
            )
            response = await client.post(
                attempt["id"] + "/logs", json=historical | {"logs": [entry, entry]}
            )
            assert response.json() == dict(accepted=1, duplicates=1, dropped=0)
            assert "never-echo" not in str(
                await get("attempts/" + attempt["id"] + "/logs")
            )
        root = version["definition"]["tasks"][0]
        graph = dict(
            name="Priority and parameters",
            parameters_schema={
                "type": "object",
                "properties": {"size": {"type": "integer"}},
                "required": ["size"],
            },
            tasks=[
                root
                | dict(
                    id=name,
                    priority=priority,
                    inputs={"count": "${workflow.inputs.size}"},
                )
                for name, priority in (("low", 1), ("high", 9), ("middle", 5))
            ],
        )
        graph["tasks"].extend(
            [
                root | dict(id="inactive", depends_on=["high"]),
                root | dict(id="transitive", depends_on=["inactive"]),
                root | dict(id="join", depends_on=["high", "transitive"]),
            ]
        )
        graph["edges"] = [
            {"from": "high", "to": "inactive", "condition": {"literal": False}}
        ]
        created = await api(
            "POST", "workflows", 201, json={"name": graph["name"], "definition": graph}
        )
        workflow = "workflows/" + created.json()["id"]
        draft = await api("GET", workflow + "/draft")
        published = await api(
            "POST",
            workflow + "/versions",
            201,
            auth={**admin, "If-Match": draft.headers["etag"]},
            json={},
        )
        data = dict(workflow_version_id=published.json()["id"])
        priority_headers = {**admin, "Idempotency-Key": "priority"}
        await api("POST", "executions", 422, auth=priority_headers, json=data)
        new = (
            await api(
                "POST",
                "executions",
                202,
                auth=priority_headers,
                json=data | {"inputs": {"size": 5}},
            )
        ).json()
        target = "executions/" + new["id"]
        (start,) = await publisher.claim()
        await deliver(start["envelope"])
        await heartbeat(sdk, sid)
        assert await batch(db, limit=1) == 1
        (high,) = (await get(target + "/tasks?status=DISPATCHED"))["items"]
        assert high["node_id"] == "high" and high["resolved_inputs"] == {"count": 5}
        assert await batch(db) == 1
        assert (await get(target))["counts"]["ready"] == 1
        (high_attempt,) = (await get(target + "/tasks/" + high["id"] + "/attempts"))[
            "items"
        ]
        claimed = await claim(sid, high_attempt["id"])
        await deliver(
            start["envelope"]
            | dict(
                event_id=str(uuid4()),
                event_type="task.succeeded",
                producer="worker",
                payload=dict(
                    task_execution_id=high["id"],
                    attempt_id=high_attempt["id"],
                    worker_session_id=str(sid),
                    fencing_token="1",
                    claim_proof=claimed["claim_proof"],
                    finished_at=datetime.now(UTC).isoformat(),
                    output=[1, 2, 3, 4, 5],
                ),
            ),
            ev.RESULTS,
        )
        states = {
            t["node_id"]: t["status"] for t in (await get(target + "/tasks"))["items"]
        }
        assert states == dict(
            high="SUCCEEDED",
            middle="DISPATCHED",
            low="READY",
            inactive="SKIPPED",
            transitive="SKIPPED",
            join="READY",
        )
        await api("POST", target + "/cancel", 202, json={})
        (cancel,) = await publisher.claim()
        await deliver(cancel["envelope"])
        assert (await get(target))["status"] == "CANCELLED"
        await claim_race(
            api, admin, path, get, db, publisher, deliver, sdk, sid, request, client
        )
        await client.aclose()
        await private.state.engine.dispose()
        print("Priority, capacity, retry, validation and cancellation races passed")
        # Exercise two live group members and the continuous outbox loop.
        fresh = (
            await api(
                "POST",
                path + "/rerun",
                202,
                auth={**admin, "Idempotency-Key": "live-consumer"},
                json={},
            )
        ).json()
        target = "executions/" + fresh["id"]
        loops = [
            asyncio.create_task(consume(db, options, ev.COMMANDS, key))
            for _ in range(2)
        ]
        loops.append(asyncio.create_task(publisher.run()))

        async def until(status):
            async with asyncio.timeout(25):
                while (await get(target))["status"] != status:
                    for loop in loops:
                        if loop.done():
                            loop.result()
                    await asyncio.sleep(0.3)

        try:
            await until("RUNNING")
            exiting = loops.pop(0)
            exiting.cancel()
            await asyncio.gather(exiting, return_exceptions=True)
            await api("POST", target + "/cancel", 202, json={})
            await until("CANCELLED")
            assert (await get(target))["counts"]["cancelled"] == 4
            print("Live publisher and consumer group failover passed")
        finally:
            for loop in loops:
                loop.cancel()
            await asyncio.gather(*loops, return_exceptions=True)
        print(
            "Real worker fan-out/fan-in, terminal replay and early cancellation passed"
        )
    await sdk.http.post(f"worker-sessions/{sid}/disconnect", json={})
    await public.dispose()
    await db.dispose()


async def heartbeat(sdk, sid):
    assert (
        await sdk.http.post(
            f"worker-sessions/{sid}/heartbeat", json={"active_attempts": 0}
        )
    ).status_code == 200


async def claim_race(
    api, admin, path, get, db, publisher, deliver, sdk, sid, request, client
):
    second = str(uuid4())
    assert (
        await sdk.http.post(
            "workers/register",
            json=request | dict(registration_id=second, worker_name="race-worker"),
        )
    ).status_code == 201
    await heartbeat(sdk, sid)
    row = (
        await api(
            "POST",
            path + "/rerun",
            202,
            auth=admin | {"Idempotency-Key": "race-claims"},
            json={},
        )
    ).json()
    target = "executions/" + row["id"]
    (start,) = await publisher.claim()
    await deliver(start["envelope"])
    assert await batch(db) == 1
    (task,) = (await get(target + "/tasks?status=DISPATCHED"))["items"]
    (attempt,) = (await get(target + "/tasks/" + task["id"] + "/attempts"))["items"]
    aid = attempt["id"]
    owners = [
        dict(worker_session_id=str(session), dispatch_generation="1")
        for session in (sid, second)
    ]
    # The same credential can register a narrower session. It must not claim other versions.
    narrow = str(uuid4())
    subset = [item for item in request["tasks"] if item["name"] == "demo.sum_numbers"]
    limited = await sdk.http.post(
        "workers/register",
        json=request
        | dict(worker_name="limited", registration_id=narrow, tasks=subset),
    )
    assert limited.status_code == 201
    assert (
        await client.post(
            aid + "/claim", json=dict(worker_session_id=narrow, dispatch_generation="1")
        )
    ).status_code == 403
    await sdk.http.post(f"worker-sessions/{narrow}/disconnect", json={})
    draining = str(uuid4())
    worker = await sdk.http.post(
        "workers/register",
        json=request | dict(worker_name="draining", registration_id=draining),
    )
    assert worker.status_code == 201
    await api("POST", "workers/" + worker.json()["worker_id"] + "/drain", json={})
    assert (
        await client.post(
            aid + "/claim",
            json=dict(worker_session_id=draining, dispatch_generation="1"),
        )
    ).json()["code"] == "WORKER_DRAINING"
    await sdk.http.post(f"worker-sessions/{draining}/disconnect", json={})
    results = await asyncio.gather(
        *(client.post(aid + "/claim", json=owner) for owner in owners)
    )
    assert sorted(r.status_code for r in results) == [200, 409]
    winner = next(i for i, r in enumerate(results) if r.status_code == 200)
    owner = owners[winner]
    assert (await client.post(aid + "/claim", json=owner)).json() == results[
        winner
    ].json()
    fence = dict(worker_session_id=owner["worker_session_id"], fencing_token="1")
    upload = await client.post(
        aid + "/artifacts",
        params=fence,
        headers={"Content-Type": "text/plain"},
        content=b"orphan",
    )
    assert upload.status_code == 200
    await api("GET", "artifacts/" + upload.json()["artifact_id"] + "/download", 404)
    async with AsyncSession(db) as session, session.begin():
        q = Queries(session)
        (lease,) = await q.rows(
            "select * from execution.task_leases where task_attempt_id=:id",
            id=UUID(aid),
        )
        assert str(lease["worker_session_id"]) == owner["worker_session_id"]
        await q.execute(
            """update execution.task_leases set acquired_at=now()-interval '1 minute',renewed_at=now()-interval '1 minute',expires_at=now()-interval '1 second' where task_attempt_id=:attempt""",
            attempt=UUID(aid),
        )
    for endpoint, body in (("claim", owner), ("renew-lease", fence)):
        expired = await client.post(aid + "/" + endpoint, json=body)
        assert expired.status_code == 409 and expired.json()["code"] == "LEASE_EXPIRED"
    await deliver(
        start["envelope"]
        | dict(
            event_id=str(uuid4()),
            producer="worker",
            event_type="task.succeeded",
            payload=fence
            | dict(
                attempt_id=aid,
                task_execution_id=task["id"],
                finished_at=datetime.now(UTC).isoformat(),
                claim_proof=results[winner].json()["claim_proof"],
                output=[1],
            ),
        ),
        ev.RESULTS,
    )
    assert (await get(target))["counts"]["running"] == 1
    await sdk.http.post(f"worker-sessions/{second}/disconnect", json={})
    # Separate negative fixtures exercise dispatch deadlines and the budget guard.
    for mode in ("expired-dispatch", "exhausted", "cancelled", "superseded", "revoked"):
        await heartbeat(sdk, sid)
        row = (
            await api(
                "POST",
                path + "/rerun",
                202,
                auth=admin | {"Idempotency-Key": mode},
                json={},
            )
        ).json()
        url = "executions/" + row["id"]
        (command,) = await publisher.claim()
        await deliver(command["envelope"])
        assert await batch(db) == 1
        (root,) = (await get(url + "/tasks?status=DISPATCHED"))["items"]
        (pending,) = (await get(url + "/tasks/" + root["id"] + "/attempts"))["items"]
        endpoint = pending["id"] + "/claim"
        if mode == "expired-dispatch":
            async with AsyncSession(db) as session, session.begin():
                await Queries(session).execute(
                    """update execution.task_attempts set dispatched_at=now()-interval '1 minute',claim_by=now()-interval '1 second' where id=:id""",
                    id=UUID(pending["id"]),
                )
        elif mode == "exhausted":
            async with AsyncSession(db) as session, session.begin():
                await Queries(session).execute(
                    "update execution.task_executions set attempt_count=max_attempts where id=:id",
                    id=UUID(root["id"]),
                )
        elif mode in ("superseded", "revoked"):
            service = (
                await api(
                    "POST",
                    "service-credentials",
                    201,
                    json=dict(
                        name=mode,
                        principal_type="WORKER",
                        scopes=[
                            "worker:register",
                            "worker:claim",
                            "worker:renew",
                            "worker:disconnect",
                        ],
                        allowed_namespaces=["demo"],
                    ),
                )
            ).json()
            auth = {"Authorization": "Bearer " + service["token"]}
            current = str(uuid4())
            args = request | dict(registration_id=current, worker_name=mode)
            assert (
                await sdk.http.post("workers/register", json=args, headers=auth)
            ).status_code == 201
            result = await client.post(
                endpoint,
                json=dict(worker_session_id=current, dispatch_generation="1"),
                headers=auth,
            )
            assert result.status_code == 200
            if mode == "superseded":
                replacement = str(uuid4())
                assert (
                    await sdk.http.post(
                        "workers/register",
                        json=args | {"registration_id": replacement},
                        headers=auth,
                    )
                ).status_code == 201
                await sdk.http.post(
                    f"worker-sessions/{replacement}/disconnect", headers=auth, json={}
                )
            else:
                await api(
                    "POST",
                    "service-credentials/" + service["id"] + "/revoke",
                    204,
                    json={},
                )
            denied = await client.post(
                pending["id"] + "/renew-lease",
                json=dict(worker_session_id=current, fencing_token="1"),
                headers=auth,
            )
            assert denied.status_code == (403 if mode == "revoked" else 409)
            continue
        if mode != "cancelled":
            assert (await client.post(endpoint, json=owners[0])).json()[
                "code"
            ] == "STALE_DISPATCH"
        await api("POST", url + "/cancel", 202, json={})
        (cancel,) = await publisher.claim()
        await deliver(cancel["envelope"])
        assert (await client.post(endpoint, json=owners[0])).json()[
            "code"
        ] == "EXECUTION_CANCELLED"
    print(
        "Incompatible, draining, expired, exhausted, cancelled, superseded and revoked checks passed"
    )
    print(
        "Exclusive claim, replay, bounded renewal, late logs, expired result and orphan denial passed"
    )
