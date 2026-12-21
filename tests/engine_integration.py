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
from orchestra_api.infrastructure.routing import account
from orchestra_common.sql import Queries
from orchestra_common.messaging import Publisher, broker
from orchestra_contracts import events as ev
from orchestra_orchestrator.config import Settings as EngineSettings
from orchestra_orchestrator.main import database
from orchestra_orchestrator.services.execution import proof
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

    await api("GET", "executions", 401, auth={})
    await api("POST", "executions", 422, auth=headers, json={**body, "inputs": []})
    if os.getenv("TEST_INTERRUPTION"):
        print("PAUSE_BROKER", flush=True)
        assert input().strip() == "paused"
    ack, replay = await asyncio.gather(submit(), submit())
    assert ack == replay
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

    engine_publisher = Publisher(db, "orchestrator", options)

    async def publish_dispatch(output, expected):
        seen = set()
        while rows := await engine_publisher.claim():
            for row in rows:
                if row["event_type"] == "task.dispatch":
                    payload = ev.Dispatch.model_validate(row["envelope"]["payload"])
                    route = next(
                        r
                        for r in routes
                        if r.task_version_id == payload.task_version_id
                    )
                    assert route.dispatch_topic == row["topic"]
                    assert str(payload.task_execution_id) == row["partition_key"]
                    seen.add(row["partition_key"])
                await engine_publisher.publish(output, row)
        assert seen == expected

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
        await read(ev.COMMANDS, output, 2)
        assert len((await get("executions"))["items"]) == 1
        assert (await get(path))["counts"]["ready"] == 1
        assert await batch(db) == 0
        print(
            "Pending, replay, rollback, reclaimed publication, duplicate starts, restart and quarantine passed",
            flush=True,
        )
        request.update(registration_id=str(uuid4()), concurrency=2)
        registered = await sdk.http.post("workers/register", json=request)
        assert registered.status_code == 201, registered.status_code
        sid = UUID(request["registration_id"])
        user, password = account(
            os.environ["KAFKA_WORKER_KEY"],
            UUID(credential["id"]),
            routes[0].routing_group,
        )
        worker = dict(
            bootstrap_servers=cfg.kafka,
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="SCRAM-SHA-256",
            sasl_plain_username=user,
            sasl_plain_password=password,
        )
        values = {
            "generate_numbers": list(range(1, 11)),
            "sum_numbers": 55,
            "count_numbers": 10,
            "combine_statistics": {"total": 55, "count": 10, "mean": 5.5},
        }
        async with AIOKafkaProducer(**worker, acks="all") as reports:
            for width in (1, 2, 1):
                await heartbeat(sdk, sid)
                assert sum(await asyncio.gather(batch(db), batch(db))) == width
                tasks = (await get(path + "/tasks?status=DISPATCHED"))["items"]
                assert len(tasks) == width
                await publish_dispatch(output, {task["id"] for task in tasks})
                for task in tasks:
                    url = path + "/tasks/" + task["id"]
                    (attempt,) = (await get(url + "/attempts"))["items"]
                    assert (
                        attempt["attempt_number"] is None and task["attempt_count"] == 0
                    )
                    a = await claim(db, sid, UUID(attempt["id"]))
                    e = first["envelope"] | dict(
                        event_id=str(uuid4()),
                        producer="worker",
                        event_type="task.succeeded",
                        payload=dict(
                            task_execution_id=task["id"],
                            attempt_id=attempt["id"],
                            worker_session_id=str(sid),
                            fencing_token="1",
                            claim_proof=proof(key, a["organization_id"], a),
                            finished_at=datetime.now(UTC).isoformat(),
                            output=values[task["node_id"]],
                        ),
                    )
                    if task["node_id"] == "generate_numbers":
                        async with AsyncSession(db) as session, session.begin():
                            await Queries(session).execute(
                                """update execution.task_leases set acquired_at=now()-interval '1 minute',renewed_at=now()-interval '1 minute',expires_at=now()-interval '1 second' where task_attempt_id=:attempt""",
                                attempt=a["id"],
                            )
                        await deliver(e | dict(event_id=str(uuid4())), ev.RESULTS)
                        assert (await get(url))["status"] == "RUNNING"
                        # Replace the isolated expired fixture for the happy path.
                        async with AsyncSession(db) as session, session.begin():
                            q = Queries(session)
                            await q.execute(
                                "delete from execution.task_leases where task_attempt_id=:attempt",
                                attempt=a["id"],
                            )
                            await q.execute(
                                """insert into execution.task_leases(organization_id,task_execution_id,task_attempt_id,worker_session_id,fencing_token,expires_at)
                              values(:org,:task,:attempt,:sid,1,now()+interval '30 seconds')""",
                                org=a["organization_id"],
                                task=a["task_execution_id"],
                                attempt=a["id"],
                                sid=sid,
                            )
                    for bad in (dict(claim_proof="invalid"), dict(fencing_token="2")):
                        await deliver(
                            e | dict(event_id=str(uuid4()), payload=e["payload"] | bad),
                            ev.RESULTS,
                        )
                    assert (await get(url))["status"] == "RUNNING"
                    for _ in range(2):
                        await reports.send_and_wait(
                            ev.RESULTS, json.dumps(e).encode(), key=run.encode()
                        )
                await read(ev.RESULTS, output, width * 2)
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
        await deliver(e | dict(event_id=str(uuid4())), ev.RESULTS)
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
            a = await claim(db, sid, UUID(attempt["id"]))
            owner = dict(
                task_execution_id=task["id"],
                attempt_id=attempt["id"],
                worker_session_id=str(sid),
                fencing_token="1",
                claim_proof=proof(key, a["organization_id"], a),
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
        claimed = await claim(db, sid, UUID(high_attempt["id"]))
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
                    claim_proof=proof(key, claimed["organization_id"], claimed),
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
            "Signed fixture fan-out/fan-in, terminal replay and early cancellation passed"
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


async def claim(db, sid, attempt):
    async with AsyncSession(db) as session, session.begin():
        q = Queries(session)
        a = await q.one(
            """update execution.task_attempts set status='RUNNING',worker_session_id=:sid,claimed_at=now(),deadline_at=now()+interval '60 seconds',fencing_token=1,attempt_number=1 where id=:id and status='DISPATCHED' and claim_by>now() returning *""",
            sid=sid,
            id=attempt,
        )
        await q.execute(
            "update execution.task_executions set status='RUNNING',state_version=state_version+1,attempt_count=1,fencing_counter=1,started_at=now() where id=:id",
            id=a["task_execution_id"],
        )
        await q.execute(
            """insert into execution.task_leases(organization_id,task_execution_id,task_attempt_id,worker_session_id,fencing_token,expires_at)
    values(:org,:task,:attempt,:sid,1,now()+interval '30 seconds')""",
            org=a["organization_id"],
            task=a["task_execution_id"],
            attempt=attempt,
            sid=sid,
        )
        return a
