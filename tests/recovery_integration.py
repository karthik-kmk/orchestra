"""Process and dependency faults confined to the ephemeral integration project."""

import asyncio
from datetime import datetime, UTC, timedelta
import os
import signal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from orchestra_contracts import events as ev
from orchestra_orchestrator.services.execution import proof
from orchestra_orchestrator.services.recovery import recover
from orchestra_orchestrator.consumers.events import handle, process
from uuid import uuid4, UUID
import httpx
from sqlalchemy.ext.asyncio import AsyncSession
from orchestra_common.sql import Queries
from orchestra_orchestrator.config import Settings
from orchestra_orchestrator.main import database


async def faults(api, admin, get, start, ready, services, primary, config, publisher):
    engine = database(
        Settings(
            db_password=config["DB_PASSWORD"],
            kafka_service_password=config["KAFKA_SERVICE_PASSWORD"],
        )
    )

    async def launch(port):
        return await start(
            "orchestra_worker.main",
            port,
            WORKER_NAME=f"fault-{port}",
            WORKER_MODULES="recovery_tasks",
            WORKER_TOKEN=os.environ["DEMO_TOKEN"],
            ENGINE_URL="http://127.0.0.1:8100",
            CONCURRENCY="2",
            RENEW_SECONDS="1",
        )

    async def kill(proc):
        proc.kill()
        await asyncio.wait_for(proc.wait(), 8)
        services.remove(proc)

    async def submit(mode, attempts=2, delay=1, timeout=50, branches=False):
        title = "Recovery " + uuid4().hex[:12]
        node = dict(
            id="root",
            type="demo.recovery",
            task_version="1.0.0",
            inputs={"mode": mode},
            timeout_seconds=timeout,
            retry=dict(
                max_attempts=attempts,
                initial_delay_seconds=delay,
                max_delay_seconds=delay * 2,
                jitter=False,
                backoff="exponential",
            ),
        )
        if mode == "file":
            node.update(type="demo.recovery_file", inputs={})
        tasks = [node]
        if branches:
            tasks.extend(
                [
                    node
                    | dict(id="dependent", depends_on=["root"], inputs={"mode": "ok"}),
                    node | dict(id="parallel", inputs={"mode": "ok"}),
                ]
            )
        wf = (
            await api(
                "POST",
                "workflows",
                201,
                json=dict(name=title, definition=dict(name=title, tasks=tasks)),
            )
        ).json()
        path = "workflows/" + wf["id"]
        draft = await api("GET", path + "/draft")
        v = await api(
            "POST",
            path + "/versions",
            201,
            auth=admin | {"If-Match": draft.headers["etag"]},
            json={},
        )
        run = await api(
            "POST",
            "executions",
            202,
            auth=admin | {"Idempotency-Key": title},
            json={"workflow_version_id": v.json()["id"]},
        )
        return "executions/" + run.json()["id"]

    async def wait(url, state, terminal=False):
        async with asyncio.timeout(80):
            while True:
                tasks = {t["node_id"]: t for t in (await get(url + "/tasks"))["items"]}
                if tasks:
                    current = (
                        (await get(url))["status"]
                        if terminal
                        else tasks["root"]["status"]
                    )
                    if current == state:
                        if terminal:
                            return {
                                t["node_id"]: t
                                for t in (await get(url + "/tasks"))["items"]
                            }
                        return tasks
                    assert current not in ("FAILED", "CANCELLED", "SUCCEEDED"), (
                        url,
                        state,
                        current,
                        tasks["root"]["error_details"],
                    )
                await asyncio.sleep(0.2)

    async def history(url):
        async with AsyncSession(engine) as session:
            rows = await Queries(session).rows(
                """select a.id,a.status,a.fencing_token,a.attempt_number,a.dispatch_generation,
              s.worker_id,a.worker_session_id,a.claimed_at,a.completed_at,a.error_code,t.fencing_counter,t.attempt_count
              from execution.task_attempts a join execution.task_executions t on t.id=a.task_execution_id
              left join registry.worker_sessions s on s.id=a.worker_session_id
              where t.workflow_execution_id=:run and t.node_id='root' order by a.dispatch_generation""",
                run=UUID(url.split("/")[-1]),
            )
        print(
            "RECOVERY",
            url,
            [
                (
                    str(r["id"]),
                    r["status"],
                    r["fencing_token"],
                    str(r["worker_id"]),
                    str(r["claimed_at"]),
                    str(r["completed_at"]),
                    r["error_code"],
                )
                for r in rows
            ],
            flush=True,
        )
        return rows

    async def fault(action, service):
        print("FAULT", action, service, flush=True)
        assert (await asyncio.wait_for(asyncio.to_thread(input), 15)).strip() == "done"

    async def cancel(url):
        await api("POST", url + "/cancel", 202, json={})
        tasks = await wait(url, "CANCELLED", True)
        assert tasks["root"]["next_retry_at"] is None

    try:
        worker = await launch(8111)
        replica = await start("orchestra_orchestrator.main", 8110, **config)
        await asyncio.gather(ready(8111), ready(8110))
        url = await submit("slow")
        active = (await wait(url, "RUNNING"))["root"]
        async with AsyncSession(engine) as session:
            candidate = await Queries(session).one(
                """select organization_id,workflow_execution_id id,id task_id
                from execution.task_executions where id=:task""",
                task=UUID(active["id"]),
            )

        async def stale_scan():
            async with AsyncSession(engine) as session, session.begin():
                await recover(session, candidate)

        async with AsyncSession(engine) as session, session.begin():
            await Queries(session).one(
                "select id from execution.workflow_executions where id=:id for update",
                id=candidate["id"],
            )
            await asyncio.wait_for(stale_scan(), 2)
        # Race a stale lease scan against a live renewal on both replicas.
        async with AsyncSession(engine) as session:
            lease = await Queries(session).one(
                "select * from execution.task_leases where task_execution_id=:task",
                task=candidate["task_id"],
            )
        async with httpx.AsyncClient(
            headers={"Authorization": "Bearer " + os.environ["DEMO_TOKEN"]}
        ) as client:
            endpoint = f"http://127.0.0.1:8110/internal/v1/attempts/{lease['task_attempt_id']}/renew-lease"
            owner = {
                "worker_session_id": str(lease["worker_session_id"]),
                "fencing_token": "1",
            }
            renewed, _, _ = await asyncio.gather(
                client.post(endpoint, json=owner), stale_scan(), stale_scan()
            )
            assert renewed.status_code == 200
        killed = datetime.now(UTC)
        await kill(worker)
        pending = (await wait(url, "RETRY_WAIT"))["root"]
        assert pending["attempt_count"] == 1
        async with httpx.AsyncClient(
            headers={"Authorization": "Bearer " + os.environ["DEMO_TOKEN"]}
        ) as client:
            expired = await client.post(endpoint, json=owner)
            assert (
                expired.status_code == 409
                and expired.json()["attempt_status"] == "LOST"
                and not expired.json()["accepted_result"]
            )
        # Reconstruct the dead owner's signed wire message and redeliver it
        # twice while the logical task has no valid owner.
        async with AsyncSession(engine) as session:
            attempt = await Queries(session).one(
                "select * from execution.task_attempts where task_execution_id=:id",
                id=UUID(pending["id"]),
            )
        key = config["CLAIM_PROOF_KEY"].encode()
        org = attempt["organization_id"]
        orphan = uuid4()
        stale = ev.event(
            "task.succeeded",
            org,
            UUID(url.split("/")[-1]),
            ev.Success(
                worker_session_id=attempt["worker_session_id"],
                task_execution_id=attempt["task_execution_id"],
                attempt_id=attempt["id"],
                fencing_token="1",
                claim_proof="placeholder",
                finished_at=killed,
                output="stale",
                artifacts=[
                    ev.ArtifactUpload(
                        artifact_id=orphan,
                        object_key="untrusted",
                        content_type="text/csv",
                        size_bytes="1",
                        checksum_sha256="0" * 64,
                    )
                ],
            ),
            producer="worker",
        )
        stale.payload["claim_proof"] = proof(key, org, attempt)
        for _ in range(2):
            async with AsyncSession(engine) as session:
                await handle(
                    session, ev.RESULTS, 0, 0, stale.model_dump_json().encode(), key
                )
        await api("GET", f"artifacts/{orphan}/download", 404)
        worker = await launch(8112)
        await ready(8112)
        root = (await wait(url, "SUCCEEDED", True))["root"]
        old, new = await history(url)
        assert (
            old["status"] == "LOST"
            and old["fencing_token"] == 1
            and new["fencing_token"] == 2
        )
        assert new["worker_id"] != old["worker_id"] and root["output"] == pending["id"]
        assert new["claimed_at"] >= datetime.fromisoformat(pending["next_retry_at"])
        print(
            "KILL_RECOVERY",
            killed,
            pending["next_retry_at"],
            new["completed_at"] - killed,
            flush=True,
        )

        # Suspend the sole subscriber while its registration is still live.
        worker.send_signal(signal.SIGSTOP)
        try:
            url = await submit("ok", attempts=1)
            await wait(url, "DISPATCHED")
            async with AsyncSession(engine) as session, session.begin():
                await Queries(session).execute(
                    """update execution.task_attempts set claim_by=dispatched_at+interval '1 millisecond'
                    where task_execution_id in (select id from execution.task_executions where workflow_execution_id=:run)
                    and status='DISPATCHED'""",
                    run=UUID(url.split("/")[-1]),
                )
            async with asyncio.timeout(12):
                while True:
                    attempts = await history(url)
                    if attempts[0]["status"] == "SUPERSEDED":
                        assert (
                            attempts[0]["attempt_count"]
                            == attempts[0]["fencing_counter"]
                            == 0
                        )
                        break
                    await asyncio.sleep(0.3)
        finally:
            worker.send_signal(signal.SIGCONT)
        await wait(url, "SUCCEEDED", True)
        old, new = await history(url)
        assert (
            old["attempt_number"] is None
            and new["dispatch_generation"] == 2
            and new["fencing_token"] == 1
        )

        url = await submit("once", delay=5, branches=True)
        tasks = await wait(url, "RETRY_WAIT")
        due = tasks["root"]["next_retry_at"]
        assert tasks["dependent"]["status"] == "PENDING"
        await asyncio.gather(kill(primary), kill(replica))
        # Create counter drift while both services are down. Only the locked
        # edge set is authoritative. The dependent must remain blocked.
        async with AsyncSession(engine) as session, session.begin():
            await Queries(session).execute(
                "update execution.task_executions set unresolved_dependencies=0 where id=:id and status='PENDING'",
                id=UUID(tasks["dependent"]["id"]),
            )
        queued = await submit("ok")
        early = await submit("ok")
        await api("POST", early + "/cancel", 202, json={})
        assert (await get(queued))["status"] == "PENDING"
        primary = await start("orchestra_orchestrator.main", 8100, **config)
        await ready(8100)
        tasks = await wait(url, "SUCCEEDED", True)
        first, second = await history(url)
        assert first["error_code"] == "RETRYABLE" and second[
            "claimed_at"
        ] >= datetime.fromisoformat(due)
        assert tasks["root"]["id"] == tasks["root"]["output"]
        assert (
            datetime.fromisoformat(tasks["dependent"]["started_at"])
            >= second["completed_at"]
        )
        async with AsyncSession(engine) as session:
            retries = await Queries(session).rows(
                """select envelope->'payload'->>'next_retry_at' due from messaging.orchestrator_outbox
                where partition_key=:run and event_type='task.retry_scheduled'""",
                run=url.split("/")[-1],
            )
            assert len(retries) == 1 and datetime.fromisoformat(
                retries[0]["due"]
            ) == datetime.fromisoformat(due)
        await wait(queued, "SUCCEEDED", True)
        await wait(early, "CANCELLED", True)
        assert not await history(early)
        print("RESTART_DUE", due, flush=True)

        url = await submit("always", attempts=3, branches=True)
        tasks = await wait(url, "FAILED", True)
        assert (
            tasks["dependent"]["status"] == "SKIPPED"
            and tasks["parallel"]["status"] == "SUCCEEDED"
        )
        rows = await history(url)
        assert [r["fencing_token"] for r in rows] == [1, 2, 3]
        assert all(
            (b["claimed_at"] - a["completed_at"]).total_seconds() >= delay - 0.02
            for a, b, delay in zip(rows, rows[1:], [1, 2])
        )
        for mode, error in [
            ("invalid", "VALIDATION"),
            ("permanent", "NON_RETRYABLE"),
            ("slow", "TIMEOUT"),
        ]:
            url = await submit(mode, attempts=1 if mode == "slow" else 3, timeout=2)
            await wait(url, "FAILED", True)
            (row,) = await history(url)
            assert row["error_code"] == error
        # Stop an owner across its hard deadline so no local timeout report can win.
        url = await submit("slow", attempts=1, timeout=2)
        await wait(url, "RUNNING")
        worker.send_signal(signal.SIGSTOP)
        try:
            await wait(url, "FAILED", True)
        finally:
            worker.send_signal(signal.SIGCONT)
        assert (await history(url))[0]["status"] == "TIMED_OUT"
        url = await submit("always", delay=10)
        await wait(url, "RETRY_WAIT")
        await cancel(url)
        assert len(await history(url)) == 1
        url = await submit("slow")
        await wait(url, "RUNNING")
        worker.send_signal(signal.SIGSTOP)
        try:
            await cancel(url)
        finally:
            worker.send_signal(signal.SIGCONT)
        assert (await history(url))[0]["status"] == "CANCELLED"

        await fault("pause", "object-storage")
        try:
            url = await submit("file", attempts=3, delay=3)
            await wait(url, "RETRY_WAIT")
        finally:
            await fault("unpause", "object-storage")
        root = (await wait(url, "SUCCEEDED", True))["root"]
        rows = await history(url)
        assert rows[0]["error_code"] == "RETRYABLE"
        assert (
            await api("GET", "artifacts/" + root["output"]["artifact_id"] + "/download")
        ).content == b"verified\n" * 10000
        print("STORAGE_RESTORED", flush=True)

        url = await submit("once", delay=3)
        await wait(url, "RETRY_WAIT")
        # Drive the real result handler through a failed pool checkout. Only
        # the consumer and DLQ producer are spies for this offset assertion.
        await engine.dispose()
        schedule_id = str(uuid4())
        due = datetime.now(UTC) + timedelta(seconds=3)
        await api(
            "POST",
            "schedules",
            201,
            json=dict(
                id=schedule_id,
                name=schedule_id,
                workflow_version_id=(await get(url))["workflow_version_id"],
                schedule_type="ONCE",
                run_at=due.isoformat(),
                overlap_policy="SKIP",
                misfire_policy="LATEST",
            ),
        )
        await fault("pause", "postgres")
        try:
            async with httpx.AsyncClient(
                base_url="http://127.0.0.1:8100", timeout=8
            ) as client:
                assert (await client.get("/health/live")).status_code == 200
                response = await client.get("/health/ready")
                assert (
                    response.status_code == 503
                    and response.json()["dependencies"]["postgres"] == "unavailable"
                )
            async with httpx.AsyncClient(
                base_url="http://scheduler:8000", timeout=8
            ) as client:
                assert (await client.get("/health/live")).status_code == 200
                response = await client.get("/health/ready")
                assert (
                    response.status_code == 503
                    and response.json()["dependencies"]["postgres"] == "unavailable"
                )
            consumer, producer = AsyncMock(), AsyncMock()
            record = SimpleNamespace(
                topic=ev.RESULTS,
                partition=0,
                offset=0,
                value=stale.model_dump_json().encode(),
            )
            try:
                await asyncio.wait_for(
                    process(engine, consumer, producer, record, key), 6
                )
            except TimeoutError:
                consumer.commit.assert_not_awaited()
                producer.send_and_wait.assert_not_awaited()
            else:
                raise AssertionError("Handled record while PostgreSQL unavailable")
        finally:
            await fault("unpause", "postgres")
        await ready(8100)
        await wait(url, "SUCCEEDED", True)
        await history(url)
        schedule_path = "schedules/" + schedule_id
        async with asyncio.timeout(40):
            while not (slots := (await get(schedule_path + "/occurrences"))["items"]):
                await asyncio.sleep(0.5)
        (slot,) = slots
        assert (
            slot["status"] == "ACCEPTED"
            and datetime.fromisoformat(slot["scheduled_at"]) == due
        )
        await wait("executions/" + slot["execution_id"], "SUCCEEDED", True)
        assert (await get(schedule_path))["next_run_at"] is None
        await api("DELETE", schedule_path, 204, auth=admin | {"If-Match": '"1"'})
        print("POSTGRES_RESTORED", slot["id"], slot["execution_id"], flush=True)
        async with asyncio.timeout(60):
            while True:
                async with AsyncSession(publisher.engine) as session:
                    backlog = await Queries(session).one(
                        "select id from messaging.api_outbox where status<>'PUBLISHED' limit 1"
                    )
                if not backlog:
                    break
                await asyncio.sleep(0.25)
        await fault("pause", "kafka")
        try:
            offline = await submit("ok")
            await wait(offline, "DISPATCHED")
            async with AsyncSession(publisher.engine) as session:
                row = await Queries(session).one(
                    """select id,status from messaging.api_outbox where partition_key=:key
                  and event_type='workflow.start'""",
                    key=offline.split("/")[-1],
                )
                assert row["status"] in ("PENDING", "CLAIMED")
        finally:
            await fault("unpause", "kafka")
        await wait(offline, "SUCCEEDED", True)
        async with asyncio.timeout(60):
            while True:
                async with AsyncSession(publisher.engine) as session:
                    published = await Queries(session).one(
                        "select id from messaging.api_outbox where id=:id and status='PUBLISHED'",
                        id=row["id"],
                    )
                if published:
                    break
                await asyncio.sleep(0.25)
        await history(offline)
        print("KAFKA_RESTORED", row["id"], flush=True)
    finally:
        await engine.dispose()
