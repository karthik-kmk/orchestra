"""Real scheduling with a disposable Compose database and broker."""

import asyncio
from datetime import datetime, UTC, timedelta
from time import monotonic
from uuid import uuid4, UUID
from constraints import connect
import signal
import os
import httpx
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy import URL
from orchestra_scheduler.repositories.schedules import Store
from orchestra_scheduler.config import Settings
from orchestra_scheduler.services.trigger_service import process


async def interrupted(item):
    engine = create_async_engine(
        URL.create(
            "postgresql+asyncpg",
            username="orchestra_scheduler",
            host="postgres",
            database="orchestra_test",
            password=os.environ["SCHEDULER_PASSWORD"],
        )
    )
    try:
        async with AsyncSession(engine) as session:
            q = Store(session)
            candidate = await q.one(
                "update scheduling.schedules set next_run_at=clock_timestamp()-interval '1 minute' where id=:id returning *",
                id=UUID(item["id"]),
            )
            rows = await process(q, candidate, Settings())
            assert rows and await q.one(
                "select id from messaging.scheduler_outbox where partition_key=:key",
                key=str(rows[0]["execution_id"]),
            )
            await session.rollback()
            assert not await q.one(
                "select id from scheduling.schedule_occurrences where id=:id",
                id=rows[0]["id"],
            )
            assert not await q.one(
                "select id from messaging.scheduler_outbox where partition_key=:key",
                key=str(rows[0]["execution_id"]),
            )
    finally:
        await engine.dispose()


async def control(message):
    print(message, flush=True)
    assert (await asyncio.wait_for(asyncio.to_thread(input), 20)).strip() == "done"


async def replay(db, run_id):
    from orchestra_orchestrator.consumers.events import handle
    from orchestra_contracts.events import COMMANDS

    engine = create_async_engine(
        URL.create(
            "postgresql+asyncpg",
            username="orchestra_orchestrator",
            host="postgres",
            database="orchestra_test",
            password=os.environ["ORCHESTRATOR_PASSWORD"],
        )
    )
    try:
        messages = await db.fetch(
            "select envelope::text from messaging.scheduler_outbox where partition_key=$1",
            run_id,
        )
        assert len(messages) == 1
        async with AsyncSession(engine) as session:
            for offset in (9000001, 9000002):
                await handle(session, COMMANDS, 0, offset, messages[0][0].encode(), b"")
        assert (
            await db.fetchval(
                "select count(*) from execution.workflow_executions where id=$1",
                UUID(run_id),
            )
            == 1
        )
    finally:
        await engine.dispose()


async def scheduled(api, admin, get, complete, version, values, primary, other_version):
    db = await connect("scheduler")

    async def leader():
        return await db.fetchval(
            "select pid from pg_locks where locktype='advisory' and objid=74190307 and granted"
        )

    async def takeover(old):
        async with asyncio.timeout(20):
            while not (pid := await leader()) or pid == old:
                await asyncio.sleep(0.1)
        print(
            "leader",
            old,
            "->",
            pid,
            "elapsed",
            round(monotonic() - start, 3),
            flush=True,
        )
        return pid

    def body():
        key = str(uuid4())
        return dict(
            id=key,
            name=key,
            workflow_version_id=version,
            schedule_type="CRON",
            cron_expression="* * * * *",
            overlap_policy="QUEUE",
            misfire_policy="CATCH_UP",
            max_catch_up=2,
        )

    async def history(item, n):
        async with asyncio.timeout(85):
            while True:
                rows = (await get("schedules/" + item["id"] + "/occurrences"))["items"]
                if len(rows) >= n:
                    return rows
                await asyncio.sleep(0.4)

    async def archive(item, rev=1):
        await api(
            "DELETE",
            "schedules/" + item["id"],
            204,
            auth=admin | {"If-Match": f'"{rev}"'},
        )

    try:
        async with httpx.AsyncClient() as client:
            response = await client.post(
                "http://scheduler:8000/internal/v1/schedules",
                headers={"Authorization": "Bearer " + os.environ["STANDARD_TOKEN"]},
                json={},
            )
            assert response.status_code == 401
        await api("POST", "schedules", 422, json=body() | {"timezone": "Invalid/Zone"})
        await api("POST", "schedules", 422, json=body() | {"cron_expression": "@daily"})
        await api(
            "POST",
            "schedules",
            404,
            json=body() | {"workflow_version_id": str(uuid4())},
        )
        old = await leader()
        assert old
        start = monotonic()
        assert await db.fetchval("select pg_terminate_backend($1)", old)
        pid = await takeover(old)
        item = body()
        once = body()
        once.update(
            schedule_type="ONCE",
            run_at=(datetime.now(UTC) + timedelta(seconds=8)).isoformat(),
        )
        del once["cron_expression"]
        url = "schedules/" + once["id"]
        await api("POST", "schedules", 201, json=once)
        await interrupted(once)
        await api("POST", "schedules", 200, json=once)
        await api("POST", "schedules", 409, json=once | {"name": "different"})
        await api("PATCH", url, 428, json={"enabled": False})
        await api(
            "PATCH", url, 412, auth=admin | {"If-Match": '"0"'}, json={"enabled": False}
        )
        assert (await api("GET", url)).headers["etag"] == '"1"'
        await api("POST", "schedules", 201, json=item)
        start = monotonic()
        await control("KILL_LEADER")
        await takeover(pid)
        await control("RESTART_STANDBY")
        for target in [once, item]:
            row = (await history(target, 1))[-1]
            path = "executions/" + row["execution_id"]
            async with asyncio.timeout(20):
                while not await db.fetchval(
                    "select exists(select from execution.workflow_executions where id=$1)",
                    UUID(row["execution_id"]),
                ):
                    await asyncio.sleep(0.25)
            tasks = await complete(path)
            assert {t["node_id"]: t["output"] for t in tasks} == values
            assert (await get(path))["trigger_type"] == "SCHEDULE"
            filtered = await get(
                "schedules/"
                + target["id"]
                + "/occurrences?status=ACCEPTED&from=2000-01-01T00:00:00Z&to=2099-01-01T00:00:00Z"
            )
            assert filtered["items"] == [row]
            event = await db.fetchrow(
                "select id,status from messaging.scheduler_outbox where partition_key=$1",
                row["execution_id"],
            )
            assert event and event["status"] == "PUBLISHED"
            await replay(db, row["execution_id"])
            assert (await get(path))["counts"]["succeeded"] == 4
            print("scheduled", row, dict(event), values, flush=True)
            if target is once:
                patched = await api(
                    "PATCH",
                    url,
                    auth=admin | {"If-Match": '"1"'},
                    json={"name": "finished-" + target["id"]},
                )
                assert patched.json()["next_run_at"] is None
                await archive(target, 2)
            else:
                await archive(target)
        await owner_race(db)
        page = await get("schedules?archived=true&limit=1")
        assert page["has_more"]
        second = await get(
            "schedules?archived=true&limit=1&cursor=" + page["next_cursor"]
        )
        assert page["items"][0]["id"] != second["items"][0]["id"]
        # Two HTTP writers present the same revision to the owner.
        race = body() | dict(enabled=False)
        await api("POST", "schedules", 201, json=race)
        owner = await db.fetchrow(
            "select organization_id,created_by from scheduling.schedules where id=$1",
            UUID(race["id"]),
        )
        async with httpx.AsyncClient() as client:

            async def patch():
                return await client.patch(
                    "http://scheduler:8000/internal/v1/schedules/" + race["id"],
                    headers={
                        "Authorization": "Bearer " + os.environ["SCHEDULER_RPC_KEY"],
                        "If-Match": '"1"',
                    },
                    json=dict(
                        organization_id=str(owner["organization_id"]),
                        actor_user_id=str(owner["created_by"]),
                        body=dict(name=str(uuid4())),
                    ),
                )

            assert sorted(
                x.status_code for x in await asyncio.gather(patch(), patch())
            ) == [200, 412]
        await archive(race, 2)
        await archive(race, 3)
        for missed in ["SKIP", "LATEST"]:
            sample = body() | dict(misfire_policy=missed, cron_expression="0 0 * * *")
            await api("POST", "schedules", 201, json=sample)
            await db.execute(
                "update scheduling.schedules set next_run_at=date_trunc('day',clock_timestamp())-interval '6 days' where id=$1",
                UUID(sample["id"]),
            )
            rows = await history(sample, 1 if missed == "SKIP" else 2)
            assert rows[-1]["reason"] == "MISFIRE"
            assert (await get("schedules/" + sample["id"]))["next_run_at"] > rows[0][
                "scheduled_at"
            ]
            if missed == "LATEST":
                assert rows[-2]["status"] == "ACCEPTED"
                cancel_path = "executions/" + rows[-2]["execution_id"]
                await api("POST", cancel_path + "/cancel", 202, json={})
                async with asyncio.timeout(40):
                    while (await get(cancel_path))["status"] != "CANCELLED":
                        await asyncio.sleep(0.25)
            await archive(sample)
            for row in rows:
                if row["status"] == "ACCEPTED" and (
                    missed != "LATEST" or row != rows[-2]
                ):
                    await complete("executions/" + row["execution_id"])
        for policy in ["SKIP", "ALLOW", "QUEUE"]:
            data = body() | dict(overlap_policy=policy, cron_expression="0 0 * * *")
            await api("POST", "schedules", 201, json=data)
            await db.execute(
                "update scheduling.schedules set next_run_at=date_trunc('day',clock_timestamp())-interval '6 days' where id=$1",
                UUID(data["id"]),
            )
            rows = await history(data, 3)
            assert rows[-1]["status"] == "ACCEPTED"
            assert (
                rows[-2]["status"]
                == dict(SKIP="SKIPPED", ALLOW="ACCEPTED", QUEUE="QUEUED")[policy]
            )
            assert rows[-3]["reason"] == "MISFIRE"
            print(policy, [r["status"] for r in rows], flush=True)
            await archive(data)
            for accepted in rows:
                if accepted["status"] == "ACCEPTED":
                    await complete("executions/" + accepted["execution_id"])
            assert all(r["status"] != "QUEUED" for r in await history(data, 3))
        # Stop initialization independently of the broker. Queue snapshots
        # must remain pinned through a revision change and a leadership loss.
        data = body() | dict(
            inputs={"snapshot": "original"}, cron_expression="0 0 * * *"
        )
        await api("POST", "schedules", 201, json=data)
        path = "schedules/" + data["id"]

        async def edit(rev, **patch):
            return await api(
                "PATCH", path, auth=admin | {"If-Match": f'"{rev}"'}, json=patch
            )

        await control("FAULT pause kafka")
        try:
            primary.send_signal(signal.SIGSTOP)
            try:
                await db.execute(
                    "update scheduling.schedules set next_run_at=date_trunc('day',clock_timestamp())-interval '6 days' where id=$1",
                    UUID(data["id"]),
                )
                rows = await history(data, 3)
                first, queued = rows[-1], rows[-2]
                assert first["status"] == "ACCEPTED" and queued["status"] == "QUEUED"
                assert (await get("executions/" + first["execution_id"]))[
                    "state_version"
                ] == "0"
                pending = await db.fetchrow(
                    "select id,status from messaging.scheduler_outbox where partition_key=$1",
                    first["execution_id"],
                )
                assert pending["status"] != "PUBLISHED"
                await edit(1, enabled=False)
                await api(
                    "PATCH",
                    path,
                    412,
                    auth=admin | {"If-Match": '"1"'},
                    json={"enabled": True},
                )
                await edit(
                    2,
                    enabled=True,
                    name="edited-" + data["id"],
                    inputs={"snapshot": "updated"},
                    workflow_version_id=other_version,
                )
                pid = await leader()
                start = monotonic()
                assert await db.fetchval("select pg_terminate_backend($1)", pid)
                await takeover(pid)
                assert (await history(data, 3))[-2] == queued
                await control("KILL_LEADER")
                await control("RESTART_STANDBY")
            finally:
                primary.send_signal(signal.SIGCONT)
        finally:
            await control("FAULT unpause kafka")
        await complete("executions/" + first["execution_id"])
        async with asyncio.timeout(45):
            while True:
                rows = await history(data, 3)
                released = next(x for x in rows if x["id"] == queued["id"])
                if released["status"] == "ACCEPTED":
                    break
                await asyncio.sleep(0.25)
        assert (
            released["execution_id"] == queued["execution_id"]
            and released["schedule_revision"] == "1"
        )
        assert (
            released["accepted_at"]
            >= (await get("executions/" + first["execution_id"]))["completed_at"]
        )
        await archive(data, 3)
        await complete("executions/" + released["execution_id"])
        pinned = await get("executions/" + released["execution_id"])
        assert (
            pinned["workflow_version_id"] == version
            and pinned["inputs"] == data["inputs"]
        )
        async with asyncio.timeout(75):
            while not await db.fetchval(
                "select exists(select from messaging.scheduler_outbox where id=$1 and status='PUBLISHED')",
                pending["id"],
            ):
                await asyncio.sleep(0.5)
        assert (
            await db.fetchval(
                "select count(*) from messaging.scheduler_outbox where partition_key=$1",
                first["execution_id"],
            )
            == 1
        )
        print(
            "Recovered outbox",
            pending["id"],
            "FIFO",
            first["id"],
            released["id"],
            flush=True,
        )
    finally:
        await db.close()


async def owner_race(db):
    """Race the private write against generation of a missed one-time slot."""
    seed = await db.fetchrow(
        "select organization_id,created_by,workflow_version_id from scheduling.schedules where archived_at is not null limit 1"
    )
    actor = dict(
        organization_id=str(seed["organization_id"]),
        actor_user_id=str(seed["created_by"]),
    )
    headers = {"Authorization": "Bearer " + os.environ["SCHEDULER_RPC_KEY"]}
    async with httpx.AsyncClient(
        base_url="http://scheduler:8000/internal/v1/", headers=headers
    ) as client:
        for disable in (False, True):
            key = uuid4()
            body = dict(
                id=str(key),
                name=str(key),
                workflow_version_id=str(seed["workflow_version_id"]),
                schedule_type="ONCE",
                run_at=(datetime.now(UTC) + timedelta(hours=1)).isoformat(),
                overlap_policy="ALLOW",
                misfire_policy="SKIP",
            )
            created = await client.post("schedules", json=actor | dict(body=body))
            assert created.status_code == 201
            path = "schedules/" + str(key)
            match = {"If-Match": '"1"'}
            foreign = actor | dict(organization_id=str(uuid4()))
            assert (
                await client.request("DELETE", path, json=foreign, headers=match)
            ).status_code == 404
            assert (
                await client.patch(
                    path, json=foreign | dict(body={"enabled": False}), headers=match
                )
            ).status_code == 404
            async with db.transaction():
                await db.execute(
                    "update scheduling.schedules set run_at=now()-interval '1 hour',next_run_at=now()-interval '1 hour' where id=$1",
                    key,
                )
                if disable:
                    edit = asyncio.create_task(
                        client.patch(
                            path,
                            headers=match,
                            json=actor | dict(body={"enabled": False}),
                        )
                    )
            if disable:
                assert (await edit).status_code == 200
            async with asyncio.timeout(10):
                while True:
                    state = await db.fetchrow(
                        "select enabled,next_run_at from scheduling.schedules where id=$1",
                        key,
                    )
                    if not state["enabled"] or state["next_run_at"] is None:
                        break
                    await asyncio.sleep(0.1)
            rows = await db.fetch(
                "select status,reason,schedule_revision,execution_id from scheduling.schedule_occurrences where schedule_id=$1",
                key,
            )
            assert len(rows) == int(state["next_run_at"] is None)
            for row in rows:
                assert (row["status"], row["reason"], row["schedule_revision"]) == (
                    "SKIPPED",
                    "MISFIRE",
                    1,
                )
                assert not await db.fetchval(
                    "select exists(select from messaging.scheduler_outbox where partition_key=$1)",
                    str(row["execution_id"]),
                )
            assert (
                await client.request(
                    "DELETE",
                    path,
                    json=actor,
                    headers={"If-Match": '"2"' if disable else '"1"'},
                )
            ).status_code == 204
        print(
            "Foreign organization denial, missed ONCE and generation race passed",
            flush=True,
        )
