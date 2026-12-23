from datetime import UTC, datetime
from orchestra_common import telemetry as telemetry
import asyncio
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from ..config import Settings
from ..repositories.schedules import Store
from ..services.trigger_service import process, log


async def election(engine: AsyncEngine, cfg: Settings) -> None:
    # A single transactionally reused physical session. Never retry on this connection.
    async with engine.connect() as conn, AsyncSession(bind=conn) as db:
        q = Store(db)
        identity = await q.one("select pg_backend_pid() pid")
        assert identity
        await db.commit()
        telemetry.state.labels("leader").set(0)
        log("standby", pid=identity["pid"])
        while True:
            async with db.begin():
                result = await q.one(
                    "select pg_try_advisory_lock(74190307) won,pg_backend_pid() pid"
                )
            if result and result["won"]:
                break
            await asyncio.sleep(cfg.election_seconds)
        telemetry.state.labels("leader").set(1)
        telemetry.operations.labels("elected").inc()
        log("leader", pid=result["pid"])
        try:
            while True:
                async with db.begin():
                    candidates = await q.candidates(cfg.schedule_batch)
                for candidate in candidates:
                    with telemetry.span("schedule occurrence"):
                        async with db.begin():
                            records = await process(q, candidate, cfg)
                    for r in records:
                        telemetry.latency.labels("schedule_lateness").observe(
                            max(
                                0,
                                (datetime.now(UTC) - r["scheduled_at"]).total_seconds(),
                            )
                        )
                        telemetry.operations.labels("occurrence_" + r["status"]).inc()
                        log(
                            "release" if r.get("released") else r["status"],
                            schedule_id=r["schedule_id"],
                            correlation_id=r["id"],
                            occurrence_id=r["id"],
                            execution_id=r["execution_id"],
                            reason=r["reason"],
                        )
                await asyncio.sleep(cfg.poll_seconds)
        finally:
            telemetry.state.labels("leader").set(0)
            log("leadership_lost", pid=result["pid"])
