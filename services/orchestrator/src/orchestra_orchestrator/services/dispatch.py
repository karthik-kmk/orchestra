from orchestra_common import telemetry
import asyncio
from sqlalchemy.ext.asyncio import AsyncSession, AsyncEngine
from orchestra_common.sql import Queries, Row
from orchestra_contracts.events import Dispatch
from ..repositories.dispatch import candidates, capacity, reserve, eligible
from ..repositories.execution import Store
from .execution import Execution


async def dispatch(db: AsyncSession, c: Row) -> bool:
    q = Store(db, c["organization_id"], c["workflow_execution_id"])
    parent = await q.lock(skip=True)
    if not parent or parent["status"] != "RUNNING":
        return False
    t = await eligible(q, c)
    if not t:
        return False
    execution = Execution(q, parent, [t], None)
    route = q.org.hex + "-" + t["task_version_id"].hex
    if not await capacity(q, t, route):
        await q.execute(
            """update execution.task_executions set wait_reason='NO_COMPATIBLE_CAPACITY' where id=:id and wait_reason is null""",
            id=t["id"],
        )
        return False
    with telemetry.span("dispatch", await q.trace_context(t["id"])) as span:
        span.set_attribute("execution_id", str(q.run))
        generation = t["dispatch_generation"] + 1
        a = await reserve(q, t, generation)
        await execution.change(
            t,
            "DISPATCHED",
            attempt=a["id"],
            dispatch_generation=generation,
            wait_reason=None,
        )
        await execution.emit(
            "task.dispatch",
            Dispatch(
                task_execution_id=t["id"],
                attempt_id=a["id"],
                dispatch_generation=str(generation),
                task_version_id=t["task_version_id"],
                task_type=t["name"],
                task_version=t["version"],
                routing_group=route,
                inputs=t["resolved_inputs"],
                timeout_seconds=t["timeout_seconds"],
                priority=t["priority"],
                claim_by=a["claim_by"],
                idempotency_key=str(t["id"]),
            ),
            f"orchestra.task.dispatch.{route}.v1",
            t["id"],
        )
        return True


async def batch(engine: AsyncEngine, limit: int = 32) -> int:
    async with AsyncSession(engine) as db:
        async with db.begin():
            rows = await candidates(Queries(db), limit)
        total = 0
        for c in rows:
            async with db.begin():
                total += await dispatch(db, c)
        return total


async def run(engine: AsyncEngine) -> None:
    while True:
        await batch(engine)
        await asyncio.sleep(0.5)
