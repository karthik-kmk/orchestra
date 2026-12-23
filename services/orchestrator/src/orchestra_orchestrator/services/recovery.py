from orchestra_common import telemetry
import asyncio
import json
from uuid import UUID
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from orchestra_common.sql import Queries, Row
from orchestra_contracts import events as ev
from ..engine.dag import guard
from ..engine.recovery import expiry
from ..repositories.attempts import Attempts
from ..repositories.execution import RecoveryConflict
from ..repositories.recovery import candidates
from .execution import Execution, logger


async def recover_task(q: Attempts, x: Execution, t: Row) -> None:
    status = t["status"]
    cancelling = x.parent["status"] == "CANCELLING"
    if status == "RETRY_WAIT" and not cancelling:
        if await q.now() >= t["next_retry_at"]:
            await x.change(t, "READY", "RETRY_DUE", next_retry_at=None)
        return
    if status not in ("DISPATCHED", "RUNNING"):
        return
    a = await q.current(t)
    if not a:
        raise RecoveryConflict("Missing current attempt")
    if status == "DISPATCHED":
        if not cancelling and await q.now() >= a["claim_by"]:
            guard("attempt", status, "SUPERSEDED")
            await q.complete(a, "SUPERSEDED", error="CLAIM_EXPIRED")
            await x.change(t, "READY", "SUPERSEDED", a["id"])
        return
    lease = await q.lease(a["id"])
    if (
        not lease
        or lease["fencing_token"] != t["fencing_counter"]
        or a["attempt_number"] != t["attempt_count"]
    ):
        raise RecoveryConflict("Inconsistent lease")
    now = await q.now()
    state = expiry(now, lease["expires_at"], a["deadline_at"], cancelling)
    if not state:
        return
    guard("attempt", status, state)
    await q.expire_lease(a)
    error = {"LOST": "WORKER_LOST", "TIMED_OUT": "TIMEOUT", "CANCELLED": "CANCELLED"}[
        state
    ]
    await q.complete(a, state, error=error)
    await q.history(
        task=t["id"],
        attempt=a["id"],
        kind="task.lease_expired",
        source=None,
        version=t["state_version"],
        old="RUNNING",
        new=state,
        stamp=now,
        details=json.dumps({"reason": error}),
    )
    await x.emit(
        "task.lease_expired",
        ev.Expired(
            workflow_status=x.parent["status"],
            task_execution_id=t["id"],
            attempt_id=a["id"],
            task_status="RUNNING",
            state_version=str(t["state_version"]),
            reason=error,
            occurred_transition_at=now,
            worker_session_id=a["worker_session_id"],
            fencing_token=str(a["fencing_token"]),
        ),
    )
    logger.info(
        json.dumps(
            dict(
                service="orchestrator",
                event="task.lease_expired",
                execution_id=str(q.run),
                correlation_id=str(q.run),
                task_id=str(t["id"]),
                attempt_id=str(a["id"]),
                status=state,
            )
        )
    )
    await x.finish(t, a, "CANCELLED" if cancelling else "FAILED", error, now)


async def recover(db: AsyncSession, c: Row) -> None:
    q = Attempts(db, c["organization_id"], c["id"])
    if not await q.source():
        return
    parent = await q.lock(skip=True)
    if not parent and "task_id" in c and c["task_id"] is None:
        if not await q.initialize():
            return
        parent = await q.lock()
        assert parent
        await q.populate(parent["definition"])
    if not parent or parent["status"] not in ("PENDING", "RUNNING", "CANCELLING"):
        return
    x = Execution(q, parent, await q.tasks(), None)
    if not x.tasks or len(x.tasks) != len(x.nodes):
        raise RecoveryConflict("Incomplete execution")
    if parent["status"] != "CANCELLING" and await q.cancelled():
        await x.cancel()
        return
    if parent["status"] == "PENDING":
        await x.change(parent, "RUNNING")
        await x.advance()
    elif c.get("task_id"):
        await recover_task(q, x, x.tasks[c["task_id"]])
    elif parent["status"] == "CANCELLING":
        await x.cancel()
    else:
        await x.advance()


async def reconcile(engine: AsyncEngine, interval: float) -> None:
    cursor = UUID(int=0)
    while True:
        async with AsyncSession(engine) as db:
            async with db.begin():
                batch, cursor = await candidates(Queries(db), cursor)
            for row in batch:
                try:
                    async with db.begin():
                        q = Attempts(db, row["organization_id"], row["id"])
                        with telemetry.span(
                            "reconcile", await q.trace_context(row.get("task_id"))
                        ):
                            await recover(db, row)
                except RecoveryConflict as exc:
                    # Roll back the affected transaction and retry on
                    # a later scan without blocking other workflows.
                    logger.error(
                        json.dumps(
                            dict(
                                service="orchestrator",
                                event="recovery_conflict",
                                execution_id=str(row["id"]),
                                task_id=str(row.get("task_id")),
                                error=str(exc),
                            )
                        )
                    )
        await asyncio.sleep(interval)
