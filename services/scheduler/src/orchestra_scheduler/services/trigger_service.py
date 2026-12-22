import json
import socket
from uuid import uuid5
from orchestra_common.sql import Row
from orchestra_common.messaging import enqueue
from orchestra_contracts.events import COMMANDS, event, Start
from ..config import Settings
from ..engine.cron_evaluator import cron
from ..engine.schedule_policy import window, overlap
from ..repositories.schedules import Store


def log(action: str, **fields: object) -> None:
    print(
        json.dumps(
            dict(
                service="scheduler",
                replica=socket.gethostname(),
                event=action,
                **fields,
            ),
            default=str,
        ),
        flush=True,
    )


async def publish(q: Store, r: Row) -> None:
    run = r["execution_id"]
    message = event(
        "workflow.start",
        r["organization_id"],
        run,
        Start(
            trigger_type="SCHEDULE",
            triggered_by=None,
            source_id=r["id"],
            workflow_version_id=r["workflow_version_id"],
            inputs=r["inputs"],
        ),
        producer="scheduler",
        correlation_id=r["id"],
    )
    await enqueue(
        q,
        "scheduler",
        COMMANDS,
        run,
        message.model_copy(update={"event_id": uuid5(r["id"], "workflow.start")}),
    )


async def process(q: Store, candidate: Row, cfg: Settings) -> list[Row]:
    id = candidate["id"]
    s = await q.lock(id, candidate["organization_id"])
    if not s or not s["enabled"] or s["archived_at"]:
        return []
    active = await q.active(id)
    records = []
    if not active and (prior := await q.release(id)):
        await publish(q, prior)
        records.append(prior | {"released": True})
        active = True
    now = await q.now()
    first = s["next_run_at"]
    if not first or first > now:
        return records
    rule = cron(s["cron_expression"], s["timezone"]) if s["cron_expression"] else None
    slots, cursor = window(
        first, now, rule, s["misfire_policy"], s["max_catch_up"], cfg.grace_seconds
    )
    # The first due slot may trail a run that just finished. Releasing the
    # oldest queued row above reserves its place before we examine new work.
    for stamp, missed in slots:
        key = uuid5(id, stamp.isoformat())
        status = "SKIPPED" if missed else overlap(s["overlap_policy"], active, False)
        row = await q.record(
            dict(
                id=key,
                organization_id=s["organization_id"],
                schedule_id=id,
                scheduled_at=stamp,
                workflow_version_id=s["workflow_version_id"],
                schedule_revision=s["revision"],
                inputs=json.dumps(s["inputs"]),
                execution_id=uuid5(key, "execution"),
                status=status,
                reason="MISFIRE"
                if missed
                else "OVERLAP"
                if status != "ACCEPTED"
                else None,
                accepted=status == "ACCEPTED",
            )
        )
        if row:
            records.append(row)
            if status == "ACCEPTED":
                await publish(q, row)
                active = True
    await q.advance(id, cursor, slots[-1][0])
    return records
