from uuid import UUID
from datetime import UTC
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from fastapi import HTTPException
from jsonschema import Draft202012Validator
from orchestra_contracts.schedules import ScheduleCreate, SchedulePatch, Schedule, Actor
from orchestra_contracts.registry import canonical, bounded
from orchestra_common.sql import Row
from ..engine.cron_evaluator import cron
from ..repositories.schedules import Store


def public(row: Row) -> Schedule:
    return Schedule.model_validate(
        {k: str(row[k]) if k == "revision" else row[k] for k in Schedule.model_fields}
    )


def revision(row: Row, tag: str | None) -> None:
    if tag is None:
        raise HTTPException(428, "PRECONDITION_REQUIRED")
    if tag != f'"{row["revision"]}"':
        raise HTTPException(412, "REVISION_MISMATCH")


async def mutate(
    q: Store,
    actor: Actor,
    id: UUID,
    body: ScheduleCreate | SchedulePatch | None,
    tag: str | None,
    request_id: str,
) -> tuple[int, Schedule | None]:
    org = actor.organization_id
    args = dict(org=org, id=id, actor=actor.actor_user_id)
    create = isinstance(body, ScheduleCreate)
    async with q.db.begin():
        if create:
            await q.serialize_create(id)
        row = await q.lock(id, org)
        if not create:
            if not row:
                raise HTTPException(404, "RESOURCE_NOT_FOUND")
            revision(row, tag)
            if row["archived_at"]:
                if body is None:
                    return 204, None
                raise HTTPException(409, "INVALID_STATE")
        result = None
        if body is None:
            await q.archive(id)
            action = "schedule.archive"
        else:
            try:
                before = {k: row[k] for k in ScheduleCreate.model_fields} if row else {}
                if isinstance(body, SchedulePatch):
                    changes = body.model_dump(exclude_unset=True)
                    if (
                        changes.get("schedule_type", before["schedule_type"])
                        != before["schedule_type"]
                    ):
                        if not {"cron_expression", "run_at"} <= changes.keys():
                            raise ValueError
                    elif None in changes.values():
                        raise ValueError
                    data = ScheduleCreate.model_validate(before | changes)
                else:
                    data = body
                if data.run_at:
                    data.run_at = data.run_at.astimezone(UTC)
                if data.cron_expression:
                    data.cron_expression = " ".join(data.cron_expression.split())
                if create and row:
                    if (
                        row["archived_at"]
                        or before != data.model_dump()
                        or canonical(before["inputs"]) != canonical(data.inputs)
                    ):
                        raise HTTPException(409, "INVALID_STATE")
                    return 200, public(row)
                bounded(data.inputs)
                encoded = canonical(data.inputs)
                if b"\\u0000" in encoded:
                    raise ValueError
                if len(encoded) > 65536:
                    raise HTTPException(413, "PAYLOAD_TOO_LARGE")
                ZoneInfo(data.timezone)
                now = await q.now()
                changed = any(
                    before.get(k) != getattr(data, k)
                    for k in ("schedule_type", "cron_expression", "run_at", "timezone")
                )
                if (
                    data.run_at
                    and data.run_at != before.get("run_at")
                    and data.run_at <= now
                ):
                    raise ValueError
                if data.cron_expression:
                    rule = cron(data.cron_expression, data.timezone)
                    cursor = (
                        rule.find(now)
                        if changed or not before.get("enabled")
                        else row["next_run_at"]
                        if row
                        else None
                    )
                else:
                    cursor = (
                        data.run_at
                        if not row or data.run_at != before["run_at"]
                        else row["next_run_at"]
                    )
            except (ValueError, ZoneInfoNotFoundError, OverflowError):
                raise HTTPException(422, "VALIDATION_ERROR") from None
            version = await q.version(org, data.workflow_version_id)
            if not version:
                raise HTTPException(404, "RESOURCE_NOT_FOUND")
            if version["archived_at"]:
                raise HTTPException(409, "INVALID_STATE")
            if not Draft202012Validator(
                version["definition"]["parameters_schema"]
            ).is_valid(data.inputs):
                raise HTTPException(422, "VALIDATION_ERROR")
            result = public(
                await q.save(
                    data.model_dump()
                    | args
                    | dict(inputs=encoded.decode(), next_run_at=cursor),
                    create,
                )
            )
            action = "schedule.create" if create else "schedule.update"
        await q.audit(args, action, request_id)
        return (204 if body is None else 201 if create else 200), result
