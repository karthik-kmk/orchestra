from orchestra_common import telemetry
import asyncio
from uuid import UUID
import httpx
from fastapi import HTTPException, Response
from pydantic import BaseModel
from orchestra_common.sql import Row
from orchestra_contracts.schedules import (
    Schedule,
    ScheduleCreate,
    SchedulePatch,
)
from ..schemas.identity import Page
from ..security import Cursor
from .user_service import Administration
from ..repositories.schedules import Schedules
from ..schemas.schedules import Filters, History


async def delegate(
    ctx: Administration,
    id: UUID | None,
    body: ScheduleCreate | SchedulePatch | None,
    tag: str | None = None,
) -> Response:
    assert ctx.actor
    cfg = ctx.settings
    payload: Row = dict(organization_id=str(ctx.org), actor_user_id=str(ctx.actor.id))
    if body:
        payload["body"] = body.model_dump(mode="json", exclude_unset=True)
    headers = {
        **telemetry.carrier(),
        "Authorization": "Bearer " + cfg.scheduler_rpc_key.get_secret_value(),
        "X-Request-ID": ctx.req.state.request_id,
    }
    if tag is not None:
        if not tag.isascii() or any(ord(ch) < 32 or ord(ch) == 127 for ch in tag):
            raise HTTPException(412, "REVISION_MISMATCH")
        headers["If-Match"] = tag
    await ctx.db.commit()
    try:
        async with (
            asyncio.timeout(cfg.scheduler_timeout),
            httpx.AsyncClient(trust_env=False) as client,
        ):
            result = await client.request(
                ctx.req.method,
                "http://scheduler:8000/internal/v1/schedules"
                + (f"/{id}" if id else ""),
                headers=headers,
                json=payload,
            )
        if result.status_code in (404, 409, 412, 413, 422, 428):
            raise HTTPException(result.status_code, result.json()["code"])
        if result.status_code not in (200, 201, 204):
            raise HTTPException(503, "DEPENDENCY_UNAVAILABLE")
    except (TimeoutError, httpx.HTTPError, ValueError, KeyError):
        raise HTTPException(503, "DEPENDENCY_UNAVAILABLE") from None
    return Response(
        result.content,
        result.status_code,
        headers={
            k: v for k, v in result.headers.items() if k in ("etag", "content-type")
        },
    )


async def get(ctx: Administration, id: UUID) -> Schedule:
    row = await Schedules(ctx.db).get(ctx.org, id)
    if not row:
        raise HTTPException(404, "RESOURCE_NOT_FOUND")
    row["revision"] = str(row["revision"])
    del row["organization_id"]
    return Schedule.model_validate(row)


async def page[T: BaseModel](
    ctx: Administration, model: type[T], f: Filters | History, id: UUID | None = None
) -> Page[T]:
    cursor = Cursor(ctx.settings, id or ctx.org, f)
    if id:
        await get(ctx, id)
        if isinstance(f, History) and f.start and f.to and f.start > f.to:
            raise HTTPException(422, "VALIDATION_ERROR")
    rows = await Schedules(ctx.db).read(ctx.org, id, f, cursor.key)
    stamp = "created_at" if id else "name"
    more = len(rows) > f.limit
    token = (
        cursor.encode(
            rows[-2][stamp].isoformat() if id else rows[-2][stamp], rows[-2]["id"]
        )
        if more
        else None
    )
    items: list[T] = []
    for row in rows[: f.limit]:
        del row["organization_id"]
        revision = "revision" if not id else "schedule_revision"
        row[revision] = str(row[revision])
        items.append(model.model_validate(row))
    return Page(items=items, has_more=more, next_cursor=token)
