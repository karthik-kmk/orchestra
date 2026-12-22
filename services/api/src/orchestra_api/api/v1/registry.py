from uuid import UUID
from typing import Annotated, Callable
from fastapi import APIRouter, Query, Response, HTTPException
from semver import Version
from orchestra_contracts.registry import (
    RegistrationRequest,
    RegistrationResponse,
    HeartbeatResponse,
    Heartbeat,
    Disconnect,
)
from ...schemas.identity import Page, Listing, Write
from ...schemas.catalog import (
    Definitions,
    Workers,
    WorkerView,
    TaskDefinition,
    TaskVersion,
    CapabilityView,
)
from ...services.registry import register, heartbeat, broker_accounts
from ...repositories.catalog import Catalog
from ...security import Cursor
from ..dependencies import Reader, Context, Bearer

internal = APIRouter(prefix="/internal/v1")
router = APIRouter(tags=["Registry"])


@internal.post(
    "/workers/register",
    status_code=201,
    responses={200: {"model": RegistrationResponse}},
)
async def registration(
    ctx: Context, bearer: Bearer, data: RegistrationRequest, response: Response
) -> RegistrationResponse:
    result, new = await register(ctx, bearer.credentials if bearer else "", data)
    response.status_code = 201 if new else 200
    return result


@internal.post("/worker-sessions/{id}/broker-accounts")
async def accounts(ctx: Context, bearer: Bearer, id: UUID) -> dict[str, dict[str, str]]:
    return await broker_accounts(ctx, bearer.credentials if bearer else "", id)


@internal.post("/worker-sessions/{id}/heartbeat")
async def beat(
    ctx: Context, bearer: Bearer, id: UUID, data: Heartbeat
) -> HeartbeatResponse:
    result = await heartbeat(
        ctx, bearer.credentials if bearer else "", id, data.active_attempts
    )
    assert result
    return result


@internal.post("/worker-sessions/{id}/disconnect", status_code=204)
async def disconnect(ctx: Context, bearer: Bearer, id: UUID, data: Disconnect) -> None:
    await heartbeat(ctx, bearer.credentials if bearer else "", id, None)


def first[T](rows: list[T]) -> T:
    if not rows:
        raise HTTPException(404, "RESOURCE_NOT_FOUND")
    return rows[0]


def page[T](
    rows: list[T], limit: int, cursor: Cursor, key: Callable[[T], tuple[str, UUID]]
) -> Page[T]:
    more = len(rows) > limit
    return Page(
        items=rows[:limit],
        has_more=more,
        next_cursor=cursor.encode(*key(rows[limit - 1])) if more else None,
    )


@router.get("/task-definitions")
async def definitions(
    ctx: Reader, f: Annotated[Definitions, Query()]
) -> Page[TaskDefinition]:
    cursor = Cursor(ctx.settings, ctx.org, f)
    return page(
        await Catalog(ctx.db, ctx.org).definitions(f, cursor.key),
        f.limit,
        cursor,
        lambda d: (d.name, d.id),
    )


@router.get("/task-definitions/{id}")
async def definition(ctx: Reader, id: UUID) -> TaskDefinition:
    return first(await Catalog(ctx.db, ctx.org).definitions(Definitions(), [], id))


@router.get("/task-definitions/{id}/versions")
async def versions(
    ctx: Reader, id: UUID, f: Annotated[Listing, Query()]
) -> Page[TaskVersion]:
    await definition(ctx, id)
    cursor = Cursor(ctx.settings, id, f)
    rows = await Catalog(ctx.db, ctx.org).versions(definition=id)
    rows.sort(key=lambda t: (Version.parse(t.version), t.id), reverse=True)
    if cursor.key:
        rows = [
            t
            for t in rows
            if (Version.parse(t.version), t.id)
            < (Version.parse(cursor.key[0]), UUID(cursor.key[1]))
        ]
    return page(rows, f.limit, cursor, lambda t: (t.version, t.id))


@router.get("/task-versions/{id}")
async def version(ctx: Reader, id: UUID) -> TaskVersion:
    return first(await Catalog(ctx.db, ctx.org).versions(id=id))


@router.get("/workers")
async def workers(ctx: Reader, f: Annotated[Workers, Query()]) -> Page[WorkerView]:
    cursor = Cursor(ctx.settings, ctx.org, f)
    return page(
        await Catalog(ctx.db, ctx.org).workers(f, cursor.key),
        f.limit,
        cursor,
        lambda w: (w.name, w.id),
    )


@router.get("/workers/{id}")
async def worker(ctx: Reader, id: UUID) -> WorkerView:
    return first(await Catalog(ctx.db, ctx.org).workers(Workers(), [], id))


@router.get("/workers/{id}/capabilities")
async def capabilities(
    ctx: Reader, id: UUID, f: Annotated[Listing, Query()]
) -> Page[CapabilityView]:
    w = await worker(ctx, id)
    cursor = Cursor(ctx.settings, w.session_id or id, f)
    rows = (
        await Catalog(ctx.db, ctx.org).capabilities(w.session_id)
        if w.session_id
        else []
    )
    if cursor.key:
        rows = [
            r
            for r in rows
            if (r.task_name, r.task_version_id) > (cursor.key[0], UUID(cursor.key[1]))
        ]
    return page(rows, f.limit, cursor, lambda c: (c.task_name, c.task_version_id))


@router.post("/workers/{id}/drain")
async def drain(ctx: Reader, id: UUID, data: Write) -> WorkerView:
    if not ctx.actor or ctx.actor.role == "DEVELOPER":
        await ctx.denied("worker.drain", 403, "FORBIDDEN")
    repo = Catalog(ctx.db, ctx.org)
    await worker(ctx, id)
    session = await repo.session(id, True)
    if not session or session.heartbeat_expires_at <= await repo.clock():
        raise HTTPException(409, "INVALID_STATE")
    session.status = "DRAINING"
    ctx.audit(ctx.org, "worker.drain", "worker", id)
    await ctx.db.flush()
    return await worker(ctx, id)
