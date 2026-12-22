from typing import Annotated
from uuid import UUID
from fastapi import APIRouter, Header, Query, Response
from orchestra_contracts.schedules import (
    Schedule,
    Occurrence,
    ScheduleCreate,
    SchedulePatch,
)
from ..dependencies import Reader, Editor
from ...schemas.identity import Page
from ...services.schedules import delegate, get, page
from ...schemas.schedules import Filters, History

router = APIRouter(prefix="/schedules", tags=["Schedules"])
Match = Annotated[str | None, Header(alias="If-Match")]


@router.post("", status_code=201, response_model=Schedule)
async def create(ctx: Editor, data: ScheduleCreate) -> Response:
    return await delegate(ctx, None, data)


@router.patch("/{id}", response_model=Schedule)
async def edit(
    ctx: Editor, id: UUID, data: SchedulePatch, tag: Match = None
) -> Response:
    return await delegate(ctx, id, data, tag)


@router.delete("/{id}", status_code=204)
async def archive(ctx: Editor, id: UUID, tag: Match = None) -> Response:
    return await delegate(ctx, id, None, tag)


@router.get("")
async def schedules(
    ctx: Reader, filters: Annotated[Filters, Query()]
) -> Page[Schedule]:
    return await page(ctx, Schedule, filters)


@router.get("/{id}")
async def detail(ctx: Reader, id: UUID, response: Response) -> Schedule:
    data = await get(ctx, id)
    response.headers["ETag"] = f'"{data.revision}"'
    return data


@router.get("/{id}/occurrences")
async def history(
    ctx: Reader, id: UUID, filters: Annotated[History, Query()]
) -> Page[Occurrence]:
    return await page(ctx, Occurrence, filters, id)
