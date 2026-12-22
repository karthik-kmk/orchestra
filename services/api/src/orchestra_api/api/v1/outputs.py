from uuid import UUID
from typing import Annotated
from fastapi import APIRouter, Query
from fastapi.responses import StreamingResponse
from ..dependencies import Reader
from ...schemas.identity import Page
from ...schemas.execution import LogFilters, TaskLog
from ...services import outputs

router = APIRouter(tags=["Executions"])


@router.get("/attempts/{id}/logs")
async def logs(
    ctx: Reader, id: UUID, f: Annotated[LogFilters, Query()]
) -> Page[TaskLog]:
    return await outputs.logs(ctx, id, f)


@router.get("/artifacts/{id}/download")
async def download(ctx: Reader, id: UUID) -> StreamingResponse:
    data, mime = await outputs.download(ctx, id)
    return StreamingResponse(
        (data[i : i + 65536] for i in range(0, len(data), 65536)),
        headers={
            "Content-Disposition": f'attachment; filename="{id}"',
            "Content-Type": mime,
            "Content-Length": str(len(data)),
            "X-Content-Type-Options": "nosniff",
            "Cache-Control": "private, no-store",
        },
    )
