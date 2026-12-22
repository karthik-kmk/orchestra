from uuid import UUID
from fastapi import HTTPException
from botocore.exceptions import BotoCoreError, ClientError
from orchestra_common.objects import read
from ..repositories.outputs import Outputs
from ..security import Cursor
from ..schemas.identity import Page
from ..schemas.execution import TaskLog, LogFilters
from .user_service import Administration


async def logs(ctx: Administration, id: UUID, f: LogFilters) -> Page[TaskLog]:
    cursor = Cursor(ctx.settings, id, f)
    repo = Outputs(ctx.db)
    if not await repo.attempt_exists(ctx.org, id):
        raise HTTPException(404, "RESOURCE_NOT_FOUND")
    seq = int(cursor.key[1]) if cursor.key else int(f.sequence_after or "-1")
    rows = await repo.logs(ctx.org, id, min(seq, 2**63 - 1), f.level, f.limit + 1)
    more = len(rows) > f.limit
    return Page(
        items=[TaskLog(**row) for row in rows[: f.limit]],
        has_more=more,
        next_cursor=cursor.encode("", int(rows[f.limit - 1]["sequence_number"]))
        if more
        else None,
    )


async def download(ctx: Administration, id: UUID) -> tuple[bytes, str]:
    row = await Outputs(ctx.db).artifact(ctx.org, id)
    if not row:
        raise HTTPException(404, "RESOURCE_NOT_FOUND")
    await ctx.db.commit()
    try:
        data = await read(
            ctx.settings,
            row["object_key"],
            row["size_bytes"],
            row["checksum_sha256"].hex(),
            row["content_type"],
        )
    except (ClientError, BotoCoreError, ValueError):
        raise HTTPException(503, "DEPENDENCY_UNAVAILABLE") from None
    return data, row["content_type"]
