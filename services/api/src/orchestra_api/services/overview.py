from ..repositories.overview import OverviewQueries
from ..schemas.overview import Counts, Overview
from .user_service import Administration


async def snapshot(ctx: Administration) -> Overview:
    window = 86400
    row = await OverviewQueries(ctx.db).counts(ctx.org, window)
    return Overview(
        counts=Counts(**row), recent_execution_window_seconds=window, as_of=row["as_of"]
    )
