from fastapi import APIRouter
from ..dependencies import Reader
from ...schemas.overview import Overview
from ...services.overview import snapshot

router = APIRouter(tags=["Overview"])


@router.get("/overview")
async def overview(ctx: Reader) -> Overview:
    return await snapshot(ctx)
