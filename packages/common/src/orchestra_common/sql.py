from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from typing import Any

type Row = dict[str, Any]


class Queries:
    def __init__(self, db: AsyncSession):
        self.db = db

    async def rows(self, statement: str, **params: Any) -> list[Row]:
        result = await self.db.execute(text(statement), params)
        return [dict(r) for r in result.mappings()]

    async def one(self, statement: str, **params: Any) -> Row | None:
        result = await self.db.execute(text(statement), params)
        row = result.mappings().one_or_none()
        return dict(row) if row else None

    async def execute(self, statement: str, **params: Any) -> None:
        await self.db.execute(text(statement), params)
