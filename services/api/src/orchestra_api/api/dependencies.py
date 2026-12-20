from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from ..repositories.identity import Repository
from ..services.user_service import Administration


async def service(request: Request) -> AsyncIterator[Administration]:
    async with AsyncSession(request.app.state.engine, expire_on_commit=False) as db:
        yield Administration(Repository(db), request)
        await db.commit()


Context = Annotated[Administration, Depends(service, scope="function")]
Bearer = Annotated[
    HTTPAuthorizationCredentials | None, Depends(HTTPBearer(auto_error=False))
]


async def admin(ctx: Context, bearer: Bearer) -> Administration:
    await ctx.authorize(bearer.credentials if bearer else "", True)
    return ctx


Admin = Annotated[Administration, Depends(admin, scope="function")]
