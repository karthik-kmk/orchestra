from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, Response

from ...schemas.identity import (
    AuditLog,
    CredentialCreate,
    CredentialCreated,
    Credentials,
    History,
    Inspect,
    Inspection,
    Page,
    ServiceCredential,
    User,
    UserCreate,
    UserPatch,
    Users,
    Write,
)
from ...services.user_service import inspect_token
from ..dependencies import Admin, Bearer, Context

router = APIRouter(tags=["Administration"])
internal = APIRouter(prefix="/internal/v1")


@router.get("/users")
async def users(ctx: Admin, filters: Annotated[Users, Query()]) -> Page[User]:
    return await ctx.users(filters)


@router.post("/users", status_code=201)
async def create(ctx: Admin, data: UserCreate, response: Response) -> User:
    user = await ctx.create(data)
    response.headers["Location"] = f"/api/v1/users/{user.id}"
    return user


@router.get("/users/{id}")
async def user(ctx: Admin, id: UUID) -> User:
    return User.model_validate(await ctx.get(id))


@router.patch("/users/{id}")
async def patch(ctx: Admin, id: UUID, data: UserPatch) -> User:
    return await ctx.patch(id, data)


@router.get("/service-credentials")
async def credentials(
    ctx: Admin, filters: Annotated[Credentials, Query()]
) -> Page[ServiceCredential]:
    return await ctx.credentials(filters)


@router.post("/service-credentials", status_code=201)
async def issue(
    ctx: Admin, data: CredentialCreate, response: Response
) -> CredentialCreated:
    result = await ctx.issue_credential(data)
    response.headers["Location"] = f"/api/v1/service-credentials/{result.id}"
    response.headers["Cache-Control"] = "no-store"
    return result


@router.post("/service-credentials/{id}/revoke", status_code=204)
async def revoke(ctx: Admin, id: UUID, data: Write) -> None:
    await ctx.revoke(id)


@router.get("/audit-logs")
async def history(ctx: Admin, filters: Annotated[History, Query()]) -> Page[AuditLog]:
    return await ctx.history(filters)


@internal.post("/credentials/introspect", response_model_exclude_none=True)
async def introspection(ctx: Context, bearer: Bearer, data: Inspect) -> Inspection:
    return await inspect_token(ctx, bearer.credentials if bearer else "", data)
