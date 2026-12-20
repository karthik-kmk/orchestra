from fastapi import APIRouter, Response

from ...schemas.identity import AuthResponse, LoginRequest, User
from ..dependencies import Bearer, Context

router = APIRouter(prefix="/auth", tags=["Authentication"])


@router.post("/login")
async def login(data: LoginRequest, response: Response, ctx: Context) -> AuthResponse:
    return await ctx.login(data, response)


@router.post("/refresh")
async def refresh(response: Response, ctx: Context) -> AuthResponse:
    result = await ctx.rotate(response)
    assert result
    return result


@router.post("/logout", status_code=204)
async def logout(response: Response, ctx: Context) -> None:
    await ctx.rotate(response, True)


@router.get("/me")
async def me(ctx: Context, bearer: Bearer) -> User:
    return User.model_validate(
        await ctx.authorize(bearer.credentials if bearer else "", False)
    )
