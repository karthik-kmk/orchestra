from orchestra_common.health import load
from hashlib import sha256
from typing import Annotated
from uuid import UUID, uuid4
import httpx
from fastapi import APIRouter, Depends, HTTPException, Request, Response, Query
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError
from starlette.exceptions import HTTPException as StarletteError
from botocore.exceptions import BotoCoreError, ClientError
from orchestra_contracts.attempts import (
    ClaimRequest,
    ClaimResponse,
    LeaseRenewRequest,
    LeaseRenewResponse,
    Logs,
    LogResponse,
    MAX_ARTIFACT,
    object_key,
)
from orchestra_contracts.events import ArtifactUpload
from orchestra_common.config import Storage
from ..services.attempts import Ownership, Terminal
from ..services.artifacts import authorized_read

router = APIRouter(prefix="/internal/v1/attempts/{id}")


def bearer(
    auth: Annotated[
        HTTPAuthorizationCredentials | None, Depends(HTTPBearer(auto_error=False))
    ],
) -> str:
    if not auth:
        raise HTTPException(401, "INVALID_TOKEN")
    return auth.credentials


Token = Annotated[str, Depends(bearer)]


def owner(request: Request) -> Ownership:
    return Ownership(request.app.state.engine, request.app.state.settings)


Service = Annotated[Ownership, Depends(owner)]


@router.post("/claim")
async def claim(
    id: UUID, data: ClaimRequest, token: Token, service: Service
) -> ClaimResponse:
    result = await service.apply(id, data, token)
    assert isinstance(result, ClaimResponse)
    return result


@router.post("/renew-lease")
async def renew(
    id: UUID, data: LeaseRenewRequest, token: Token, service: Service
) -> LeaseRenewResponse:
    result = await service.apply(id, data, token)
    assert isinstance(result, LeaseRenewResponse)
    return result


@router.post("/logs")
async def logs(id: UUID, data: Logs, token: Token, service: Service) -> LogResponse:
    result = await service.apply(id, data, token)
    assert isinstance(result, LogResponse)
    return result


@router.post("/artifacts")
async def put(
    id: UUID,
    request: Request,
    service: Service,
    token: Token,
    data: Annotated[LeaseRenewRequest, Query()],
) -> ArtifactUpload:
    await service.apply(id, data, token, True)
    mime = request.headers.get("content-type", "")
    import re

    if not re.fullmatch(r"[A-Za-z0-9.+-]+/[A-Za-z0-9.+-]+", mime) or len(mime) > 200:
        raise HTTPException(422, "VALIDATION_ERROR")
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > MAX_ARTIFACT:
            raise HTTPException(413, "PAYLOAD_TOO_LARGE")
        body.extend(chunk)
    artifact = uuid4()
    org = await service.organization(id)
    key = object_key(org, id, artifact)
    from orchestra_common.objects import upload

    await upload(load(Storage), key, bytes(body), mime)
    return ArtifactUpload(
        artifact_id=artifact,
        object_key=key,
        size_bytes=str(len(body)),
        checksum_sha256=sha256(body).hexdigest(),
        content_type=mime,
    )


@router.get("/artifacts/{artifact}")
async def fetch(
    id: UUID,
    artifact: UUID,
    service: Service,
    token: Token,
    data: Annotated[LeaseRenewRequest, Query()],
) -> Response:
    await service.apply(id, data, token, True)
    return Response(
        await authorized_read(service.engine, id, artifact),
        media_type="application/octet-stream",
    )


ERRORS = (
    Terminal,
    StarletteError,
    RequestValidationError,
    SQLAlchemyError,
    httpx.HTTPError,
    TimeoutError,
    OSError,
    BotoCoreError,
    ClientError,
)


async def problem(request: Request, exc: Exception) -> JSONResponse:
    status, code = 503, "DEPENDENCY_UNAVAILABLE"
    extras = {}
    if isinstance(exc, Terminal):
        status, code = 409, "ATTEMPT_TERMINAL"
        extras = dict(
            attempt_status=exc.status,
            accepted_result=exc.status in ("SUCCEEDED", "FAILED", "CANCELLED"),
        )
    elif isinstance(exc, RequestValidationError):
        status, code = 422, "VALIDATION_ERROR"
    elif isinstance(exc, StarletteError):
        status, code = (
            exc.status_code,
            str(exc.detail) if str(exc.detail).isupper() else "RESOURCE_NOT_FOUND",
        )
    return JSONResponse(
        dict(
            type="urn:orchestra:errors:" + code.lower().replace("_", "-"),
            title=code,
            status=status,
            code=code,
            detail=code.replace("_", " ").capitalize(),
            request_id=request.state.request_id,
            **extras,
        ),
        status,
        media_type="application/problem+json",
    )
