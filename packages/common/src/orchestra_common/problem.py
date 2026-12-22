from http import HTTPStatus
from fastapi import Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException
from sqlalchemy.exc import IntegrityError


async def problem(request: Request, exc: Exception) -> JSONResponse:
    headers: dict[str, str] = {}
    errors = []
    if isinstance(exc, HTTPException) and isinstance(exc.detail, list):
        status, code, errors = 422, "VALIDATION_ERROR", exc.detail
    elif isinstance(exc, HTTPException):
        status = exc.status_code
        code = (
            exc.detail
            if exc.detail.isupper()
            else {404: "RESOURCE_NOT_FOUND", 405: "METHOD_NOT_ALLOWED"}.get(
                status, "INVALID_REQUEST"
            )
        )
        headers.update(exc.headers or {})
        if status == 401:
            headers["WWW-Authenticate"] = "Bearer"
    elif isinstance(exc, RequestValidationError):
        status, code = 422, "VALIDATION_ERROR"
        for error in exc.errors()[:50]:
            loc = error["loc"]
            if error["type"] == "extra_forbidden":
                loc = loc[:-1]
            if "editor_layout" in loc:
                loc = loc[: loc.index("editor_layout") + 1]
            errors.append(
                dict(
                    path=".".join(map(str, loc)),
                    code="INVALID_FIELD",
                    message="Required field missing"
                    if error["type"] == "missing"
                    else "Invalid field or type",
                )
            )
    elif isinstance(exc, IntegrityError):
        status, code = 409, "INVALID_STATE"
    else:
        status, code = 503, "DEPENDENCY_UNAVAILABLE"
    return JSONResponse(
        dict(
            type="urn:orchestra:errors:" + code.lower().replace("_", "-"),
            title=HTTPStatus(status).phrase,
            status=status,
            code=code,
            detail=code.replace("_", " ").capitalize(),
            request_id=request.state.request_id,
            **({"errors": errors} if errors else {}),
        ),
        status,
        headers=headers,
        media_type="application/problem+json",
    )
