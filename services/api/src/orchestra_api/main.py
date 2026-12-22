import asyncio
from http import HTTPStatus

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from orchestra_common.config import Database
from orchestra_common.health import health_app, load
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from starlette.exceptions import HTTPException

from .api.v1 import auth, users, registry, workflows, executions, outputs
from orchestra_common.messaging import Publisher, broker, supervise
from .config import Settings, Internal
from .repositories.identity import engine
from .security import Passwords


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


def application(settings: Database) -> FastAPI:
    app = health_app(
        "api", settings, settings.cache_host if isinstance(settings, Settings) else None
    )
    app.state.engine = engine(settings)
    app.state.settings = settings
    app.router.add_event_handler("shutdown", app.state.engine.dispose)
    for error in (
        HTTPException,
        RequestValidationError,
        SQLAlchemyError,
        OSError,
        TimeoutError,
    ):
        app.add_exception_handler(error, problem)
    return app


def create_app() -> FastAPI:
    settings = load(Settings)
    app = application(settings)
    supervise(
        app,
        "api",
        outbox=Publisher(
            app.state.engine,
            "api",
            broker(settings.kafka, "api", settings.kafka_service_password),
        ).run,
    )
    app.state.passwords = Passwords()
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[settings.ui_origin, settings.api_origin],
        allow_credentials=True,
        allow_methods=["GET", "POST", "PATCH", "PUT"],
        expose_headers=["ETag", "Location", "X-Request-ID"],
        allow_headers=[
            "Authorization",
            "X-CSRF-Token",
            "X-Request-ID",
            "Content-Type",
            "If-Match",
            "Idempotency-Key",
        ],
    )
    for router in (
        auth.router,
        users.router,
        registry.router,
        workflows.router,
        executions.router,
        outputs.router,
    ):
        app.include_router(router, prefix="/api/v1")
    return app


def internal_app() -> FastAPI:
    app = application(load(Internal))
    app.state.provision_lock = asyncio.Lock()
    app.include_router(registry.internal)
    app.include_router(users.internal)
    return app
