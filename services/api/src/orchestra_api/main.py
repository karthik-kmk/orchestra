import asyncio

from fastapi import FastAPI
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from orchestra_common.problem import problem
from orchestra_common.config import Database
from orchestra_common.health import health_app, load
from sqlalchemy.exc import SQLAlchemyError
from starlette.exceptions import HTTPException

from .api.v1 import (
    auth,
    users,
    registry,
    workflows,
    executions,
    outputs,
    schedules,
    overview,
)
from orchestra_common.messaging import Publisher, broker, supervise
from .config import Settings, Internal
from .repositories.identity import engine
from .security import Passwords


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
        allow_methods=["GET", "POST", "PATCH", "PUT", "DELETE"],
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
        schedules.router,
        overview.router,
    ):
        app.include_router(router, prefix="/api/v1")
    return app


def internal_app() -> FastAPI:
    app = application(load(Internal))
    app.state.provision_lock = asyncio.Lock()
    app.include_router(registry.internal)
    app.include_router(users.internal)
    return app
