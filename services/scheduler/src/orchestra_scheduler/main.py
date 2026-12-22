import hmac
from uuid import UUID
from fastapi import FastAPI, Request, Depends, Response, HTTPException
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy import URL
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.pool import NullPool
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from starlette.exceptions import HTTPException as StarletteError
from orchestra_common.problem import problem
from orchestra_common.health import health_app, load
from orchestra_common.messaging import broker, supervise, Publisher
from orchestra_contracts.schedules import Actor, Mutation, ScheduleCreate, SchedulePatch
from .infrastructure.election import election
from .repositories.schedules import Store
from .services.scheduler_service import mutate
from .config import Settings


def create_app() -> FastAPI:
    cfg = load(Settings)
    app = health_app("scheduler", cfg)
    url = URL.create(
        "postgresql+asyncpg",
        username="orchestra_scheduler",
        password=cfg.db_password.get_secret_value(),
        host=cfg.db_host,
        database=cfg.db_name,
    )
    options = dict(timeout=3, command_timeout=4)
    engine = create_async_engine(
        url, connect_args=options, hide_parameters=True, pool_pre_ping=True
    )
    dedicated = create_async_engine(
        url, connect_args=options, poolclass=NullPool, hide_parameters=True
    )
    for db in (engine, dedicated):
        app.router.add_event_handler("shutdown", db.dispose)
    supervise(
        app,
        "scheduler",
        leadership=lambda: election(dedicated, cfg),
        outbox=Publisher(
            engine,
            "scheduler",
            broker(cfg.kafka, "scheduler", cfg.kafka_service_password),
        ).run,
    )
    for error in (
        StarletteError,
        RequestValidationError,
        SQLAlchemyError,
        OSError,
        TimeoutError,
    ):
        app.add_exception_handler(error, problem)

    async def trusted(request: Request) -> None:
        expected = "Bearer " + cfg.scheduler_rpc_key.get_secret_value()
        if not hmac.compare_digest(
            expected.encode(), request.headers.get("authorization", "").encode()
        ):
            raise HTTPException(401, "UNAUTHORIZED")

    async def write(
        request: Request,
        actor: Actor,
        id: UUID,
        body: ScheduleCreate | SchedulePatch | None,
    ) -> Response:
        async with AsyncSession(engine) as session:
            status, data = await mutate(
                Store(session),
                actor,
                id,
                body,
                request.headers.get("if-match"),
                request.state.request_id,
            )
        if not data:
            return Response(status_code=status)
        return JSONResponse(
            data.model_dump(mode="json"), status, headers={"ETag": f'"{data.revision}"'}
        )

    path = "/internal/v1/schedules"

    @app.post(path, dependencies=[Depends(trusted)])
    async def create(request: Request, data: Mutation[ScheduleCreate]) -> Response:
        return await write(request, data, data.body.id, data.body)

    @app.patch(path + "/{id}", dependencies=[Depends(trusted)])
    async def patch(
        request: Request, id: UUID, data: Mutation[SchedulePatch]
    ) -> Response:
        return await write(request, data, id, data.body)

    @app.delete(path + "/{id}", dependencies=[Depends(trusted)])
    async def archive(request: Request, id: UUID, data: Actor) -> Response:
        return await write(request, data, id, None)

    return app
