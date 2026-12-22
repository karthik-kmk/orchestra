from fastapi import FastAPI
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import create_async_engine, AsyncEngine
from orchestra_common.health import health_app, load
from orchestra_common.messaging import Publisher, broker, supervise
from orchestra_contracts.events import COMMANDS, RESULTS
from .api.attempts import router, ERRORS, problem
from .config import Settings
from .consumers.events import consume
from .services.dispatch import run
from .services.recovery import reconcile


def database(s: Settings) -> AsyncEngine:
    return create_async_engine(
        URL.create(
            "postgresql+asyncpg",
            username="orchestra_orchestrator",
            password=s.db_password.get_secret_value(),
            host=s.db_host,
            database=s.db_name,
        ),
        hide_parameters=True,
        pool_size=6,
        max_overflow=2,
        pool_timeout=3,
        pool_pre_ping=True,
        connect_args={"timeout": 3, "command_timeout": 10},
    )


def create_app() -> FastAPI:
    s = load(Settings)
    app = health_app("orchestrator", s)
    engine = database(s)
    app.state.engine = engine
    app.state.settings = s
    app.include_router(router)
    for error in ERRORS:
        app.add_exception_handler(error, problem)
    options = broker(s.kafka, "orchestrator", s.kafka_service_password)
    key = s.claim_proof_key.get_secret_value().encode()
    supervise(
        app,
        "orchestrator",
        outbox=Publisher(engine, "orchestrator", options).run,
        commands=lambda: consume(engine, options, COMMANDS, key),
        results=lambda: consume(engine, options, RESULTS, key),
        dispatcher=lambda: run(engine),
        reconciliation=lambda: reconcile(engine, s.reconciliation_seconds),
    )
    app.router.add_event_handler("shutdown", engine.dispose)
    return app
