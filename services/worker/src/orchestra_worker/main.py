import asyncio
import uvicorn
from fastapi import FastAPI
from orchestra_common.health import health_app, load
from .config import Settings
from .services.runtime import Runtime


def install(app: FastAPI, s: Settings) -> None:
    runtime = Runtime(s)
    app.state.processing = lambda: runtime.ready

    async def start() -> None:
        app.state.job = asyncio.create_task(runtime.run())

    async def stop() -> None:
        runtime.shutdown.set()
        try:
            await asyncio.wait_for(app.state.job, s.grace_seconds + 10)
        except TimeoutError:
            pass

    app.router.add_event_handler("startup", start)
    app.router.add_event_handler("shutdown", stop)


def create_app() -> FastAPI:
    s = load(Settings)
    app = health_app("worker", s)
    install(app, s)
    return app


def serve() -> None:
    uvicorn.run(
        create_app(), host="0.0.0.0", port=8000, access_log=False, log_level="warning"
    )
