from . import telemetry as t
from time import monotonic
from opentelemetry.trace import StatusCode
import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from uuid import uuid4, UUID
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from pydantic_settings import BaseSettings
from . import probes
from .config import Broker, Database, Storage

type Probe = Callable[[], Awaitable[bool]]


def load[T: BaseSettings](settings: type[T]) -> T:
    try:
        return settings()
    except ValidationError as exc:
        fields = ", ".join(str(error["loc"][0]) for error in exc.errors())
        raise SystemExit(f"Missing or invalid configuration: {fields}") from None


async def available(probe: Probe) -> bool:
    try:
        async with asyncio.timeout(3):
            return await probe()
    except Exception:
        # Third-party errors may include credentials. Report only the dependency status.
        return False


def health_app(
    service: str, settings: Broker | Database, cache_host: str | None = None
) -> FastAPI:
    app = FastAPI(
        title=f"Orchestra {service}",
        docs_url="/docs" if service == "api" else None,
        redoc_url=None,
    )
    t.setup(app, service)
    checks: dict[str, Probe] = {}
    if isinstance(settings, Broker):
        checks["kafka"] = lambda: probes.kafka(
            settings.kafka, settings.kafka_probe_password.get_secret_value()
        )
    if isinstance(settings, Database):
        checks["postgres"] = lambda: probes.postgres(settings, "orchestra_" + service)
    if isinstance(settings, Storage):
        checks["storage"] = lambda: probes.storage(settings)
    elif service == "worker":
        checks["storage"] = lambda: probes.storage(None)
    if cache_host:
        checks["valkey"] = lambda: probes.valkey(cache_host)
    logging.getLogger("aiokafka").setLevel(logging.CRITICAL)
    pending: asyncio.Future[list[bool]] | None = None

    def emit(message: str, **fields: object) -> None:
        print(
            json.dumps(
                dict(
                    timestamp=datetime.now(UTC).isoformat(),
                    service=service,
                    level="INFO",
                    message=message,
                    **t.ids(),
                    **fields,
                )
            ),
            flush=True,
        )

    emit("health interface configured")

    @app.middleware("http")
    async def correlate(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        raw = request.headers.get("X-Request-ID", "")
        try:
            request_id = str(UUID(raw))
            if raw.lower() != request_id:
                request_id = str(uuid4())
        except ValueError:
            request_id = str(uuid4())
        request.state.request_id = request_id
        method = (
            request.method
            if request.method
            in ("GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS", "HEAD")
            else "OTHER"
        )
        started = monotonic()
        status = 500
        with t.active.track_inprogress(), t.span(method, request.headers) as span:
            try:
                response = await call_next(request)
                status = response.status_code
                response.headers["X-Request-ID"] = request_id
                return response
            finally:
                route = getattr(request.scope.get("route"), "path", "unmatched")
                span.update_name(method + " " + route)
                span.set_attribute("request_id", request_id)
                span.set_attribute("http.response.status_code", status)
                if status >= 500:
                    span.set_status(StatusCode.ERROR)
                t.duration.labels(method, route).observe(monotonic() - started)
                t.requests.labels(method, route, f"{status // 100}xx").inc()
                emit("request", request_id=request_id, status=status, route=route)

    @app.get("/health/live")
    async def live() -> dict[str, str]:
        return {"status": "ok"}

    @app.get(
        "/health/ready",
        responses={503: {"description": "Required dependency unavailable"}},
    )
    async def ready() -> JSONResponse:
        nonlocal pending
        if pending is None or pending.done():
            pending = asyncio.gather(*(available(check) for check in checks.values()))
        results = await asyncio.shield(pending)
        states = {
            name: "ok" if ok else "unavailable"
            for name, ok in zip(checks, results, strict=True)
        }
        if not getattr(app.state, "processing", lambda: True)():
            states["kafka"] = "unavailable"
        failed = {name for name, state in states.items() if state != "ok"}
        required = bool(failed - {"valkey"})
        t.ready.set(not required)
        for name, value in states.items():
            t.dependencies.labels(name).set(value == "ok")
        return JSONResponse(
            {
                "status": "unavailable" if required else "degraded" if failed else "ok",
                "dependencies": states,
            },
            503 if required else 200,
        )

    return app
