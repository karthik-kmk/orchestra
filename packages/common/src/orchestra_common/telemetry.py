from sqlalchemy import event
from sqlalchemy.orm import Session
from sqlalchemy.ext.asyncio import AsyncSession
import asyncio
import os
import socket
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any
from fastapi import FastAPI
from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.resources import Resource
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from pydantic_settings import BaseSettings
from pydantic import Field


class Diagnostics(BaseSettings):
    metrics_port: int = Field(default=0, ge=0, le=65535)


requests = Counter(
    "orchestra_http_requests", "Responses", ["method", "route", "status"]
)
duration = Histogram(
    "orchestra_http_seconds", "Time to response headers", ["method", "route"]
)
active = Gauge("orchestra_http_active", "Requests awaiting headers")
ready = Gauge("orchestra_ready", "Most recent readiness check")
dependencies = Gauge("orchestra_dependency_ready", "Dependency probe", ["dependency"])
operations = Counter("orchestra_operations", "Observed operations", ["operation"])
published = Counter(
    "orchestra_published", "Acknowledged and marked published", ["kind", "status"]
)
latency = Histogram(
    "orchestra_latency_seconds",
    "Operation duration",
    ["operation"],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 600, 3600),
)
state = Gauge("orchestra_state", "Current operational values", ["signal"])
lag = Gauge(
    "orchestra_kafka_lag", "Assigned end offsets less committed offsets", ["group"]
)
prop = TraceContextTextMapPropagator()
tracer = trace.get_tracer("orchestra")


def setup(app: FastAPI, service: str) -> None:
    cfg = Diagnostics()

    async def start() -> None:
        if os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT"):
            provider = TracerProvider(
                resource=Resource.create(
                    {
                        "service.name": service,
                        "service.instance.id": socket.gethostname(),
                        "deployment.environment.name": os.getenv(
                            "ORCHESTRA_ENV", "local"
                        ),
                    }
                )
            )
            provider.add_span_processor(
                BatchSpanProcessor(
                    OTLPSpanExporter(timeout=2),
                    max_queue_size=512,
                    max_export_batch_size=64,
                    schedule_delay_millis=1000,
                )
            )
            trace.set_tracer_provider(provider)

            async def shutdown() -> None:
                await asyncio.to_thread(provider.shutdown)

            app.router.add_event_handler("shutdown", shutdown)
        if cfg.metrics_port:
            try:
                server, _ = start_http_server(cfg.metrics_port)
            except OSError:
                print('{"event":"metrics_listener_unavailable"}', flush=True)
            else:

                async def close() -> None:
                    await asyncio.to_thread(server.shutdown)
                    server.server_close()

                app.router.add_event_handler("shutdown", close)

    app.router.add_event_handler("startup", start)


def carrier() -> dict[str, str]:
    fields: dict[str, str] = {}
    prop.inject(fields)
    return fields


def headers() -> list[tuple[str, bytes]]:
    return [(k, v.encode()) for k, v in carrier().items()]


def incoming(record: Any) -> dict[str, str]:
    return {
        k: v.decode("ascii", "replace")
        for k, v in (getattr(record, "headers", None) or [])[:16]
        if k in ("traceparent", "tracestate") and v and len(v) <= 512
    }


def ids() -> dict[str, str]:
    ctx = trace.get_current_span().get_span_context()
    return (
        {
            "trace_id": format(ctx.trace_id, "032x"),
            "span_id": format(ctx.span_id, "016x"),
        }
        if ctx.is_valid
        else {}
    )


@contextmanager
def span(name: str, source: Mapping[str, Any] | None = None) -> Iterator[trace.Span]:
    parent = None
    if source is not None:
        clean = {
            k: v
            for k in ("traceparent", "tracestate")
            if isinstance(v := source.get(k), str)
            and len(v) <= 512
            and v.isascii()
            and v.isprintable()
        }
        parent = prop.extract(clean, context=Context())
    with tracer.start_as_current_span(
        name, context=parent, record_exception=False, set_status_on_exception=False
    ) as current:
        try:
            yield current
        except Exception:
            current.set_status(trace.StatusCode.ERROR)
            raise


async def sample_lag(group: str, consumers: list[Any]) -> None:
    while True:
        try:
            total = 0
            async with asyncio.timeout(5):
                for consumer in consumers:
                    assigned = consumer.assignment()
                    if not assigned:
                        continue
                    ends = await consumer.end_offsets(assigned)
                    for tp, end in ends.items():
                        committed = await consumer.committed(tp)
                        if committed is None:
                            committed = (await consumer.beginning_offsets([tp]))[tp]
                        total += max(0, end - committed)
            lag.labels(group).set(total)
        except Exception:
            lag.labels(group).set(float("nan"))
            operations.labels("lag_probe_failure").inc()
        await asyncio.sleep(10)


transitions = Counter(
    "orchestra_committed", "Committed entity transitions", ["entity", "status"]
)


def transition(
    db: AsyncSession, entity: str, status: str, seconds: float | None = None
) -> None:
    db.info.setdefault("orchestra_transitions", []).append((entity, status, seconds))


@event.listens_for(Session, "after_commit")
def committed(db: Session) -> None:
    if not db.in_nested_transaction():
        for entity, status, seconds in db.info.pop("orchestra_transitions", []):
            transitions.labels(entity, status).inc()
            if seconds is not None:
                latency.labels(entity).observe(max(0, seconds))


@event.listens_for(Session, "after_rollback")
def discarded(db: Session) -> None:
    db.info.pop("orchestra_transitions", None)


@contextmanager
def storage(operation: str) -> Iterator[None]:
    with span(operation), latency.labels(operation).time():
        try:
            yield
        except Exception:
            operations.labels(operation + "_error").inc()
            raise
