from orchestra_common import telemetry as telemetry
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4
import asyncio
import json
import logging
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from orchestra_common.sql import Row
from orchestra_contracts import events as ev
from orchestra_contracts.registry import canonical, bounded
from ..repositories.execution import Store
from ..services.execution import Execution
from ..services.artifacts import verify

GROUPS = {
    ev.COMMANDS: "orchestra-orchestrator-commands-v1",
    ev.RESULTS: "orchestra-orchestrator-results-v1",
}
PAYLOADS: dict[str, type[ev.Start | ev.Cancel | ev.Result]] = {
    "workflow.start": ev.Start,
    "workflow.cancel": ev.Cancel,
    "task.succeeded": ev.Success,
    "task.failed": ev.Failure,
    "task.cancelled": ev.Cancelled,
}


class InvalidRecord(Exception):
    pass


def decode(
    topic: str, value: bytes
) -> tuple[ev.Envelope, ev.Start | ev.Cancel | ev.Result]:
    try:
        if len(value) > 1000000:
            raise ValueError
        e = ev.Envelope.model_validate_json(value, strict=True)
        bounded(e.payload)
        cls = PAYLOADS[e.event_type]
        if (topic, e.producer) != (
            (
                ev.COMMANDS,
                "scheduler"
                if cls is ev.Start and e.payload.get("trigger_type") == "SCHEDULE"
                else "api",
            )
            if cls in (ev.Start, ev.Cancel)
            else (ev.RESULTS, "worker")
        ):
            raise ValueError
        return e, cls.model_validate_json(canonical(e.payload), strict=True)
    except (ValueError, KeyError, TypeError, RecursionError):
        raise InvalidRecord from None


async def handle(
    db: AsyncSession, topic: str, partition: int, offset: int, value: bytes, key: bytes
) -> None:
    e, payload = decode(topic, value)
    from opentelemetry.trace import get_current_span

    current = get_current_span()
    current.update_name("consume " + e.event_type)
    current.set_attribute("execution_id", str(e.workflow_execution_id))
    verified = (
        await verify(db, e, payload, key) if isinstance(payload, ev.Success) else []
    )
    q = Store(db, e.organization_id, e.workflow_execution_id)
    async with db.begin():
        source = await q.source()
        if not source:
            raise InvalidRecord
        if isinstance(payload, ev.Start) and canonical(
            payload.model_dump(mode="json")
        ) != canonical(ev.Start(**source).model_dump(mode="json")):
            raise InvalidRecord
        if not await q.receive(e, GROUPS[topic], topic, partition, offset):
            telemetry.operations.labels("duplicate").inc()
            return
        created = False
        if not isinstance(payload, ev.Result):
            created = await q.initialize()
        parent = await q.lock()
        if not parent or parent["status"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            return
        if isinstance(payload, ev.Start) and not created:
            return
        if created:
            await q.populate(parent["definition"])
        execution = Execution(q, parent, await q.tasks(), e)
        if isinstance(payload, ev.Cancel) or (created and await q.cancelled()):
            await execution.cancel()
        elif isinstance(payload, ev.Start):
            await execution.change(parent, "RUNNING")
            await execution.advance()
        else:
            await execution.result(payload, key, verified)
    logging.info(
        json.dumps(
            dict(
                service="orchestrator",
                event=e.event_type,
                execution_id=str(q.run),
                correlation_id=str(e.correlation_id),
            )
        )
    )


async def process(
    engine: AsyncEngine, consumer: Any, producer: Any, record: Any, key: bytes
) -> None:
    topic = record.topic
    try:
        async with AsyncSession(engine) as db:
            await handle(db, topic, record.partition, record.offset, record.value, key)
    except InvalidRecord:
        stamp = datetime.now(UTC).isoformat()
        original = None
        org = run = None
        correlation = str(uuid4())
        try:
            envelope = ev.Envelope.model_validate_json(record.value)
            original = str(envelope.event_id)
            # API and Scheduler write commands. Worker-supplied identifiers
            # alone never establish tenant ownership for a malformed result.
            if topic == ev.COMMANDS and envelope.producer in ("api", "scheduler"):
                async with AsyncSession(engine) as session:
                    if await Store(
                        session,
                        envelope.organization_id,
                        envelope.workflow_execution_id,
                    ).source():
                        org = str(envelope.organization_id)
                        run = str(envelope.workflow_execution_id)
                        correlation = str(envelope.correlation_id)
        except (ValueError, TypeError, RecursionError):
            pass
        body = dict(
            event_id=str(uuid4()),
            event_type="messaging.dead_letter",
            schema_version=1,
            producer="orchestrator",
            organization_id=org,
            correlation_id=correlation,
            causation_id=original,
            workflow_execution_id=run,
            occurred_at=stamp,
            traceparent=None,
            payload=dict(
                source_topic=topic,
                source_partition=record.partition,
                source_offset=str(record.offset),
                original_event_id=original,
                original_key=run if run and record.key == run.encode() else None,
                consumer_name=GROUPS[topic],
                error_code="INVALID_RECORD",
                error_message="Invalid envelope, payload or source",
                rejected_at=stamp,
                original_envelope=None,
            ),
        )
        async with asyncio.timeout(10):
            await producer.send_and_wait(
                ev.DLQ,
                canonical(body),
                key=(run or original or str(body["event_id"])).encode(),
            )
        telemetry.operations.labels("dlq").inc()
        logging.warning(
            json.dumps(
                dict(
                    service="orchestrator",
                    event="messaging.dead_letter",
                    correlation_id=correlation,
                    execution_id=run,
                    topic=topic,
                    partition=record.partition,
                    offset=record.offset,
                )
            )
        )
    # One in-flight record per consumer. Any error closes this consumer before another fetch.
    await consumer.commit({TopicPartition(topic, record.partition): record.offset + 1})


async def consume(engine: AsyncEngine, options: Row, topic: str, key: bytes) -> None:
    consumer = AIOKafkaConsumer(
        topic,
        **options,
        group_id=GROUPS[topic],
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    producer = AIOKafkaProducer(**options, acks="all")
    monitor = asyncio.create_task(telemetry.sample_lag(GROUPS[topic], [consumer]))
    try:
        await producer.start()
        await consumer.start()
        while True:
            record = await consumer.getone()
            with telemetry.span("consume", telemetry.incoming(record)):
                await process(engine, consumer, producer, record, key)
    finally:
        monitor.cancel()
        await asyncio.gather(monitor, return_exceptions=True)
        await asyncio.gather(consumer.stop(), producer.stop())
