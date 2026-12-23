from . import telemetry as t
import asyncio
import json
import logging
from uuid import UUID, uuid4
from typing import Any, Literal
from collections.abc import Callable, Awaitable
from fastapi import FastAPI
from aiokafka import AIOKafkaProducer
from pydantic import BaseModel, SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from .sql import Queries, Row

type Service = Literal["api", "orchestrator", "scheduler"]
type Loop = Callable[[], Awaitable[None]]


def broker(host: str, user: Service, password: SecretStr) -> Row:
    return dict(
        metadata_max_age_ms=10000,
        bootstrap_servers=host,
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        sasl_plain_username=user,
        sasl_plain_password=password.get_secret_value(),
        request_timeout_ms=5000,
    )


async def enqueue(
    q: Queries, service: Service, topic: str, key: UUID, message: BaseModel
) -> None:
    data = message.model_dump(mode="json", exclude_unset=True)
    with t.span("outbox " + data["event_type"]) as current:
        current.set_attribute("execution_id", str(key))
        data.update(t.carrier())
    await q.execute(
        f"""insert into messaging.{service}_outbox(organization_id,id,topic,partition_key,event_type,schema_version,envelope)
 values(:org,:id,:topic,:key,:kind,1,cast(:body as jsonb))""",
        org=UUID(data["organization_id"]),
        id=UUID(data["event_id"]),
        topic=topic,
        key=str(key),
        kind=data["event_type"],
        body=json.dumps(data, ensure_ascii=False),
    )


class Publisher:
    def __init__(self, engine: AsyncEngine, service: Service, options: Row):
        self.engine = engine
        self.table = f"messaging.{service}_outbox"
        self.options = options

    async def claim(self) -> list[Row]:
        async with AsyncSession(self.engine) as db, db.begin():
            return await Queries(db).rows(
                f"""with batch as (select id from {self.table}
          where (status='PENDING' and available_at<=now()) or (status='CLAIMED' and claim_expires_at<=now())
          order by created_at,id limit 8 for update skip locked)
          update {self.table} o set status='CLAIMED',claim_id=:claim,claim_expires_at=now()+interval '30 seconds',publish_attempts=publish_attempts+1
          from batch where o.id=batch.id returning o.*""",
                claim=uuid4(),
            )

    async def finish(self, row: Row, success: bool) -> bool:
        async with AsyncSession(self.engine) as db, db.begin():
            change = (
                "status='PUBLISHED',published_at=clock_timestamp(),last_error=null"
                if success
                else """status='PENDING',last_error='BROKER_UNAVAILABLE',available_at=now()+interval '1 second'*power(2,least(publish_attempts,6))"""
            )
            return bool(
                await Queries(db).one(
                    f"""update {self.table} set {change},claim_id=null,claim_expires_at=null
         where id=:id and claim_id=:claim returning id""",
                    id=row["id"],
                    claim=row["claim_id"],
                )
            )

    async def publish(self, producer: Any, row: Row) -> None:
        try:
            t.operations.labels("publish_attempt").inc()
            with (
                t.span("publish " + row["event_type"], row["envelope"]),
                t.latency.labels("publish").time(),
            ):
                async with asyncio.timeout(10):
                    await producer.send_and_wait(
                        row["topic"],
                        json.dumps(row["envelope"], ensure_ascii=False).encode(),
                        headers=t.headers(),
                        key=row["partition_key"].encode(),
                    )
        except Exception:
            t.operations.labels("publish_failure").inc()
            logging.warning(
                json.dumps(
                    dict(
                        service=self.table.split(".")[-1].removesuffix("_outbox"),
                        event="publication_retry",
                        event_id=str(row["id"]),
                        attempt=row["publish_attempts"],
                    )
                )
            )
            await self.finish(row, False)
            raise
        if not await self.finish(row, True):
            logging.warning('{"event":"outbox_claim_superseded"}')

        else:
            payload = row["envelope"]["payload"]
            t.published.labels(
                row["event_type"],
                payload.get("task_status") or payload.get("workflow_status") or "none",
            ).inc()

    async def backlog(self) -> None:
        while True:
            try:
                async with asyncio.timeout(2), AsyncSession(self.engine) as db:
                    rows = await Queries(db).rows(
                        f"""select status,count(*) n,extract(epoch from clock_timestamp()-min(created_at)) age from {self.table} where status in ('CLAIMED','PENDING') group by status"""
                    )
                for status in ("CLAIMED", "PENDING"):
                    t.state.labels("outbox_" + status.lower()).set(
                        sum(r["n"] for r in rows if r["status"] == status)
                    )
                t.state.labels("outbox_age_seconds").set(
                    max((float(r["age"]) for r in rows), default=0)
                )
            except Exception:
                t.operations.labels("backlog_probe_failure").inc()
            await asyncio.sleep(10)

    async def run(self) -> None:
        producer = AIOKafkaProducer(**self.options, acks="all")
        monitor = asyncio.create_task(self.backlog())
        try:
            await producer.start()
            while True:
                batch = await self.claim()
                if not batch:
                    await asyncio.sleep(0.25)
                async with asyncio.TaskGroup() as group:
                    for row in batch:
                        group.create_task(self.publish(producer, row))
        finally:
            monitor.cancel()
            await asyncio.gather(monitor, return_exceptions=True)
            await producer.stop()


def supervise(app: FastAPI, service: Service, **loops: Loop) -> None:
    tasks: list[asyncio.Task[None]] = []
    failed: set[str] = set()

    async def monitor(name: str, loop: Loop) -> None:
        delay = 1
        while True:
            try:
                failed.discard(name)
                await loop()
                raise RuntimeError("loop exited")
            except Exception as exc:
                failed.add(name)
                logging.error(
                    json.dumps(
                        dict(
                            service=service,
                            event="loop_restart",
                            loop=name,
                            error=type(exc).__name__,
                        )
                    )
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, 15)

    async def start() -> None:
        tasks.extend(asyncio.create_task(monitor(k, v)) for k, v in loops.items())

    async def stop() -> None:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    app.state.processing = lambda: not failed and not any(t.done() for t in tasks)
    app.router.add_event_handler("startup", start)
    app.router.on_shutdown.insert(0, stop)
