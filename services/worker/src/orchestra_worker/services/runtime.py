import time
from orchestra_common import telemetry
import asyncio
import logging
import socket
from contextlib import AsyncExitStack
from typing import Any
from uuid import UUID, uuid4
import httpx
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from orchestra_contracts import events as ev
from orchestra_contracts.attempts import ClaimResponse
from orchestra_contracts.registry import Route, Object
from orchestra_sdk import RegistrationClient, lookup
from ..config import Settings
from ..runtime.attempt import Attempt, remaining


def compatible(route: Route, e: ev.Envelope) -> ev.Dispatch:
    d = ev.Dispatch.model_validate(e.payload)
    if (
        e.producer != "orchestrator"
        or e.event_type != "task.dispatch"
        or (
            route.task_name,
            route.task_version,
            route.task_version_id,
            route.routing_group,
        )
        != (d.task_type, d.task_version, d.task_version_id, d.routing_group)
        or d.routing_group != e.organization_id.hex + "-" + d.task_version_id.hex
        or d.idempotency_key != str(d.task_execution_id)
    ):
        raise ValueError("Incompatible delivery")
    lookup(d.task_type, d.task_version)
    return d


class Runtime:
    def __init__(self, s: Settings):
        self.s = s
        self.ready = False
        self.shutdown = asyncio.Event()
        self.capacity_changed = asyncio.Event()
        self.draining = False
        self.active: dict[UUID, Attempt] = {}
        self.jobs: set[asyncio.Task[None]] = set()
        self.slots = asyncio.Semaphore(s.concurrency)
        self.sid = UUID(int=0)
        self.identity = s.worker_name or f"{socket.gethostname()[:90]}-{uuid4().hex}"
        self.producer: Any = None
        self.client: httpx.AsyncClient

    async def heartbeat(self, sdk: RegistrationClient) -> None:
        while True:
            self.capacity_changed.clear()
            response = await sdk.http.post(
                f"worker-sessions/{self.sid}/heartbeat",
                json={"active_attempts": len(self.active)},
                timeout=4,
            )
            if response.status_code in (401, 403, 409):
                self.draining = True
                self.shutdown.set()
                return
            response.raise_for_status()
            if response.json()["desired_status"] != "ONLINE":
                # Wake the session supervisor to drain and leave the group.
                # A paused member would otherwise retain its partitions.
                self.draining = True
                self.shutdown.set()
            try:
                await asyncio.wait_for(
                    self.capacity_changed.wait(), self.s.heartbeat_seconds
                )
            except TimeoutError:
                continue

    async def launch(self, a: Attempt) -> None:
        try:
            with (
                telemetry.span("worker attempt") as current,
                telemetry.latency.labels("attempt").time(),
            ):
                current.set_attribute("execution_id", str(a.e.workflow_execution_id))
                current.set_attribute("task_id", str(a.d.task_execution_id))
                current.set_attribute("attempt_id", str(a.d.attempt_id))
                await a.run()
        except Exception as exc:
            logging.error(
                '{"service":"worker","event":"attempt_interrupted","error":"%s","attempt_id":"%s"}',
                type(exc).__name__,
                a.d.attempt_id,
            )
        finally:
            telemetry.state.labels("busy").dec()
            self.active.pop(a.d.attempt_id, None)
            self.capacity_changed.set()
            self.slots.release()

    async def receive(self, consumer: Any, route: Route, record: Any) -> bool:
        try:
            envelope = ev.Envelope.model_validate_json(record.value, strict=True)
            d = compatible(route, envelope)
            if record.key != str(d.task_execution_id).encode():
                raise ValueError
        except (ValueError, KeyError, TypeError):
            logging.warning('{"service":"worker","event":"incompatible_dispatch"}')
            return True
        if d.attempt_id in self.active:
            return True
        partition = TopicPartition(record.topic, record.partition)
        if self.slots.locked():
            telemetry.operations.labels("backpressure").inc()
            consumer.pause(partition)
        while self.slots.locked():
            if partition not in consumer.assignment() or self.draining:
                return False
            # Keep polling the paused, single-route consumer during long-running work.
            if partition in consumer.paused():
                await consumer.getmany(partition, timeout_ms=200, max_records=1)
            else:
                return False
        await self.slots.acquire()
        launched = False
        try:
            if partition not in consumer.assignment():
                return False
            consumer.resume(partition)
            while not self.draining and not self.shutdown.is_set():
                if d.attempt_id in self.active:
                    return True
                try:
                    if partition not in consumer.assignment():
                        return False
                    response = await self.client.post(
                        f"{d.attempt_id}/claim",
                        json={
                            "worker_session_id": str(self.sid),
                            "dispatch_generation": d.dispatch_generation,
                        },
                    )
                    if response.status_code == 404:
                        return True
                    if response.status_code == 409:
                        code = response.json()["code"]
                        if code in (
                            "STALE_DISPATCH",
                            "EXECUTION_CANCELLED",
                            "LEASE_EXPIRED",
                            "CLAIM_CONFLICT",
                        ):
                            return True
                        if code != "CAPACITY_UNAVAILABLE":
                            return False
                    elif response.status_code < 500:
                        response.raise_for_status()
                        claim = ClaimResponse.model_validate_json(response.content)
                        if (
                            claim.attempt_id != d.attempt_id
                            or claim.task_execution_id != d.task_execution_id
                            or remaining(claim.lease_expires_at) <= 0
                            or claim.lease_expires_at > claim.deadline_at
                        ):
                            raise ValueError("Invalid ownership response")
                        attempt = Attempt(
                            envelope,
                            d,
                            claim,
                            self.sid,
                            self.client,
                            self.producer,
                            self.s.renew_seconds,
                            self.s.inline_bytes,
                        )
                        telemetry.state.labels("busy").inc()
                        telemetry.operations.labels("claim").inc()
                        telemetry.latency.labels("dispatch_to_claim").observe(
                            max(0, time.time() - envelope.occurred_at.timestamp())
                        )
                        self.active[d.attempt_id] = attempt
                        job = asyncio.create_task(self.launch(attempt))
                        self.jobs.add(job)
                        job.add_done_callback(self.jobs.discard)
                        launched = True
                        return True
                except httpx.TransportError:
                    pass
                if partition not in consumer.assignment():
                    return False
                await asyncio.sleep(0.4)
            return False
        finally:
            if not launched:
                self.slots.release()

    async def poll(self, consumer: Any, route: Route) -> None:
        # One outstanding claim per route. Task completion is independent of the offset.
        while True:
            if self.draining:
                if consumer.assignment():
                    consumer.pause(*consumer.assignment())
                await asyncio.sleep(0.5)
                continue
            record = await consumer.getone()
            tp = TopicPartition(record.topic, record.partition)
            with telemetry.span("dispatch claim", telemetry.incoming(record)):
                received = await self.receive(consumer, route, record)
            if not received:
                if tp in consumer.assignment():
                    consumer.seek(tp, record.offset)
                await asyncio.sleep(0.2)
                continue
            if tp in consumer.assignment():
                await consumer.commit({tp: record.offset + 1})

    async def control(self, consumer: Any) -> None:
        while True:
            record = await consumer.getone()
            try:
                e = ev.Envelope.model_validate_json(record.value)
                msg = ev.Control.model_validate(e.payload)
                a = self.active.get(msg.attempt_id)
                if (
                    a
                    and e.producer == "orchestrator"
                    and e.event_type == "task.cancel"
                    and msg.worker_session_id == self.sid
                    and msg.task_execution_id == a.d.task_execution_id
                    and msg.fencing_token == a.claim.fencing_token
                    and e.organization_id == a.e.organization_id
                    and e.workflow_execution_id == a.e.workflow_execution_id
                ):
                    a.stop.set()
            except (ValueError, TypeError):
                logging.warning('{"service":"worker","event":"invalid_control"}')

    async def session(self) -> None:
        s = self.s
        self.draining = False
        sdk = RegistrationClient(
            s.identity_url,
            s.worker_token.get_secret_value(),
            self.identity,
            s.worker_modules.split(","),
            s.concurrency,
        )
        if s.worker_tasks:
            names = set(s.worker_tasks.split(","))
            sdk.registration.tasks = [
                t for t in sdk.registration.tasks if t.name in names
            ]
            if {t.name for t in sdk.registration.tasks} != names:
                raise ValueError("Unknown task selection")
        async with AsyncExitStack() as stack:
            stack.push_async_callback(sdk.close)
            registered = await sdk.register()
            self.sid = registered.session_id
            if self.sid != sdk.registration.registration_id or {
                (r.task_name, r.task_version) for r in registered.capabilities
            } != {(t.name, t.version) for t in sdk.registration.tasks}:
                raise ValueError("Registration mismatch")
            accounts = (
                await sdk.post(f"worker-sessions/{self.sid}/broker-accounts", {})
            ).json()

            def options(route: Route) -> Object:
                auth = accounts[route.routing_group]
                return dict(
                    metadata_max_age_ms=10000,
                    bootstrap_servers=s.kafka,
                    security_protocol="SASL_PLAINTEXT",
                    sasl_mechanism="SCRAM-SHA-256",
                    sasl_plain_username=auth["username"],
                    sasl_plain_password=auth["password"],
                    request_timeout_ms=6000,
                )

            self.client = await stack.enter_async_context(
                httpx.AsyncClient(
                    event_hooks={"request": [inject]},
                    base_url=s.engine_url + "/internal/v1/attempts/",
                    headers={
                        "Authorization": "Bearer " + s.worker_token.get_secret_value()
                    },
                    timeout=4,
                    trust_env=False,
                )
            )
            loops = [asyncio.create_task(self.heartbeat(sdk))]
            try:
                first = options(registered.capabilities[0])
                self.producer = await stack.enter_async_context(
                    AIOKafkaProducer(**first, acks="all")
                )
                ctrl = await stack.enter_async_context(
                    AIOKafkaConsumer(
                        ev.CONTROL,
                        **first,
                        group_id=f"orchestra-control-{self.sid}",
                        auto_offset_reset="latest",
                    )
                )
                loops.append(asyncio.create_task(self.control(ctrl)))

                async def subscribe(route: Route) -> Any:
                    consumer = AIOKafkaConsumer(
                        route.dispatch_topic,
                        **options(route),
                        group_id=route.consumer_group,
                        auto_offset_reset="earliest",
                        enable_auto_commit=False,
                        max_poll_interval_ms=900000,
                        max_partition_fetch_bytes=1048576,
                    )
                    stack.push_async_callback(consumer.stop)
                    await consumer.start()
                    return consumer

                async with asyncio.TaskGroup() as subscriptions:
                    members = [
                        (route, subscriptions.create_task(subscribe(route)))
                        for route in registered.capabilities
                    ]
                for route, member in members:
                    loops.append(asyncio.create_task(self.poll(member.result(), route)))
                telemetry.state.labels("capacity").set(s.concurrency)
                loops.append(
                    asyncio.create_task(
                        telemetry.sample_lag(
                            "dispatch", [member.result() for _, member in members]
                        )
                    )
                )
                self.ready = True
                shutdown = asyncio.create_task(self.shutdown.wait())
                done, _ = await asyncio.wait(
                    [*loops, shutdown], return_when=asyncio.FIRST_COMPLETED
                )
                shutdown.cancel()
                for completed in done:
                    completed.result()
            finally:
                telemetry.state.labels("capacity").set(0)
                self.ready = False
                self.draining = True
                for loop in loops[2:]:
                    loop.cancel()
                if self.jobs:
                    _, pending = await asyncio.wait(
                        list(self.jobs), timeout=s.grace_seconds
                    )
                    for job in pending:
                        job.cancel()
                    await asyncio.gather(*pending, return_exceptions=True)
                for loop in loops:
                    loop.cancel()
                await asyncio.gather(*loops, return_exceptions=True)
                try:
                    await sdk.http.post(
                        f"worker-sessions/{self.sid}/disconnect", json={}, timeout=2
                    )
                except httpx.HTTPError:
                    logging.warning(
                        '{"service":"worker","event":"disconnect_unavailable"}'
                    )

    async def run(self) -> None:
        while not self.shutdown.is_set():
            try:
                await self.session()
            except Exception as exc:
                self.ready = False
                logging.error(
                    '{"service":"worker","event":"session_interrupted","error":"%s"}',
                    type(exc).__name__,
                )
                await asyncio.sleep(2)


async def inject(request: httpx.Request) -> None:
    request.headers.update(telemetry.carrier())
