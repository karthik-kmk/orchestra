import asyncio
import sys
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, call, patch
from uuid import uuid4
import json
import httpx
import pytest
from aiokafka import TopicPartition
from pydantic import BaseModel
from orchestra_sdk import task, lookup, TaskContext
from orchestra_sdk.runner import invoke, ContractError
from orchestra_contracts import events as ev
from orchestra_contracts.attempts import ClaimResponse
from orchestra_contracts.registry import Route
from orchestra_worker.config import Settings
from orchestra_common.health import load
from orchestra_worker.runtime.attempt import Attempt
from orchestra_worker.runtime.executor import execute, isolated
from orchestra_worker.services.runtime import Runtime, compatible
from orchestra_worker.builtins import (
    aggregate,
    generate,
    transform,
    validate,
    parse_csv,
    encode,
)


class Point(BaseModel):
    x: int


@task(name="runtime.context", version="1.0.0", input_schema=Point)
async def context_task(data: Point, context: TaskContext) -> str:
    return f"{context.attempt_number}:{data.x}"


@task(name="runtime.bad", version="1.0.0")
def invalid() -> int:
    value: int = json.loads('"invalid"')
    return value


def message() -> tuple[ev.Envelope, ev.Dispatch, ClaimResponse, Route]:
    org, version, tid = uuid4(), uuid4(), uuid4()
    group = org.hex + "-" + version.hex
    deadline = datetime.now(UTC) + timedelta(seconds=30)
    d = ev.Dispatch(
        task_execution_id=tid,
        attempt_id=uuid4(),
        dispatch_generation="1",
        task_version_id=version,
        task_type="builtin.delay",
        task_version="1.0.0",
        routing_group=group,
        inputs={"seconds": 0},
        timeout_seconds=30,
        priority=0,
        claim_by=deadline,
        idempotency_key=str(tid),
    )
    e = ev.event("task.dispatch", org, uuid4(), d)
    c = ClaimResponse(
        attempt_id=d.attempt_id,
        task_execution_id=tid,
        attempt_number=1,
        fencing_token="1",
        lease_expires_at=deadline,
        deadline_at=deadline,
        claim_proof=uuid4().hex,
    )
    route = Route(
        task_version_id=version,
        task_name=d.task_type,
        task_version=d.task_version,
        routing_group=group,
        dispatch_topic=f"orchestra.task.dispatch.{group}.v1",
        consumer_group=f"orchestra-workers-{group}-v1",
    )
    return e, d, c, route


def test_sdk_and_catalog() -> None:
    ctx = MagicMock()
    ctx.attempt_number = 3
    assert (
        asyncio.run(invoke(lookup("runtime.context", "1.0.0"), {"x": 5}, ctx)) == "3:5"
    )
    with pytest.raises(ContractError):
        asyncio.run(invoke(lookup("runtime.bad", "1.0.0"), {}, ctx))
    assert (
        asyncio.run(invoke(lookup("builtin.generate", "1.0.0"), {}, ctx)) == generate()
    )
    assert aggregate(transform(generate(3))) == {"count": 3, "sum": 6}
    assert validate(generate(2)) and parse_csv("a,b") == [["a", "b"]]
    assert json.loads(encode(generate(1))) == generate(1)


def test_process_and_failure() -> None:
    async def check() -> None:
        values = dict(
            name="builtin.cpu",
            version="1.0.0",
            module="orchestra_worker.builtins",
            inputs={"iterations": 3},
            limit=65536,
            organization_id=str(uuid4()),
            worker_session_id=str(uuid4()),
            task_execution_id=str(uuid4()),
            workflow_execution_id=str(uuid4()),
            attempt_id=str(uuid4()),
            attempt_number=1,
            idempotency_key=str(uuid4()),
            fencing_token="1",
        )
        response = await isolated(values, uuid4().hex, "http://localhost/")
        assert response["output"] == 5 and len(response["logs"]) == 2
        async with httpx.AsyncClient() as client:
            for retryable, failure in ((True, "RETRYABLE"), (False, "NON_RETRYABLE")):
                result = await execute(
                    values | dict(name="builtin.fail", inputs={"retryable": retryable}),
                    client,
                    asyncio.Event(),
                )
                assert result["failure"] == failure

    asyncio.run(check())


def test_retry_stable_delivery_and_renew() -> None:
    async def check() -> None:
        e, d, c, _ = message()
        producer = AsyncMock()
        producer.send_and_wait.side_effect = [TimeoutError(), None]
        calls = []

        async def transport(request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("logs"):
                return httpx.Response(200)
            calls.append(request)
            if len(calls) == 1:
                return httpx.Response(
                    200,
                    json=c.model_dump(
                        mode="json",
                        include={
                            "attempt_id",
                            "deadline_at",
                            "lease_expires_at",
                            "fencing_token",
                        },
                    )
                    | {"status": "RUNNING"},
                )
            return httpx.Response(
                409, json={"code": "ATTEMPT_TERMINAL", "accepted_result": True}
            )

        async with httpx.AsyncClient(
            base_url="http://localhost/", transport=httpx.MockTransport(transport)
        ) as client:
            a = Attempt(e, d, c, uuid4(), client, producer, 2, 65536)
            await a.run()
            assert len(calls) == 2
            first, second = producer.send_and_wait.await_args_list
            assert (
                first == second
                and json.loads(first.args[1])["event_type"] == "task.succeeded"
            )
            a = Attempt(e, d, c, uuid4(), client, producer, 2, 65536)
            d.inputs = {"seconds": 10}
            c.deadline_at = datetime.now(UTC) + timedelta(seconds=0.28)
            assert (await a.work())["failure"] == "TIMEOUT"
            a.stop.set()
            assert json.loads(a.report({}))["event_type"] == "task.cancelled"

    asyncio.run(check())


def test_claim_once_and_backpressure() -> None:
    async def check() -> None:
        runtime = Runtime(load(Settings))
        runtime.slots = asyncio.Semaphore(0)
        e, d, c, route = message()
        with pytest.raises(ValueError):
            compatible(route.model_copy(update={"task_version": "2.0.0"}), e)
        client = AsyncMock()
        runtime.client = client
        client.post.side_effect = [
            httpx.ConnectError("unavailable"),
            httpx.Response(
                200,
                json=c.model_dump(mode="json"),
                request=httpx.Request("POST", "http://localhost"),
            ),
        ]
        consumer = MagicMock()
        tp = TopicPartition(route.dispatch_topic, 0)
        consumer.assignment.return_value = {tp}
        consumer.paused.return_value = {tp}

        async def free(*args: object, **kwargs: object) -> None:
            runtime.slots.release()

        consumer.getmany = free
        record = SimpleNamespace(
            topic=route.dispatch_topic,
            partition=0,
            offset=20,
            key=str(d.task_execution_id).encode(),
            value=e.model_dump_json().encode(),
        )
        with patch.object(Attempt, "run", new_callable=AsyncMock) as run:
            assert await runtime.receive(consumer, route, record)
            assert await runtime.receive(consumer, route, record)
            await asyncio.gather(*runtime.jobs)
            run.assert_awaited_once()
        assert client.post.await_count == 2
        consumer.pause.assert_called_once_with(tp)
        consumer.resume.assert_called_once_with(tp)
        consumer.assignment.return_value = set()
        assert not await runtime.receive(consumer, route, record)
        assert client.post.await_count == 2

    asyncio.run(check())


def test_poll_retries_gap_and_never_commits_revoked_partition() -> None:
    async def check() -> None:
        runtime = Runtime(load(Settings))
        _, _, _, route = message()
        tp = TopicPartition(route.dispatch_topic, 0)
        consumer = MagicMock()
        records = [
            SimpleNamespace(topic=tp.topic, partition=tp.partition, offset=offset)
            for offset in (20, 20, 21, 22)
        ]
        consumer.getone = AsyncMock(side_effect=[*records, asyncio.CancelledError()])
        consumer.assignment.side_effect = [{tp}, {tp}, {tp}, set()]
        consumer.commit = AsyncMock()
        with (
            patch.object(runtime, "receive", side_effect=[False, True, True, True]),
            pytest.raises(asyncio.CancelledError),
        ):
            await runtime.poll(consumer, route)
        consumer.seek.assert_called_once_with(tp, 20)
        assert consumer.commit.await_args_list == [call({tp: 21}), call({tp: 22})]

    asyncio.run(check())


def test_cancel_reaps_isolated_process() -> None:
    async def check() -> None:
        child = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import time; time.sleep(60)",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
        )
        started = asyncio.Event()

        async def spawned(
            *args: object, **kwargs: object
        ) -> asyncio.subprocess.Process:
            started.set()
            return child

        try:
            with patch("asyncio.create_subprocess_exec", new=spawned):
                job = asyncio.create_task(
                    isolated({}, uuid4().hex, "http://localhost/")
                )
                await asyncio.wait_for(started.wait(), 2)
                job.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(job, 4)
                assert child.returncode is not None
        finally:
            if child.returncode is None:
                child.kill()
                await child.wait()

    asyncio.run(check())


def test_result_ack_does_not_resolve_ambiguous_renewal() -> None:
    async def check() -> None:
        e, d, c, _ = message()
        client = AsyncMock()
        client.post.side_effect = [
            httpx.Response(200, request=httpx.Request("POST", "http://localhost")),
            httpx.ReadTimeout("lost response"),
            httpx.Response(
                409, json={"code": "ATTEMPT_TERMINAL", "accepted_result": True}
            ),
        ]
        producer = AsyncMock()
        attempt = Attempt(e, d, c, uuid4(), client, producer, 1, 65536)
        await asyncio.wait_for(attempt.run(), 5)
        first, second = producer.send_and_wait.await_args_list
        assert first == second

    asyncio.run(check())


def test_drain_wakes_supervisor_and_keeps_heartbeat_alive() -> None:
    async def check() -> None:
        runtime = Runtime(load(Settings))
        sdk = AsyncMock()
        sdk.http.post.return_value = httpx.Response(
            200,
            json={"desired_status": "DRAINING"},
            request=httpx.Request("POST", "http://localhost"),
        )
        heartbeat = asyncio.create_task(runtime.heartbeat(sdk))
        try:
            await asyncio.wait_for(runtime.shutdown.wait(), 2)
            assert runtime.draining and not heartbeat.done()
        finally:
            heartbeat.cancel()
            await asyncio.gather(heartbeat, return_exceptions=True)

    asyncio.run(check())
