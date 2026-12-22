import asyncio
from typing import Any
from uuid import uuid4
from unittest.mock import AsyncMock, MagicMock
import pytest
from orchestra_contracts import events as ev
from orchestra_orchestrator.engine.dag import Resolver, validate, guard
from orchestra_orchestrator.consumers.events import decode, InvalidRecord, process
from orchestra_orchestrator.services.execution import Execution


def test_resolution() -> None:
    r = Resolver({"enabled": True}, {"first": {"x": [1]}})
    assert r.resolve(
        {"a": "${tasks.first.output}", "b": [{"literal": "${foo}"}]}, True
    ) == {"a": {"x": [1]}, "b": ["${foo}"]}
    assert r.active(
        {
            "op": "and",
            "args": [
                {"ref": "${workflow.inputs.enabled}"},
                {"op": "not", "args": [{"literal": False}]},
            ],
        }
    )
    with pytest.raises(KeyError):
        r.resolve("${tasks.missing.output}")
    with pytest.raises(ValueError):
        r.active({"literal": 1})
    with pytest.raises(ValueError):
        validate("wrong", {"type": "integer"})
    with pytest.raises(ValueError):
        validate("x" * 65537, {})


@pytest.mark.parametrize("entity", ["workflow", "task", "attempt"])
def test_terminal(entity: str) -> None:
    for status in ("SUCCEEDED", "FAILED", "CANCELLED"):
        with pytest.raises(ValueError):
            guard(entity, status, "RUNNING")


def test_wrong_topic() -> None:
    run = uuid4()
    msg = ev.event(
        "workflow.cancel",
        uuid4(),
        run,
        ev.Cancel(requested_by=uuid4(), reason=None),
        producer="api",
    )
    assert decode(ev.COMMANDS, msg.model_dump_json().encode())[0] == msg
    with pytest.raises(InvalidRecord):
        decode(ev.RESULTS, msg.model_dump_json().encode())


def test_quarantine_before_offset() -> None:
    consumer = AsyncMock()
    producer = AsyncMock()
    producer.send_and_wait.side_effect = TimeoutError
    record = MagicMock(topic=ev.COMMANDS, partition=0, offset=1, value=b"bad")
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine("postgresql+asyncpg://localhost/test")
    with pytest.raises(TimeoutError):
        asyncio.run(process(engine, consumer, producer, record, b""))
    consumer.commit.assert_not_called()


@pytest.mark.parametrize("failure", [False, True])
def test_conditional_join(failure: bool) -> None:
    # Exercise propagation with an isolated persistence adapter.
    ids = [uuid4() for _ in range(5)]
    nodes = [
        dict(id=str(i), inputs={}, depends_on=parents)
        for i, parents in enumerate(([], [], ["0"], ["2"], ["3", "1"]))
    ]
    rows: list[dict[str, Any]] = [
        dict(
            id=ids[i],
            node_id=str(i),
            input_schema={},
            wait_reason=None,
            status="PENDING",
            unresolved_dependencies=n,
        )
        for i, n in enumerate((0, 0, 1, 1, 2))
    ]
    edges = [
        dict(
            upstream_task_id=ids[i],
            downstream_task_id=ids[j],
            resolution="UNRESOLVED",
            condition={"literal": False} if i == 0 else None,
        )
        for i, j in ((0, 2), (2, 3), (3, 4), (1, 4))
    ]
    q = MagicMock()
    q.dependencies = AsyncMock(return_value=edges)
    q.resolve = AsyncMock()
    parent = {"status": "RUNNING", "definition": {"tasks": nodes}, "inputs": {}}

    class Simulation(Execution):
        async def change(
            self,
            row: dict[str, Any],
            new: str,
            reason: str | None = None,
            attempt: Any = None,
            **fields: Any,
        ) -> None:
            guard("workflow" if row is parent else "task", row["status"], new)
            row.update(status=new, **fields)

    workflow = Simulation(q, parent, rows, None)
    asyncio.run(workflow.advance())
    assert [r["status"] for r in rows[:2]] == ["READY", "READY"]
    rows[0].update(status="SUCCEEDED", output=1)
    asyncio.run(workflow.advance(rows[0]))
    assert [r["status"] for r in rows[2:]] == ["SKIPPED", "SKIPPED", "PENDING"]
    rows[1].update(status="FAILED" if failure else "SUCCEEDED", output=2)
    asyncio.run(workflow.advance(rows[1]))
    assert rows[4]["status"] == ("SKIPPED" if failure else "READY")
    assert q.resolve.await_count == 4
    if failure:
        assert parent["status"] == "FAILED"
