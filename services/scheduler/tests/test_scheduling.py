import asyncio
from datetime import datetime, UTC, timedelta
from uuid import uuid4, uuid5
from unittest.mock import AsyncMock
import pytest
from fastapi import HTTPException
from orchestra_scheduler.engine.cron_evaluator import cron
from orchestra_scheduler.engine.schedule_policy import window, overlap
from orchestra_scheduler.services.scheduler_service import revision
from orchestra_scheduler.services.trigger_service import publish
from orchestra_contracts.schedules import SchedulePatch


def test_transitions() -> None:
    eastern = "America/New_York"
    fold = cron("30 1 * * *", eastern)
    first = fold.find(datetime(2026, 11, 1, tzinfo=UTC))
    assert first == datetime(2026, 11, 1, 5, 30, tzinfo=UTC)
    assert fold.find(first) == first + timedelta(hours=1)
    gap = cron("30 2 * * *", eastern)
    assert gap.find(datetime(2026, 3, 8, tzinfo=UTC)) == datetime(
        2026, 3, 9, 6, 30, tzinfo=UTC
    )
    assert cron("0 9 * * MON-FRI", "Asia/Kolkata").find(
        datetime(2026, 3, 8, tzinfo=UTC)
    ) == datetime(2026, 3, 9, 3, 30, tzinfo=UTC)


@pytest.mark.parametrize(
    "expression",
    [
        "* * * *",
        "@hourly",
        "0 24 * * *",
        "* * * * 8",
        "*/0 * * * *",
        "1 1 30 FEB *",
        "0 1 ? * MON",
        "0 0 L * *",
    ],
)
def test_invalid(expression: str) -> None:
    with pytest.raises(ValueError):
        cron(expression, "UTC").find(datetime(2026, 1, 1, tzinfo=UTC))


def test_misfire() -> None:
    start = datetime(2020, 1, 1, tzinfo=UTC)
    now = datetime(2026, 1, 1, 0, 0, 40, tzinfo=UTC)
    rule = cron("* * * * *", "UTC")
    for policy, count in [("CATCH_UP", 3), ("LATEST", 1), ("SKIP", 0)]:
        slots, cursor = window(start, now, rule, policy, 3, 30)
        assert len(slots) <= 4
        assert sum(not missed for _, missed in slots) == count
        assert cursor == datetime(2026, 1, 1, 0, 1, tzinfo=UTC)
        assert slots[-1][0] == now - timedelta(seconds=40)
        assert window(start, now, None, policy, 3, 30) == (
            [(start, policy == "SKIP")],
            None,
        )
    assert window(start, start + timedelta(seconds=2), None, "SKIP", 3, 30) == (
        [(start, False)],
        None,
    )


def test_policy() -> None:
    assert overlap("SKIP", True, False) == "SKIPPED"
    assert overlap("ALLOW", True, False) == "ACCEPTED"
    assert overlap("QUEUE", False, True) == "QUEUED"
    assert overlap("QUEUE", False, False) == "ACCEPTED"
    for tag, status in [(None, 428), ("1", 412), ('"2"', 412)]:
        with pytest.raises(HTTPException) as error:
            revision({"revision": 1}, tag)
        assert error.value.status_code == status
    revision({"revision": 1}, '"1"')
    for patch in [{}, {"enabled": None}, {"id": str(uuid4())}, {"max_catch_up": 101}]:
        with pytest.raises(ValueError):
            SchedulePatch.model_validate(patch)


def test_event_identity() -> None:
    q = AsyncMock()
    occurrence = uuid4()
    row = dict(
        id=occurrence,
        execution_id=uuid4(),
        organization_id=uuid4(),
        workflow_version_id=uuid4(),
        inputs={},
    )
    for _ in range(2):
        asyncio.run(publish(q, row))
        assert q.execute.await_args.kwargs["id"] == uuid5(occurrence, "workflow.start")


def test_lost_session_stops_scan(monkeypatch: pytest.MonkeyPatch) -> None:
    from unittest.mock import MagicMock
    from orchestra_scheduler.infrastructure import election
    from orchestra_scheduler.config import Settings
    from orchestra_common.health import load

    connection = MagicMock()
    engine = MagicMock()
    engine.connect.return_value.__aenter__.return_value = connection
    sessions = MagicMock()
    sessions.return_value.__aenter__.return_value = MagicMock(commit=AsyncMock())
    store = MagicMock()
    store.one = AsyncMock(return_value={"won": True, "pid": 42})
    store.candidates = AsyncMock(side_effect=ConnectionError)
    monkeypatch.setattr(election, "AsyncSession", sessions)
    monkeypatch.setattr(election, "Store", lambda db: store)
    with pytest.raises(ConnectionError):
        asyncio.run(election.election(engine, load(Settings)))
    sessions.assert_called_once_with(bind=connection)
    assert store.one.await_count == 2
    store.candidates.assert_awaited_once()
    engine.connect.return_value.__aexit__.assert_awaited_once()


def test_fall_back_order_every_minute() -> None:
    rule = cron("* * * * *", "America/New_York")
    stamp = datetime(2026, 11, 1, 5, 59, tzinfo=UTC)
    assert rule.find(stamp) == stamp + timedelta(minutes=1)
    assert rule.find(stamp, True) == stamp


def test_once_lifecycle() -> None:
    from orchestra_contracts.schedules import ScheduleCreate
    from orchestra_scheduler.services.scheduler_service import mutate
    from orchestra_contracts.schedules import Actor
    from unittest.mock import MagicMock

    actor = Actor(organization_id=uuid4(), actor_user_id=uuid4())
    data = ScheduleCreate(
        id=uuid4(),
        name="run",
        workflow_version_id=uuid4(),
        schedule_type="ONCE",
        run_at=datetime(2020, 1, 1, tzinfo=UTC),
        overlap_policy="ALLOW",
        misfire_policy="SKIP",
    )
    q = MagicMock()
    q.serialize_create = AsyncMock()
    q.lock = AsyncMock(return_value=None)
    q.now = AsyncMock(return_value=datetime(2021, 1, 1, tzinfo=UTC))
    with pytest.raises(HTTPException) as error:
        asyncio.run(mutate(q, actor, data.id, data, None, str(uuid4())))
    assert error.value.status_code == 422
