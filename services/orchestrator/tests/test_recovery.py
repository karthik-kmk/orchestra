from datetime import datetime, UTC, timedelta
import pytest
from orchestra_common.sql import Row
from orchestra_orchestrator.engine.recovery import expiry, retry_delay
from orchestra_orchestrator.engine.dag import guard

POLICY: Row = dict(
    initial_delay_seconds=5,
    max_delay_seconds=60,
    jitter=False,
    backoff="exponential",
    max_attempts=100,
)


@pytest.mark.parametrize(
    "error", ["RETRYABLE", "INFRASTRUCTURE", "WORKER_LOST", "TIMEOUT"]
)
def test_retry(error: str) -> None:
    assert [retry_delay(POLICY, i, error) for i in (1, 2, 4, 5, 99, 100, 10**10)] == [
        5,
        10,
        40,
        60,
        60,
        None,
        None,
    ]
    assert retry_delay(POLICY | {"initial_delay_seconds": 0}, 99, error) == 0
    assert (
        retry_delay(POLICY | {"jitter": True}, 99, error, lambda low, high: high / 2)
        == 30
    )


@pytest.mark.parametrize("error", [None, "CANCELLED", "VALIDATION", "NON_RETRYABLE"])
def test_terminal(error: str | None) -> None:
    assert retry_delay(POLICY, 1, error) is None


def test_expiry_guards() -> None:
    now = datetime.now(UTC)
    later = now + timedelta(seconds=2)
    assert expiry(now, later, later, False) is None
    assert expiry(now, now, later, False) == "LOST"
    assert expiry(now, now, now, False) == "TIMED_OUT"
    assert expiry(now, now, now, True) == "CANCELLED"
    for state in ("SUPERSEDED", "LOST", "TIMED_OUT", "CANCELLED"):
        with pytest.raises(ValueError):
            guard("attempt", state, "RUNNING")
