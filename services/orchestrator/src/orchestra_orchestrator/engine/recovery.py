from collections.abc import Callable
from datetime import datetime
from random import uniform
from orchestra_common.sql import Row


def retry_delay(
    policy: Row,
    count: int,
    error: str | None,
    sample: Callable[[float, float], float] = uniform,
) -> float | None:
    if (
        count < 1
        or count >= policy["max_attempts"]
        or error not in ("TIMEOUT", "RETRYABLE", "INFRASTRUCTURE", "WORKER_LOST")
    ):
        return None
    initial, cap = policy["initial_delay_seconds"], policy["max_delay_seconds"]
    if not 0 <= initial <= cap <= 86400 or policy["backoff"] != "exponential":
        raise ValueError("Invalid pinned backoff")
    limit = min(cap, initial << min(count - 1, cap.bit_length()))
    return sample(0, limit) if policy["jitter"] else float(limit)


def expiry(
    now: datetime, lease: datetime, deadline: datetime, cancelling: bool
) -> str | None:
    if now < min(lease, deadline):
        return None
    if cancelling:
        return "CANCELLED"
    return "TIMED_OUT" if now >= deadline else "LOST"
