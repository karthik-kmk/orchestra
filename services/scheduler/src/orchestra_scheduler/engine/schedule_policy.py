from datetime import datetime, timedelta
from .cron_evaluator import Cron


def window(
    first: datetime, now: datetime, rule: Cron | None, policy: str, cap: int, grace: int
) -> tuple[list[tuple[datetime, bool]], datetime | None]:
    cutoff = now - timedelta(seconds=grace)
    if not rule:
        return [(first, first < cutoff and policy == "SKIP")], None
    result = []
    cursor = first
    if cursor < cutoff:
        last = rule.find(cutoff - timedelta(microseconds=1), True)
        if policy == "CATCH_UP":
            for _ in range(cap):
                result.append((cursor, False))
                cursor = rule.find(cursor)
                if cursor > last:
                    break
        if cursor <= last:
            if policy == "LATEST":
                if cursor < last:
                    result.append(
                        (rule.find(last - timedelta(microseconds=1), True), True)
                    )
                result.append((last, False))
            else:
                result.append((last, True))
            cursor = rule.find(last)
    while cursor <= now:
        result.append((cursor, False))
        cursor = rule.find(cursor)
    return result, cursor


def overlap(policy: str, active: bool, queued: bool) -> str:
    if policy == "QUEUE" and (active or queued):
        return "QUEUED"
    if policy == "SKIP" and active:
        return "SKIPPED"
    return "ACCEPTED"
