from bisect import bisect_right
from datetime import datetime, timedelta, UTC
from zoneinfo import ZoneInfo
from functools import lru_cache
import re


def field(token: str, low: int, high: int, names: str = "") -> set[int]:
    def number(value: str) -> int:
        if names and value.upper() in names.split():
            return names.split().index(value.upper()) + low
        if not re.fullmatch("[0-9]+", value):
            raise ValueError
        return int(value)

    result = set[int]()
    for part in token.split(","):
        span, sep, stride = part.partition("/")
        if sep and not re.fullmatch("[0-9]+", stride):
            raise ValueError
        step = int(stride) if sep else 1
        if step < 1:
            raise ValueError
        if span == "*":
            start, end = low, high
        else:
            a, dash, b = span.partition("-")
            start = number(a)
            end = number(b) if dash else high if sep else start
        if not low <= start <= end <= high:
            raise ValueError
        result.update(range(start, end + 1, step))
    return result


class Cron:
    def __init__(self, expression: str, timezone: str):
        self.zone = ZoneInfo(timezone)
        m, h, d, mon, w = expression.split()
        minutes = field(m, 0, 59)
        self.times = sorted(
            hour * 60 + minute for hour in field(h, 0, 23) for minute in minutes
        )
        self.days = field(d, 1, 31)
        self.months = field(
            mon, 1, 12, "JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC"
        )
        self.weekdays = {x % 7 for x in field(w, 0, 7, "SUN MON TUE WED THU FRI SAT")}
        self.combine = all if d.startswith("*") or w.startswith("*") else any

    def find(self, stamp: datetime, reverse: bool = False) -> datetime:
        # Search each local date under both offsets. Round trips discard gaps.
        day = stamp.astimezone(self.zone).date()
        for _ in range(366 * 9):
            if day.month in self.months and self.combine(
                (day.day in self.days, day.isoweekday() % 7 in self.weekdays)
            ):
                midnight = datetime(day.year, day.month, day.day, tzinfo=self.zone)
                choices = []
                for fold in (0, 1):
                    offset = midnight.replace(
                        fold=fold, hour=23 * fold, minute=59 * fold
                    ).utcoffset()
                    assert offset is not None
                    base = midnight.replace(tzinfo=UTC) - offset
                    delta = (stamp - base).total_seconds() / 60
                    idx = (
                        bisect_right(self.times, delta) - 1
                        if reverse
                        else bisect_right(self.times, delta)
                    )
                    while 0 <= idx < len(self.times):
                        instant = base + timedelta(minutes=self.times[idx])
                        if instant.astimezone(self.zone).utcoffset() == offset:
                            choices.append(instant)
                            break
                        idx += -1 if reverse else 1
                if choices:
                    return min(choices) if not reverse else max(choices)
            day += timedelta(days=-1 if reverse else 1)
        raise ValueError("Impossible calendar date")


@lru_cache(maxsize=512)
def cron(expression: str, timezone: str) -> Cron:
    return Cron(expression, timezone)
