from datetime import datetime


def seconds_between(start: datetime | None, end: datetime | None) -> float | None:
    if start is None or end is None:
        return None
    return round((end - start).total_seconds(), 3)


def to_iso(ts: datetime | None) -> str | None:
    return ts.isoformat() if ts is not None else None
