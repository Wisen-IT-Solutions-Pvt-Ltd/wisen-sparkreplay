"""Time helpers. All stored timestamps are timezone-aware UTC ISO-8601 strings."""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def now_iso() -> str:
    return utcnow().isoformat(timespec="microseconds")


def monotonic_ns() -> int:
    return time.monotonic_ns()


def parse_iso(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def parse_duration(text: str) -> timedelta:
    """Parse durations such as ``30d``, ``12h``, ``45m``, ``90s`` or ``2w``."""
    t = text.strip().lower()
    units = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}
    if t and t[-1] in units and t[:-1].replace(".", "", 1).isdigit():
        return timedelta(seconds=float(t[:-1]) * units[t[-1]])
    if t.replace(".", "", 1).isdigit():
        return timedelta(days=float(t))
    raise ValueError(f"invalid duration {text!r}; use forms like 30d, 12h, 45m")
