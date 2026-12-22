"""Beijing time in everything a tool returns (M-995, Owner 2026-12-22).

Job records, events, audit lines and backend answers keep UTC (`...+00:00` / `...Z`). A caller once told the
user such a UTC clock time as if it were local, so every tool result goes through `with_local_times`: each
UTC ISO-8601 timestamp becomes the same instant in Asia/Shanghai (`...+08:00`), and the result says so in
`time_zone`. Nothing is stored in Beijing time; only what the caller sees changes.

`job_view` adds `now` and, while a download reports a speed, `progress.eta_at` / `progress.remaining_minutes`,
so the caller can say "in about N minutes" or a Beijing clock time without working it out itself.
"""

from __future__ import annotations

import functools
import math
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable

from .guards import SHANGHAI

TIME_ZONE_LABEL = "Asia/Shanghai (Beijing time, UTC+08:00)"
# a UTC timestamp: date, time with optional seconds / fraction (.NET and Go send 7 / 9 digits), Z or +00:00
UTC_ISO_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}(?::\d{2})?)(\.\d{1,9})?(Z|[+-]00:?00)$")
# marks a tool function wrapped by `local_times` (tests check that every tool is)
WRAPPED_ATTR = "__media_mcp_local_times__"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def to_local(value: str) -> str | None:
    """The Beijing-time ISO string (seconds precision) of a UTC ISO timestamp; None if it is not one."""
    m = UTC_ISO_RE.match(value.strip()) if isinstance(value, str) else None
    if not m:
        return None
    date, clock, fraction, _ = m.groups()
    text = f"{date}T{clock}{(fraction or '')[:7]}+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    return dt.astimezone(SHANGHAI).isoformat(timespec="seconds")


def localize(value: Any) -> tuple[Any, int]:
    """(copy of `value` with every UTC timestamp string in Beijing time, number of timestamps converted)."""
    if isinstance(value, str):
        local = to_local(value)
        return (local, 1) if local is not None else (value, 0)
    if isinstance(value, dict):
        out: dict[Any, Any] = {}
        count = 0
        for k, v in value.items():
            out[k], n = localize(v)
            count += n
        return out, count
    if isinstance(value, (list, tuple)):
        items = [localize(v) for v in value]
        return [v for v, _ in items], sum(n for _, n in items)
    return value, 0


def with_local_times(result: Any) -> Any:
    """A tool result as the caller sees it: UTC timestamps in Beijing time, plus `time_zone` on a dict
    result that carries any time."""
    out, count = localize(result)
    if count and isinstance(out, dict) and "time_zone" not in out:
        out["time_zone"] = TIME_ZONE_LABEL
    return out


def local_times(fn: Callable[..., Awaitable[Any]]) -> Callable[..., Awaitable[Any]]:
    """Wrap an async tool function so its result goes through with_local_times. functools.wraps keeps the
    signature, annotations and docstring FastMCP builds the tool schema and description from."""

    @functools.wraps(fn)
    async def wrapper(*args: Any, **kwargs: Any) -> Any:
        return with_local_times(await fn(*args, **kwargs))

    setattr(wrapper, WRAPPED_ATTR, True)
    return wrapper


def eta(progress: dict[str, Any], now: datetime) -> dict[str, Any]:
    """`eta_at` (UTC ISO, shown in Beijing time) and `remaining_minutes` for a download that reports a speed
    and a total it has not reached; {} otherwise (speed 0, total unknown, Quark transfers)."""
    try:
        speed = float(progress.get("speed_bps") or 0)
        total = int(progress.get("total_bytes") or 0)
        done = int(progress.get("completed_bytes") or 0)
    except (TypeError, ValueError):
        return {}
    if speed <= 0 or total <= 0 or done >= total:
        return {}
    seconds = (total - done) / speed
    return {
        "eta_at": (now + timedelta(seconds=seconds)).isoformat(timespec="seconds"),
        "remaining_minutes": max(1, math.ceil(seconds / 60)),
    }


def job_view(job: dict[str, Any], now: datetime | None = None) -> dict[str, Any]:
    """A job record for media_job_status: `now`, and the estimated finish while it is still downloading."""
    now = now or utc_now()
    out = dict(job)
    out["now"] = now.isoformat(timespec="seconds")
    progress = job.get("progress")
    if job.get("status") in ("queued", "downloading") and isinstance(progress, dict):
        estimate = eta(progress, now)
        if estimate:
            out["progress"] = {**progress, **estimate}
    return out
