"""Beijing time in everything a tool returns (M-995, Owner 2026-12-22).

Job records, events, audit lines and backend answers keep UTC (`...+00:00` / `...Z`). A caller once told the
user such a UTC clock time as if it were local, so every tool result goes through `with_local_times`: the value of
each time field (`at` / `*_at`, `since` / `until`, `*_time`, `now`, `modified`, ... - see TIME_KEYS) whose zone is known (an ISO time
with any offset, or Quark's epoch milliseconds) becomes the same instant in Asia/Shanghai (`...+08:00`), and the
result says so in `time_zone`. Other fields are never touched (a file named like a time keeps its name); a time
without an offset is left as received with a `<field>_time_zone` note. Nothing is stored in Beijing time; only
what the caller sees changes.

`job_view` adds `now` and, while a download reports a speed, `progress.eta_at` / `progress.remaining_minutes`,
so the caller can say "in about N minutes" or a Beijing clock time without working it out itself. While a job is
queued / downloading it also says whether data is arriving at all and whether it is too slow (progress.py, M-1024).
"""

from __future__ import annotations

import functools
import math
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable

from .guards import SHANGHAI
from .jobs import cleanup_view, extract_view, replace_view
from .progress import download_started, slow_notice

TIME_ZONE_LABEL = "Asia/Shanghai (Beijing time, UTC+08:00)"
# the fields that hold a time (review R7 #1: only these are touched, so a file name that looks like a time stays
# as it is): `at` / `*_at`, `since` / `until` and their suffixes (job `stopping.since`, search site
# `on_hold_until`, review R8), `*_time` / `*_date`, and the backend names below (NAS / OpenList mtime, search
# release date, Jellyfin item date, Prowlarr's last failure)
TIME_KEYS = frozenset({"at", "now", "since", "until", "modified", "published", "date_created", "last_failure"})
TIME_SUFFIXES = ("_at", "_since", "_until", "_till", "_time", "_date")
# an ISO-8601 time: date, time with optional seconds / fraction (.NET and Go send 7 / 9 digits), optional offset
ISO_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}(?::\d{2})?)(\.\d{1,9})?(Z|[+-]\d{2}:?\d{2})?$")
# Quark reports created_at / updated_at as epoch milliseconds (kept on job records): 2001-09 .. 2286
EPOCH_MS_RANGE = (10**12, 10**13)
UNKNOWN_ZONE = "unknown: no offset given, shown as received (not Beijing time)"
# marks a tool function wrapped by `local_times` (tests check that every tool is)
WRAPPED_ATTR = "__media_mcp_local_times__"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def is_time_key(key: Any) -> bool:
    return isinstance(key, str) and (key in TIME_KEYS or key.endswith(TIME_SUFFIXES))


def parse_time(value: str) -> datetime | None:
    """An ISO-8601 time; aware when it carries an offset (Z / +hh:mm / +hhmm), naive otherwise; None if it is
    not one."""
    m = ISO_RE.match(value.strip()) if isinstance(value, str) else None
    if not m:
        return None
    date, clock, fraction, offset = m.groups()
    if offset == "Z":
        offset = "+00:00"
    elif offset and ":" not in offset:
        offset = f"{offset[:3]}:{offset[3:]}"
    try:
        return datetime.fromisoformat(f"{date}T{clock}{(fraction or '')[:7]}{offset or ''}")
    except ValueError:
        return None


def to_local(value: Any) -> str | None:
    """The Beijing-time ISO string (seconds precision) of a time whose zone is known: an ISO string with any
    offset, or Quark's epoch milliseconds. None for anything else, including a time without an offset."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        if not EPOCH_MS_RANGE[0] <= value < EPOCH_MS_RANGE[1]:
            return None
        dt = datetime.fromtimestamp(value / 1000, timezone.utc)
    else:
        dt = parse_time(value)
        if dt is None or dt.tzinfo is None:
            return None
    return dt.astimezone(SHANGHAI).isoformat(timespec="seconds")


def localize(value: Any) -> tuple[Any, int]:
    """(copy of `value` with every time field in Beijing time, number of times converted). Only the values of
    time fields (is_time_key) change; a time field holding a time without an offset keeps its value and gets a
    `<field>_time_zone` note instead of being passed off as Beijing time."""
    if isinstance(value, dict):
        out: dict[Any, Any] = {}
        count = 0
        for k, v in value.items():
            if is_time_key(k) and not isinstance(v, (dict, list, tuple)):
                local = to_local(v)
                if local is not None:
                    out[k] = local
                    count += 1
                    continue
                out[k] = v
                if isinstance(v, str) and parse_time(v) is not None:  # a time, but its zone is not known
                    out[f"{k}_time_zone"] = UNKNOWN_ZONE
                continue
            out[k], n = localize(v)
            count += n
        return out, count
    if isinstance(value, (list, tuple)):
        items = [localize(v) for v in value]
        return [v for v, _ in items], sum(n for _, n in items)
    return value, 0


def with_local_times(result: Any) -> Any:
    """A tool result as the caller sees it: time fields in Beijing time, plus `time_zone` on a dict result that
    carries any converted time."""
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
    """A job record for media_job_status: `now`, and while it is still queued / downloading `download_started`, the
    estimated finish and, when it is too slow, `slow`. The marks `slow` is worked out from (`pace`) are left out."""
    now = now or utc_now()
    out = dict(job)
    out.pop("pace", None)
    out["now"] = now.isoformat(timespec="seconds")
    if job.get("extract"):  # M-1021: archives being unpacked, with the estimated finish while it runs
        ex = out["extract"] = extract_view(job["extract"])
        if ex.get("status") == "running":
            ex["progress"] = {**(ex.get("progress") or {}), **eta(ex.get("progress") or {}, now)}
    if job.get("staging_cleanup"):  # M-1047
        out["staging_cleanup"] = cleanup_view(job["staging_cleanup"])
    if job.get("replace"):  # M-1050
        out["replace"] = replace_view(job["replace"])
    if job.get("status") not in ("queued", "downloading"):
        return out
    out["download_started"] = download_started(job)
    progress = job.get("progress")
    if isinstance(progress, dict):
        estimate = eta(progress, now)
        if estimate:
            out["progress"] = {**progress, **estimate}
    slow = slow_notice(job, now)
    if slow:
        out["slow"] = slow
    return out
