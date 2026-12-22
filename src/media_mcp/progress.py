"""Is a download getting anywhere? (M-1024) What media_job_status says about it on top of the raw `progress`:

- `download_started`: data has arrived on the NAS. A job that was accepted may still be saving the share, waiting for
  OpenList or for torrent metadata, and may fail there; the caller tells the user "started" only once this is true.
- `slow`: at the speed of the last hour the rest needs more than a day, or next to nothing arrived for a long time. Each
  is judged by itself (review R1 #2); without any speed there is no estimate, only the second one applies.
  Only a notice: nothing here stops, cancels or replaces a download (Owner 2026-12-22: the user decides).

The speed is an average, not aria2's current one (which jumps, and which Quark copies do not have at all): while a job
downloads, `marked` keeps a few (time, bytes) marks on the job record (`pace`, one every 10 minutes, about an hour of
them) and `slow_notice` compares the oldest one with what has arrived by now. The marks are not shown to the caller.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

MARK_EVERY = 600.0  # seconds between two marks
WINDOW = 3600.0  # the average goes back at least this far, once the job has been running that long
SLOW_AFTER = 600.0  # nothing is said about the time left before this many seconds were measured
STALLED_AFTER = 1800.0  # ... and about "almost no speed" before this many
ALMOST_NOTHING = 10 * 1024  # bytes per second
TOO_LONG = 86400.0  # more than this many seconds to go is slow

SLOW_ADVICE = (
    "search again with other wordings (media_search: original / English title, season, another resolution or release "
    "group, the other source type) and give the user the sources you found together with the state of this job; the user "
    "decides whether to switch. This job keeps running: cancel it only when the user says so"
)


def _age(mark: dict[str, Any], now: datetime) -> float:
    return (now - datetime.fromisoformat(mark["at"])).total_seconds()


def marked(marks: Any, done: int, *, active: bool = True, now: datetime | None = None) -> list[dict[str, Any]]:
    """The job's marks after a look that found `done` bytes: the same list (nothing to write) or one with a new mark.
    `active` false (paused, waiting for a slot) forgets them: that time says nothing about the speed."""
    if not active:
        return []
    now = now or datetime.now(timezone.utc)
    kept = list(marks or [])
    if kept and _age(kept[-1], now) < MARK_EVERY:
        return kept
    kept.append({"at": now.isoformat(timespec="seconds"), "bytes": int(done)})
    while len(kept) > 2 and _age(kept[1], now) >= WINDOW:
        kept.pop(0)
    return kept


def _arrived(job: dict[str, Any]) -> tuple[int, int]:
    """(bytes on the NAS, bytes expected or 0) of a download or a Quark transfer."""
    progress = job.get("progress") or {}
    if job.get("backend") == "quark":
        return int(progress.get("bytes") or 0), int(job.get("total_bytes") or 0)
    return int(progress.get("completed_bytes") or 0), int(progress.get("total_bytes") or 0)


def download_started(job: dict[str, Any]) -> bool:
    return _arrived(job)[0] > 0


def _long(seconds: float) -> str:
    return f"{seconds / 86400:.1f} days" if seconds >= 86400 else f"{int(seconds // 60)} minutes"


def slow_notice(job: dict[str, Any], now: datetime) -> dict[str, Any] | None:
    """Why a running download is too slow to just wait for, with what to do; None when it is not (or not known yet)."""
    marks = job.get("pace")
    if job.get("status") not in ("queued", "downloading") or job.get("stopping") or not marks:
        return None
    done, total = _arrived(job)
    left = total - done if total else None
    if left is not None and left <= 0:
        return None
    measured = _age(marks[0], now)
    if measured <= 0:
        return None
    speed = max(0, done - int(marks[0]["bytes"])) / measured
    out: dict[str, Any] = {"average_speed_bps": int(speed), "measured_minutes": int(measured // 60)}
    problems = []
    if measured >= SLOW_AFTER and left is not None and speed > 0 and left / speed > TOO_LONG:
        out["remaining_minutes"] = int(left / speed // 60)
        problems.append(f"about {_long(left / speed)} still to go at the average speed of the last {_long(measured)}")
    if measured >= STALLED_AFTER and speed < ALMOST_NOTHING:
        problems.append(f"almost no speed: {int(speed)} bytes/s on average over the last {_long(measured)}")
    if not problems:
        return None
    return {**out, "problem": "; ".join(problems), "what_to_do": SLOW_ADVICE}
