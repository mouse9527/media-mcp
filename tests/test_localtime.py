"""M-995 (Owner 2026-12-22): every time a tool returns is shown in Beijing time."""

import inspect
from datetime import datetime, timezone

import pytest

from media_mcp.localtime import (
    TIME_ZONE_LABEL,
    WRAPPED_ATTR,
    eta,
    job_view,
    local_times,
    localize,
    to_local,
    with_local_times,
)

NOW = datetime(2026, 12, 21, 10, 50, 0, tzinfo=timezone.utc)  # 18:50 in Beijing


@pytest.mark.parametrize("utc, local", [
    ("2026-12-21T10:22:00+00:00", "2026-12-21T18:22:00+08:00"),  # the time a caller once told as local
    ("2026-12-21T10:22:00Z", "2026-12-21T18:22:00+08:00"),
    ("2026-12-21T16:30:05.123456+00:00", "2026-12-22T00:30:05+08:00"),  # crosses midnight
    ("2012-11-02T00:00:00.0000000Z", "2012-11-02T08:00:00+08:00"),  # Jellyfin: 7 fraction digits
    ("2026-12-21T10:22:00.123456789Z", "2026-12-21T18:22:00+08:00"),  # Go: 9 digits
    ("2026-12-21T10:22Z", "2026-12-21T18:22:00+08:00"),
    ("2026-12-21 10:22:00+00:00", "2026-12-21T18:22:00+08:00"),
    ("2026-12-21T10:22:00+0000", "2026-12-21T18:22:00+08:00"),
])
def test_utc_timestamps_become_beijing_time(utc, local):
    assert to_local(utc) == local


@pytest.mark.parametrize("value", [
    "2026-12-21T18:22:00+08:00",  # already Beijing time
    "2026-12-21T10:22:00",  # no zone: not ours to guess
    "2026-12-21",
    "20261221-101948-d202b6",  # a job id
    "Paperman (2012)",
    "magnet:?xt=urn:btih:2026-12-21T10:22:00Z",
    "2026-13-41T99:99:00Z",  # matches the shape, not a time
    "",
])
def test_other_strings_are_left_alone(value):
    assert to_local(value) is None
    assert localize(value) == (value, 0)


def test_nested_results_are_converted_and_counted():
    result = {
        "id": "20261221-101948-d202b6",
        "created_at": "2026-12-21T10:19:48+00:00",
        "events": [{"at": "2026-12-21T10:19:48+00:00", "status": "queued"}, {"at": "2026-12-21T10:22:00Z"}],
        "progress": {"percent": 9.1, "speed_bps": 10},
        "files": ("a.mkv", "2026-12-21T10:00:00+00:00"),
        "count": 3,
        "ok": True,
        "missing": None,
    }
    out, n = localize(result)
    assert n == 4
    assert out["created_at"] == "2026-12-21T18:19:48+08:00"
    assert [e["at"] for e in out["events"]] == ["2026-12-21T18:19:48+08:00", "2026-12-21T18:22:00+08:00"]
    assert out["files"] == ["a.mkv", "2026-12-21T18:00:00+08:00"]
    assert out["id"] == result["id"] and out["progress"] == result["progress"] and out["missing"] is None
    assert result["created_at"].endswith("+00:00")  # the input is not changed


def test_time_zone_is_named_only_when_a_time_was_converted():
    assert with_local_times({"at": "2026-12-21T10:22:00Z"})["time_zone"] == TIME_ZONE_LABEL
    assert "time_zone" not in with_local_times({"name": "x"})
    assert with_local_times([{"at": "2026-12-21T10:22:00Z"}]) == [{"at": "2026-12-21T18:22:00+08:00"}]
    assert with_local_times("2026-12-21T10:22:00Z") == "2026-12-21T18:22:00+08:00"
    assert with_local_times({"at": "2026-12-21T10:22:00Z", "time_zone": "kept"})["time_zone"] == "kept"


async def test_wrapper_keeps_what_fastmcp_reads():
    async def tool(job_id: str, limit: int = 5) -> dict:
        """Doc."""
        return {"job_id": job_id, "at": "2026-12-21T10:22:00Z"}

    wrapped = local_times(tool)
    assert getattr(wrapped, WRAPPED_ATTR) is True
    assert inspect.iscoroutinefunction(wrapped)
    assert wrapped.__name__ == "tool" and wrapped.__doc__ == "Doc."
    assert inspect.signature(wrapped) == inspect.signature(tool)
    assert await wrapped("j", limit=1) == {"job_id": "j", "at": "2026-12-21T18:22:00+08:00", "time_zone": TIME_ZONE_LABEL}


def test_eta_from_speed_and_remaining_bytes():
    assert eta({"completed_bytes": 600, "total_bytes": 6600, "speed_bps": 10}, NOW) == {
        "eta_at": "2026-12-21T11:00:00+00:00", "remaining_minutes": 10}
    assert eta({"completed_bytes": 0, "total_bytes": 100, "speed_bps": 1000}, NOW)["remaining_minutes"] == 1
    for progress in (
        {"completed_bytes": 5, "total_bytes": 10, "speed_bps": 0},  # stalled
        {"completed_bytes": 5, "total_bytes": 0, "speed_bps": 10},  # total not known yet
        {"completed_bytes": 10, "total_bytes": 10, "speed_bps": 10},  # nothing left
        {"files": 1, "bytes": 100},  # Quark transfer
        {"completed_bytes": "x", "total_bytes": 10, "speed_bps": 1},
    ):
        assert eta(progress, NOW) == {}, progress


def test_job_view_adds_now_and_eta_only_while_downloading():
    progress = {"completed_bytes": 600, "total_bytes": 6600, "speed_bps": 10}
    view = with_local_times(job_view({"id": "j", "status": "downloading", "progress": progress}, NOW))
    assert view["now"] == "2026-12-21T18:50:00+08:00"
    assert view["progress"]["eta_at"] == "2026-12-21T19:00:00+08:00" and view["progress"]["remaining_minutes"] == 10
    done = job_view({"id": "j", "status": "downloaded", "progress": progress}, NOW)
    assert "eta_at" not in done["progress"] and done["now"] == NOW.isoformat(timespec="seconds")
    assert "progress" not in job_view({"id": "j", "status": "queued"}, NOW)
