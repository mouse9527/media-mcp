"""M-995 (Owner 2026-12-22): every time a tool returns is shown in Beijing time."""

import inspect
from datetime import datetime, timezone

import pytest

from media_mcp.localtime import (
    TIME_ZONE_LABEL,
    UNKNOWN_ZONE,
    WRAPPED_ATTR,
    eta,
    job_view,
    local_times,
    localize,
    to_local,
    with_local_times,
)

NOW = datetime(2026, 12, 21, 10, 50, 0, tzinfo=timezone.utc)  # 18:50 in Beijing


@pytest.mark.parametrize("given, local", [
    ("2026-12-21T10:22:00+00:00", "2026-12-21T18:22:00+08:00"),  # the time a caller once told as local
    ("2026-12-21T10:22:00Z", "2026-12-21T18:22:00+08:00"),
    ("2026-12-21T16:30:05.123456+00:00", "2026-12-22T00:30:05+08:00"),  # crosses midnight
    ("2012-11-02T00:00:00.0000000Z", "2012-11-02T08:00:00+08:00"),  # Jellyfin: 7 fraction digits
    ("2026-12-21T10:22:00.123456789Z", "2026-12-21T18:22:00+08:00"),  # Go: 9 digits
    ("2026-12-21T10:22Z", "2026-12-21T18:22:00+08:00"),
    ("2026-12-21 10:22:00+00:00", "2026-12-21T18:22:00+08:00"),
    ("2026-12-21T10:22:00+0000", "2026-12-21T18:22:00+08:00"),
    # review R7 #2: any known offset, not only UTC
    ("2026-12-21T05:22:00-05:00", "2026-12-21T18:22:00+08:00"),
    ("2026-12-21T19:22:00+09:00", "2026-12-21T18:22:00+08:00"),
    ("2026-12-21T18:22:00.4174917+08:00", "2026-12-21T18:22:00+08:00"),  # OpenList
    (1766312520000, "2025-12-21T18:22:00+08:00"),  # Quark: epoch milliseconds
])
def test_times_with_a_known_zone_become_beijing_time(given, local):
    assert to_local(given) == local


@pytest.mark.parametrize("value", [
    "2026-12-21T10:22:00",  # no offset: its zone is not known
    "2026-12-21",
    "20261221-101948-d202b6",
    "2026-12-21 18:00 (Asia/Shanghai)",  # quark_status expiry, already labelled
    "2026-13-41T99:99:00Z",  # the shape of a time, not a time
    "",
    None,
    True,
    1766312520,  # epoch seconds: not a field media-mcp keeps
    0,
])
def test_values_without_a_known_zone_are_not_converted(value):
    assert to_local(value) is None


def test_only_time_fields_are_converted():
    """Review R7 #1: a name or path that looks like a time is data, not a time."""
    snap = "2026-12-21T10:22:00Z"
    result = {
        "id": "20261221-101948-d202b6",
        "created_at": "2026-12-21T10:19:48+00:00",
        "events": [{"at": "2026-12-21T10:19:48+00:00", "status": "queued", "note": snap}],
        "entries": [{"name": snap, "type": "dir", "modified": "2026-12-21T10:00:00+00:00"}],
        "path": f"/snapshots/{snap}",
        "files": [snap],
        "progress": {"percent": 9.1, "speed_bps": 10},
        "quark": {"saved_listing": [{"name": "a.mkv", "created_at": 1766312520000, "size": 5}]},
        "missing": None,
    }
    out, n = localize(result)
    assert n == 4
    assert out["created_at"] == "2026-12-21T18:19:48+08:00"
    assert out["events"][0] == {"at": "2026-12-21T18:19:48+08:00", "status": "queued", "note": snap}
    assert out["entries"][0] == {"name": snap, "type": "dir", "modified": "2026-12-21T18:00:00+08:00"}
    assert out["path"] == result["path"] and out["files"] == [snap] and out["id"] == result["id"]
    assert out["quark"]["saved_listing"][0] == {"name": "a.mkv", "created_at": "2025-12-21T18:22:00+08:00", "size": 5}
    assert out["progress"] == result["progress"] and out["missing"] is None
    assert result["created_at"].endswith("+00:00")  # the input is not changed


@pytest.mark.parametrize("key", ["at", "created_at", "now", "since", "until", "on_hold_until", "disabled_till",
                                 "last_failure", "modified", "published", "date_created", "check_time", "start_date"])
def test_time_fields(key):
    out, n = localize({key: "2026-12-21T10:22:00Z"})
    assert n == 1 and out[key] == "2026-12-21T18:22:00+08:00", key


@pytest.mark.parametrize("key", ["name", "path", "note", "title", "source", "error", "id", "status", "runtime_seconds",
                                 "dates", "atime_note"])
def test_other_fields_are_not_time_fields(key):
    assert localize({key: "2026-12-21T10:22:00Z"}) == ({key: "2026-12-21T10:22:00Z"}, 0), key


def test_a_time_without_offset_is_not_passed_off_as_beijing_time():
    out, n = localize({"published": "2026-12-21T10:22:00", "modified": "", "at": None, "saved_at": 1766312520})
    assert n == 0
    assert out["published"] == "2026-12-21T10:22:00" and out["published_time_zone"] == UNKNOWN_ZONE
    assert out["modified"] == "" and out["at"] is None and out["saved_at"] == 1766312520
    assert set(out) == {"published", "published_time_zone", "modified", "at", "saved_at"}
    assert "time_zone" not in with_local_times({"published": "2026-12-21T10:22:00"})


def test_time_zone_is_named_only_when_a_time_was_converted():
    assert with_local_times({"at": "2026-12-21T10:22:00Z"})["time_zone"] == TIME_ZONE_LABEL
    assert "time_zone" not in with_local_times({"name": "2026-12-21T10:22:00Z"})
    assert with_local_times([{"at": "2026-12-21T10:22:00Z"}]) == [{"at": "2026-12-21T18:22:00+08:00"}]
    assert with_local_times("2026-12-21T10:22:00Z") == "2026-12-21T10:22:00Z"  # a bare value is no field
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
