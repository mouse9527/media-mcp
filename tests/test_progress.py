"""M-1024: has a download started, and is it too slow to just wait for (progress.py, shown by media_job_status)."""

from datetime import datetime, timedelta, timezone

import pytest

from media_mcp.localtime import job_view
from media_mcp.progress import SLOW_ADVICE, marked, slow_notice

NOW = datetime(2026, 12, 21, 10, 0, 0, tzinfo=timezone.utc)
GB = 10**9


def mark(minutes_ago, done):
    return {"at": (NOW - timedelta(minutes=minutes_ago)).isoformat(timespec="seconds"), "bytes": done}


def download(done, total, marks, **extra):
    return {"id": "j", "status": "downloading", "backend": "aria2", "pace": marks,
            "progress": {"completed_bytes": done, "total_bytes": total, "speed_bps": 0}, **extra}


def transfer(done, total, marks):
    return {"id": "j", "status": "downloading", "backend": "quark", "pace": marks, "total_bytes": total,
            "progress": {"files": 1, "bytes": done}}


@pytest.mark.parametrize("make", [download, transfer])
def test_more_than_a_day_to_go_is_slow(make):
    out = slow_notice(make(360 * 10**6, 100 * GB, [mark(60, 0)]), NOW)  # 100 kB/s: 11.5 days
    assert out["average_speed_bps"] == 100_000 and out["measured_minutes"] == 60
    assert "11.5 days still to go" in out["problem"] and out["remaining_minutes"] > 24 * 60
    assert out["what_to_do"] == SLOW_ADVICE and "cancel it only when the user says so" in SLOW_ADVICE
    assert slow_notice(make(36 * GB, 100 * GB, [mark(60, 0)]), NOW) is None  # 10 MB/s: under two hours


@pytest.mark.parametrize("make", [download, transfer])
def test_almost_no_speed_for_a_long_time_is_slow_even_for_a_small_rest(make):
    job = make(5 * 10**6, 6 * 10**6, [mark(40, 5 * 10**6)])
    assert "almost no speed: 0 bytes/s" in slow_notice(job, NOW)["problem"]
    assert "remaining_minutes" not in slow_notice(job, NOW)
    assert slow_notice(make(5 * 10**6, 6 * 10**6, [mark(20, 5 * 10**6)]), NOW) is None  # not long yet


def test_nothing_is_said_too_early_or_when_it_does_not_matter():
    assert slow_notice(download(1, 100 * GB, [mark(5, 0)]), NOW) is None  # five minutes say nothing
    assert slow_notice(download(1, 100 * GB, []), NOW) is None
    assert slow_notice({**download(1, 100 * GB, []), "pace": None}, NOW) is None
    assert slow_notice(download(100, 100, [mark(60, 100)]), NOW) is None  # all there, being checked
    assert slow_notice({**download(0, GB, [mark(60, 0)]), "status": "failed"}, NOW) is None
    assert slow_notice(download(0, GB, [mark(60, 0)], stopping={"reason": "x"}), NOW) is None
    assert "almost no speed" in slow_notice(download(0, 0, [mark(60, 0)]), NOW)["problem"]  # size not known


def test_a_file_started_over_does_not_make_a_negative_speed():
    assert slow_notice(download(10, GB, [mark(60, 1000)]), NOW)["average_speed_bps"] == 0


def test_marks_cover_about_the_last_hour():
    marks, now, writes = [], NOW, 0
    for i in range(6 * 60 * 5):  # a look every 10 seconds for 5 hours
        now = NOW + timedelta(seconds=10 * i)
        new = marked(marks, i, now=now)
        writes += new != marks
        marks = new
    age = (now - datetime.fromisoformat(marks[0]["at"])).total_seconds()
    assert 3600 <= age < 3600 + 600 and len(marks) <= 8 and writes == 30


def test_paused_time_is_forgotten():
    assert marked([mark(50, 1)], 1, active=False, now=NOW) == []
    assert marked([], 7, now=NOW) == [mark(0, 7)]


def test_job_view_says_whether_data_is_arriving():
    assert job_view({"id": "j", "status": "queued"}, NOW)["download_started"] is False
    waiting = {"id": "j", "status": "downloading", "backend": "quark", "total_bytes": 10}
    assert job_view(waiting, NOW)["download_started"] is False
    assert job_view(transfer(0, 10, []), NOW)["download_started"] is False
    assert job_view(transfer(3, 10, []), NOW)["download_started"] is True
    assert job_view(download(3, 10, []), NOW)["download_started"] is True
    view = job_view({**download(3, 10, [mark(60, 3)]), "status": "downloaded"}, NOW)
    assert not {"download_started", "slow", "pace"} & set(view)
