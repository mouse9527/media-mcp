import json
import os

import pytest

from media_mcp.errors import MediaMCPError, NotFoundError
from media_mcp.jobs import JobStore


def test_empty_when_state_dir_missing(tmp_path):
    store = JobStore(str(tmp_path / "nope"))
    assert store.list() == {"active_only": False, "total": 0, "jobs": []}


def test_create_update_get_list(tmp_path):
    store = JobStore(str(tmp_path))
    a = store.create(type="movie", source="https://example.org/a.mkv", job_id="job-a", caller="mouse")
    b = store.create(type="game", source="magnet:?xt=urn:btih:1", job_id="job-b")
    assert a["status"] == "queued" and a["events"][0]["status"] == "queued"
    store.update("job-a", status="done", note="ingested", dest="Movie/A (2020)")
    got = store.get("job-a")
    assert got["status"] == "done" and got["dest"] == "Movie/A (2020)"
    assert [e["status"] for e in got["events"]] == ["queued", "done"] and got["events"][1]["note"] == "ingested"
    assert {j["id"] for j in store.list()["jobs"]} == {"job-a", "job-b"}
    active = store.list(active_only=True)
    assert [j["id"] for j in active["jobs"]] == ["job-b"]
    # files are plain JSON, one per job, no temp files left behind
    files = sorted(os.listdir(tmp_path / "jobs"))
    assert files == ["job-a.json", "job-b.json"]
    assert json.loads((tmp_path / "jobs" / "job-b.json").read_text())["type"] == "game"
    assert b["id"] == "job-b"


def test_generated_id_and_duplicates(tmp_path):
    store = JobStore(str(tmp_path))
    job = store.create(type="tv", source="x")
    assert store.get(job["id"])["id"] == job["id"]
    with pytest.raises(MediaMCPError, match="already exists"):
        store.create(type="tv", source="x", job_id=job["id"])


@pytest.mark.parametrize("bad", ["../etc/passwd", "a/b", "", ".hidden", "x" * 65])
def test_job_id_validated(tmp_path, bad):
    store = JobStore(str(tmp_path))
    with pytest.raises(MediaMCPError):
        store.get(bad)


def test_bad_values(tmp_path):
    store = JobStore(str(tmp_path))
    with pytest.raises(MediaMCPError):
        store.create(type="music", source="x")
    store.create(type="other", source="x", job_id="j1")
    with pytest.raises(MediaMCPError):
        store.update("j1", status="weird")
    with pytest.raises(NotFoundError):
        store.get("missing")


def test_corrupt_file_skipped_in_list(tmp_path):
    store = JobStore(str(tmp_path))
    store.create(type="other", source="x", job_id="ok")
    (tmp_path / "jobs" / "broken.json").write_text("{not json")
    assert [j["id"] for j in store.list()["jobs"]] == ["ok"]


def test_list_summary_carries_progress(tmp_path):
    """M-995: media_job_list shows the last recorded progress, so a caller looking for a job sees how far it is."""
    store = JobStore(str(tmp_path))
    store.create(type="movie", source="magnet:?xt=urn:btih:1", job_id="dl")
    store.create(type="tv", source="https://pan.quark.cn/s/x", job_id="qk", extra={"total_bytes": 300})
    store.create(type="game", source="https://example.org/g.nsp", job_id="new")
    progress = {"completed_bytes": 5, "total_bytes": 10, "percent": 50.0, "speed_bps": 1, "aria2_status": "active"}
    store.update("dl", status="downloading", progress=progress)
    store.update("qk", status="downloading", progress={"files": 1, "bytes": 100})
    jobs = {j["id"]: j for j in store.list()["jobs"]}
    assert jobs["dl"]["progress"] == progress == store.get("dl")["progress"]
    assert jobs["qk"]["progress"] == {"files": 1, "bytes": 100} and jobs["qk"]["total_bytes"] == 300
    assert "progress" not in jobs["new"] and "total_bytes" not in jobs["new"]
    assert "events" not in jobs["dl"]  # still a summary
