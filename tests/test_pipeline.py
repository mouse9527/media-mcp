import asyncio
import base64
import json
import os
import threading
import time

import httpx
import pytest
from s4_fakes import JF_VS, LIB_IDS, FakeAria2, FakeJellyfin, FakeSource, FakeStorage

from media_mcp.aria2 import Aria2Client
from media_mcp.audit import AuditLog, flush_all
from media_mcp.auth import Caller
from media_mcp.capacity import CapacityGuard
from media_mcp.config import Settings
from media_mcp.errors import CallTimeError, CapacityError, ConflictError, MediaMCPError
from media_mcp.jellyfin import JellyfinClient
from media_mcp.jobs import NEXT_CHECK_INGEST, JobStore
from media_mcp import audit as audit_module
from media_mcp import callwatch
from media_mcp import pipeline as pipeline_module
from media_mcp.pipeline import Pipeline, parse_source, redact_source

MOUSE = Caller(sub="sub-mouse", label="mouse")
BBB = "Big Buck Bunny (2008)"
URL = "https://media.example.org/files/bbb.mkv"
MAGNET = "magnet:?xt=urn:btih:" + "a" * 40 + "&dn=Big+Buck+Bunny&tr=udp://tracker.example.org:80"
TOOL_URL = "https://media.example.org/files/tool-setup.exe"
GAME_URL = str(httpx.URL("https://g.example.org/Some%20Game%20%5B0100ABCD12340000%5D%5Bv0%5D.nsp"))
TORRENT_URL = "https://media.example.org/files/bbb.torrent"
TORRENT = b"d8:announce0:4:infod6:lengthi1000e4:name7:bbb.mkvee"


def metalink(env, n=0):
    params = env.aria2_fake.params("aria2.addMetalink")[n]
    return base64.b64decode(params[0]).decode(), params[1]


def unpaused(env, gid):
    return [p for p in env.aria2_fake.params("aria2.unpause") if p[0] == gid] != []


async def wait_for(predicate, timeout=5.0):
    for _ in range(int(timeout / 0.01)):
        value = predicate()
        if value:
            return value
        await asyncio.sleep(0.01)
    raise AssertionError("condition not reached")


class Env:
    def __init__(self, tmp_path, **overrides):
        self.vs = tmp_path / "vs"
        self.share = tmp_path / "share"
        for d in (self.vs / "downloading", self.vs / "Movie", self.vs / "TV", self.vs / "Anime",
                  self.share / "switch" / "games", self.share / "software" / "windows"):
            d.mkdir(parents=True)
        self.state = tmp_path / "state"
        settings = dict(
            storage_roots={"VideoStation": str(self.vs), "share": str(self.share)},
            state_dir=str(self.state),
            poll_interval=0.01,
            metadata_timeout=5.0,
            ingest_timeout=2.0,
            min_free_bytes=0,
            min_free_percent=0.0,
            downloader_egress_isolated=True,
        )
        settings.update(overrides.pop("settings", {}))
        self.settings = Settings(**settings)
        self.storage = FakeStorage(self.settings.storage_roots, **overrides.pop("space", {}))
        self.jobs = JobStore(str(self.state))
        self.audit = AuditLog(str(self.state))
        self.aria2_fake = FakeAria2({"/video-station": str(self.vs), "/share": str(self.share)})
        self.source = FakeSource()
        self.source.sizes[URL] = 1000
        self.source.sizes[TOOL_URL] = 5
        self.source.sizes[GAME_URL] = 10
        self.jf_fake = FakeJellyfin(str(self.vs))
        self.guard = CapacityGuard.from_settings(self.settings, self.storage, self.jobs)
        self.pipeline = Pipeline(
            self.settings,
            aria2=Aria2Client("http://aria2/jsonrpc", transport=self.aria2_fake.transport()),
            jellyfin=JellyfinClient("http://jf", "key", transport=self.jf_fake.transport()),
            storage=self.storage,
            jobs=self.jobs,
            guard=self.guard,
            audit=self.audit,
            http_transport=self.source.transport(),
        )

    def audit_events(self):
        flush_all()
        return [json.loads(line) for line in (self.state / "audit.jsonl").read_text().splitlines()]


@pytest.fixture
def env(tmp_path):
    return Env(tmp_path)


async def test_http_movie_end_to_end(env):
    out = await env.pipeline.download(source=URL + "?token=s3cret", type="movie", name=BBB, dest_hint="", caller=MOUSE)
    job_id = out["job_id"]
    assert out["status"] == "downloading" and out["size_bytes"] == 1000
    xml, opts = metalink(env)
    assert opts["dir"] == f"/video-station/downloading/{job_id}"
    assert opts["seed-time"] == "0" and opts["pause"] == "true" and "pause-metadata" not in opts
    assert "<size>1000</size>" in xml and 'name="bbb.mkv"' in xml and "token=s3cret" in xml  # aria2 needs the real URL
    methods = env.aria2_fake.methods()
    assert methods.index("aria2.getOption") < methods.index("aria2.unpause")  # dir checked while paused
    assert "aria2.addUri" not in methods
    job = env.jobs.get(job_id)
    assert job["caller"] == "sub-mouse" and job["caller_label"] == "mouse"
    assert "s3cret" not in json.dumps(job) and job["source"].endswith("bbb.mkv?<redacted>")
    assert job["reservation"]["bytes"] == 1200

    await env.pipeline.wait_idle()
    job = env.jobs.get(job_id)
    assert job["status"] == "downloaded", job["events"]
    assert job["downloaded"]["files"] == 1

    res = await env.pipeline.organize(job_id, caller=MOUSE, title="Big Buck Bunny", year=2008, tmdb_id=10378)
    folder = env.vs / "Movie" / "Big Buck Bunny (2008) [tmdbid-10378]"
    assert (folder / "Big Buck Bunny (2008).mkv").stat().st_size == 1000
    assert res["status"] == "organized"
    assert not (env.vs / "downloading" / job_id).exists()  # empty staging pruned
    job = env.jobs.get(job_id)
    assert job["organize_plan"]["planned_by"] == "sub-mouse" and job["dest"].startswith("VideoStation/Movie/")

    await env.pipeline.ingest(job_id, caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(job_id)
    assert job["status"] == "done", job["events"]
    assert env.jf_fake.refreshed == [LIB_IDS["Movie"]]
    result = job["ingest"]["result"]
    assert result["tmdb_matched"] is True and result["identified"] is True

    events = env.audit_events()
    kinds = [e["event"] for e in events]
    assert kinds == ["media_download", "downloaded", "media_organize", "media_ingest", "ingested"]
    assert all(e.get("caller") == "sub-mouse" for e in events)
    assert "s3cret" not in (env.state / "audit.jsonl").read_text()


async def test_dir_mismatch_is_removed(env):
    env.aria2_fake.dir_override = "/downloads"
    with pytest.raises(MediaMCPError, match="instead of"):
        await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    assert "aria2.forceRemove" in env.aria2_fake.methods() and "aria2.unpause" not in env.aria2_fake.methods()
    [job] = env.jobs.all()
    assert job["status"] == "failed"


async def test_capacity_refused_creates_nothing(tmp_path):
    env = Env(tmp_path, space={"total": 10**13, "free": 10**12}, settings={"min_free_bytes": 500 * 1024**3, "min_free_percent": 5.0})
    env.source.sizes[URL] = 10**12  # 1 TB, free 1 TB, reserve 500 GB -> refused
    with pytest.raises(CapacityError, match="not enough NAS space"):
        await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    assert env.jobs.all() == []
    assert env.aria2_fake.calls == []
    assert env.audit_events()[-1]["outcome"] == "refused"


async def test_reservations_of_running_downloads_count(tmp_path):
    env = Env(tmp_path, space={"total": 10**6, "free": 3000})
    env.aria2_fake.complete_after = 10**6  # never finishes
    await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)  # reserves 1200
    await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)  # 1800 left -> ok
    with pytest.raises(CapacityError, match="reserved by running tasks"):
        await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)  # 600 left
    await env.pipeline.shutdown()


async def test_concurrency_limit(tmp_path):
    env = Env(tmp_path, settings={"max_active_downloads": 1})
    env.aria2_fake.complete_after = 10**6
    await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    with pytest.raises(CapacityError, match="too many active downloads"):
        await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await env.pipeline.shutdown()


async def test_unknown_size_refused(env):
    env.source.sizes[URL] = None
    with pytest.raises(MediaMCPError, match="size"):
        await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    assert env.jobs.all() == []


async def test_redirect_to_private_host_refused(env):
    with pytest.raises(MediaMCPError, match="not a public"):
        await env.pipeline.download(source="https://redirect.example.org/x.mkv", type="movie", name=BBB, dest_hint="", caller=MOUSE)


async def test_magnet_reserves_after_metadata(env):
    out = await env.pipeline.download(source=MAGNET, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    add = env.aria2_fake.params("aria2.addUri")[0]
    assert add[1]["pause-metadata"] == "true" and add[1]["pause"] == "true"
    assert out["size_bytes"] is None
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "downloaded", job["events"]
    assert job["reservation"]["size_bytes"] == 1000 and job["name"] == BBB  # the given name wins over the torrent name
    calls = env.aria2_fake.calls
    first_data_unpause = next(i for i, (m, p) in enumerate(calls) if m == "aria2.unpause" and p[0] == "0000000000000002")
    assert env.aria2_fake.methods().index("aria2.changeOption") < first_data_unpause
    assert "tr=" not in job["source"]


async def test_magnet_too_big_is_refused_after_metadata(env):
    env.storage.free = 5000
    env.aria2_fake.files = [("movie.mkv", 10**9)]  # refused before anything is written
    out = await env.pipeline.download(source=MAGNET, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "not enough NAS space" in job["error"]
    assert not unpaused(env, "0000000000000002")
    assert env.aria2_fake.tasks["0000000000000002"]["status"] == "removed"


async def test_existing_movie_refused_before_download(env):
    (env.vs / "Movie" / "Big Buck Bunny (2008)").mkdir()
    with pytest.raises(ConflictError, match="already exists"):
        await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    assert env.jobs.all() == [] and env.aria2_fake.calls == []


async def test_organize_conflict_moves_nothing(env):
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    (env.vs / "Movie" / "Big Buck Bunny (2008) [tmdbid-10378]").mkdir()
    with pytest.raises(ConflictError, match="nothing was moved"):
        await env.pipeline.organize(out["job_id"], caller=MOUSE, title="Big Buck Bunny", year=2008, tmdb_id=10378)
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "downloaded"
    assert (env.vs / "downloading" / out["job_id"] / "bbb.mkv").exists()
    assert job["organize_plan"]["conflicts"]


async def test_dry_run_moves_nothing(env):
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    res = await env.pipeline.organize(out["job_id"], caller=MOUSE, title="Big Buck Bunny", year=2008, dry_run=True)
    assert res["dry_run"] is True
    assert res["plan"]["moves"][0]["to"] == "VideoStation/Movie/Big Buck Bunny (2008)/Big Buck Bunny (2008).mkv"
    assert env.jobs.get(out["job_id"])["status"] == "downloaded"
    assert (env.vs / "downloading" / out["job_id"] / "bbb.mkv").exists()


async def test_tv_episodes_and_subtitles(env):
    env.aria2_fake.files = [("Show.S01E01.1080p.mkv", 10), ("Show.S01E01.1080p.chs.srt", 1), ("Show.S01E02.1080p.mkv", 10),
                            ("readme.txt", 1)]
    (env.vs / "TV" / "Show (2020) [tmdbid-7]" / "Season 01").mkdir(parents=True)
    out = await env.pipeline.download(source=MAGNET, type="tv", name="Show", dest_hint="", caller=MOUSE)
    assert out["existing_series_folder"] == ["VideoStation/TV/Show (2020) [tmdbid-7]"]
    await env.pipeline.wait_idle()
    res = await env.pipeline.organize(out["job_id"], caller=MOUSE, title="Show", year=2020)
    season = env.vs / "TV" / "Show (2020) [tmdbid-7]" / "Season 01"
    assert sorted(os.listdir(season)) == ["Show S01E01.chs.srt", "Show S01E01.mkv", "Show S01E02.mkv"]
    assert res["plan"]["left_in_staging"] == ["readme.txt"]
    assert (env.vs / "downloading" / out["job_id"] / "readme.txt").exists()
    await env.pipeline.ingest(out["job_id"], caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "done", job["events"]
    assert all(e["numbers_match"] for e in job["ingest"]["result"]["episodes"])
    assert job["ingest"]["expected"][0]["path"].startswith(f"{JF_VS}/TV/")


async def test_ingest_timeout_keeps_files(env):
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    await env.pipeline.organize(out["job_id"], caller=MOUSE, title="Big Buck Bunny", year=2008)
    async def empty(*a, **k):
        return []

    env.pipeline._jellyfin.recent_items = empty
    started = await env.pipeline.ingest(out["job_id"], caller=MOUSE)
    assert started["next"] == NEXT_CHECK_INGEST  # M-995 R1 #2: check while ingesting, report + stop at organized
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "organized" and job["ingest"]["missing"]
    await asyncio.sleep(0.05)
    assert env.jobs.get(out["job_id"])["status"] == "organized"  # nothing retries by itself: the caller reports it


async def test_ingest_check_failure_records_the_reason(env):
    """M-995 review R2: when the check itself fails (Jellyfin answering 503 after the scan was requested) the job
    goes back to organized with ingest.error, so the caller can say why it is not confirmed and stop checking."""
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    await env.pipeline.organize(out["job_id"], caller=MOUSE, title="Big Buck Bunny", year=2008)

    async def unavailable(*a, **k):
        raise MediaMCPError("Jellyfin HTTP 503")

    env.pipeline._jellyfin.recent_items = unavailable
    started = await env.pipeline.ingest(out["job_id"], caller=MOUSE)
    assert started["status"] == "ingesting" and started["next"] == NEXT_CHECK_INGEST
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "organized" and "missing" not in job["ingest"] and "result" not in job["ingest"]
    assert "Jellyfin HTTP 503" in job["ingest"]["error"] and job["ingest"]["failed_at"]
    assert "Jellyfin HTTP 503" in job["events"][-1]["note"]
    assert job["ingest"]["library_id"] == LIB_IDS["Movie"]  # what was being checked stays recorded
    # a new media_ingest starts a fresh check: the old error does not stick to it
    del env.pipeline._jellyfin.recent_items  # Jellyfin answers again
    await env.pipeline.ingest(out["job_id"], caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "done" and "error" not in job["ingest"], job["events"]


async def test_game_goes_to_share(env):
    out = await env.pipeline.download(source=GAME_URL, type="game", name="", dest_hint="", caller=MOUSE)
    _, opts = metalink(env)
    assert opts["dir"] == f"/share/.media-mcp/downloading/{out['job_id']}"
    assert out["target"]["games"] == {"Some Game [0100ABCD12340000][v0].nsp": {"title_id": "0100ABCD12340000", "version": "0"}}
    await env.pipeline.wait_idle()
    res = await env.pipeline.organize(out["job_id"], caller=MOUSE, title="Some Game")
    assert res["status"] == "done" and "plan.games.kept_names" in res["next"]
    assert (env.share / "games" / "Some Game [0100ABCD12340000][v0].nsp").exists()  # M-1026
    assert list((env.share / "switch" / "games").iterdir()) == []


async def test_other_goes_to_category(env):
    out = await env.pipeline.download(source=TOOL_URL, type="other", name="", dest_hint="software/windows", caller=MOUSE)
    await env.pipeline.wait_idle()
    await env.pipeline.organize(out["job_id"], caller=MOUSE)
    assert (env.share / "software" / "windows" / "tool-setup.exe").exists()
    with pytest.raises(MediaMCPError, match="category"):
        await env.pipeline.download(source=URL, type="other", name="", dest_hint="software/../etc", caller=MOUSE)
    with pytest.raises(MediaMCPError, match="dest_hint is required"):
        await env.pipeline.download(source=TOOL_URL, type="other", name="", dest_hint="", caller=MOUSE)


async def test_cancel_removes_only_its_staging(env):
    env.aria2_fake.complete_after = 10**6
    (env.vs / "downloading" / "someone-else").mkdir()
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    staging = env.vs / "downloading" / out["job_id"]
    (staging / "partial.mkv").write_bytes(b"x")
    res = await env.pipeline.cancel(out["job_id"], caller=MOUSE)
    assert res["status"] == "cancelled"
    assert not staging.exists() and (env.vs / "downloading" / "someone-else").exists()
    assert "aria2.forceRemove" in env.aria2_fake.methods()
    assert env.audit_events()[-1]["event"] == "media_job_cancel"


async def test_cancel_after_organize_refused(env):
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    await env.pipeline.organize(out["job_id"], caller=MOUSE, title="Big Buck Bunny", year=2008)
    with pytest.raises(ConflictError, match="never deletes library files"):
        await env.pipeline.cancel(out["job_id"], caller=MOUSE)
    assert (env.vs / "Movie" / "Big Buck Bunny (2008)" / "Big Buck Bunny (2008).mkv").exists()


async def test_failed_move_is_rolled_back(env, monkeypatch):
    env.aria2_fake.files = [("Show.S01E01.mkv", 10), ("Show.S01E02.mkv", 10)]
    out = await env.pipeline.download(source=MAGNET, type="tv", name="Show", dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    real = env.storage.move_no_replace
    calls = {"n": 0}

    def flaky(root, src, dst):
        calls["n"] += 1
        if calls["n"] == 2:
            raise OSError("disk hiccup")
        return real(root, src, dst)

    monkeypatch.setattr(env.storage, "move_no_replace", flaky)
    with pytest.raises(MediaMCPError, match="rolled back"):
        await env.pipeline.organize(out["job_id"], caller=MOUSE, title="Show", year=2020)
    staging = env.vs / "downloading" / out["job_id"]
    assert sorted(os.listdir(staging)) == ["Show.S01E01.mkv", "Show.S01E02.mkv"]
    assert env.jobs.get(out["job_id"])["status"] == "downloaded"


async def test_resume_after_restart(env):
    env.aria2_fake.complete_after = 2
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await env.pipeline.shutdown()  # "restart": monitors gone
    stuck = env.jobs.create(type="movie", source="x", caller="sub-mouse")
    env.jobs.update(stuck["id"], status="organizing", backend="aria2")
    counts = await env.pipeline.resume()
    assert counts == {"monitors": 1, "ingests": 0, "failed": 1}
    await env.pipeline.wait_idle()
    assert env.jobs.get(out["job_id"])["status"] == "downloaded"
    assert env.jobs.get(stuck["id"])["status"] == "failed"


@pytest.mark.parametrize(
    "bad",
    [
        "http://localhost/x.mkv",
        "http://127.0.0.1/x.mkv",
        "http://10.0.0.5/x.mkv",
        "http://[::1]/x.mkv",
        "http://downloader.media.svc:6800/jsonrpc",
        "http://jellyfin.media.svc.cluster.local/x",
        "http://nas/x.mkv",
        "ftp://example.org/x.iso",
        "file:///etc/passwd",
        "https://user:pw@example.org/x.mkv",
        "https://pan.quark.cn/s/abc",
        "magnet:?xt=urn:btih:nothex",
        "https://example.org/a b.mkv",
        "",
    ],
)
def test_bad_sources(bad):
    with pytest.raises(MediaMCPError):
        parse_source(bad)


def test_source_kinds_and_redaction():
    assert parse_source(URL).kind == "http"
    assert parse_source("https://example.org/x.torrent?k=v").kind == "bittorrent"
    assert parse_source(MAGNET).kind == "bittorrent"
    assert redact_source("https://example.org:8443/a.mkv?sig=abc#f") == "https://example.org:8443/a.mkv?<redacted>"
    assert redact_source(MAGNET) == "magnet:?xt=urn:btih:" + "a" * 40 + "&dn=Big%20Buck%20Bunny"
    with pytest.raises(MediaMCPError):
        parse_source("https://files.home.example/x.mkv", ("home.example",))


async def test_invalid_source_refusal_is_audited(env):
    with pytest.raises(MediaMCPError):
        await env.pipeline.download(source="http://10.0.0.5/x.mkv?key=s3cret", type="movie", name=BBB, dest_hint="", caller=MOUSE)
    last = env.audit_events()[-1]
    assert last["outcome"] == "refused" and last["caller"] == "sub-mouse"
    assert last["source"] == "http://10.0.0.5/x.mkv?<redacted>"


# ---- review R1 (M-864) ----


async def test_downloads_refused_without_egress_confirmation(tmp_path):
    env = Env(tmp_path, settings={"downloader_egress_isolated": False})
    with pytest.raises(MediaMCPError, match="egress"):
        await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    assert env.jobs.all() == [] and env.aria2_fake.calls == [] and env.source.requests == []


async def test_movie_requires_name(env):
    with pytest.raises(MediaMCPError, match="name is required"):
        await env.pipeline.download(source=URL, type="movie", name="", dest_hint="", caller=MOUSE)
    assert env.jobs.all() == [] and env.aria2_fake.calls == []


async def test_aria2_gets_the_vetted_final_url(env):
    env.source.sizes[URL] = 1000
    await env.pipeline.download(source="https://hop.example.org/x", type="movie", name=BBB, dest_hint="", caller=MOUSE)
    xml, _ = metalink(env)
    assert "<url>https://media.example.org/files/bbb.mkv?sig=final</url>" in xml and "hop.example.org" not in xml
    await env.pipeline.shutdown()


async def test_torrent_duplicate_refused_after_metadata(env):
    (env.share / "switch" / "games" / "Old Name [0100ABCD12340000][v0].nsp").write_bytes(b"x")
    env.aria2_fake.files = [("Some Game [0100ABCD12340000][v0].nsp", 10)]
    out = await env.pipeline.download(source=MAGNET, type="game", name="", dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "already holds" in job["error"], job["events"]
    assert not unpaused(env, "0000000000000002")
    assert env.aria2_fake.tasks["0000000000000002"]["status"] == "removed"


async def test_download_bigger_but_fitting_is_rereserved(env):
    env.aria2_fake.enforce_size = False  # media-mcp's own check, not aria2's
    env.aria2_fake.http_actual = 2000
    env.aria2_fake.complete_after = 3
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "downloaded" and job["reservation"]["size_bytes"] == 2000


async def test_cancel_keeps_everything_when_stop_is_not_confirmed(env):
    env.aria2_fake.complete_after = 10**6
    env.aria2_fake.broken_after_remove = True
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    staging = env.vs / "downloading" / out["job_id"]
    with pytest.raises(MediaMCPError, match="did not confirm"):
        await env.pipeline.cancel(out["job_id"], caller=MOUSE)
    assert staging.exists()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "downloading" and job["cancel_requested"] is False
    await env.pipeline.shutdown()


async def test_cancel_and_organize_are_serialized(env):
    env.aria2_fake.files = [(f"Show.S01E{i:02d}.mkv", 10) for i in range(1, 6)]
    out = await env.pipeline.download(source=MAGNET, type="tv", name="Show", dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    job_id = out["job_id"]
    results = await asyncio.gather(
        env.pipeline.organize(job_id, caller=MOUSE, title="Show", year=2020),
        env.pipeline.cancel(job_id, caller=MOUSE),
        return_exceptions=True,
    )
    errors = [r for r in results if isinstance(r, Exception)]
    assert len(errors) == 1 and isinstance(errors[0], ConflictError), results
    job = env.jobs.get(job_id)
    season = env.vs / "TV" / "Show (2020)" / "Season 01"
    if job["status"] == "organized":
        assert len(os.listdir(season)) == 5
    else:
        assert job["status"] == "cancelled" and not season.exists()
        assert not (env.vs / "downloading" / job_id).exists()


# ---- review R2 (M-864) ----

# R2 #1: write-time cap for direct links, and a download finishing between two polls


async def test_direct_link_size_is_capped_by_aria2(env):
    env.aria2_fake.http_actual = 10_000  # the probe said 1000; aria2 knows 1000 from the Metalink
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "Size mismatch" in job["error"], job["events"]
    assert os.listdir(env.vs / "downloading" / out["job_id"]) == []


async def test_overrun_while_downloading_is_stopped_and_cleaned(tmp_path):
    env = Env(tmp_path, space={"total": 10**6, "free": 5000})
    env.aria2_fake.enforce_size = False  # if aria2 did not cap it, media-mcp still does
    env.aria2_fake.http_actual = 10_000
    env.aria2_fake.complete_after = 10**6
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    staging = env.vs / "downloading" / out["job_id"]
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "grew to" in job["error"] and "staging dir removed" in job["error"]
    assert not staging.exists()
    assert env.aria2_fake.tasks["0000000000000001"]["status"] == "removed"


async def test_overrun_finished_before_the_first_poll_is_caught(tmp_path):
    env = Env(tmp_path, space={"total": 10**6, "free": 5000})
    env.aria2_fake.enforce_size = False
    env.aria2_fake.http_actual = 10_000
    env.aria2_fake.complete_after = 1  # the very first tellStatus already says complete
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    env.storage.free = 1000  # the 10 000 bytes are on disk now
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "finished at" in job["error"] and "staging dir removed" in job["error"]
    assert not (env.vs / "downloading" / out["job_id"]).exists()


# R2 #2: a job whose stop is not confirmed keeps its reservation and slot


async def test_overrun_with_unconfirmed_stop_keeps_reservation_and_slot(tmp_path):
    env = Env(tmp_path, space={"total": 10**6, "free": 5000}, settings={"max_active_downloads": 1})
    env.aria2_fake.enforce_size = False
    env.aria2_fake.http_actual = 10_000
    env.aria2_fake.complete_after = 10**6
    env.aria2_fake.broken_after_remove = True
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    job = await wait_for(lambda: (j := env.jobs.get(out["job_id"])).get("stopping") and j)
    assert job["status"] == "downloading" and job["reservation"]["bytes"] == 1200
    assert "grew to" in job["stopping"]["reason"] and job["stopping"]["clean"] is True
    assert (env.vs / "downloading" / out["job_id"]).exists()
    with pytest.raises(CapacityError, match="too many active downloads"):
        await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    # aria2 answers again: the monitor confirms the stop, and only then cleans and gives up the slot
    env.aria2_fake.broken_after_remove = False
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and job["stopping"] is None and "staging dir removed" in job["error"]
    assert not (env.vs / "downloading" / out["job_id"]).exists()


# R2 #3: submission, gid hand-over and cancel are serialized; a lost add answer is recovered by dir


async def test_cancel_waits_for_the_submission(env):
    env.aria2_fake.complete_after = 10**6
    gate = asyncio.Event()
    real = env.pipeline._aria2.add_metalink

    async def slow(*args, **kwargs):
        await gate.wait()
        return await real(*args, **kwargs)

    env.pipeline._aria2.add_metalink = slow
    dl = asyncio.create_task(env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE))
    [job] = await wait_for(lambda: env.jobs.all())
    assert job["aria2"]["phase"] == "submitting"
    cancel = asyncio.create_task(env.pipeline.cancel(job["id"], caller=MOUSE))
    await asyncio.sleep(0.05)
    assert not cancel.done()  # waits for the job lock the submission holds
    gate.set()
    out = await dl
    res = await cancel
    assert out["job_id"] == job["id"] and res["status"] == "cancelled"
    assert env.aria2_fake.tasks["0000000000000001"]["status"] == "removed"
    assert not (env.vs / "downloading" / job["id"]).exists()
    await env.pipeline.wait_idle()
    assert env.jobs.get(job["id"])["status"] == "cancelled"


async def test_lost_add_answer_is_found_by_staging_dir(env):
    env.aria2_fake.lost_response = True  # aria2 takes the task, the answer never arrives
    with pytest.raises(MediaMCPError, match="did not confirm the submission"):
        await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    [job] = env.jobs.all()
    assert job["status"] == "failed"
    assert env.aria2_fake.tasks["0000000000000001"]["status"] == "removed"
    assert "aria2.unpause" not in env.aria2_fake.methods()
    assert env.audit_events()[-1]["outcome"] == "failed"


async def test_lost_add_answer_without_listing_keeps_the_slot(tmp_path):
    env = Env(tmp_path, settings={"max_active_downloads": 1})
    env.aria2_fake.lost_response = True
    env.aria2_fake.broken_listing = True
    with pytest.raises(MediaMCPError, match="keeps its space reservation"):
        await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    [job] = env.jobs.all()
    assert job["status"] == "queued" and job["stopping"]["lookup"] is True
    with pytest.raises(CapacityError, match="too many active downloads"):
        await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    env.aria2_fake.broken_listing = False
    await env.pipeline.wait_idle()
    job = env.jobs.get(job["id"])
    assert job["status"] == "failed" and job["stopping"] is None
    assert env.aria2_fake.tasks["0000000000000001"]["status"] == "removed"


async def test_torrent_file_is_fetched_and_held_until_reserved(env):
    env.source.bodies[TORRENT_URL] = TORRENT
    env.pipeline._spawn = lambda *a: None  # look at the job before its monitor runs
    out = await env.pipeline.download(source=TORRENT_URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    [add] = env.aria2_fake.params("aria2.addTorrent")
    assert base64.b64decode(add[0]) == TORRENT and add[2]["pause"] == "true"
    assert "aria2.addUri" not in env.aria2_fake.methods() and "aria2.unpause" not in env.aria2_fake.methods()
    job = env.jobs.get(out["job_id"])
    assert job["aria2"]["phase"] == "torrent" and job["reservation"] is None
    # downloader_resume cannot start it behind media-mcp's back
    with pytest.raises(ConflictError, match="not cleared"):
        await env.pipeline.check_unpause_allowed("0000000000000001")
    await env.pipeline._monitor(out["job_id"])
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "downloaded" and job["reservation"]["size_bytes"] == 1000
    assert job["aria2"]["unpaused"] is True


async def test_torrent_file_size_is_capped(env, monkeypatch):
    monkeypatch.setattr(pipeline_module, "TORRENT_MAX_BYTES", 10)
    env.source.bodies[TORRENT_URL] = TORRENT
    with pytest.raises(MediaMCPError, match="larger than"):
        await env.pipeline.download(source=TORRENT_URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    env.source.bodies[TORRENT_URL] = b"<html>"
    with pytest.raises(MediaMCPError, match="did not return a .torrent"):
        await env.pipeline.download(source=TORRENT_URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    assert env.jobs.all() == [] and env.aria2_fake.calls == []


async def test_resume_refused_for_leftovers_of_failed_jobs(env):
    env.storage.free = 5000
    env.aria2_fake.files = [("movie.mkv", 10**9)]  # refused before anything is written
    out = await env.pipeline.download(source=MAGNET, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    assert env.jobs.get(out["job_id"])["status"] == "failed"
    with pytest.raises(ConflictError, match="not cleared"):
        await env.pipeline.check_unpause_allowed("0000000000000002")


# R2 #4: the identity checked before download is the one organize uses


async def test_organize_keeps_the_title_checked_at_download(env):
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    with pytest.raises(ConflictError, match="fixed at download time"):
        await env.pipeline.organize(out["job_id"], caller=MOUSE, title="Elephants Dream", year=2006)
    with pytest.raises(ConflictError, match="year 2009 differs"):
        await env.pipeline.organize(out["job_id"], caller=MOUSE, title="big buck bunny", year=2009)
    assert env.jobs.get(out["job_id"])["status"] == "downloaded"
    assert (env.vs / "downloading" / out["job_id"] / "bbb.mkv").exists()
    await env.pipeline.organize(out["job_id"], caller=MOUSE, tmdb_id=10378)  # title / year from the download
    assert (env.vs / "Movie" / "Big Buck Bunny (2008) [tmdbid-10378]" / "Big Buck Bunny (2008).mkv").exists()


async def test_existing_episode_refused_before_download(env):
    season = env.vs / "TV" / "Show (2020)" / "Season 01"
    season.mkdir(parents=True)
    (season / "Show S01E02.mkv").write_bytes(b"x")
    ep_url = "https://media.example.org/files/Show.S01E02.1080p.mkv"
    env.source.sizes[ep_url] = 10
    with pytest.raises(ConflictError, match="Show S01E02.mkv already exists"):
        await env.pipeline.download(source=ep_url, type="tv", name="Show", dest_hint="", caller=MOUSE)
    with pytest.raises(MediaMCPError, match="name is required"):
        await env.pipeline.download(source=ep_url, type="tv", name="", dest_hint="", caller=MOUSE)
    assert env.jobs.all() == [] and env.aria2_fake.calls == []


async def test_existing_episode_refused_after_torrent_metadata(env):
    season = env.vs / "Anime" / "Show (2020)" / "Season 01"
    season.mkdir(parents=True)
    (season / "Show S01E02.mkv").write_bytes(b"x")
    env.aria2_fake.files = [("[Group] Show - 01.mkv", 10), ("[Group] Show - 02.mkv", 10)]
    out = await env.pipeline.download(source=MAGNET, type="anime", name="Show (2020)", dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "Show S01E02.mkv already exists" in job["error"], job["events"]
    assert not unpaused(env, "0000000000000002")


async def test_other_category_is_fixed_at_download(env):
    out = await env.pipeline.download(source=TOOL_URL, type="other", name="", dest_hint="software/windows", caller=MOUSE)
    await env.pipeline.wait_idle()
    with pytest.raises(ConflictError, match="differs"):
        await env.pipeline.organize(out["job_id"], caller=MOUSE, category="os-images/linux")
    await env.pipeline.organize(out["job_id"], caller=MOUSE, category="software/windows")
    assert (env.share / "software" / "windows" / "tool-setup.exe").exists()


async def test_game_without_a_title_id_keeps_its_name(env):
    env.source.sizes["https://g.example.org/game.nsp"] = 10
    out = await env.pipeline.download(source="https://g.example.org/game.nsp", type="game", name="", dest_hint="", caller=MOUSE)
    assert "TitleID" in out["games"]["kept_names"][0]["reason"] and out["target"]["games"] == {}
    await env.pipeline.wait_idle()
    res = await env.pipeline.organize(out["job_id"], caller=MOUSE)
    assert res["plan"]["games"]["kept_names"][0]["to"] == "share/games/game.nsp"
    assert (env.share / "games" / "game.nsp").stat().st_size == 10
    # the same file again: there already, before anything is downloaded
    with pytest.raises(ConflictError, match="share/games/game.nsp already exists"):
        await env.pipeline.download(source="https://g.example.org/game.nsp", type="game", name="", dest_hint="", caller=MOUSE)


def downloaded_game(env, n):
    """A finished download of one game, not organized yet."""
    job_id = env.jobs.create(type="game", source="https://g.example.org/x.nsp", caller="sub-mouse")["id"]
    staging = env.share / ".media-mcp" / "downloading" / job_id
    staging.mkdir(parents=True)
    (staging / f"Game {n} [0100ABCD1234{n}000][v0].nsp").write_bytes(b"x" * 10)
    env.jobs.update(job_id, status="downloaded", backend="aria2",
                    staging={"root": "share", "path": f".media-mcp/downloading/{job_id}"})
    return job_id


def slow(monkeypatch, target, name, seconds):
    real = getattr(target, name)

    def wrapper(*args, **kw):
        time.sleep(seconds)
        return real(*args, **kw)

    monkeypatch.setattr(target, name, wrapper)


async def test_waiting_for_other_organize_calls_counts_for_the_time_of_a_call(env, monkeypatch):
    """Review R4: three calls at once, each looks through the games folders; the third would be answered too late."""
    jobs = [downloaded_game(env, n) for n in (2, 4, 6)]
    slow(monkeypatch, pipeline_module, "game_library", 0.6)
    monkeypatch.setattr(callwatch, "CALL_LIMIT", 1.7)
    began = time.monotonic()
    out = await asyncio.gather(*(env.pipeline.organize(j, caller=MOUSE) for j in jobs), return_exceptions=True)
    assert time.monotonic() - began < 3
    assert [getattr(o, "get", lambda k: type(o).__name__)("status") for o in out] == ["done", "done", "CallTimeError"]
    assert sorted(p.name[:6] for p in (env.share / "games").iterdir()) == ["Game 2", "Game 4"]
    assert env.jobs.get(jobs[2])["status"] == "downloaded" and env.audit_events()[-1]["outcome"] == "refused"
    # by itself it is in time
    assert (await env.pipeline.organize(jobs[2], caller=MOUSE))["status"] == "done"


async def test_organize_is_refused_when_the_time_is_over_right_before_the_move(env, monkeypatch):
    job_id = downloaded_game(env, 2)
    slow(monkeypatch, env.pipeline, "_conflicts", 0.6)
    monkeypatch.setattr(callwatch, "CALL_LIMIT", 0.3)
    with pytest.raises(CallTimeError, match="nothing was started, saved or moved"):
        await env.pipeline.organize(job_id, caller=MOUSE)
    await asyncio.sleep(0.5)  # the look at the targets ends in the background; nothing comes after it
    assert env.jobs.get(job_id)["status"] == "downloaded" and not (env.share / "games").exists()


async def test_moves_that_have_begun_are_not_stopped(env, monkeypatch):
    job_id = downloaded_game(env, 2)
    slow(monkeypatch, env.pipeline, "_execute", 1.2)
    monkeypatch.setattr(callwatch, "CALL_LIMIT", 0.8)
    assert (await env.pipeline.organize(job_id, caller=MOUSE))["status"] == "done"
    assert len(list((env.share / "games").iterdir())) == 1


@pytest.mark.parametrize("call", ["organize", "download"])
async def test_a_hanging_read_of_the_job_records_does_not_hold_up_the_answer(env, monkeypatch, call):
    """Review R5 #1: a thread cannot be stopped, but the call does not wait for it."""
    go_on = threading.Event()
    job_id = downloaded_game(env, 2)
    target, name = (env.jobs, "get") if call == "organize" else (env.pipeline.quota, "check")
    real = getattr(target, name)
    monkeypatch.setattr(target, name, lambda *a, **kw: (go_on.wait(20), real(*a, **kw))[1])
    monkeypatch.setattr(callwatch, "CALL_LIMIT", 0.4)
    monkeypatch.setattr(pipeline_module, "DOWNLOAD_ACCEPT", 0.4)
    began = time.monotonic()
    try:
        with pytest.raises(CallTimeError):
            if call == "organize":
                await env.pipeline.organize(job_id, caller=MOUSE)
            else:
                await env.pipeline.download(source=GAME_URL, type="game", name="", dest_hint="", caller=MOUSE)
        assert time.monotonic() - began < 2
    finally:
        go_on.set()
    await asyncio.sleep(0.2)
    assert [j["status"] for j in env.jobs.all()] == ["downloaded"] and env.aria2_fake.calls == []
    assert not (env.share / "games").exists() and not env.pipeline._organize_lock.locked()


async def test_refusals_at_the_same_time_do_not_wait_for_a_hanging_audit_file(env, monkeypatch):
    """Review R6 #1: the NAS that made the calls late hangs for the audit log, too. None of them waits for it, one thread
    keeps the lines, and they are written in their order once the NAS answers."""
    jobs = [downloaded_game(env, n) for n in (0, 2, 4, 6, 8)]
    monkeypatch.setattr(callwatch, "CALL_LIMIT", 0.4)
    flush_all()
    await asyncio.sleep(0.05)  # writers of other tests have ended
    began = time.monotonic()
    with env.audit._lock:  # the file hangs
        async with env.pipeline._organize_lock:  # everybody waits for another call
            out = await asyncio.gather(*(env.pipeline.organize(j, caller=MOUSE) for j in jobs), return_exceptions=True)
        assert [type(o) for o in out] == [CallTimeError] * 5 and time.monotonic() - began < 1.5
        assert len([t for t in threading.enumerate() if t.name == "media-mcp-audit"]) == 1
    lines = env.audit_events()
    assert [(e["event"], e["outcome"]) for e in lines] == [("media_organize", "refused")] * 5
    assert {e["job_id"] for e in lines} == set(jobs) and env.audit._writer is None


def test_waiting_audit_lines_are_limited_and_the_missing_ones_counted(env, monkeypatch, caplog):
    monkeypatch.setattr(audit_module, "MAX_WAITING", 3)
    with caplog.at_level("INFO", logger="media_mcp.audit"), env.audit._lock:
        for n in range(8):
            env.audit.write(event="x", n=n)
    assert [e.get("n", e.get("count")) for e in env.audit_events()] == [0, 1, 2, 5]
    assert env.audit_events()[-1]["event"] == "audit_lines_missing"
    assert all(f'"n": {n}' in caplog.text for n in range(8))  # every line is in the log


async def test_accepted_work_that_takes_too_long_is_answered_with_its_job_id(env, monkeypatch):
    """Review R6 #2: the move began in time, the NAS takes longer than the caller waits."""
    job_id = downloaded_game(env, 2)
    slow(monkeypatch, env.pipeline, "_execute", 1.0)
    monkeypatch.setattr(callwatch, "CALL_LIMIT", 0.4)
    monkeypatch.setattr(callwatch, "ANSWER_LIMIT", 0.5)
    began = time.monotonic()
    out = await env.pipeline.organize(job_id, caller=MOUSE)
    assert time.monotonic() - began < 0.9
    assert (out["job_id"], out["status"], out["still_running"]) == (job_id, "accepted", True)
    assert "do not call this again" in out["next"] and env.jobs.get(job_id)["status"] == "organizing"
    await asyncio.sleep(1.0)
    assert env.jobs.get(job_id)["status"] == "done" and len(list((env.share / "games").iterdir())) == 1
    assert [(e["event"], e["outcome"]) for e in env.audit_events()] == [("media_organize", "moved")]


async def test_a_download_accepted_too_late_for_an_answer_goes_on(env, monkeypatch):
    real = env.pipeline._submit

    async def slow_submit(*args):
        await asyncio.sleep(0.6)
        return await real(*args)

    monkeypatch.setattr(env.pipeline, "_submit", slow_submit)
    monkeypatch.setattr(callwatch, "ANSWER_LIMIT", 0.3)
    out = await env.pipeline.download(source=GAME_URL, type="game", name="", dest_hint="", caller=MOUSE)
    assert out["status"] == "accepted" and env.jobs.get(out["job_id"])["status"] == "queued"
    await asyncio.sleep(0.6)
    await env.pipeline.wait_idle()
    assert env.jobs.get(out["job_id"])["status"] == "downloaded"
    assert [e["outcome"] for e in env.audit_events() if e["event"] == "media_download"] == ["accepted"]


async def test_a_cancelled_request_does_not_leave_an_accepted_download_or_move_half_done(env, monkeypatch):
    """Review R5 #2, for the other two calls that share the time limit."""
    for name, step in (("download", "_submit"), ("organize", "_execute")):
        reached = threading.Event()
        real = getattr(env.pipeline, step)
        if step == "_submit":
            async def slow_step(*args):
                reached.set()
                await asyncio.sleep(0.3)
                return await real(*args)
        else:
            def slow_step(*args):
                reached.set()
                time.sleep(0.3)
                return real(*args)
        monkeypatch.setattr(env.pipeline, step, slow_step)
        work = (env.pipeline.download(source=GAME_URL, type="game", name="", dest_hint="", caller=MOUSE) if name == "download"
                else env.pipeline.organize(env.jobs.all()[0]["id"], caller=MOUSE))
        call = asyncio.create_task(work)
        await asyncio.to_thread(reached.wait, 5)
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
        await asyncio.sleep(0.6)
        await env.pipeline.wait_idle()
        assert [j["status"] for j in env.jobs.all()] == ["downloaded" if name == "download" else "done"]
    assert len(list((env.share / "games").iterdir())) == 1


@pytest.mark.parametrize("step", ["games folders", "pool lock"])
async def test_a_download_is_accepted_in_time_or_not_at_all(env, monkeypatch, step):
    monkeypatch.setattr(pipeline_module, "DOWNLOAD_ACCEPT", 0.4)
    if step == "games folders":
        slow(monkeypatch, pipeline_module, "game_library", 0.8)
    else:
        env.guard.lock.acquire()
    try:
        with pytest.raises(CallTimeError):
            await env.pipeline.download(source=GAME_URL, type="game", name="", dest_hint="", caller=MOUSE)
    finally:
        if step == "pool lock":
            env.guard.lock.release()
    await asyncio.sleep(0.6)
    assert env.jobs.all() == [] and env.aria2_fake.calls == [] and env.audit_events()[-1]["outcome"] == "refused"


@pytest.mark.parametrize("source", [GAME_URL, MAGNET])
async def test_a_game_is_not_downloaded_when_the_games_folders_cannot_be_read(tmp_path, source):
    env = Env(tmp_path, settings={"games_check_timeout": 1e-9})
    (env.share / "switch" / "games" / "Old Name [0100ABCD12340000][v0].nsp").write_bytes(b"x")
    env.aria2_fake.files = [("Some Game [0100ABCD12340000][v0].nsp", 10)]
    if source == GAME_URL:
        with pytest.raises(MediaMCPError, match="cannot tell whether"):
            await env.pipeline.download(source=source, type="game", name="", dest_hint="", caller=MOUSE)
        assert env.jobs.all() == []
        return
    out = await env.pipeline.download(source=source, type="game", name="", dest_hint="", caller=MOUSE)  # files not known yet
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "cannot tell whether" in job["error"], job["events"]
    assert not unpaused(env, "0000000000000002")


async def test_magnet_with_a_game_records_how_it_will_be_named(env):
    env.aria2_fake.files = [("Pack/Some Game [0100ABCD12340000][v0].nsp", 10), ("Pack/dlc.nsp", 5)]
    out = await env.pipeline.download(source=MAGNET, type="game", name="", dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "downloaded", job["events"]
    assert [k["to"] for k in job["games"]["kept_names"]] == ["share/games/Pack/dlc.nsp"]
    assert list(job["target"]["games"]) == ["Pack/Some Game [0100ABCD12340000][v0].nsp"]


async def test_game_title_id_must_match_the_checked_one(env):
    out = await env.pipeline.download(source=GAME_URL, type="game", name="", dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    with pytest.raises(ConflictError, match="checked for duplicates as"):
        await env.pipeline.organize(out["job_id"], caller=MOUSE, title_id="0100ABCD12340800")
    assert env.jobs.get(out["job_id"])["status"] == "downloaded"


async def test_aria2_metadata_copy_is_not_library_content(env):
    out = await env.pipeline.download(source=TOOL_URL, type="other", name="", dest_hint="software/windows", caller=MOUSE)
    await env.pipeline.wait_idle()
    staging = env.vs.parent / "share" / ".media-mcp" / "downloading" / out["job_id"]
    (staging / ("ab" * 20 + ".meta4")).write_bytes(b"<metalink/>")
    res = await env.pipeline.organize(out["job_id"], caller=MOUSE)
    assert [m["to"] for m in res["plan"]["moves"]] == ["share/software/windows/tool-setup.exe"]
    assert (staging / ("ab" * 20 + ".meta4")).exists()


# ---- merged with S5 (M-865) ----


async def test_organize_a_quark_transfer_job(env):
    job = env.jobs.create(type="movie", source="https://pan.quark.cn/s/abc", caller="sub-mouse")
    staging = env.vs / "downloading" / job["id"]
    staging.mkdir()
    (staging / "film.mkv").write_bytes(b"x" * 10)
    env.jobs.update(job["id"], status="downloaded", backend="quark",
                    staging={"root": "VideoStation", "local_path": f"downloading/{job['id']}", "openlist_dir": "/local/x"})
    res = await env.pipeline.organize(job["id"], caller=MOUSE, title="Elephants Dream", year=2006)
    assert res["status"] == "organized"
    assert (env.vs / "Movie" / "Elephants Dream (2006)" / "Elephants Dream (2006).mkv").exists()
    assert not staging.exists()
    with pytest.raises(ConflictError, match="not a download job"):
        await env.pipeline.cancel(job["id"], caller=MOUSE)


async def test_quark_job_is_organized_with_the_confirmed_identity(env):
    """M-995 review R1 #1: a Quark job has no name, so the tool text tells the caller to pass the confirmed
    title / year to the dry run and the real organize; without them nothing is planned or moved."""
    job = env.jobs.create(type="movie", source="https://pan.quark.cn/s/abc", caller="sub-mouse")
    staging = env.vs / "downloading" / job["id"]
    staging.mkdir()
    (staging / "film.mkv").write_bytes(b"x" * 10)
    env.jobs.update(job["id"], status="downloaded", backend="quark",
                    staging={"root": "VideoStation", "local_path": f"downloading/{job['id']}", "openlist_dir": "/local/x"})
    with pytest.raises(MediaMCPError, match="title is required"):
        await env.pipeline.organize(job["id"], caller=MOUSE, dry_run=True)
    assert (staging / "film.mkv").exists() and env.jobs.get(job["id"])["status"] == "downloaded"
    confirmed = {"title": "Elephants Dream", "year": 2006}
    plan = await env.pipeline.organize(job["id"], caller=MOUSE, dry_run=True, **confirmed)
    assert (staging / "film.mkv").exists() and env.jobs.get(job["id"])["status"] == "downloaded"
    res = await env.pipeline.organize(job["id"], caller=MOUSE, **confirmed)
    assert res["status"] == "organized" and res["plan"]["moves"] == plan["plan"]["moves"]
    assert (env.vs / "Movie" / "Elephants Dream (2006)" / "Elephants Dream (2006).mkv").exists()


async def test_failed_quark_cleanup_does_not_stop_organize_and_ingest(env, monkeypatch):
    """M-994: the Quark folder could not be deleted (here: Quark refuses the delete) -- the transfer is still
    downloaded, and organize / ingest run to done as before; the failure is only recorded and reported."""
    import quark_fakes
    from quark_fakes import FakeOpenList, FakeQuark, err, open_auth, write_tokens

    from media_mcp.openlist import OpenListClient
    from media_mcp.quark import QuarkClient
    from media_mcp.quark_transfer import QuarkTransfer

    monkeypatch.setattr(quark_fakes, "SHARE_ROOT", [
        {"fid": "f-a", "file_name": "film.mkv", "dir": False, "size": 100, "share_fid_token": "t-a"},
    ])
    fake = FakeQuark()
    fake.delete_error = err(31001, "require login")
    openlist = FakeOpenList(str(env.vs), quark=fake, write_files={"film.mkv": 100})
    settings = Settings(**{**env.settings.__dict__, "copy_poll_interval": 0.001, "copy_stall_timeout": 0.2})
    transfer = QuarkTransfer(
        settings,
        quark=QuarkClient(open_auth(write_tokens(env.state), fake), poll_interval=0, task_timeout=5,
                          transport=httpx.MockTransport(fake.handler)),
        openlist=OpenListClient("http://ol", token="tok", transport=httpx.MockTransport(openlist.handler)),
        storage=env.storage,
        jobs=env.jobs,
        capacity_lock=env.guard.lock,
        audit=env.audit,
    )
    job = await transfer.start("https://pan.quark.cn/s/abc123", "movie", caller="sub-mouse")
    out = await transfer.run(job["id"])
    assert out["status"] == "downloaded" and out["error"] == ""
    assert out["quark_cleanup"]["status"] == "failed" and out["quark_cleanup"]["reason"]
    assert f"/media-mcp/{job['id']}" in fake.dirs  # kept in the drive

    res = await env.pipeline.organize(job["id"], caller=MOUSE, title="Elephants Dream", year=2006)
    assert res["status"] == "organized"
    await env.pipeline.ingest(job["id"], caller=MOUSE)
    await env.pipeline.wait_idle()
    done = env.jobs.get(job["id"])
    assert done["status"] == "done", done["events"]
    assert (env.vs / "Movie" / "Elephants Dream (2006)" / "Elephants Dream (2006).mkv").stat().st_size == 100
    assert done["quark_cleanup"]["status"] == "failed"  # still reported on the job

    # review R1 #2: the retry checks the NAS copy where organize put it (the library), then deletes
    fake.delete_error = None
    res = await transfer.retry_cleanup(job["id"], caller="sub-mouse")
    assert res["quark_cleanup"]["status"] == "done" and fake.trash == [f"/media-mcp/{job['id']}"]
    assert env.jobs.get(job["id"])["status"] == "done"
    events = [e for e in env.audit_events() if e["event"] == "quark_cleanup"]
    assert [(e["outcome"], e["trigger"], e["job_id"]) for e in events] == [
        ("failed", "auto", job["id"]), ("done", "retry", job["id"])]


# ---- review R3 ----

# R3 #1: a restart between recording the gid and checking the dir never lets the task start unchecked


async def _restart_before_dir_check(env, source):
    """Run download until the gid is recorded, then "crash" before the dir check finishes."""
    real = env.pipeline._assert_dir
    hang = asyncio.Event()

    async def stuck(*args, **kwargs):
        await hang.wait()

    env.pipeline._assert_dir = stuck
    dl = asyncio.create_task(env.pipeline.download(source=source, type="movie", name=BBB, dest_hint="", caller=MOUSE))
    job = await wait_for(lambda: next((j for j in env.jobs.all() if (j.get("aria2") or {}).get("gid")), None))
    work = [*callwatch._unwatched]
    for task in (dl, *work):  # the process dies here: not only the request, its work as well
        task.cancel()
    await asyncio.gather(dl, *work, return_exceptions=True)
    await env.pipeline.shutdown()
    env.pipeline._assert_dir = real
    job = env.jobs.get(job["id"])
    assert job["aria2"]["dir_ok"] is False and job["aria2"]["unpaused"] is False
    return job


async def test_restart_before_dir_check_with_wrong_dir_never_unpauses(env):
    env.aria2_fake.dir_override = "/downloads"  # aria2 ignored the dir media-mcp asked for
    job = await _restart_before_dir_check(env, URL)
    await env.pipeline.resume()
    await env.pipeline.wait_idle()
    job = env.jobs.get(job["id"])
    assert job["status"] == "failed" and "instead of" in job["error"], job["events"]
    assert "aria2.unpause" not in env.aria2_fake.methods()
    assert env.aria2_fake.tasks["0000000000000001"]["status"] == "removed"


async def test_restart_before_dir_check_checks_then_continues(env):
    job = await _restart_before_dir_check(env, URL)
    with pytest.raises(ConflictError, match="not cleared"):  # downloader_resume cannot skip the check either
        await env.pipeline.check_unpause_allowed(job["aria2"]["gid"])
    calls_before = len(env.aria2_fake.calls)
    await env.pipeline.resume()
    await env.pipeline.wait_idle()
    job = env.jobs.get(job["id"])
    assert job["status"] == "downloaded", job["events"]
    after = [m for m, _ in env.aria2_fake.calls[calls_before:]]
    assert after.index("aria2.getOption") < after.index("aria2.unpause")
    assert job["aria2"]["dir_ok"] is True


# R3 #2: after a monitor error the stop is retried until aria2 confirms it


async def test_monitor_error_keeps_retrying_the_stop(tmp_path):
    env = Env(tmp_path, settings={"max_active_downloads": 1})

    def broken_tree(*args, **kwargs):
        raise OSError("NAS hiccup")

    env.storage.tree = broken_tree  # reading the staging dir fails once the download is complete
    env.aria2_fake.broken_after_remove = True  # and aria2 cannot confirm the stop either
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    job = await wait_for(lambda: (j := env.jobs.get(out["job_id"])).get("stopping") and j)
    assert job["status"] == "downloading" and job["reservation"]["bytes"] == 1200
    assert job["stopping"]["reason"].startswith("monitor error")
    removes = len(env.aria2_fake.params("aria2.forceRemove"))
    await wait_for(lambda: len(env.aria2_fake.params("aria2.forceRemove")) > removes + 2)  # still trying
    assert env.jobs.get(out["job_id"])["status"] == "downloading"
    with pytest.raises(CapacityError, match="too many active downloads"):  # slot still held
        await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    env.aria2_fake.broken_after_remove = False
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and job["stopping"] is None and job["error"].startswith("monitor error")


# R3 #3: the duplicate check before download and organize number episodes by the same rule


async def test_organize_cannot_renumber_checked_episodes(env):
    season = env.vs / "TV" / "Show (2020)" / "Season 01"
    season.mkdir(parents=True)
    (season / "Show S01E01.mkv").write_bytes(b"old")
    ep_url = "https://media.example.org/files/Show.S01E02.1080p.mkv"
    env.source.sizes[ep_url] = 10
    out = await env.pipeline.download(source=ep_url, type="tv", name="Show", dest_hint="", caller=MOUSE)
    assert out["target"]["episodes"] == {"Show.S01E02.1080p.mkv": "S01E02"}
    await env.pipeline.wait_idle()
    job_id = out["job_id"]
    with pytest.raises(ConflictError, match="checked for duplicates as S01E02"):
        await env.pipeline.organize(job_id, caller=MOUSE, episode_overrides={"Show.S01E02.1080p.mkv": "S01E01"})
    with pytest.raises(ConflictError, match="season 2 differs"):
        await env.pipeline.organize(job_id, caller=MOUSE, season=2)
    assert (season / "Show S01E01.mkv").read_bytes() == b"old"
    assert env.jobs.get(job_id)["status"] == "downloaded"
    await env.pipeline.organize(job_id, caller=MOUSE, season=1)
    assert sorted(os.listdir(season)) == ["Show S01E01.mkv", "Show S01E02.mkv"]


async def test_download_season_is_the_rule_for_both_checks(env):
    s1 = env.vs / "Anime" / "Show (2020)" / "Season 01"
    s1.mkdir(parents=True)
    (s1 / "Show S01E05.mkv").write_bytes(b"old")
    env.aria2_fake.files = [("[Group] Show - 05.mkv", 10)]
    with pytest.raises(MediaMCPError, match="only applies to tv / anime"):
        await env.pipeline.download(source=MAGNET, type="movie", name=BBB, dest_hint="", caller=MOUSE, season=2)
    out = await env.pipeline.download(source=MAGNET, type="anime", name="Show (2020)", dest_hint="", caller=MOUSE, season=2)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "downloaded", job["events"]
    assert job["target"]["episodes"] == {"[Group] Show - 05.mkv": "S02E05"}
    with pytest.raises(ConflictError, match="season 1 differs"):
        await env.pipeline.organize(out["job_id"], caller=MOUSE, season=1)
    await env.pipeline.organize(out["job_id"], caller=MOUSE)
    assert (env.vs / "Anime" / "Show (2020)" / "Season 02" / "Show S02E05.mkv").exists()
    assert (s1 / "Show S01E05.mkv").read_bytes() == b"old"


async def test_unnumbered_episode_refused_when_the_series_exists(env):
    (env.vs / "TV" / "Show (2020)" / "Season 01").mkdir(parents=True)
    url = "https://media.example.org/files/Show.Special.mkv"
    env.source.sizes[url] = 10
    with pytest.raises(MediaMCPError, match="cannot tell the episode number"):
        await env.pipeline.download(source=url, type="tv", name="Show", dest_hint="", caller=MOUSE)
    assert env.jobs.all() == [] and env.aria2_fake.calls == []


async def test_two_files_with_the_same_episode_refused_before_data(env):
    env.aria2_fake.files = [("Show.S01E01.mkv", 10), ("Show.1x01.mkv", 10)]
    out = await env.pipeline.download(source=MAGNET, type="tv", name="Show", dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "would both become S01E01" in job["error"], job["events"]
    assert not unpaused(env, "0000000000000002")


async def test_unnumbered_episode_of_a_new_series_takes_an_override(env):
    env.aria2_fake.files = [("Show Special.mkv", 10)]
    out = await env.pipeline.download(source=MAGNET, type="tv", name="Show (2020)", dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "downloaded" and job["target"]["episodes"] == {"Show Special.mkv": None}
    with pytest.raises(MediaMCPError, match="cannot tell the episode number"):
        await env.pipeline.organize(out["job_id"], caller=MOUSE)
    await env.pipeline.organize(out["job_id"], caller=MOUSE, episode_overrides={"Show Special.mkv": "S00E01"})
    assert (env.vs / "TV" / "Show (2020)" / "Season 00" / "Show S00E01.mkv").exists()


# ---- review R4: the decision to stop is persisted before the stop RPC ----


def hang_force_remove(env):
    """forceRemove never answers (the Pod dies while waiting); returns a restore function."""
    calls = []

    async def hang(gid):
        calls.append(gid)
        await asyncio.Event().wait()

    env.pipeline._aria2.force_remove = hang
    return calls, lambda: delattr(env.pipeline._aria2, "force_remove")


async def test_restart_during_stop_rpc_resumes_the_stop_not_the_download(env):
    def broken_tree(*args, **kwargs):
        raise OSError("NAS hiccup")

    env.storage.tree = broken_tree  # the monitor errors once the download is complete
    calls, restore = hang_force_remove(env)
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await wait_for(lambda: calls)  # the stop RPC is in flight ...
    job = env.jobs.get(out["job_id"])
    # ... and the decision is already on record
    assert job["stopping"]["reason"].startswith("monitor error") and job["stopping"]["lookup"] is True
    await env.pipeline.shutdown()  # the Pod dies while waiting for aria2
    del env.storage.tree  # the NAS works again: a resumed *download* would now finish as downloaded
    restore()
    calls_before = len(env.aria2_fake.calls)
    await env.pipeline.resume()
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and job["error"].startswith("monitor error"), job["events"]
    assert job.get("downloaded") is None and job["stopping"] is None
    after = [m for m, _ in env.aria2_fake.calls[calls_before:]]
    assert "aria2.forceRemove" in after and "aria2.unpause" not in after


async def test_restart_during_stop_rpc_of_a_paused_task_never_unpauses_it(env):
    env.aria2_fake.complete_after = 10**6
    env.pipeline._spawn = lambda *a: None  # drive the monitor by hand
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    job_id = out["job_id"]
    gid = env.jobs.get(job_id)["aria2"]["gid"]
    # a paused task that the monitor would unpause on its next pass
    env.aria2_fake.tasks[gid]["status"] = "paused"
    env.jobs.update(job_id, aria2={**env.jobs.get(job_id)["aria2"], "unpaused": False})
    calls, restore = hang_force_remove(env)
    stop = asyncio.create_task(env.pipeline._abort(env.jobs.get(job_id), "decided to stop"))
    await wait_for(lambda: calls)
    stop.cancel()  # the Pod dies while waiting for aria2
    await asyncio.gather(stop, return_exceptions=True)
    restore()
    assert env.jobs.get(job_id)["stopping"]["reason"] == "decided to stop"
    with pytest.raises(ConflictError, match="not cleared"):
        await env.pipeline.check_unpause_allowed(gid)
    del env.pipeline._spawn
    await env.pipeline.resume()
    await env.pipeline.wait_idle()
    job = env.jobs.get(job_id)
    assert job["status"] == "failed" and job["error"].startswith("decided to stop"), job["events"]
    assert env.aria2_fake.params("aria2.unpause") == [[gid]]  # only the one at submission, never after the stop
    assert env.aria2_fake.tasks[gid]["status"] == "removed"


async def test_restart_during_cancel_finishes_as_a_stop(env):
    env.aria2_fake.complete_after = 10**6
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    job_id = out["job_id"]
    calls, restore = hang_force_remove(env)
    cancel = asyncio.create_task(env.pipeline.cancel(job_id, caller=MOUSE))
    await wait_for(lambda: calls)
    cancel.cancel()  # the Pod dies during the cancel
    await asyncio.gather(cancel, return_exceptions=True)
    await env.pipeline.shutdown()
    restore()
    assert env.jobs.get(job_id)["cancel_requested"] is True
    await env.pipeline.resume()
    await env.pipeline.wait_idle()
    job = env.jobs.get(job_id)
    assert job["status"] == "failed" and "cancel was interrupted" in job["error"], job["events"]
    assert env.aria2_fake.tasks["0000000000000001"]["status"] == "removed"
    assert not (env.vs / "downloading" / job_id).exists()


# ---- M-996: NAS index folders ----


def _nas_index(staging, name):
    d = staging / "@eaDir" / name
    d.mkdir(parents=True)
    (d / "SYNOINDEX_MEDIA_INFO").write_bytes(b"i" * 468)


async def test_nas_index_folder_is_not_moved_into_the_library(env):
    job = env.jobs.create(type="movie", source="https://pan.quark.cn/s/abc", caller="sub-mouse")
    staging = env.vs / "downloading" / job["id"]
    staging.mkdir()
    (staging / "film.mkv").write_bytes(b"x" * 10)
    _nas_index(staging, "film.mkv")
    env.jobs.update(job["id"], status="downloaded", backend="quark",
                    staging={"root": "VideoStation", "local_path": f"downloading/{job['id']}", "openlist_dir": "/local/x"})
    res = await env.pipeline.organize(job["id"], caller=MOUSE, title="Elephants Dream", year=2006)
    assert res["status"] == "organized"
    assert [m["from"] for m in res["plan"]["moves"]] == [f"VideoStation/downloading/{job['id']}/film.mkv"]
    assert res["plan"]["left_in_staging"] == []
    folder = env.vs / "Movie" / "Elephants Dream (2006)"
    assert [p.name for p in folder.iterdir()] == ["Elephants Dream (2006).mkv"]
    assert (staging / "@eaDir" / "film.mkv" / "SYNOINDEX_MEDIA_INFO").exists()  # left where the NAS put it


async def test_nas_index_folder_is_not_moved_with_other_downloads(env):
    out = await env.pipeline.download(source=TOOL_URL, type="other", name="", dest_hint="software/windows", caller=MOUSE)
    await env.pipeline.wait_idle()
    staging = env.share / ".media-mcp" / "downloading" / out["job_id"]
    _nas_index(staging, "tool-setup.exe")
    res = await env.pipeline.organize(out["job_id"], caller=MOUSE)
    assert [m["to"] for m in res["plan"]["moves"]] == ["share/software/windows/tool-setup.exe"]
    assert not (env.share / "software" / "windows" / "@eaDir").exists()
    assert (staging / "@eaDir" / "tool-setup.exe" / "SYNOINDEX_MEDIA_INFO").exists()
