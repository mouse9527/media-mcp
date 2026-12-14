import asyncio
import json
import os

import pytest
from s4_fakes import JF_VS, LIB_IDS, FakeAria2, FakeJellyfin, FakeSource, FakeStorage

from media_mcp.aria2 import Aria2Client
from media_mcp.audit import AuditLog
from media_mcp.auth import Caller
from media_mcp.capacity import CapacityGuard
from media_mcp.config import Settings
from media_mcp.errors import CapacityError, ConflictError, MediaMCPError
from media_mcp.jellyfin import JellyfinClient
from media_mcp.jobs import JobStore
from media_mcp.pipeline import Pipeline, parse_source, redact_source

MOUSE = Caller(sub="sub-mouse", label="mouse")
BBB = "Big Buck Bunny (2008)"
URL = "https://media.example.org/files/bbb.mkv"
MAGNET = "magnet:?xt=urn:btih:" + "a" * 40 + "&dn=Big+Buck+Bunny&tr=udp://tracker.example.org:80"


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
            reserve_min_bytes=0,
            reserve_percent=0.0,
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
        return [json.loads(line) for line in (self.state / "audit.jsonl").read_text().splitlines()]


@pytest.fixture
def env(tmp_path):
    return Env(tmp_path)


async def test_http_movie_end_to_end(env):
    out = await env.pipeline.download(source=URL + "?token=s3cret", type="movie", name=BBB, dest_hint="", caller=MOUSE)
    job_id = out["job_id"]
    assert out["status"] == "downloading" and out["size_bytes"] == 1000
    add = [p for m, p in env.aria2_fake.calls if m == "aria2.addUri"][0]
    assert add[1]["dir"] == f"/video-station/downloading/{job_id}"
    assert add[1]["seed-time"] == "0" and "pause-metadata" not in add[1]
    assert "aria2.getOption" in env.aria2_fake.methods()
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
    assert "aria2.forceRemove" in env.aria2_fake.methods()
    [job] = env.jobs.all()
    assert job["status"] == "failed"


async def test_capacity_refused_creates_nothing(tmp_path):
    env = Env(tmp_path, space={"total": 10**13, "free": 10**12}, settings={"reserve_min_bytes": 500 * 1024**3, "reserve_percent": 5.0})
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
    add = [p for m, p in env.aria2_fake.calls if m == "aria2.addUri"][0]
    assert add[1]["pause-metadata"] == "true"
    assert out["size_bytes"] is None
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "downloaded", job["events"]
    assert job["reservation"]["size_bytes"] == 1000 and job["name"] == BBB  # the given name wins over the torrent name
    methods = env.aria2_fake.methods()
    assert methods.index("aria2.changeOption") < methods.index("aria2.unpause")
    assert "tr=" not in job["source"]


async def test_magnet_too_big_is_refused_after_metadata(env):
    env.storage.free = 5000
    env.aria2_fake.torrent_size = 10**9
    out = await env.pipeline.download(source=MAGNET, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "not enough NAS space" in job["error"]
    assert "aria2.unpause" not in env.aria2_fake.methods()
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
    assert (env.vs / "downloading" / out["job_id"] / "movie.mkv").exists()
    assert job["organize_plan"]["conflicts"]


async def test_dry_run_moves_nothing(env):
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    res = await env.pipeline.organize(out["job_id"], caller=MOUSE, title="Big Buck Bunny", year=2008, dry_run=True)
    assert res["dry_run"] is True
    assert res["plan"]["moves"][0]["to"] == "VideoStation/Movie/Big Buck Bunny (2008)/Big Buck Bunny (2008).mkv"
    assert env.jobs.get(out["job_id"])["status"] == "downloaded"
    assert (env.vs / "downloading" / out["job_id"] / "movie.mkv").exists()


async def test_tv_episodes_and_subtitles(env):
    env.aria2_fake.files = [("Show.S01E01.1080p.mkv", 10), ("Show.S01E01.1080p.chs.srt", 1), ("Show.S01E02.1080p.mkv", 10),
                            ("readme.txt", 1)]
    (env.vs / "TV" / "Show (2020) [tmdbid-7]" / "Season 01").mkdir(parents=True)
    out = await env.pipeline.download(source=URL, type="tv", name="Show", dest_hint="", caller=MOUSE)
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
    await env.pipeline.ingest(out["job_id"], caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "organized" and job["ingest"]["missing"]


async def test_game_goes_to_share(env):
    env.aria2_fake.files = [("Some Game [0100ABCD12340000][v0].nsp", 10)]
    env.source.sizes["https://g.example.org/game.nsp"] = 10
    out = await env.pipeline.download(source="https://g.example.org/game.nsp", type="game", name="", dest_hint="", caller=MOUSE)
    add = [p for m, p in env.aria2_fake.calls if m == "aria2.addUri"][0]
    assert add[1]["dir"] == f"/share/.media-mcp/downloading/{out['job_id']}"
    await env.pipeline.wait_idle()
    res = await env.pipeline.organize(out["job_id"], caller=MOUSE, title="Some Game")
    assert res["status"] == "done"
    assert (env.share / "switch" / "games" / "Some Game [0100ABCD12340000][v0].nsp").exists()


async def test_other_goes_to_category(env):
    env.aria2_fake.files = [("tool-setup.exe", 5)]
    out = await env.pipeline.download(source=URL, type="other", name="", dest_hint="software/windows", caller=MOUSE)
    await env.pipeline.wait_idle()
    await env.pipeline.organize(out["job_id"], caller=MOUSE)
    assert (env.share / "software" / "windows" / "tool-setup.exe").exists()
    with pytest.raises(MediaMCPError, match="category"):
        await env.pipeline.download(source=URL, type="other", name="", dest_hint="software/../etc", caller=MOUSE)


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
    out = await env.pipeline.download(source=URL, type="tv", name="", dest_hint="", caller=MOUSE)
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
    add = [p for m, p in env.aria2_fake.calls if m == "aria2.addUri"][0]
    assert add[0] == ["https://media.example.org/files/bbb.mkv?sig=final"]
    await env.pipeline.shutdown()


async def test_torrent_duplicate_refused_after_metadata(env):
    (env.share / "switch" / "games" / "Old Name [0100ABCD12340000][v0].nsp").write_bytes(b"x")
    env.aria2_fake.files = [("Some Game [0100ABCD12340000][v0].nsp", 10)]
    out = await env.pipeline.download(source=MAGNET, type="game", name="", dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "already holds" in job["error"], job["events"]
    assert "aria2.unpause" not in env.aria2_fake.methods()
    assert env.aria2_fake.tasks["0000000000000002"]["status"] == "removed"


async def test_download_bigger_than_reserved_is_stopped(tmp_path):
    env = Env(tmp_path, space={"total": 10**6, "free": 5000})
    env.aria2_fake.report_total = 10_000  # probe said 1000, the real object is 10x bigger
    env.aria2_fake.complete_after = 10**6
    out = await env.pipeline.download(source=URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    staging = env.vs / "downloading" / out["job_id"]
    assert staging.exists()
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "grew to" in job["error"] and "staging dir removed" in job["error"]
    assert not staging.exists()
    assert env.aria2_fake.tasks["0000000000000001"]["status"] == "removed"


async def test_download_bigger_but_fitting_is_rereserved(env):
    env.aria2_fake.report_total = 2000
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
    out = await env.pipeline.download(source=URL, type="tv", name="", dest_hint="", caller=MOUSE)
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
