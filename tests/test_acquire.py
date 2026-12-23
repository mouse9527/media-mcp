"""Search candidate -> download / Quark transfer, with the S12 guard rails (M-917).

Covers the refusals the acceptance criteria name: daily limit, executables, duplicates, expired
candidates, automatic start of a candidate that is not high, switches off; and that a big task is
not stopped and reports its size. Candidates are put straight into the store (what media_search keeps)
so these tests do not depend on the S11 rating rules; one test goes through media_search end to end.
"""

import asyncio
import json
from datetime import datetime, timedelta, timezone

import httpx
import pytest
import quark_fakes
from quark_fakes import FakeOpenList, FakeQuark, open_auth, write_tokens
from s4_fakes import FakeAria2, FakeJellyfin, FakeSource, FakeStorage
from search_fakes import H1, H2, KEY, PANSOU_URL, PROWLARR_URL, PanSouFake, ProwlarrFake, rel

from media_mcp.acquire import CandidateAcquirer
from media_mcp.aria2 import Aria2Client
from media_mcp.audit import AuditLog
from media_mcp.auth import Caller
from media_mcp.capacity import CapacityGuard
from media_mcp.config import Settings
from media_mcp.errors import ConflictError, DisabledError, MediaMCPError, NotFoundError, QuarkShareError, QuotaError
from media_mcp.guards import DailyQuota, executable_files, live_duplicate, shanghai_day, size_notice, torrent_info_hash
from media_mcp.jellyfin import JellyfinClient
from media_mcp.jobs import JobStore
from media_mcp.openlist import OpenListClient
from media_mcp.pansou import PanSouClient
from media_mcp.pipeline import Pipeline
from media_mcp.prowlarr import ProwlarrClient
from media_mcp.quark import QuarkClient
from media_mcp.quark_transfer import QuarkTransfer
from media_mcp.search import CandidateStore, SearchService
from media_mcp.server import build_server

GiB = 1024**3
MOUSE = Caller(sub="sub-mouse", label="mouse")
SAKURA = Caller(sub="sub-sakura", label="sakura")
BBB = "Big Buck Bunny (2008)"
SHARE = "https://pan.quark.cn/s/abc123"
TORRENT = b"d8:announce0:4:infod6:lengthi1000e4:name7:bbb.mkvee"
TORRENT_HASH = torrent_info_hash(TORRENT)
TORRENT_URL = "https://media.example.org/files/bbb.torrent"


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
                  self.share / "switch" / "games"):
            d.mkdir(parents=True)
        self.tokens = write_tokens(tmp_path / "state")  # the Owner's Quark authorization (M-936)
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
            copy_poll_interval=0.001,
            copy_stall_timeout=0.2,
            prowlarr_url=PROWLARR_URL,
            prowlarr_api_key=KEY,
            pansou_url=PANSOU_URL,
        )
        settings.update(overrides.pop("settings", {}))
        self.settings = Settings(**settings)
        self.storage = FakeStorage(self.settings.storage_roots)
        self.jobs = JobStore(str(self.state))
        self.audit = AuditLog(str(self.state))
        self.aria2_fake = FakeAria2({"/video-station": str(self.vs), "/share": str(self.share)})
        self.source = FakeSource()
        self.guard = CapacityGuard.from_settings(self.settings, self.storage, self.jobs)
        self.pipeline = Pipeline(
            self.settings,
            aria2=Aria2Client("http://aria2/jsonrpc", transport=self.aria2_fake.transport()),
            jellyfin=JellyfinClient("http://jf", "key", transport=FakeJellyfin(str(self.vs)).transport()),
            storage=self.storage,
            jobs=self.jobs,
            guard=self.guard,
            audit=self.audit,
            http_transport=self.source.transport(),
        )
        self.quark = FakeQuark()
        self.openlist = FakeOpenList(str(self.vs), quark=self.quark)
        self.transfer = QuarkTransfer(
            self.settings,
            quark=QuarkClient(open_auth(self.tokens, self.quark), poll_interval=0, task_timeout=5,
                              transport=httpx.MockTransport(self.quark.handler)),
            openlist=OpenListClient("http://ol", token="tok", transport=httpx.MockTransport(self.openlist.handler)),
            storage=self.storage,
            jobs=self.jobs,
            capacity_lock=self.guard.lock,
        )
        self.prowlarr = ProwlarrFake(overrides.pop("releases", []))
        self.grabs: list[httpx.Request] = []
        self.grab = lambda request: httpx.Response(200, content=TORRENT)

        def prowlarr_handler(request):
            if request.url.path.endswith("/download"):
                self.grabs.append(request)
                return self.grab(request)
            return self.prowlarr.handler(request)

        self.now = [1000.0]
        self.search = SearchService(
            self.settings,
            prowlarr=ProwlarrClient(PROWLARR_URL, KEY, transport=httpx.MockTransport(prowlarr_handler)),
            pansou=PanSouClient(PANSOU_URL, transport=httpx.MockTransport(PanSouFake().handler)),
            store=CandidateStore(self.settings.search_candidate_ttl, clock=lambda: self.now[0]),
        )
        self.acq = CandidateAcquirer(search=self.search, pipeline=self.pipeline, transfer=self.transfer,
                                     jobs=self.jobs, audit=self.audit)

    def bt(self, *, trust="high", high=1, magnet=True, info_hash=H1, size=2 * GiB, caller="sub-mouse",
           download_url=f"{PROWLARR_URL}/1/download?apikey={KEY}&link=abc&file=x", magnet_url="", recommended=True):
        public = {"type": "bt", "title": "Big Buck Bunny 2008 1080p BluRay x264", "source": "prowlarr:nyaa",
                  "sources": ["prowlarr:nyaa"], "trust": trust, "size_bytes": size, "size_gib": size / GiB,
                  "info_hash": info_hash or None, "recommended": recommended}
        listing = {"site": "nyaa", "title": public["title"], "guid": "g1", "indexer_id": 1, "info_hash": info_hash,
                   "size": size, "download_url": download_url, "magnet_url": magnet_url,
                   "magnet": f"magnet:?xt=urn:btih:{info_hash}&dn=bbb&tr=udp://tracker.example.org:80" if magnet else ""}
        private = {"type": "bt", "info_hash": info_hash, "listings": [listing]}
        return self.search.store.put(public, private, caller=caller, query="Big Buck Bunny", search_high=high)

    def quark_candidate(self, *, trust="high", high=1, caller="sub-mouse", recommended=True):
        public = {"type": "quark", "title": "让子弹飞 2010 1080p 国语中字", "source": "pansou:tg:goodchannel",
                  "sources": ["pansou:tg:goodchannel"], "trust": trust, "size_bytes": None, "link_status": "ok",
                  "share_url": SHARE, "passcode": None, "recommended": recommended}
        private = {"type": "quark", "share_url": SHARE, "passcode": "", "link_status": "ok"}
        return self.search.store.put(public, private, caller=caller, query="让子弹飞", search_high=high)

    def audit_events(self, event=None):
        lines = [json.loads(x) for x in (self.state / "audit.jsonl").read_text().splitlines()]
        return [x for x in lines if event is None or x["event"] == event]

    async def transfers_done(self):
        await asyncio.gather(*list(self.transfer._background), return_exceptions=True)


@pytest.fixture
def env(tmp_path):
    return Env(tmp_path)


def finished_job(env, caller="sub-mouse", source="x"):
    """A job the caller started today that already ended (it still counts for the daily limit, but holds
    no download slot)."""
    job = env.jobs.create(type="movie", source=source, caller=caller)
    return env.jobs.update(job["id"], status="done")


# ---------------------------------------------------------------- BT candidates


async def test_single_high_candidate_downloads_automatically_with_its_magnet(env):
    cid = env.bt()
    out = await env.acq.download(candidate_id=cid, type="movie", name=BBB, dest_hint="", season=None,
                                 user_confirmed=False, caller=MOUSE)
    assert out["status"] == "downloading" and out["auto"] is True
    assert out["candidate"]["id"] == cid and out["candidate"]["source"] == "prowlarr:nyaa"
    # size before metadata: the search's size, flagged as an estimate, plus what to tell the user
    assert out["size_bytes"] == 2 * GiB and out["size_gib"] == 2.0 and out["size_estimated"] is True
    assert "2.0 GiB" in out["size_notice"] and "不需要用户确认" in out["size_notice"]
    uri = env.aria2_fake.params("aria2.addUri")[0][0][0]
    assert uri.startswith(f"magnet:?xt=urn:btih:{H1}")
    assert env.grabs == []  # a magnet was there: Prowlarr's download endpoint is not used
    job = env.jobs.get(out["job_id"])
    assert job["candidate"]["auto"] is True and job["candidate"]["info_hash"] == H1 and job["caller"] == "sub-mouse"
    await env.pipeline.wait_idle()
    assert env.jobs.get(out["job_id"])["status"] == "downloaded"
    accepted = [a for a in env.audit_events("media_download") if a["outcome"] == "accepted"]
    assert len(accepted) == 1 and accepted[0]["caller"] == "sub-mouse"
    assert accepted[0]["candidate"]["auto"] is True and accepted[0]["candidate"]["source"] == "prowlarr:nyaa"
    assert KEY not in (env.state / "audit.jsonl").read_text()


async def test_without_magnet_media_mcp_fetches_the_torrent_through_prowlarr(env):
    # whatever host Prowlarr wrote into downloadUrl, the request goes to the configured Prowlarr only
    cid = env.bt(magnet=False, info_hash=TORRENT_HASH,
                 download_url=f"http://localhost:9696/1/download?apikey={KEY}&link=abc&file=x")
    out = await env.acq.download(candidate_id=cid, type="movie", name=BBB, dest_hint="", season=None,
                                 user_confirmed=True, caller=MOUSE)
    assert len(env.grabs) == 1
    req = env.grabs[0]
    # configured Prowlarr only; the key only in the header, never in the URL (it may be logged)
    assert str(req.url) == PROWLARR_URL + "/1/download?link=abc&file=x" and req.headers["X-Api-Key"] == KEY
    assert "aria2.addTorrent" in env.aria2_fake.methods() and "aria2.addUri" not in env.aria2_fake.methods()
    job = env.jobs.get(out["job_id"])
    assert job["source"] == f"prowlarr:nyaa {TORRENT_HASH}" and KEY not in json.dumps(job)
    assert out["auto"] is False and job["candidate"]["auto"] is False
    await env.pipeline.wait_idle()
    assert env.jobs.get(out["job_id"])["status"] == "downloaded"


async def test_prowlarr_redirect_to_a_magnet_is_followed(env):
    env.grab = lambda request: httpx.Response(301, headers={"location": f"magnet:?xt=urn:btih:{H1}&dn=bbb"})
    cid = env.bt(magnet=False)
    await env.acq.download(candidate_id=cid, type="movie", name=BBB, dest_hint="", season=None,
                           user_confirmed=True, caller=MOUSE)
    assert env.aria2_fake.params("aria2.addUri")[0][0][0].startswith(f"magnet:?xt=urn:btih:{H1}")
    await env.pipeline.wait_idle()


async def test_fetched_torrent_with_another_info_hash_is_refused(env):
    cid = env.bt(magnet=False, info_hash=H1)  # Prowlarr hands back TORRENT, whose hash is not H1
    with pytest.raises(MediaMCPError, match="info_hash.*对不上"):
        await env.acq.download(candidate_id=cid, type="movie", name=BBB, dest_hint="", season=None,
                               user_confirmed=False, caller=MOUSE)
    assert env.jobs.all() == [] and env.aria2_fake.calls == []
    assert env.audit_events("media_download")[-1]["outcome"] == "refused"


async def test_torrent_in_aria2_must_carry_the_candidate_hash_before_unpause(env):
    env.aria2_fake.info_hash_override = H2  # the metadata turned out to describe another torrent
    out = await env.acq.download(candidate_id=env.bt(), type="movie", name=BBB, dest_hint="", season=None,
                                 user_confirmed=False, caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "不一致" in job["error"] and H2 in job["error"]
    download_gids = [g for g, t in env.aria2_fake.tasks.items() if t["kind"] == "download"]
    assert download_gids and not any(p[0] in download_gids for p in env.aria2_fake.params("aria2.unpause"))


async def test_magnet_with_another_info_hash_is_refused(env):
    env.grab = lambda request: httpx.Response(301, headers={"location": f"magnet:?xt=urn:btih:{H2}&dn=x"})
    cid = env.bt(magnet=False)
    with pytest.raises(MediaMCPError, match="info_hash.*对不上"):
        await env.acq.download(candidate_id=cid, type="movie", name=BBB, dest_hint="", season=None,
                               user_confirmed=True, caller=MOUSE)
    assert env.jobs.all() == [] and env.aria2_fake.calls == []


@pytest.mark.parametrize("high, recommended", [(1, True), (30, True), (30, False), (1, False)])
async def test_the_agent_chooses_among_the_high_candidates(env, high, recommended):
    """M-1049 (Owner 2026-12-23): however many there are, and whichever the search recommends."""
    out = await env.acq.download(candidate_id=env.bt(high=high, recommended=recommended), type="movie", name=BBB,
                                 dest_hint="", season=None, user_confirmed=False, caller=MOUSE)
    assert out["auto"] is True and env.jobs.get(out["job_id"])["candidate"]["search_high"] == high
    await env.pipeline.wait_idle()
    cid = env.quark_candidate(high=high, recommended=recommended)
    assert (await env.acq.quark_info(candidate_id=cid, caller=MOUSE))["auto_save"]["allowed"] is True
    assert (await env.acq.quark_save(candidate_id=cid, type="movie", user_confirmed=False, caller=MOUSE))["auto"] is True
    await env.transfers_done()


@pytest.mark.parametrize("trust", ["medium", "low"])
async def test_a_candidate_that_is_not_high_is_the_users_choice(env, trust):
    cid = env.bt(trust=trust, high=0)  # also the only and recommended one
    with pytest.raises(MediaMCPError, match=f"拒绝自动下载.*可信度是 {trust}.*user_confirmed=true"):
        await env.acq.download(candidate_id=cid, type="movie", name=BBB, dest_hint="", season=None,
                               user_confirmed=False, caller=MOUSE)
    refused = env.audit_events("media_download")[-1]
    assert refused["outcome"] == "refused" and refused["candidate"]["id"] == cid and refused["candidate"]["auto"] is True
    qid = env.quark_candidate(trust=trust, high=0)
    preview = await env.acq.quark_info(candidate_id=qid, caller=MOUSE)
    assert preview["auto_save"]["allowed"] is False and f"可信度是 {trust}" in preview["auto_save"]["reason"]
    with pytest.raises(MediaMCPError, match=f"可信度是 {trust}"):
        await env.acq.quark_save(candidate_id=qid, type="movie", user_confirmed=False, caller=MOUSE)
    assert env.jobs.all() == [] and env.aria2_fake.calls == [] and env.quark.saves == []
    # the user chose it: allowed
    out = await env.acq.download(candidate_id=cid, type="movie", name=BBB, dest_hint="", season=None,
                                 user_confirmed=True, caller=MOUSE)
    assert out["auto"] is False
    await env.pipeline.wait_idle()


async def test_an_executable_in_a_torrent_the_agent_chose_is_refused(env):
    env.aria2_fake.files = [("bbb.mkv", 10), ("setup.exe", 1)]
    out = await env.acq.download(candidate_id=env.bt(high=5, recommended=False), type="movie", name=BBB, dest_hint="",
                                 season=None, user_confirmed=False, caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "可执行文件" in job["error"]
    assert not (env.vs / "downloading" / out["job_id"] / "bbb.mkv").exists()  # refused before any file data


async def test_expired_or_unknown_candidate_is_refused(env):
    cid = env.bt()
    env.now[0] += env.settings.search_candidate_ttl + 1
    for candidate_id in (cid, "c-0000000000000000"):
        with pytest.raises(NotFoundError, match="expired; run media_search again"):
            await env.acq.download(candidate_id=candidate_id, type="movie", name=BBB, dest_hint="", season=None,
                                   user_confirmed=True, caller=MOUSE)
    assert env.jobs.all() == [] and env.audit_events("media_download")[-1]["outcome"] == "refused"


async def test_candidate_of_another_caller_is_refused(env):
    cid = env.bt(caller="sub-sakura")
    with pytest.raises(MediaMCPError, match="不是你的搜索结果"):
        await env.acq.download(candidate_id=cid, type="movie", name=BBB, dest_hint="", season=None,
                               user_confirmed=True, caller=MOUSE)


async def test_wrong_tool_for_the_candidate_type(env):
    with pytest.raises(MediaMCPError, match="quark_share_save"):
        await env.acq.download(candidate_id=env.quark_candidate(), type="movie", name=BBB, dest_hint="", season=None,
                               user_confirmed=True, caller=MOUSE)
    with pytest.raises(MediaMCPError, match="media_download"):
        await env.acq.quark_save(candidate_id=env.bt(), type="movie", user_confirmed=True, caller=MOUSE)


async def test_executable_in_the_torrent_is_refused_before_any_data(env):
    env.aria2_fake.files = [("Big Buck Bunny.mkv", 1000), ("Codec/setup.EXE", 10)]
    cid = env.bt()
    out = await env.acq.download(candidate_id=cid, type="movie", name=BBB, dest_hint="", season=None,
                                 user_confirmed=False, caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "可执行文件" in job["error"] and "setup.EXE" in job["error"]
    download_gids = [g for g, t in env.aria2_fake.tasks.items() if t["kind"] == "download"]
    assert download_gids and not any(p[0] in download_gids for p in env.aria2_fake.params("aria2.unpause"))


async def test_executable_in_a_linked_torrent_is_refused_for_video_types(env):
    env.aria2_fake.files = [("movie.mkv", 1000), ("run.sh", 1)]
    out = await env.pipeline.download(source=f"magnet:?xt=urn:btih:{H2}&dn=x", type="movie", name=BBB, dest_hint="",
                                      caller=MOUSE)
    await env.pipeline.wait_idle()
    assert "可执行文件" in env.jobs.get(out["job_id"])["error"]


async def test_executable_in_a_torrent_is_refused_for_type_other_too(env):
    # type other keeps accepting installers from direct http(s) links, but not inside torrents
    env.aria2_fake.files = [("tools/setup.msi", 10)]
    out = await env.pipeline.download(source=f"magnet:?xt=urn:btih:{H2}&dn=x", type="other", name="",
                                      dest_hint="software/windows", caller=MOUSE)
    await env.pipeline.wait_idle()
    assert "可执行文件" in env.jobs.get(out["job_id"])["error"]


async def test_same_info_hash_twice_is_refused(env):
    first = await env.acq.download(candidate_id=env.bt(), type="movie", name=BBB, dest_hint="", season=None,
                                   user_confirmed=False, caller=MOUSE)
    # another search turned up the same torrent; another library name, so only the hash check can catch it
    with pytest.raises(ConflictError, match=f"重复：这个种子已经在任务 {first['job_id']}"):
        await env.acq.download(candidate_id=env.bt(), type="movie", name="Other Title (2008)", dest_hint="",
                               season=None, user_confirmed=True, caller=MOUSE)
    assert len(env.jobs.all()) == 1
    await env.pipeline.wait_idle()


async def no_early_duplicate_check(**key):
    return None


async def test_duplicate_is_checked_again_when_the_job_is_written(env):
    # both calls passed the early check (simulated): the check under the pool lock still stops the second
    env.acq._duplicate = no_early_duplicate_check
    results = await asyncio.gather(
        env.acq.download(candidate_id=env.bt(), type="movie", name=BBB, dest_hint="", season=None,
                         user_confirmed=True, caller=MOUSE),
        env.acq.download(candidate_id=env.bt(), type="movie", name="Other Title (2008)", dest_hint="", season=None,
                         user_confirmed=True, caller=MOUSE),
        return_exceptions=True,
    )
    assert sorted(type(r).__name__ for r in results) == ["ConflictError", "dict"], results
    assert "重复" in str(next(r for r in results if isinstance(r, Exception)))
    assert len(env.jobs.all()) == 1
    await env.pipeline.wait_idle()


async def test_quark_duplicate_is_checked_again_when_the_job_is_written(env):
    env.acq._duplicate = no_early_duplicate_check
    results = await asyncio.gather(
        env.acq.quark_save(candidate_id=env.quark_candidate(), type="movie", user_confirmed=True, caller=MOUSE),
        env.acq.quark_save(candidate_id=env.quark_candidate(), type="movie", user_confirmed=True, caller=MOUSE),
        return_exceptions=True,
    )
    assert sorted(type(r).__name__ for r in results) == ["ConflictError", "dict"], results
    assert len(env.jobs.all()) == 1
    await env.transfers_done()


async def test_magnet_job_started_by_link_counts_as_the_same_torrent(env):
    await env.pipeline.download(source=f"magnet:?xt=urn:btih:{H1}&dn=x", type="movie", name=BBB, dest_hint="", caller=MOUSE)
    with pytest.raises(ConflictError, match="重复"):
        await env.acq.download(candidate_id=env.bt(), type="movie", name="Other Title (2008)", dest_hint="",
                               season=None, user_confirmed=True, caller=MOUSE)
    await env.pipeline.wait_idle()


# review R2: link and candidate entry points de-duplicate against each other, under the pool lock


@pytest.mark.parametrize("early", [True, False])
async def test_candidate_then_the_same_magnet_by_link_is_refused(env, early):
    first = await env.acq.download(candidate_id=env.bt(), type="movie", name=BBB, dest_hint="", season=None,
                                   user_confirmed=True, caller=MOUSE)
    assert env.jobs.get(first["job_id"])["info_hash"] == H1
    if not early:
        env.acq._duplicate = no_early_duplicate_check
    with pytest.raises(ConflictError, match=f"重复：这个种子已经在任务 {first['job_id']}"):
        await env.pipeline.download(source=f"magnet:?xt=urn:btih:{H1.upper()}&dn=other", type="movie",
                                    name="Other Title (2008)", dest_hint="", caller=MOUSE)
    assert len(env.jobs.all()) == 1
    await env.pipeline.wait_idle()


@pytest.mark.parametrize("early", [True, False])
async def test_torrent_link_then_the_same_torrent_as_candidate_is_refused(env, early):
    env.source.bodies[TORRENT_URL] = TORRENT
    first = await env.pipeline.download(source=TORRENT_URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    # the link job stores the torrent's info hash, not just the URL
    assert env.jobs.get(first["job_id"])["info_hash"] == TORRENT_HASH
    if not early:  # only the check under the pool lock is left
        env.acq._duplicate = no_early_duplicate_check
    for info_hash in (TORRENT_HASH, ""):  # the search knew the hash / did not (known only after the fetch)
        cid = env.bt(magnet=False, info_hash=info_hash)
        with pytest.raises(ConflictError, match=f"重复：这个种子已经在任务 {first['job_id']}"):
            await env.acq.download(candidate_id=cid, type="movie", name="Other Title (2008)", dest_hint="",
                                   season=None, user_confirmed=True, caller=MOUSE)
    assert len(env.jobs.all()) == 1
    await env.pipeline.wait_idle()


async def test_two_torrent_links_with_the_same_torrent_are_refused(env):
    env.source.bodies[TORRENT_URL] = TORRENT
    env.source.bodies["https://mirror.example.org/x.torrent"] = TORRENT
    await env.pipeline.download(source=TORRENT_URL, type="movie", name=BBB, dest_hint="", caller=MOUSE)
    with pytest.raises(ConflictError, match="重复"):
        await env.pipeline.download(source="https://mirror.example.org/x.torrent", type="movie",
                                    name="Other Title (2008)", dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()


async def test_ended_job_does_not_block_the_same_torrent(env):
    job = env.jobs.create(type="movie", source="x", caller="sub-mouse")
    env.jobs.update(job["id"], status="failed", info_hash=H1)
    out = await env.acq.download(candidate_id=env.bt(), type="movie", name=BBB, dest_hint="", season=None,
                                 user_confirmed=True, caller=MOUSE)
    assert out["status"] == "downloading"
    await env.pipeline.wait_idle()


@pytest.mark.parametrize("early", [True, False])
async def test_quark_link_then_the_same_share_as_candidate_is_refused(env, early):
    first = await env.transfer.start(SHARE, "movie", caller="sub-mouse")
    if not early:
        env.acq._duplicate = no_early_duplicate_check
    with pytest.raises(ConflictError, match=f"重复：这个分享已经在任务 {first['id']}"):
        await env.acq.quark_save(candidate_id=env.quark_candidate(), type="movie", user_confirmed=True, caller=MOUSE)
    assert len(env.jobs.all()) == 1


async def test_quark_candidate_then_the_same_share_by_link_is_refused(env):
    out = await env.acq.quark_save(candidate_id=env.quark_candidate(), type="movie", user_confirmed=True, caller=MOUSE)
    with pytest.raises(ConflictError, match=f"重复：这个分享已经在任务 {out['job_id']}"):
        await env.transfer.submit(SHARE, "movie", caller="sub-sakura")  # another caller, same share
    assert len(env.jobs.all()) == 1
    await env.transfers_done()


def test_quark_share_identity_covers_its_folders(tmp_path):
    jobs = JobStore(str(tmp_path))
    sub = "0123456789abcdef0123456789abcdef"

    def quark_job(pdir_fid, status="queued", fids=None):
        job = jobs.create(type="movie", source=SHARE)
        extra = {} if fids is None else {"share_fids": fids}
        return jobs.update(job["id"], backend="quark", status=status,
                           quark={"pwd_id": "abc123", "pdir_fid": pdir_fid}, **extra)

    # early check (no listing yet): the same folder, or the whole share against a folder of it
    whole = quark_job("0", fids=["f1", "f2"])
    assert live_duplicate(jobs, share=("abc123", sub))["id"] == whole["id"]
    jobs.update(whole["id"], status="failed")
    assert live_duplicate(jobs, share=("abc123", sub)) is None  # failed: may be tried again
    folder = quark_job(sub, status="done", fids=["f3"])  # done still holds its files
    assert live_duplicate(jobs, share=("abc123", "0"))["id"] == folder["id"]
    assert live_duplicate(jobs, share=("abc123", "f" * 32)) is None  # another folder: needs the file ids
    assert live_duplicate(jobs, share=("other1", "0")) is None
    # under the lock: by share file ids, any folder
    assert live_duplicate(jobs, share=("abc123", "f" * 32), share_fids=["f3", "f9"])["id"] == folder["id"]
    assert live_duplicate(jobs, share=("abc123", "f" * 32), share_fids=["f9"]) is None  # sibling folder
    assert live_duplicate(jobs, share=("abc123", "0"), share_fids=["f1"]) is None  # only the failed job had f1
    legacy = quark_job("e" * 32)  # recorded before share_fids: counts as overlapping
    assert live_duplicate(jobs, share=("abc123", "f" * 32), share_fids=["f9"])["id"] == legacy["id"]


# review R3: done jobs hold their source; Quark folders overlap by the files they hold


def done_job(env, **fields):
    job = env.jobs.create(type="movie", source=fields.pop("source", "x"), caller="sub-mouse")
    return env.jobs.update(job["id"], status="done", **fields)


@pytest.mark.parametrize("early", [True, False])
async def test_done_torrent_is_not_downloaded_again(env, early):
    done = done_job(env, info_hash=H1)
    legacy = done_job(env, source=f"magnet:?xt=urn:btih:{H2}&dn=x")  # a record from before info_hash
    if not early:
        env.acq._duplicate = no_early_duplicate_check
    for cid, job in ((env.bt(info_hash=H1), done), (env.bt(info_hash=H2), legacy)):
        with pytest.raises(ConflictError, match=f"重复：这个种子已经由任务 {job['id']} 下载 / 转存完成"):
            await env.acq.download(candidate_id=cid, type="movie", name="Other Title (2008)", dest_hint="",
                                   season=None, user_confirmed=True, caller=MOUSE)
    with pytest.raises(ConflictError, match=f"重复：这个种子已经由任务 {done['id']}"):  # by link as well
        await env.pipeline.download(source=f"magnet:?xt=urn:btih:{H1}&dn=x", type="movie", name="Other Title (2008)",
                                    dest_hint="", caller=MOUSE)
    assert len(env.jobs.all()) == 2 and env.aria2_fake.params("aria2.addUri") == []
    assert list((env.vs / "downloading").iterdir()) == []  # nothing written to the NAS


@pytest.mark.parametrize("early", [True, False])
async def test_done_quark_share_is_not_saved_again(env, early):
    first = await env.transfer.start(SHARE, "movie", caller="sub-mouse")
    assert (await env.transfer.run(first["id"]))["status"] == "downloaded"
    env.jobs.update(first["id"], status="done")  # organized and ingested
    saves = len(env.quark.saves)
    if not early:
        env.acq._duplicate = no_early_duplicate_check
    with pytest.raises(ConflictError, match=f"重复：这个分享已经由任务 {first['id']} 下载 / 转存完成"):
        await env.acq.quark_save(candidate_id=env.quark_candidate(), type="movie", user_confirmed=True, caller=MOUSE)
    with pytest.raises(ConflictError, match="重复"):  # by link as well
        await env.transfer.submit(SHARE, "movie", caller="sub-mouse")
    assert len(env.jobs.all()) == 1 and len(env.quark.saves) == saves  # nothing more written to the drive


async def test_a_candidate_is_saved_again_only_on_the_users_word(env):
    """M-1024 (Owner 2026-12-22): the same rule and record as for a link."""
    first = await env.transfer.start(SHARE, "movie", caller="sub-mouse")
    env.quark.save_error = httpx.Response(503, text="gateway")  # no answer: nobody knows whether it was saved
    assert (await env.transfer.run(first["id"]))["status"] == "failed"
    env.quark.save_error = None

    async def save(**kwargs):
        return await env.acq.quark_save(candidate_id=env.quark_candidate(), type="movie", user_confirmed=True, caller=MOUSE,
                                        **kwargs)

    with pytest.raises(ConflictError, match="Ask the user first"):  # user_confirmed is about the candidate, not about this
        await save()
    out = await save(give_up=first["id"])
    assert out["saved_again"]["instead_of"] == [first["id"]] and "网盘里可能多出一份" in out["saved_again"]["notice"]
    refused, accepted = env.audit_events("quark_share_save")
    assert refused["outcome"] == "refused" and "give_up_job_id" not in refused
    assert accepted["outcome"] == "accepted" and accepted["give_up_job_id"] == first["id"]
    assert accepted["saved_again"]["instead_of"] == [first["id"]] and accepted["caller"] == "sub-mouse"
    await env.transfer.wait_idle()


A_FID, B_FID, C_FID = "a" * 32, "b" * 32, "c" * 32
A_LINK = f"{SHARE}#/list/share/{A_FID}-A"
B_LINK = f"{SHARE}#/list/share/{A_FID}-A/{B_FID}-B"
C_LINK = f"{SHARE}#/list/share/{C_FID}-C"


@pytest.fixture
def nested_share(monkeypatch):
    """Share root: folders A and C; A holds a1.mkv and folder B; B holds b1.mkv; C holds c1.mkv."""
    def d(fid, name):
        return {"fid": fid, "file_name": name, "dir": True, "size": 0, "share_fid_token": f"t-{name}"}

    def f(fid, name):
        return {"fid": fid, "file_name": name, "dir": False, "size": 10, "share_fid_token": f"t-{fid}"}

    monkeypatch.setattr(quark_fakes, "SHARE_ROOT", [d(A_FID, "A"), d(C_FID, "C")])
    monkeypatch.setattr(quark_fakes, "SHARE_SUB", {
        A_FID: [f("f-a1", "a1.mkv"), d(B_FID, "B")],
        B_FID: [f("f-b1", "b1.mkv")],
        C_FID: [f("f-c1", "c1.mkv")],
    })


@pytest.mark.parametrize("first_link, second_link", [(A_LINK, B_LINK), (B_LINK, A_LINK), (SHARE, B_LINK)])
async def test_quark_folder_and_its_sub_folder_collide(env, nested_share, first_link, second_link):
    first = await env.transfer.start(first_link, "movie", caller="sub-mouse")
    assert "f-b1" in first["share_fids"]
    with pytest.raises(ConflictError, match=f"重复：这个分享已经在任务 {first['id']}"):
        await env.transfer.start(second_link, "movie", caller="sub-mouse")
    env.jobs.update(first["id"], status="done")  # also once it is done
    with pytest.raises(ConflictError, match=f"重复：这个分享已经由任务 {first['id']}"):
        await env.transfer.start(second_link, "movie", caller="sub-mouse")
    assert len(env.jobs.all()) == 1 and env.quark.saves == []


async def test_quark_sibling_folders_of_one_share_do_not_collide(env, nested_share):
    a = await env.transfer.start(A_LINK, "movie", caller="sub-mouse")
    c = await env.transfer.start(C_LINK, "movie", caller="sub-mouse")
    assert a["share_fids"] == ["f-a1", "f-b1"] and c["share_fids"] == ["f-c1"]


async def test_big_task_is_not_stopped_and_reports_its_size(env):
    env.aria2_fake.files = [("Big Buck Bunny 2160p Remux.mkv", 80 * GiB)]
    env.aria2_fake.complete_after = 10**9  # never finishes (no 80 GiB written); cancelled below
    out = await env.acq.download(candidate_id=env.bt(size=80 * GiB), type="movie", name=BBB, dest_hint="", season=None,
                                 user_confirmed=False, caller=MOUSE)
    assert out["size_gib"] == 80.0 and "80.0 GiB" in out["size_notice"]
    job_id = out["job_id"]
    # after metadata: reserved and started, no confirmation asked
    await wait_for(lambda: (env.jobs.get(job_id).get("aria2") or {}).get("unpaused") is True
                   and env.jobs.get(job_id)["aria2"].get("phase") == "download")
    job = env.jobs.get(job_id)
    assert job["status"] == "downloading" and job["total_bytes"] == 80 * GiB
    await env.pipeline.cancel(job_id, caller=MOUSE)
    await env.pipeline.wait_idle()


# ---------------------------------------------------------------- switches


async def test_download_switch_off_refuses_but_search_still_works(tmp_path):
    env = Env(tmp_path, settings={"downloader_egress_isolated": False},
              releases=[rel(1, "[SubsPlease] Sousou no Frieren - 01 (1080p) [ABCD1234].mkv", seeders=120, info_hash=H1)])
    found = await env.search.search("Sousou no Frieren", kind="anime", sources=["bt"], caller="sub-mouse")
    assert found["sources"]["bt"]["status"] == "ok" and found["candidates"]
    cid = found["candidates"][0]["candidate_id"]
    with pytest.raises(DisabledError, match="未启用"):
        await env.acq.download(candidate_id=cid, type="anime", name="Sousou no Frieren (2023)", dest_hint="",
                               season=1, user_confirmed=True, caller=MOUSE)
    assert env.grabs == [] and env.aria2_fake.calls == [] and env.jobs.all() == []
    assert env.audit_events("media_download")[-1]["outcome"] == "refused"


async def test_quark_switch_off_refuses_save_but_preview_works(tmp_path):
    env = Env(tmp_path, settings={"quark_transfer_enabled": False})
    cid = env.quark_candidate()
    preview = await env.acq.quark_info(candidate_id=cid, caller=MOUSE)
    assert preview["file_count"] == 2
    with pytest.raises(DisabledError, match="未启用"):
        await env.acq.quark_save(candidate_id=cid, type="movie", user_confirmed=True, caller=MOUSE)
    assert env.jobs.all() == [] and env.quark.saves == []


# ---------------------------------------------------------------- daily limit


async def test_daily_limit_per_caller(env):
    for i in range(10):
        finished_job(env, source=f"x{i}")
    with pytest.raises(QuotaError, match="每人每天最多 10 个"):
        await env.acq.download(candidate_id=env.bt(), type="movie", name=BBB, dest_hint="", season=None,
                               user_confirmed=True, caller=MOUSE)
    with pytest.raises(QuotaError):  # links count too
        await env.pipeline.download(source=f"magnet:?xt=urn:btih:{H2}&dn=x", type="movie", name=BBB, dest_hint="",
                                    caller=MOUSE)
    with pytest.raises(QuotaError):  # and Quark transfers
        await env.acq.quark_save(candidate_id=env.quark_candidate(), type="movie", user_confirmed=True, caller=MOUSE)
    assert env.aria2_fake.calls == [] and env.quark.saves == [] and env.grabs == []
    assert len(env.jobs.all()) == 10
    # somebody else still can
    out = await env.acq.download(candidate_id=env.bt(caller="sub-sakura"), type="movie", name=BBB, dest_hint="",
                                 season=None, user_confirmed=True, caller=SAKURA)
    assert out["status"] == "downloading"
    await env.pipeline.wait_idle()


async def test_daily_limit_is_checked_again_when_the_job_is_written(env):
    # 9 jobs at the early check; a 10th appears before the job is written (another call won the race)
    for i in range(9):
        finished_job(env, source=f"x{i}")
    real_check = env.pipeline.quota.check
    calls = []

    def racing_check(sub):
        calls.append(sub)
        if len(calls) == 2:
            finished_job(env, source="race")
        return real_check(sub)

    env.pipeline.quota.check = racing_check
    with pytest.raises(QuotaError):
        await env.pipeline.download(source=f"magnet:?xt=urn:btih:{H2}&dn=x", type="movie", name=BBB, dest_hint="",
                                    caller=MOUSE)
    assert len(calls) == 2 and len(env.jobs.all()) == 10 and env.aria2_fake.calls == []


def test_quota_counts_asia_shanghai_calendar_days(tmp_path):
    jobs = JobStore(str(tmp_path))
    job = jobs.create(type="movie", source="x", caller="sub-mouse")
    created = datetime.fromisoformat(job["created_at"])
    assert DailyQuota(jobs, 10, clock=lambda: created).used("sub-mouse") == 1
    assert DailyQuota(jobs, 10, clock=lambda: created + timedelta(days=1)).used("sub-mouse") == 0
    assert DailyQuota(jobs, 10, clock=lambda: created).used("sub-sakura") == 0
    # 23:59:59 / 00:00 in Shanghai = 15:59:59 / 16:00 UTC
    assert shanghai_day("2026-12-15T15:59:59+00:00") == "2026-12-15"
    assert shanghai_day("2026-12-15T16:00:00+00:00") == "2026-12-16"
    late = datetime(2026, 12, 15, 16, 0, 0, tzinfo=timezone.utc)
    assert DailyQuota(jobs, 10, clock=lambda: late).today() == "2026-12-16"


def test_executable_extensions_and_size_notice():
    files = ["a.mkv", "dir/setup.exe", "x.BAT", "y.cmd", "z.scr", "l.lnk", "m.msi", "p.apk", "s.js", "v.vbs",
             "w.ps1", "run.sh", "notes.txt", "show.sh.mkv"]
    assert executable_files(files) == files[1:12]
    assert "80.0 GiB" in size_notice(80 * GiB) and "以种子元数据为准" in size_notice(80 * GiB, estimated=True)
    assert "还不知道" in size_notice(None)


# ---------------------------------------------------------------- Quark candidates


async def test_quark_automatic_save_needs_a_preview_first(env):
    cid = env.quark_candidate()
    with pytest.raises(MediaMCPError, match="还没有预览"):
        await env.acq.quark_save(candidate_id=cid, type="movie", user_confirmed=False, caller=MOUSE)
    assert env.jobs.all() == [] and env.quark.saves == []
    preview = await env.acq.quark_info(candidate_id=cid, caller=MOUSE)
    assert preview["candidate_id"] == cid and preview["executables"] == [] and preview["auto_save"]["allowed"] is True
    assert preview["total_bytes"] == 150 and "size_notice" in preview
    out = await env.acq.quark_save(candidate_id=cid, type="movie", user_confirmed=False, caller=MOUSE)
    assert out["auto"] is True and out["total_bytes"] == 150 and out["size_notice"]
    job = env.jobs.get(out["job_id"])
    assert job["candidate"]["auto"] is True and job["candidate"]["share_url"] == SHARE and job["caller"] == "sub-mouse"
    accepted = [a for a in env.audit_events("quark_share_save") if a["outcome"] == "accepted"]
    assert accepted[0]["candidate"]["id"] == cid and accepted[0]["candidate"]["auto"] is True
    await env.transfers_done()
    assert env.jobs.get(out["job_id"])["status"] == "downloaded"
    # the same share again (another search): duplicate
    with pytest.raises(ConflictError, match="重复：这个分享已经在任务"):
        await env.acq.quark_save(candidate_id=env.quark_candidate(), type="movie", user_confirmed=True, caller=MOUSE)


async def test_the_agent_leaves_out_what_would_overwrite_each_other(env, monkeypatch):
    """The preview is complete and names two files with one path: saved whole it is refused, a selection without the clash is
    checked by the transfer itself and needs no question to the user."""
    monkeypatch.setitem(quark_fakes.SHARE_SUB, "f-dir", [
        {"fid": "f-b", "file_name": "b.mkv", "dir": False, "size": 50, "share_fid_token": "t-b"},
        {"fid": "f-b2", "file_name": "b.mkv", "dir": False, "size": 60, "share_fid_token": "t-b2"},
    ])
    cid = env.quark_candidate()
    preview = await env.acq.quark_info(candidate_id=cid, caller=MOUSE)
    assert preview["complete"] is True and preview["auto_save"]["allowed"] is False and "select" in preview["auto_save"]["reason"]
    with pytest.raises(MediaMCPError, match="用 select 只选没有问题的部分"):
        await env.acq.quark_save(candidate_id=cid, type="movie", user_confirmed=False, caller=MOUSE)
    with pytest.raises(MediaMCPError, match="two entries named"):  # the clash itself selected
        await env.acq.quark_save(candidate_id=cid, type="movie", user_confirmed=False, caller=MOUSE, select=["Show"])
    assert env.jobs.all() == [] and env.quark.saves == []
    one = preview["duplicates"][0]["copies"][0]["select"]
    out = await env.acq.quark_save(candidate_id=cid, type="movie", user_confirmed=False, caller=MOUSE, select=[one])
    assert out["auto"] is True and out["file_count"] == 1
    await env.transfers_done()


async def test_executable_in_the_quark_share_is_refused(env, monkeypatch):
    monkeypatch.setitem(quark_fakes.SHARE_SUB, "f-dir", [
        {"fid": "f-b", "file_name": "b.mkv", "dir": False, "size": 50, "share_fid_token": "t-b"},
        {"fid": "f-x", "file_name": "播放器.exe", "dir": False, "size": 5, "share_fid_token": "t-x"},
    ])
    cid = env.quark_candidate()
    preview = await env.acq.quark_info(candidate_id=cid, caller=MOUSE)
    assert preview["executables"] == ["Show/播放器.exe"] and "可执行文件" in preview["refused"]
    assert preview["auto_save"]["allowed"] is False
    for confirmed, part in ((True, None), (False, None), (False, ["Show/b.mkv"])):
        with pytest.raises(MediaMCPError, match="可执行文件"):
            await env.acq.quark_save(candidate_id=cid, type="movie", user_confirmed=confirmed, caller=MOUSE, select=part)
    with pytest.raises(MediaMCPError, match="可执行文件"):  # by link as well
        await env.transfer.submit(SHARE, "movie", caller="sub-mouse")
    assert env.jobs.all() == [] and env.quark.saves == [] and env.quark.dirs == {}


@pytest.mark.parametrize("added, error", [
    ({"fid": "f-x", "file_name": "setup.exe", "dir": False, "size": 5, "share_fid_token": "t-x"}, "可执行文件"),
    ({"fid": "f-c", "file_name": "c.mkv", "dir": False, "size": 5, "share_fid_token": "t-c"}, "changed after it was checked"),
])
async def test_share_changed_after_preflight_is_not_saved(env, monkeypatch, added, error):
    job = await env.transfer.start(SHARE, "movie", caller="sub-mouse")
    # the share gets a new file between the preflight and the background save
    monkeypatch.setitem(quark_fakes.SHARE_SUB, "f-dir", [*quark_fakes.SHARE_SUB["f-dir"], added])
    out = await env.transfer.run(job["id"])
    assert out["status"] == "failed" and error in out["error"]
    assert env.quark.saves == [] and env.quark.dirs == {}  # nothing written to the drive


async def test_save_binds_to_the_checked_files_not_to_folders(env, monkeypatch):
    """review R2: a file added to a folder after the last check (here: while the job folder is being made,
    right before the save) is not part of any save request: only checked file ids are sent, never a folder id."""
    added = {"fid": "f-x", "file_name": "setup.exe", "dir": False, "size": 5, "share_fid_token": "t-x"}

    def handler(request):
        if request.url.path == "/open/v1/dir" and request.method == "POST":
            monkeypatch.setitem(quark_fakes.SHARE_SUB, "f-dir", [*quark_fakes.SHARE_SUB["f-dir"], added])
        return env.quark.answer(request)

    t = QuarkTransfer(
        env.settings,
        quark=QuarkClient(open_auth(env.tokens, env.quark), poll_interval=0, task_timeout=5,
                          transport=httpx.MockTransport(handler)),
        openlist=env.transfer._openlist,
        storage=env.storage,
        jobs=env.jobs,
        capacity_lock=env.guard.lock,
    )
    job = await t.start(SHARE, "movie", caller="sub-mouse")
    out = await t.run(job["id"])
    assert quark_fakes.SHARE_SUB["f-dir"][-1] == added  # the share did change before the save
    assert out["status"] == "downloaded", out["error"]
    sent = [fid for s in env.quark.saves for fid in s["fid_list"]]
    assert sent == ["f-a", "f-b"]  # no "f-dir" (would save the folder as it is by then), no "f-x"
    assert [s["fid_token_list"] for s in env.quark.saves] == [["t-a"], ["t-b"]]
    assert env.quark.saves[1]["to_pdir_fid"] == env.quark.made[f"/media-mcp/{job['id']}/Show"]


async def test_share_with_two_entries_of_one_name_is_refused(env, monkeypatch):
    monkeypatch.setitem(quark_fakes.SHARE_SUB, "f-dir", [
        {"fid": "f-b", "file_name": "b.mkv", "dir": False, "size": 50, "share_fid_token": "t-b"},
        {"fid": "f-b2", "file_name": "b.mkv", "dir": False, "size": 60, "share_fid_token": "t-b2"},
    ])
    with pytest.raises(QuarkShareError, match="two entries named"):
        await env.transfer.start(SHARE, "movie", caller="sub-mouse")
    assert env.jobs.all() == []


async def test_nas_space_is_checked_before_anything_is_saved_to_the_drive(env):
    job = await env.transfer.start(SHARE, "movie", caller="sub-mouse")
    env.storage.free = 0
    out = await env.transfer.run(job["id"])
    assert out["status"] == "failed" and "not enough NAS space" in out["error"]
    assert env.quark.saves == [] and env.quark.dirs == {}


async def test_big_quark_share_is_not_stopped_and_reports_its_size(env, monkeypatch):
    monkeypatch.setitem(quark_fakes.SHARE_ROOT[1], "size", 80 * GiB)
    out = await env.acq.quark_save(candidate_id=env.quark_candidate(), type="movie", user_confirmed=True, caller=MOUSE)
    assert out["total_bytes"] == 80 * GiB + 50 and out["size_gib"] == 80.0 and "80.0 GiB" in out["size_notice"]
    await env.transfers_done()  # the fake copies only 150 bytes, so that job fails later; it was not refused


# ---------------------------------------------------------------- end to end + tool schema


async def test_search_then_automatic_download_end_to_end(tmp_path):
    releases = [rel(1, "[SubsPlease] Sousou no Frieren - 01 (1080p) [ABCD1234].mkv", seeders=120, info_hash=H1)]
    env = Env(tmp_path, releases=releases)
    found = await env.search.search("Sousou no Frieren", kind="anime", sources=["bt"], caller="sub-mouse")
    assert found["summary"]["high"] == 1
    cid = found["recommendation"]["candidate_id"]
    out = await env.acq.download(candidate_id=cid, type="anime", name="Sousou no Frieren (2023)", dest_hint="",
                                 season=1, user_confirmed=False, caller=MOUSE)
    assert out["auto"] is True
    assert env.aria2_fake.params("aria2.addUri")[0][0][0].startswith(f"magnet:?xt=urn:btih:{H1}")
    await env.pipeline.wait_idle()
    assert env.jobs.get(out["job_id"])["status"] == "downloaded"


async def test_search_then_the_agent_takes_the_series_and_not_the_recommended_film(tmp_path):
    releases = [rel(1, "Sousou no Frieren Movie 2160p WEB x265", size=30 * GiB, seeders=50, info_hash=H1),
                rel(1, "Sousou no Frieren S01 1080p WEB x264", size=30 * GiB, seeders=80, info_hash=H2)]
    env = Env(tmp_path, releases=releases)
    found = await env.search.search("Sousou no Frieren", kind="anime", sources=["bt"], caller="sub-mouse")
    assert found["summary"]["high"] == 2 and found["recommendation"]["candidate_id"] == found["candidates"][0]["candidate_id"]
    film, series = found["candidates"]
    assert "Movie" in film["title"] and series["recommended"] is False  # the recommendation only compares resolutions
    out = await env.acq.download(candidate_id=series["candidate_id"], type="anime", name="Sousou no Frieren (2023)",
                                 dest_hint="", season=1, user_confirmed=False, caller=MOUSE)
    assert out["auto"] is True and out["candidate"]["info_hash"] == H2
    await env.pipeline.wait_idle()


PROXY = f"{PROWLARR_URL}/1/download?apikey={KEY}&link=CfDJ8Pr0tected-Link_%2Bmagnet&file=Sousou+no+Frieren"
TORRENT_PROXY = f"{PROWLARR_URL}/1/download?apikey={KEY}&link=CfDJ8Pr0tected-Link_torrent&file=Sousou+no+Frieren"


def v3_release(download_url):
    """A ReleaseResource as Prowlarr v3.1.0.5799 returns it: magnetUrl is wrapped into its download proxy
    (Prowlarr.Api.V1/Search/SearchController -> DownloadMappingService.ConvertToProxyLink), like downloadUrl."""
    r = rel(1, "[SubsPlease] Sousou no Frieren - 01 (1080p) [ABCD1234].mkv", seeders=120, info_hash=H1, magnet=PROXY)
    r["downloadUrl"] = download_url
    return r


@pytest.mark.parametrize("download_url", [TORRENT_PROXY, None])
async def test_prowlarr_v3_proxied_magnet_is_used_first(tmp_path, download_url):
    env = Env(tmp_path, releases=[v3_release(download_url)])

    def grab(request):
        if request.url.params.get("link") == "CfDJ8Pr0tected-Link_+magnet":
            return httpx.Response(301, headers={"location": f"magnet:?xt=urn:btih:{H1}&dn=Sousou"})
        return httpx.Response(200, content=TORRENT)

    env.grab = grab
    found = await env.search.search("Sousou no Frieren", kind="anime", sources=["bt"], caller="sub-mouse")
    cand = found["candidates"][0]
    assert "CfDJ8" not in json.dumps(found) and KEY not in json.dumps(found)  # proxy links stay server side
    out = await env.acq.download(candidate_id=cand["candidate_id"], type="anime", name="Sousou no Frieren (2023)",
                                 dest_hint="", season=1, user_confirmed=True, caller=MOUSE)
    assert len(env.grabs) == 1  # the magnet proxy, not the torrent link
    url = str(env.grabs[0].url)
    assert "apikey" not in url and KEY not in url
    assert url == PROWLARR_URL + "/1/download?link=CfDJ8Pr0tected-Link_%2Bmagnet&file=Sousou+no+Frieren"
    assert env.aria2_fake.params("aria2.addUri")[0][0][0].startswith(f"magnet:?xt=urn:btih:{H1}")
    assert "aria2.addTorrent" not in env.aria2_fake.methods()
    await env.pipeline.wait_idle()
    assert env.jobs.get(out["job_id"])["status"] == "downloaded"


def test_torrent_info_hash():
    import hashlib

    assert TORRENT_HASH == hashlib.sha1(b"d6:lengthi1000e4:name7:bbb.mkve").hexdigest()
    for bad in (b"", b"<html>", b"d4:name1:xe", b"d3:abc", b"l4:infoe", b"d4:infod6:length"):
        with pytest.raises(MediaMCPError):
            torrent_info_hash(bad)


async def test_tool_schemas_take_candidates(tmp_path):
    s = Settings(storage_roots={"VideoStation": str(tmp_path), "share": str(tmp_path)}, state_dir=str(tmp_path))
    tools = {t.name: t for t in await build_server(s).list_tools()}
    dl = tools["media_download"].inputSchema
    assert {"candidate_id", "user_confirmed", "source"} <= set(dl["properties"]) and dl.get("required") == ["type"]
    save = tools["quark_share_save"].inputSchema
    assert {"candidate_id", "user_confirmed", "share_url"} <= set(save["properties"]) and save.get("required") == ["type"]
    assert "candidate_id" in tools["quark_share_info"].inputSchema["properties"]
    assert "confirm_large" not in json.dumps([t.inputSchema for t in tools.values()])


async def test_tools_route_source_or_candidate(tmp_path, monkeypatch):
    import media_mcp.server as server_module

    # task tools need the caller verified by CallerAuthMiddleware (M-864); stand in for it here
    monkeypatch.setattr(server_module, "caller_from_context", lambda ctx: MOUSE)
    s = Settings(storage_roots={"VideoStation": str(tmp_path), "share": str(tmp_path)}, state_dir=str(tmp_path),
                 downloader_egress_isolated=True)
    mcp = build_server(s)
    magnet = f"magnet:?xt=urn:btih:{H1}&dn=x"
    cases = [
        ("media_download", {"type": "movie"}, "give source"),
        ("media_download", {"type": "movie", "source": magnet, "candidate_id": "c-1"}, "not both"),
        ("media_download", {"type": "movie", "candidate_id": "c-0000000000000000"}, "run media_search again"),
        ("quark_share_save", {"type": "movie"}, "give share_url"),
        ("quark_share_save", {"type": "movie", "share_url": SHARE, "candidate_id": "c-1"}, "not both"),
        ("quark_share_save", {"type": "movie", "candidate_id": "c-0000000000000000"}, "run media_search again"),
        ("quark_share_info", {"candidate_id": "c-0000000000000000"}, "run media_search again"),
    ]
    for tool, args, message in cases:
        with pytest.raises(Exception, match=message):
            await mcp.call_tool(tool, args)


@pytest.mark.parametrize("response, kind_or_error", [
    (httpx.Response(200, content=TORRENT), "torrent"),
    (httpx.Response(302, headers={"location": f"magnet:?xt=urn:btih:{H1}"}), "magnet"),
    (httpx.Response(302, headers={"location": "https://tracker.example.org/x.torrent"}), "url"),
    (httpx.Response(200, content=b"<html>login</html>"), "did not return a .torrent"),
    (httpx.Response(302, headers={"location": "ftp://x"}), "neither a magnet nor a link"),
    (httpx.Response(401), "API key rejected"),
    (httpx.Response(500), "HTTP 500"),
    (httpx.Response(200, content=b"d4:info" + b"x" * 2000), "larger than"),
])
async def test_prowlarr_grab(response, kind_or_error):
    seen = []

    def handler(request):
        seen.append(request)
        return response

    client = ProwlarrClient(PROWLARR_URL, KEY, transport=httpx.MockTransport(handler))
    url = f"http://prowlarr.internal.example:1234/7/download?apikey={KEY}&link=abc"
    if kind_or_error in ("torrent", "magnet", "url"):
        kind, _value = await client.grab(url, max_bytes=1024)
        assert kind == kind_or_error
    else:
        with pytest.raises(MediaMCPError, match=kind_or_error) as exc:
            await client.grab(url, max_bytes=1024)
        assert KEY not in str(exc.value)
    # only the configured Prowlarr is ever asked, with the key in the header
    assert [str(r.url) for r in seen] == [PROWLARR_URL + "/7/download?link=abc"]  # apikey dropped from the query
    assert seen[0].headers["X-Api-Key"] == KEY


async def test_prowlarr_grab_needs_configuration_and_a_link():
    with pytest.raises(MediaMCPError, match="PROWLARR_URL"):
        await ProwlarrClient("", "").grab(f"{PROWLARR_URL}/1/download")
    with pytest.raises(MediaMCPError, match="no download link"):
        await ProwlarrClient(PROWLARR_URL, KEY).grab("")
