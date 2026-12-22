import asyncio
import json
import os

import anyio
import httpx
import pytest
from quark_fakes import ACCESS, NAS_FILES, SECRETS, FakeOpenList, FakeQuark, err, hexfid, ok, open_auth, write_tokens

from media_mcp.audit import AuditLog, flush_all

from media_mcp.config import Settings
from media_mcp.server import build_server
from media_mcp.errors import CapacityError, ConflictError, DisabledError, MediaMCPError, QuarkShareError
from media_mcp.jobs import JobStore
from media_mcp.openlist import OpenListClient
from media_mcp.quark import PAN_SHARE_DETAIL, QuarkClient
from media_mcp.quark_transfer import QuarkTransfer
from media_mcp.storage import Storage


class FixedSpaceStorage(Storage):
    """Storage whose free_space reports fixed numbers (to test the NAS reservation)."""

    def __init__(self, roots, *, total, free):
        super().__init__(roots)
        self.total, self.free = total, free

    def free_space(self, root):
        return {"root": root, "total_bytes": self.total, "free_bytes": self.free}

SHARE = "https://pan.quark.cn/s/abc123"


@pytest.fixture
def env(tmp_path):
    vs = tmp_path / "vs"
    (vs / "downloading").mkdir(parents=True)
    (tmp_path / "share").mkdir()

    class Env:
        pass

    e = Env()
    e.tmp = tmp_path
    e.vs = vs
    e.quark = FakeQuark()
    e.tokens = write_tokens(tmp_path / "state")  # the Owner's authorization (M-936)
    e.openlist = FakeOpenList(str(vs), quark=e.quark)
    e.settings = Settings(
        storage_roots={"VideoStation": str(vs), "share": str(tmp_path / "share")},
        state_dir=str(tmp_path / "state"),
        min_free_bytes=0,
        min_free_percent=0,
        copy_poll_interval=0.001,
        copy_stall_timeout=0.2,
        openlist_show_timeout=0.05,
    )
    e.jobs = JobStore(e.settings.state_dir)
    e.audit = AuditLog(e.settings.state_dir)

    def make(task_timeout=5, **overrides):
        settings = Settings(**{**e.settings.__dict__, **overrides}) if overrides else e.settings
        return QuarkTransfer(
            settings,
            quark=QuarkClient(open_auth(e.tokens, e.quark), poll_interval=0, task_timeout=task_timeout,
                              transport=httpx.MockTransport(e.quark.handler)),
            openlist=OpenListClient("http://ol", token="tok", transport=httpx.MockTransport(e.openlist.handler)),
            storage=Storage(e.settings.storage_roots),
            jobs=e.jobs,
            audit=e.audit,
        )

    def make_fixed(total, free, **overrides):
        settings = Settings(**{**e.settings.__dict__, **overrides})
        return QuarkTransfer(
            settings,
            quark=QuarkClient(open_auth(e.tokens, e.quark), poll_interval=0, task_timeout=5,
                              transport=httpx.MockTransport(e.quark.handler)),
            openlist=OpenListClient("http://ol", token="tok", transport=httpx.MockTransport(e.openlist.handler)),
            storage=FixedSpaceStorage(settings.storage_roots, total=total, free=free),
            jobs=e.jobs,
        )

    e.make = make
    e.make_fixed = make_fixed
    return e


def job_file_text(e, job_id):
    with open(os.path.join(e.settings.state_dir, "jobs", f"{job_id}.json"), encoding="utf-8") as f:
        return f.read()


async def test_full_transfer(env):
    env.quark.passcode = "pw12"
    t = env.make()
    preview = await t.inspect(SHARE + "?pwd=pw12")
    assert preview["file_count"] == 2 and preview["total_bytes"] == 150 and preview["has_passcode"] is True
    assert {e["name"] for e in preview["entries"]} == {"Show", "a.mkv"}

    job = await t.start(SHARE + "?pwd=pw12", "movie", caller="ci")  # passcode only in the URL
    job_id = job["id"]
    assert job["status"] == "queued" and job["backend"] == "quark" and job["caller"] == "ci"
    assert job["source"] == SHARE  # passcode not stored
    assert job["quark"]["drive_dir"] == f"/media-mcp/{job_id}"
    assert job["staging"] == {"root": "VideoStation", "local_path": f"downloading/{job_id}", "openlist_dir": f"/local/downloading/{job_id}"}
    assert env.quark.saves == []  # preflight saves nothing

    done = await t.run(job_id)  # passcode remembered in memory by start()
    assert done["status"] == "downloaded", done["error"]
    assert done["dest"] == f"downloading/{job_id}" and done["progress"]["files"] == 2 and done["progress"]["bytes"] == 150

    # Quark: saved into a new folder below the dedicated dir
    assert list(env.quark.made) == ["/media-mcp", f"/media-mcp/{job_id}", f"/media-mcp/{job_id}/Show"]
    # file by file, folder by folder (M-917 review R2): only checked file ids, never a folder id
    assert [(s["fid_list"], s["fid_token_list"], s["to_pdir_fid"]) for s in env.quark.saves] == [
        (["f-a"], ["t-a"], env.quark.made[f"/media-mcp/{job_id}"]),
        (["f-b"], ["t-b"], env.quark.made[f"/media-mcp/{job_id}/Show"]),
    ]
    # M-994: after the NAS copy checked out, the job folder (with its sub-folder) went to the recycle bin
    assert list(env.quark.dirs) == ["/media-mcp"] and env.quark.trash == [f"/media-mcp/{job_id}"]
    assert done["quark_cleanup"]["status"] == "done"
    # OpenList: the save folder listed before (job folder new) and after the job mkdir (it is the folder
    # OpenList serves), then the cache refreshed down to the job folder; copy without overwrite
    mirror = ["/mouse/quark", "/mouse/quark/media-mcp"]
    assert env.openlist.refreshed == [*mirror, *mirror, *mirror, f"/mouse/quark/media-mcp/{job_id}"]
    copies = [b for p, b in env.openlist.requests if p == "/api/fs/copy"]
    assert copies == [
        {"src_dir": f"/mouse/quark/media-mcp/{job_id}", "dst_dir": f"/local/downloading/{job_id}", "names": ["Show", "a.mkv"], "overwrite": False}
    ]
    assert ("/api/fs/mkdir", {"path": f"/local/downloading/{job_id}"}) in env.openlist.requests
    assert (env.vs / "downloading" / job_id / "Show" / "b.mkv").stat().st_size == 50

    # the job record never holds a token or the passcode
    text = job_file_text(env, job_id)
    assert "ci-secret" not in text and "pw12" not in text
    statuses = [e["status"] for e in done["events"]]
    assert statuses[0] == "queued" and statuses[-1] == "downloaded" and "downloading" in statuses


@pytest.mark.parametrize("bad_type", ["other", "music"])
async def test_only_supported_types(env, bad_type):
    with pytest.raises(MediaMCPError, match="movie, tv, anime, game"):
        await env.make().start(SHARE, bad_type)
    assert env.quark.requests == []


async def test_nas_capacity_refused_before_job(env):
    env.settings = Settings(**{**env.settings.__dict__, "min_free_bytes": 10**18})
    with pytest.raises(CapacityError, match="not enough NAS space"):
        await env.make().start(SHARE, "movie")
    assert env.jobs.list()["total"] == 0 and env.quark.saves == []


async def test_dead_share_refused_before_job(env):
    with pytest.raises(QuarkShareError):
        await env.make().start("https://pan.quark.cn/s/gone99", "tv")
    assert env.jobs.list()["total"] == 0


async def test_existing_quark_folder_is_not_reused(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.quark.dirs["/media-mcp"] = "d-save"
    env.quark.dirs[f"/media-mcp/{job['id']}"] = "d-existing"  # seen through OpenList (the API cannot list)
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "already exists" in out["error"]
    assert env.quark.saves == []
    assert [b["dir_path"] for b in map(json.loads, (r.content for r in env.quark.calls("/open/v1/dir")))] == ["media-mcp"]


async def test_quota_error_fails_job_with_clear_message(env):
    t = env.make()
    job = await t.start(SHARE, "anime")
    env.quark.save_error = err(32003, "capacity limit[{0}]")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "capacity / membership" in out["error"]
    assert [p for p, _ in env.openlist.requests if p == "/api/fs/copy"] == []


async def test_authorization_revoked_mid_job(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.quark.revoke()  # revoked in the Quark App (or the refresh token ran out)
    env.quark.echo_token = True
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "请 Owner 重新授权夸克" in out["error"]
    assert env.quark.saves == []
    text = job_file_text(env, job["id"])
    for piece in SECRETS:
        assert piece not in text and piece not in out["error"]


async def test_access_token_expiring_mid_job_is_rotated(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.quark.expire_access()
    out = await t.run(job["id"])
    assert out["status"] == "downloaded", out["error"]
    assert env.quark.rotations == 1 and env.tokens.load().access_token == "ci-secret-access-r1"
    assert "ci-secret" not in job_file_text(env, job["id"])


async def test_not_authorized_refused_before_job(env):
    os.unlink(env.tokens.path)
    with pytest.raises(MediaMCPError, match="请 Owner 授权夸克一次"):
        await env.make().start(SHARE, "movie")
    assert env.jobs.list()["total"] == 0 and env.quark.requests == []


async def test_quark_unavailable_mid_job(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.quark.token_error = httpx.Response(503, text="maintenance")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "Quark API unavailable" in out["error"]
    assert "授权" not in out["error"]  # not mistaken for an expired authorization
    assert env.quark.dirs == {} and env.quark.saves == []


async def test_save_dir_not_served_by_openlist_stops_before_saving(env):
    """QUARK_OPENLIST_SAVE_DIR shows another folder / account than the authorized drive: no save."""
    env.openlist.hide_jobs = True
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "OpenList does not show the new Quark folder" in out["error"]
    assert env.quark.saves == []
    assert [p for p, _ in env.openlist.requests if p == "/api/fs/copy"] == []


async def test_copy_task_failure(env):
    env.openlist.copy_state = 7
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "OpenList copy failed" in out["error"]
    assert "token=abc" not in out["error"]  # URLs from OpenList errors are stripped


async def test_incomplete_copy_detected(env):
    env.openlist.write_files = {"a.mkv": 100}  # Show/b.mkv never arrives
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "1/2 file(s)" in out["error"]
    assert out["nas_hold"] is False  # OpenList confirmed nothing is running


async def test_run_only_for_queued_quark_jobs(env):
    t = env.make()
    other = env.jobs.create(type="movie", source="magnet:?xt=urn:btih:1", job_id="not-quark")
    out = await t.run(other["id"])
    assert out["status"] == "failed" and "not a queued Quark transfer" in out["error"]


async def test_status_never_returns_account_details(env):
    out = await env.make().status()
    assert out["auth"] == "quark-open" and out["authorized"] is True and out["logged_in"] is True
    assert out["drive_free_bytes"] == 600 and out["access_expires_at"].endswith("(Asia/Shanghai)")
    assert "someone" not in json.dumps(out) and "u-1" not in json.dumps(out)
    env.quark.revoke()
    out = await env.make().status()
    assert out["authorized"] is True and out["logged_in"] is False and "请 Owner 重新授权夸克" in out["error"]
    env.quark.token_error = None
    os.unlink(env.tokens.path)
    out = await env.make().status()
    assert out["authorized"] is False and out["logged_in"] is False and "请 Owner 授权夸克一次" in out["error"]
    with open(env.tokens.path, "w") as f:
        f.write("{broken")
    out = await env.make().status()
    assert out["authorized"] is False and "token file unreadable" in out["error"]
    for piece in SECRETS:
        assert piece not in json.dumps(out)


# ---- review R1 ----


async def test_url_passcode_reaches_background_run_via_tool(env, monkeypatch):
    """Regression: a passcode given only as ?pwd= in the URL must survive into the background run."""
    import media_mcp.server as server_module
    from media_mcp.auth import Caller

    # task tools need the caller verified by CallerAuthMiddleware (M-864); stand in for it here
    monkeypatch.setattr(server_module, "caller_from_context", lambda ctx: Caller(sub="sub-mouse", label="mouse"))
    env.quark.passcode = "pw12"
    t = env.make()
    mcp = build_server(
        env.settings,
        quark=t._quark,
        openlist=t._openlist,
        storage=t._storage,
        jobs=env.jobs,
    )
    await mcp.call_tool("quark_share_save", {"share_url": SHARE + "?pwd=pw12", "type": "tv"})
    for _ in range(500):
        jobs = env.jobs.list()["jobs"]
        if jobs and jobs[0]["status"] in ("downloaded", "failed"):
            break
        await asyncio.sleep(0.01)
    job = env.jobs.get(jobs[0]["id"])
    assert job["status"] == "downloaded", job["error"]
    assert job["caller"] == "sub-mouse"  # the initiator is recorded on the job
    tokens = [json.loads(r.content) for r in env.quark.calls(PAN_SHARE_DETAIL)]
    assert tokens and all(b["passcode"] == "pw12" for b in tokens)
    assert "pw12" not in job_file_text(env, job["id"])


async def test_openlist_lookup_error_stops_before_any_write(env):
    """The job folder must be *confirmed* new by a complete OpenList listing; a failing one stops the job
    before the job folder is made and before any save."""
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.openlist.list_fail.add("/mouse/quark/media-mcp")
    out = await t.run(job["id"])
    assert out["status"] == "failed"
    assert list(env.quark.dirs) == ["/media-mcp"] and env.quark.saves == []  # only the save folder itself


async def test_quark_mkdir_error_stops_before_any_write(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.quark.dir_error = err(99999, "new format")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "may have changed" in out["error"]
    assert env.quark.dirs == {} and env.quark.saves == []


async def test_task_failure_echo_not_persisted(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.quark.task_error = ok({"status": 3, "message": f"bad request, access_token was {ACCESS}"})
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "save task failed" in out["error"]
    assert "ci-secret" not in job_file_text(env, job["id"])


async def test_reserve_is_max_of_bytes_and_percent(env):
    # 5 % of 10_000 = 500 > 100 bytes floor: share 150 -> needs 180 + 500 = 680
    t = env.make_fixed(10_000, 600, min_free_bytes=100, min_free_percent=5.0)
    with pytest.raises(CapacityError, match="reserve 500 B"):
        await t.start(SHARE, "movie")
    t = env.make_fixed(10_000, 680, min_free_bytes=100, min_free_percent=5.0)
    assert (await t.start(SHARE, "movie"))["status"] == "queued"
    # byte floor wins when it is larger than the percentage
    t = env.make_fixed(1_000, 10_000, min_free_bytes=20_000, min_free_percent=5.0)
    with pytest.raises(CapacityError, match="reserve 19.5 KiB"):
        await t.start(SHARE, "movie")


async def test_defaults_follow_s0_reserve():
    s = Settings.from_env({})
    assert s.min_free_bytes == 500 * 1024**3 and s.min_free_percent == 5.0 and s.quark_transfer_enabled is True
    assert s.quark_cleanup_enabled is True  # M-994, Owner 2026-12-21
    assert Settings.from_env({"QUARK_CLEANUP_ENABLED": "false"}).quark_cleanup_enabled is False


async def test_concurrent_transfers_reserve_space(env):
    # room for exactly one 150-byte share (180 with margin), not two
    t = env.make_fixed(10**6, 300)
    results = await asyncio.gather(t.start(SHARE, "movie"), t.start(SHARE, "movie"), return_exceptions=True)
    assert sorted(type(r).__name__ for r in results) == ["CapacityError", "dict"]
    assert env.jobs.list()["total"] == 1
    err_text = str(next(r for r in results if isinstance(r, Exception)))
    assert "other transfers in flight 180 B" in err_text


async def test_space_rechecked_before_copy(env):
    t = env.make_fixed(10**6, 300)
    job = await t.start(SHARE, "movie")
    # another transfer got admitted meanwhile (e.g. after the free space changed)
    other = env.jobs.create(type="movie", source="x", job_id="other-quark")
    env.jobs.update("other-quark", backend="quark", total_bytes=150)
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "not enough NAS space" in out["error"]
    assert [p for p, _ in env.openlist.requests if p in ("/api/fs/mkdir", "/api/fs/copy")] == []
    assert other["status"] == "queued"


async def test_partially_copied_jobs_reserve_only_the_rest(env):
    env.jobs.create(type="movie", source="x", job_id="half")
    env.jobs.update("half", status="downloading", backend="quark", total_bytes=1000, progress={"bytes": 900})
    # outstanding = 1200 - 900 = 300; share needs 180 -> 480
    assert (await env.make_fixed(10**6, 480).start(SHARE, "movie"))["status"] == "queued"
    with pytest.raises(CapacityError):
        await env.make_fixed(10**6, 479 + 180).start(SHARE, "movie")


async def test_kill_switch(env):
    t = env.make_fixed(10**6, 10**6, quark_transfer_enabled=False)
    with pytest.raises(MediaMCPError, match="disabled"):
        await t.start(SHARE, "movie")
    assert env.quark.requests == [] and env.jobs.list()["total"] == 0


# ---- review R2: the reservation stays until OpenList is known to have stopped ----


async def test_failed_status_queries_keep_the_reservation(env):
    env.openlist.write_files = {"a.mkv": 100}  # 100 of 150 bytes on disk -> 80 still reserved
    env.settings = Settings(**{**env.settings.__dict__, "copy_stall_timeout": 0.05})
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.openlist.tasks_fail = True
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "status unknown" in out["error"]
    assert out["copy_started"] is True and out["nas_hold"] is True
    assert "reservation is kept" in out["events"][-1]["note"]
    # a new transfer must still count the held job: 180 + 80 = 260 > 200
    with pytest.raises(CapacityError, match="other transfers in flight 80 B"):
        await env.make_fixed(10**6, 200).start(SHARE, "movie")
    # OpenList reachable again and nothing of that job is running -> hold released, space admitted
    env.openlist.tasks_fail = False
    assert (await env.make_fixed(10**6, 200).start(SHARE, "movie"))["status"] == "queued"
    held = env.jobs.get(job["id"])
    assert held["nas_hold"] is False and "reservation released" in held["events"][-1]["note"]


async def test_lost_copy_response_with_running_tasks_holds(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.openlist.copy_times_out = True  # OpenList accepted the copy, the response was lost
    out = await t.run(job["id"])
    assert out["status"] == "failed" and out["nas_hold"] is True
    assert await t.release_holds() == []  # its tasks are still running
    for task in env.openlist.tasks:
        task["state"] = 2
    assert await t.release_holds() == [job["id"]]
    assert env.jobs.get(job["id"])["nas_hold"] is False


async def test_failures_with_stopped_copy_release_immediately(env):
    env.openlist.copy_state = 7  # OpenList reports the copy failed; nothing left running
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and out["nas_hold"] is False


async def test_failures_before_copy_never_hold(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.quark.save_error = err(32003, "capacity limit")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and out["nas_hold"] is False and "copy_started" not in out


# ---- review R3 ----


class FreeTrackingStorage(Storage):
    """free_space derived from the bytes really under downloading/; after being sampled, it lets an
    in-flight OpenList copy write 20 more bytes (a write landing between the two samples)."""

    def __init__(self, roots, *, base, writer_path):
        super().__init__(roots)
        self.base, self.writer_path, self.calls = base, writer_path, []

    def tree_stats(self, root, path, max_entries=100_000):
        self.calls.append(("tree_stats", path))
        return super().tree_stats(root, path, max_entries)

    def free_space(self, root):
        self.calls.append(("free_space", root))
        used = super().tree_stats("VideoStation", "downloading")["bytes"]
        free = self.base - used
        with open(self.writer_path, "ab") as f:
            f.write(b"y" * 20)
        return {"root": root, "total_bytes": 10**6, "free_bytes": free}


async def test_progress_sampled_before_free_space(env):
    # an in-flight job: 150 bytes announced (180 reserved), 100 already on disk
    inflight = env.vs / "downloading" / "inflight"
    inflight.mkdir(parents=True)
    (inflight / "a.mkv").write_bytes(b"x" * 100)
    env.jobs.create(type="movie", source="x", job_id="inflight")
    env.jobs.update(
        "inflight", status="downloading", backend="quark", total_bytes=150, copy_started=True,
        staging={"root": "VideoStation", "local_path": "downloading/inflight", "openlist_dir": "/local/downloading/inflight"},
    )
    storage = FreeTrackingStorage(env.settings.storage_roots, base=350, writer_path=str(inflight / "a.mkv"))
    t = QuarkTransfer(
        env.settings,
        quark=env.make()._quark,
        openlist=env.make()._openlist,
        storage=storage,
        jobs=env.jobs,
    )
    # progress first: outstanding 180-100 = 80; free = 350-100 = 250 (the 20 bytes land after both samples)
    # -> needs 180 + 80 = 260 > 250: refused. Sampling free space first would see outstanding 60 and admit it.
    with pytest.raises(CapacityError, match="other transfers in flight 80 B"):
        await t.start(SHARE, "movie")
    kinds = [c[0] for c in storage.calls]
    assert kinds.index("tree_stats") < kinds.index("free_space")


async def test_copy_request_lost_before_enqueue_keeps_reservation(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.openlist.copy_lost_before_enqueue = True  # no answer, and nothing visible in OpenList (yet)
    out = await t.run(job["id"])
    assert out["status"] == "failed" and out["nas_hold"] is True and out["copy_submit_unknown"] is True
    assert "operator releases it" in out["events"][-1]["note"]
    assert await t.release_holds() == []  # empty task lists are not proof: the copy may still arrive
    jid = job["id"]

    def task(name, state):
        return {"id": f"late-{name}", "state": state, "error": "",
                "name": f"copy [/mouse/quark](/media-mcp/{jid}/{name}) to [/local](/downloading/{jid})"}

    env.openlist.tasks.append(task("a.mkv", 2))  # the late copy shows up, one item finished
    assert await t.release_holds() == []
    env.openlist.tasks.append(task("Show", 1))  # the other item still running
    assert await t.release_holds() == []
    env.openlist.tasks[-1]["state"] = 2  # every requested item reached a terminal state
    assert await t.release_holds() == [jid]
    assert env.jobs.get(jid)["nas_hold"] is False
    # while it was held, its space was counted for new transfers
    held_events = [e.get("note", "") for e in env.jobs.get(jid)["events"]]
    assert any("confirmed finished" in n for n in held_events)


async def test_lost_copy_request_blocks_admission_until_confirmed(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.openlist.copy_lost_before_enqueue = True
    await t.run(job["id"])
    # 180 still reserved for the unknown copy: a second 150-byte share needs 180 + 180 = 360 > 300
    with pytest.raises(CapacityError, match="other transfers in flight 180 B"):
        await env.make_fixed(10**6, 300).start(SHARE, "movie")


async def test_copy_refused_with_an_answer_releases(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.openlist.copy_refused = True  # OpenList answered: nothing enqueued, nothing running
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "exists" in out["error"]
    assert out["copy_submit_unknown"] is False and out["nas_hold"] is False


# ---- review R4 ----


async def test_proxy_json_504_on_copy_keeps_reservation(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.openlist.copy_proxy_504 = True  # JSON body, but from a proxy: OpenList may still enqueue the copy
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "504" in out["error"]
    assert out["copy_submit_unknown"] is True and out["nas_hold"] is True
    assert await t.release_holds() == []  # empty task lists do not prove anything here


def _done_task(jid, name):
    return {"id": f"d-{name}", "state": 2, "error": "",
            "name": f"copy [/mouse/quark](/media-mcp/{jid}/{name}) to [/local](/downloading/{jid})"}


def test_terminal_check_matches_full_source_paths():
    job = {"id": "j1", "copy_submit_unknown": True, "copy_names": ["a.mkv", "a.mkv.bak"],
           "quark": {"openlist_dir": "/mouse/quark/media-mcp/j1"},
           "staging": {"openlist_dir": "/local/downloading/j1"}}
    bak_only = [_done_task("j1", "a.mkv.bak")["name"]]
    assert QuarkTransfer._copy_terminal(job, [], bak_only) is False  # a.mkv not seen yet
    both = bak_only + [_done_task("j1", "a.mkv")["name"]]
    assert QuarkTransfer._copy_terminal(job, [], both) is True
    # a same-prefix sibling directory / other job never counts
    other = [_done_task("j10", "a.mkv")["name"], "copy [/mouse/quark](/media-mcp/j1/a.mkv2) to [/local](/downloading/j1)"]
    assert QuarkTransfer._copy_terminal({**job, "copy_names": ["a.mkv"]}, [], other) is False
    # unparsable names never count as finished
    assert QuarkTransfer._copy_terminal({**job, "copy_names": ["a.mkv"]}, [], ["something /j1/a.mkv"]) is False
    assert QuarkTransfer._task_paths(_done_task("j1", "Show (2020)")["name"]) == (
        "/mouse/quark/media-mcp/j1/Show (2020)", "/local/downloading/j1")
    # M-1017 review R2: the same sources copied to another place are not the request that got no answer
    for target in ("[/local](/elsewhere)", "[/local](/downloading)", "[/local](/downloading/j1/sub)",
                   "[/local](/downloading/j10)", "[/other](/downloading/j1)"):
        moved = [n.replace("[/local](/downloading/j1)", target) for n in both]
        assert QuarkTransfer._copy_terminal(job, [], moved) is False, target
        assert QuarkTransfer._copy_terminal(job, [], [*moved, both[0]]) is False, target
    assert QuarkTransfer._copy_terminal({**job, "staging": None}, [], both) is False


async def test_same_prefix_finished_task_does_not_release(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.openlist.copy_lost_before_enqueue = True
    out = await t.run(job["id"])
    assert out["nas_hold"] is True and out["copy_names"] == ["Show", "a.mkv"]
    jid = job["id"]
    env.openlist.tasks += [_done_task(jid, "Show"), _done_task(jid, "a.mkv.bak")]
    assert await t.release_holds() == []  # "a.mkv.bak" finishing says nothing about "a.mkv"
    env.openlist.tasks.append(_done_task(jid, "a.mkv"))
    assert await t.release_holds() == [jid]


async def test_a_finished_copy_of_the_same_files_to_another_place_does_not_release(env):
    """M-1017 review R2: the request that got no answer may still be queued."""
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.openlist.copy_lost_before_enqueue = True
    jid = job["id"]
    assert (await t.run(jid))["nas_hold"] is True
    for name in ("Show", "a.mkv"):
        task = _done_task(jid, name)
        env.openlist.tasks.append({**task, "name": task["name"].replace(f"(/downloading/{jid})", "(/elsewhere)")})
    assert await t.release_holds() == [] and env.jobs.get(jid)["nas_hold"] is True
    env.openlist.tasks += [_done_task(jid, "Show"), _done_task(jid, "a.mkv")]
    assert await t.release_holds() == [jid]


# ---- review R5: directory copy, parent finishing while its children are enqueued ----


async def test_parent_dir_finishing_between_queries_does_not_release(env):
    """OpenList (copy_move.go): a directory copy task enqueues one task per child, then is marked
    finished. If that happens between our two task-list reads, reading `undone` first would see
    no child and then the finished parent, and release the reservation while children still write."""
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.openlist.copy_lost_before_enqueue = True
    out = await t.run(job["id"])
    assert out["nas_hold"] is True and out["copy_names"] == ["Show", "a.mkv"]
    jid = job["id"]
    env.openlist.tasks.append(_done_task(jid, "a.mkv"))  # the file item already finished

    def task(src, state):
        return {"id": f"t-{src}", "state": state, "error": "",
                "name": f"copy [/mouse/quark](/media-mcp/{jid}/{src}) to [/local](/downloading/{jid})"}

    def parent_finishes_after_first_query(path):
        env.openlist.after_task_query = None
        env.openlist.tasks.append(task("Show/b.mkv", 1))  # child enqueued ...
        env.openlist.tasks.append(task("Show", 2))  # ... then the parent is marked finished

    env.openlist.task_queries.clear()
    env.openlist.after_task_query = parent_finishes_after_first_query
    assert await t.release_holds() == []  # done (no "Show" yet) is read before undone
    assert env.openlist.task_queries[:2] == ["done", "undone"]
    assert await t.release_holds() == []  # now "Show" is done, but its child is still running
    env.openlist.tasks[-2]["state"] = 2  # the child finishes
    assert await t.release_holds() == [jid]


async def test_wait_copy_reads_done_before_undone(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.openlist.task_queries.clear()
    out = await t.run(job["id"])
    assert out["status"] == "downloaded"
    assert env.openlist.task_queries[:2] == ["done", "undone"]


# ---- review R4 ----


async def test_new_authorization_mid_job_stops_before_writing_into_another_drive(env):
    """The job made its folder and saved with authorization A; the Owner then authorized again (B, maybe
    another account): the next write (the sub-folder) must not happen with B."""
    t = env.make()
    job = await t.start(SHARE, "movie")
    original = env.quark.answer

    def reauthorize_after_first_save(request):
        resp = original(request)
        if request.url.path == "/open/v1/share/saveas" and len(env.quark.saves) == 1:
            write_tokens(env.tmp / "state", access_token="ci-secret-access-B", grant="ci-grant-2")
            env.quark.valid_access.add("ci-secret-access-B")
        return resp

    env.quark.answer = reauthorize_after_first_save
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "authorization changed while this job was running" in out["error"]
    assert len(env.quark.saves) == 1 and f"/media-mcp/{job['id']}/Show" not in env.quark.dirs
    assert all(r.url.params.get("access_token") != "ci-secret-access-B" for r in env.quark.requests)
    assert [p for p, _ in env.openlist.requests if p == "/api/fs/copy"] == []
    # the same drive still holds a part of the share: not saved a second time (M-1024 review R2)
    with pytest.raises(ConflictError, match="Not saving this share a second time"):
        await t.start(SHARE, "movie")
    # once its folder is certainly deleted, a new job runs on the new authorization
    env.jobs.update(job["id"], quark_cleanup={"status": "done", "bytes": 150})
    job2 = await t.start(SHARE, "movie")
    assert (await t.run(job2["id"]))["status"] == "downloaded"


# ---- M-996: NAS index folders ----


async def test_nas_index_files_do_not_fail_a_finished_copy(env):
    """M-934 run 3: the NAS indexed the copied video (`@eaDir/<name>/SYNOINDEX_MEDIA_INFO`, 468 bytes) and the
    job failed with 2/1 file(s); the index folders are not part of the copy."""
    env.openlist.write_files = {
        **NAS_FILES,
        "@eaDir/a.mkv/SYNOINDEX_MEDIA_INFO": 468,
        "Show/@eaDir/b.mkv/SYNOINDEX_MEDIA_INFO": 468,
    }
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["status"] == "downloaded", out.get("error")
    assert (out["progress"]["files"], out["progress"]["bytes"]) == (2, 150)


async def test_real_extra_file_still_fails_the_copy(env):
    env.openlist.write_files = {**NAS_FILES, "@eaDir/a.mkv/SYNOINDEX_MEDIA_INFO": 468, "Show/extra.txt": 1}
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "3/2 file(s), 151/150 bytes" in out["error"]


def _share_entry(fid, name, *, dir=False, size=0):
    return {"fid": fid, "file_name": name, "dir": dir, "size": size, "share_fid_token": "t-" + fid}


def _share_with_index_folders(monkeypatch, top_index, show_index):
    """The fixture share plus `@eaDir` folders: `top_index` / `show_index` = their sub-tree as
    {fid: [entries]}, the folder itself listed by fid "f-idx" (top level) and "f-idx2" (in Show)."""
    import quark_fakes

    monkeypatch.setattr(quark_fakes, "SHARE_ROOT", [*quark_fakes.SHARE_ROOT, _share_entry("f-idx", "@eaDir", dir=True)])
    monkeypatch.setattr(quark_fakes, "SHARE_SUB", {
        "f-dir": [*quark_fakes.SHARE_SUB["f-dir"], _share_entry("f-idx2", "@eaDir", dir=True)],
        **top_index,
        **show_index,
    })


async def test_index_folders_uploaded_with_a_share_are_neither_counted_nor_saved(env, monkeypatch):
    """Both sides skip the same folders: a share uploaded from a NAS may carry `@eaDir`; once every file in it
    is confirmed to be index data it is not saved, so the copy holds exactly the counted files."""
    _share_with_index_folders(
        monkeypatch,
        {
            "f-idx": [_share_entry("f-n", "a.mkv", dir=True), _share_entry("f-i4", "a.mkv@SynoEAStream", size=60)],
            "f-n": [_share_entry("f-i1", "SYNOINDEX_MEDIA_INFO", size=468),
                    _share_entry("f-i3", "SYNOVIDEO_VIDEO_SCREENSHOT.jpg", size=900),
                    _share_entry("f-i5", "SYNOPHOTO_THUMB_M.jpg", size=300)],
        },
        {"f-idx2": [_share_entry("f-n2", "b.mkv", dir=True)],
         "f-n2": [_share_entry("f-i2", "SYNOINDEX_MEDIA_INFO", size=468)]},
    )
    t = env.make()
    preview = await t.inspect(SHARE)
    assert (preview["file_count"], preview["total_bytes"]) == (2, 150)
    assert preview["not_saved"] == ["@eaDir", "Show/@eaDir"]
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["status"] == "downloaded", out.get("error")
    assert sorted(f for s in env.quark.saves for f in s["fid_list"]) == ["f-a", "f-b"]
    assert not any("@eaDir" in d for d in env.quark.made)


@pytest.mark.parametrize("index_tree", [
    # review R1 (M-996): content inside a share's `@eaDir` that is not index data
    {"f-idx": [_share_entry("f-film", "film.mkv", size=5000)]},
    {"f-idx": [_share_entry("f-n", "x", dir=True)], "f-n": [_share_entry("f-i1", "SYNOINDEX_MEDIA_INFO", size=468),
                                                           _share_entry("f-film", "film.mkv", size=5000)]},
    {"f-idx": [_share_entry("f-n", "x", dir=True)], "f-n": [_share_entry("f-film", "SYNOINDEX_MEDIA_INFO.mkv", size=5000)]},
    # review R2: an ordinary photo whose name merely starts with SYNO, directly in @eaDir or one level down
    {"f-idx": [_share_entry("f-photo", "SYNOLOGY_DS923.jpg", size=4000)]},
    {"f-idx": [_share_entry("f-n", "x", dir=True)], "f-n": [_share_entry("f-photo", "SYNOLOGY_DS923.jpg", size=4000)]},
    # index names in places the NAS never writes them
    {"f-idx": [_share_entry("f-i1", "SYNOINDEX_MEDIA_INFO", size=468)]},
    {"f-idx": [_share_entry("f-n", "x", dir=True)], "f-n": [_share_entry("f-m", "y", dir=True)],
     "f-m": [_share_entry("f-i1", "SYNOINDEX_MEDIA_INFO", size=468)]},
    {"f-idx": [_share_entry("f-n", "x", dir=True)], "f-n": [_share_entry("f-i4", "x@SynoEAStream", size=60)]},
])
async def test_share_with_unconfirmed_content_in_an_index_folder_is_refused(env, monkeypatch, index_tree):
    """A share holding `cover.jpg` and `@eaDir/film.mkv` must not save only the cover and report success:
    anything in an index folder that is not index data refuses the whole share, before a job exists (M-1025: the
    preview says so and still shows the entries, so another part can be chosen)."""
    _share_with_index_folders(monkeypatch, index_tree, {})
    t = env.make()
    preview = await t.inspect(SHARE)
    assert "not a NAS index file" in preview["refused"]
    with pytest.raises(QuarkShareError, match="not a NAS index file"):
        await t.start(SHARE, "movie")
    assert env.jobs.all() == [] and env.quark.saves == [] and env.quark.dirs == {}


async def test_share_changed_to_hide_content_in_an_index_folder_fails_before_saving(env, monkeypatch):
    """Checked clean, then a film appears in `@eaDir` before the run: refused at the re-check, nothing saved."""
    t = env.make()
    job = await t.start(SHARE, "movie")
    _share_with_index_folders(monkeypatch, {"f-idx": [_share_entry("f-film", "film.mkv", size=5000)]}, {})
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "not a NAS index file" in out["error"]
    assert env.quark.saves == []


# ---- M-994: delete the job's own Quark folder once the NAS copy checked out ----


def cleanup_events(e):
    flush_all()
    path = os.path.join(e.settings.state_dir, "audit.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        return [r for r in map(json.loads, f) if r.get("event") == "quark_cleanup"]


async def test_cleanup_deletes_only_its_own_folder(env):
    t = env.make()
    job = await t.start(SHARE, "movie", caller="ci")
    jid = job["id"]
    # the per-file list of the share, recorded at preflight (relative path = path on the NAS)
    assert job["manifest"] == [{"path": "Show/b.mkv", "size": 50}, {"path": "a.mkv", "size": 100}]
    # other things in the drive, also inside the dedicated folder: never touched
    env.quark.dirs["/media-mcp"] = hexfid(90)
    env.quark.dirs["/media-mcp/older-job"] = hexfid(91)
    env.quark.dirs["/Photos"] = hexfid(92)

    out = await t.run(jid)
    assert out["status"] == "downloaded" and out["error"] == ""
    folder_fid = out["quark"]["folder_fid"]
    # the fid mkdir returned for /media-mcp/<job_id>, recorded on the job
    assert folder_fid == env.quark.made[f"/media-mcp/{jid}"] and folder_fid not in (hexfid(90), hexfid(91), hexfid(92))
    assert env.quark.deletes == [{"action_type": 1, "fid_list": [folder_fid], "exclude_fids": []}]
    assert env.quark.trash == [f"/media-mcp/{jid}"]
    assert env.quark.dirs == {"/media-mcp": hexfid(90), "/media-mcp/older-job": hexfid(91), "/Photos": hexfid(92)}
    cleanup = out["quark_cleanup"]
    assert cleanup["status"] == "done" and cleanup["verified"] is True and cleanup["task_id"] == "del-1"
    assert cleanup["folder"] == f"/media-mcp/{jid}" and cleanup["fids"] == [folder_fid]
    assert "in the Quark recycle bin" in out["events"][-1]["note"] and out["events"][-1]["status"] == "downloaded"
    # the NAS copy is untouched
    assert (env.vs / "downloading" / jid / "a.mkv").stat().st_size == 100
    assert (env.vs / "downloading" / jid / "Show" / "b.mkv").stat().st_size == 50

    [event] = cleanup_events(env)
    assert event["trigger"] == "auto" and event["outcome"] == "done" and event["caller"] == "ci"
    assert event["job_id"] == jid and event["fids"] == [folder_fid] and event["folder"] == f"/media-mcp/{jid}"
    text = open(os.path.join(env.settings.state_dir, "audit.jsonl"), encoding="utf-8").read() + job_file_text(env, jid)
    assert not any(piece in text for piece in SECRETS)

    with pytest.raises(ConflictError, match="deleted already"):
        await t.retry_cleanup(jid, caller="ci")
    assert len(env.quark.deletes) == 1


# ---- M-998: production file/info names the ancestors under `missing` ----


async def test_cleanup_works_with_the_production_file_info_shape(env):
    """job 20261221-101948-d202b6 got saved_listing_error "...entry without file_name..." -> skipped. The fake
    answers like production (`missing`); the record is made and the job folder deleted."""
    assert env.quark.full_path_key == "missing"
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["quark"]["saved_listing"] is not None and "saved_listing_error" not in out["quark"]
    assert out["quark_cleanup"]["status"] == "done" and env.quark.trash == [f"/media-mcp/{job['id']}"]


async def test_an_ancestor_without_a_usable_name_still_keeps_the_folder(env):
    env.quark.info_override = lambda path, d: {**d, "full_path": [{"fid": "x"} for _ in d.get("full_path") or []]}
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["status"] == "downloaded" and out["quark"]["saved_listing"] is None
    assert "without a usable name" in out["quark"]["saved_listing_error"]
    assert out["quark_cleanup"]["status"] == "skipped" and env.quark.deletes == []


@pytest.mark.parametrize(
    "nas, why",
    [
        ({"a.mkv": 90, "Show/b.mkv": 60}, "with another size"),  # same count and total, other sizes
        ({"a.mkv": 100, "Show/c.mkv": 50}, "missing (Show/b.mkv)"),  # same count and total, another file
    ],
)
async def test_mismatch_is_not_downloaded_and_keeps_the_quark_folder(env, nas, why):
    """M-1024 review R2: matching totals are not enough, the caller would organize the wrong files."""
    env.openlist.write_files = nas
    t = env.make()
    job = await t.start(SHARE, "movie", caller="ci")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "does not match the share file by file" in out["error"] and why in out["error"]
    assert "quark_cleanup" not in out and cleanup_events(env) == [] and out["nas_hold"] is False
    assert env.quark.deletes == [] and f"/media-mcp/{job['id']}" in env.quark.dirs
    with pytest.raises(MediaMCPError, match="has no Quark cleanup"):
        await t.retry_cleanup(job["id"], caller="ci")
    with pytest.raises(ConflictError):  # nor is it taken back
        await t.recheck(job["id"])
    assert env.quark.deletes == []


@pytest.mark.parametrize("failures, status", [(2, "downloaded"), (3, "failed")])
async def test_a_copy_that_cannot_be_compared_is_not_downloaded(env, failures, status):
    t = env.make()
    job = await t.start(SHARE, "movie")
    real, left = t._staged_tree, [failures]

    def flaky(j):
        if left[0]:
            left[0] -= 1
            raise OSError("stale file handle")
        return real(j)

    t._staged_tree = flaky
    out = await t.run(job["id"])
    assert out["status"] == status
    if status == "failed":
        assert env.quark.deletes == []
        assert "could not be compared with the share" in out["error"]
        assert (await t.recheck(job["id"]))["status"] == "downloaded"  # readable again: taken back, nothing copied twice


async def test_job_without_manifest_is_not_cleaned(env):
    """A transfer started before M-994 has no per-file list: nothing to check against, nothing deleted."""
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.jobs.update(job["id"], manifest=None)
    out = await t.run(job["id"])
    assert out["status"] == "downloaded"
    assert out["quark_cleanup"]["status"] == "skipped" and "no per-file list" in out["quark_cleanup"]["reason"]
    assert env.quark.deletes == []


@pytest.mark.parametrize("failure, status", [
    (err(41001, "file not found"), "failed"),  # Quark refused it: certainly not deleted -> a retry deletes
    (httpx.ConnectError("connection reset"), "unknown"),  # no answer: Quark may have carried it out -> never resent
])
async def test_failed_delete_does_not_fail_the_job_and_can_be_retried(env, failure, status):
    env.quark.delete_error = failure
    t = env.make()
    job = await t.start(SHARE, "movie", caller="ci")
    jid = job["id"]
    out = await t.run(jid)
    assert out["status"] == "downloaded" and out["error"] == "" and out["dest"] == f"downloading/{jid}"
    cleanup = out["quark_cleanup"]
    assert cleanup["status"] == status and cleanup["reason"] and cleanup["attempts"] == 1 and "task_id" not in cleanup
    if status == "failed":
        assert "is kept" in out["events"][-1]["note"] and "quark_cleanup_retry" in out["events"][-1]["note"]
    else:
        assert "may already be in the recycle bin" in out["events"][-1]["note"] and "kept" not in out["events"][-1]["note"]
    assert f"/media-mcp/{jid}" in env.quark.dirs and env.quark.trash == []
    assert [e["outcome"] for e in cleanup_events(env)] == [status]

    env.quark.delete_error = None
    res = await t.retry_cleanup(jid, caller="sub-owner", caller_label="owner")
    if status == "unknown":
        # review R2 #3: the first request may still be queued and there is no task to ask: nothing is sent again,
        # even though the folder is still there
        assert res["quark_cleanup"]["status"] == "unknown" and res["quark_cleanup"]["attempts"] == 2
        reason = res["quark_cleanup"]["reason"]
        # review R3 #4: only a read-only look is suggested, never deleting by hand (nothing was checked on this path)
        assert "no task to ask" in reason and "read only" in reason and "no reason to delete it by hand" in reason
        assert len(env.quark.calls("/open/v1/file/delete")) == 1 and env.quark.trash == []
        assert [e["outcome"] for e in cleanup_events(env)] == ["unknown", "unknown"]
        return
    assert res["quark_cleanup"]["status"] == "done" and res["quark_cleanup"]["attempts"] == 2
    assert env.quark.trash == [f"/media-mcp/{jid}"] and env.jobs.get(jid)["status"] == "downloaded"
    retry = cleanup_events(env)[-1]
    assert retry["trigger"] == "retry" and retry["caller"] == "sub-owner" and retry["job_caller"] == "ci"
    assert retry["outcome"] == "done" and retry["fids"] == [out["quark"]["folder_fid"]]


# ---- review R1 #3: an accepted delete is tracked by its task; unknown is never reported as kept ----


async def test_lost_task_answer_is_unknown_and_retry_asks_the_task_first(env):
    env.quark.delete_task_error = httpx.ConnectError("reset")
    t = env.make()
    job = await t.start(SHARE, "movie", caller="ci")
    out = await t.run(job["id"])
    cleanup = out["quark_cleanup"]
    assert out["status"] == "downloaded" and cleanup["status"] == "unknown" and cleanup["task_id"] == "del-1"
    assert "may already be in the recycle bin" in out["events"][-1]["note"]
    event = cleanup_events(env)[-1]
    assert event["outcome"] == "unknown" and event["task_id"] == "del-1"

    env.quark.delete_task_error = None
    res = await t.retry_cleanup(job["id"], caller="ci")
    assert res["quark_cleanup"]["status"] == "done"
    assert len(env.quark.deletes) == 1  # the recorded task decided; no second delete request
    assert env.quark.calls("/open/v1/file/info") and len(env.quark.calls("/open/v1/file/delete")) == 1


async def test_running_delete_task_stays_unknown_until_quark_finishes(env):
    env.quark.delete_task_status = 1
    t = env.make()
    original = env.quark.answer

    def no_wait_for_delete_tasks(request):  # save tasks keep their timeout; the delete task gets none
        if request.url.path == "/open/v1/file/delete":
            t._quark._task_timeout = 0
        return original(request)

    env.quark.answer = no_wait_for_delete_tasks
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["quark_cleanup"]["status"] == "unknown" and "did not finish" in out["quark_cleanup"]["reason"]
    res = await t.retry_cleanup(job["id"])
    assert res["quark_cleanup"]["status"] == "unknown" and "not finished" in res["quark_cleanup"]["reason"]
    env.quark.delete_task_status = 2
    res = await t.retry_cleanup(job["id"])
    assert res["quark_cleanup"]["status"] == "done" and len(env.quark.deletes) == 1


async def test_delete_carried_out_but_answer_lost_is_not_sent_again(env):
    env.quark.delete_lost = True  # Quark deleted it, the answer never arrived
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["quark_cleanup"]["status"] == "unknown" and env.quark.trash == [f"/media-mcp/{job['id']}"]
    env.quark.delete_lost = False
    res = await t.retry_cleanup(job["id"])
    # no task to ask: still unknown (never "kept"), and nothing sent again
    assert res["quark_cleanup"]["status"] == "unknown" and "no task to ask" in res["quark_cleanup"]["reason"]
    assert "recycle bin" in res["quark_cleanup"]["reason"]
    assert len(env.quark.deletes) == 1


async def test_failed_delete_task_is_checked_again_before_another_delete(env):
    env.quark.delete_task_status = 3
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["quark_cleanup"]["status"] == "failed" and "partly deleted" in out["quark_cleanup"]["reason"]
    # (the fake carried the delete out anyway): the retry cannot confirm the folder -> unknown, nothing sent
    res = await t.retry_cleanup(job["id"])
    assert res["quark_cleanup"]["status"] == "unknown" and len(env.quark.deletes) == 1


# ---- review R2 #3: while a delete may still be carried out, nothing is sent again ----


async def test_delete_accepted_without_a_task_id_stays_unknown(env):
    env.quark.delete_data = {"finish": False}  # a success answer, but no task id
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    cleanup = out["quark_cleanup"]
    assert out["status"] == "downloaded" and cleanup["status"] == "unknown" and "task_id" not in cleanup
    assert "without a task id" in cleanup["reason"] and "kept" not in out["events"][-1]["note"]
    env.quark.delete_data = None
    res = await t.retry_cleanup(job["id"])
    assert res["quark_cleanup"]["status"] == "unknown" and len(env.quark.calls("/open/v1/file/delete")) == 1


async def test_task_answer_without_a_status_keeps_the_task_and_unknown(env):
    env.quark.delete_task_data = {"task_title": "删除文件"}  # no status
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    cleanup = out["quark_cleanup"]
    assert cleanup["status"] == "unknown" and cleanup["task_id"] == "del-1" and "failed_task_id" not in cleanup
    assert "result is unknown" in cleanup["reason"]
    res = await t.retry_cleanup(job["id"])  # still no status: still the same task, nothing sent
    assert res["quark_cleanup"]["status"] == "unknown" and res["quark_cleanup"]["task_id"] == "del-1"
    assert len(env.quark.calls("/open/v1/file/delete")) == 1
    env.quark.delete_task_data = None
    res = await t.retry_cleanup(job["id"])  # Quark answers: the task decides
    assert res["quark_cleanup"]["status"] == "done" and len(env.quark.calls("/open/v1/file/delete")) == 1


# ---- review R2 #1: only the very entries saved by the transfer are deleted ----


async def test_retry_keeps_a_file_replaced_by_one_with_the_same_name_and_size(env):
    t = env.make()
    out = await _failed_cleanup(env, t)
    jid = out["id"]
    env.quark.put_file(f"/media-mcp/{jid}/Show/b.mkv", 50)  # someone else's b.mkv, same name and size
    res = await t.retry_cleanup(jid)
    assert res["quark_cleanup"]["status"] == "skipped" and "not the ones saved" in res["quark_cleanup"]["reason"]
    assert "b.mkv" in res["quark_cleanup"]["reason"]
    assert len(env.quark.calls("/open/v1/file/delete")) == 1 and env.quark.trash == []


async def test_without_a_record_of_the_saved_entries_nothing_is_deleted(env):
    env.quark.no_created_at = True  # Quark lists no created_at: entries cannot be told apart later
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["status"] == "downloaded" and out["quark"]["saved_listing"] is None
    cleanup = out["quark_cleanup"]
    assert cleanup["status"] == "skipped" and "no record of what the Quark folders held" in cleanup["reason"]
    assert "without created_at" in cleanup["reason"] and env.quark.deletes == []


async def test_job_from_before_the_record_is_not_deleted(env):
    t = env.make()
    out = await _failed_cleanup(env, t)
    env.jobs.update(out["id"], quark={k: v for k, v in out["quark"].items() if k != "saved_listing"})
    res = await t.retry_cleanup(out["id"])
    assert res["quark_cleanup"]["status"] == "skipped" and "no record" in res["quark_cleanup"]["reason"]
    assert len(env.quark.calls("/open/v1/file/delete")) == 1


# ---- review R2 #2: the automatic cleanup checks the NAS under the cleanup lock, on the latest job ----


async def _run_while_cleanup_locked(env, t, jid, change):
    """Run the job while another cleanup holds the lock; `change` runs once the job is downloaded (the automatic
    cleanup then waits for the lock, its first NAS check done)."""
    async with t._cleanup_lock:
        task = asyncio.create_task(t.run(jid))
        with anyio.fail_after(10):
            while env.jobs.get(jid)["status"] != "downloaded":
                await anyio.sleep(0.01)
        assert env.jobs.get(jid)["quark_cleanup"]["status"] == "pending"
        change()
    with anyio.fail_after(10):
        return await task


async def test_automatic_cleanup_rechecks_the_nas_after_waiting_for_the_lock(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    jid = job["id"]
    out = await _run_while_cleanup_locked(env, t, jid, lambda: os.remove(env.vs / "downloading" / jid / "a.mkv"))
    assert out["status"] == "downloaded" and out["error"] == ""
    assert out["quark_cleanup"]["status"] == "skipped" and "no longer complete" in out["quark_cleanup"]["reason"]
    assert env.quark.deletes == [] and f"/media-mcp/{jid}" in env.quark.dirs


async def test_automatic_cleanup_while_organizing_is_left_for_a_retry(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    jid = job["id"]
    out = await _run_while_cleanup_locked(env, t, jid, lambda: env.jobs.update(jid, status="organizing"))
    cleanup = out["quark_cleanup"]
    assert cleanup["status"] == "failed" and "cannot be checked now" in cleanup["reason"]
    assert out["status"] == "organizing" and env.quark.deletes == []  # the job went on; nothing deleted
    env.jobs.update(jid, status="downloaded")
    assert (await t.retry_cleanup(jid))["quark_cleanup"]["status"] == "done"


# ---- review R3 ----


async def test_a_file_replaced_while_another_folder_is_saved_is_not_recorded(env):
    """#1: a.mkv (saved first) is replaced by one with the same name and size while Show is being saved."""
    t = env.make()
    job = await t.start(SHARE, "movie")
    jid = job["id"]
    original = env.quark.answer

    def replace_during_second_save(request):
        resp = original(request)
        if request.url.path == "/open/v1/share/saveas" and len(env.quark.saves) == 2:
            env.quark.put_file(f"/media-mcp/{jid}/a.mkv", 100)
        return resp

    env.quark.answer = replace_during_second_save
    out = await t.run(jid)
    assert out["status"] == "downloaded" and out["quark"]["saved_listing"] is None
    cleanup = out["quark_cleanup"]
    assert cleanup["status"] == "skipped" and "changed while the other folders were saved" in cleanup["reason"]
    assert env.quark.deletes == [] and f"/media-mcp/{jid}" in env.quark.dirs


async def test_each_folder_is_listed_right_after_its_own_save(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    order = []
    original = env.quark.answer

    def log(request):
        if request.url.path in ("/open/v1/share/saveas", "/open/v1/file/list"):
            order.append(request.url.path.rsplit("/", 1)[-1])
        return original(request)

    env.quark.answer = log
    out = await t.run(job["id"])
    assert out["quark_cleanup"]["status"] == "done"
    # Quark's own listing of the save folder before the job folder is made (M-1003 review R2 #1), then save "", list
    # it, save Show, list it, then the record (2 folders) and the check before the delete (2)
    assert order[:5] == ["list", "saveas", "list", "saveas", "list"] and order[5:] == ["list"] * 4


def _three_files_in_show(monkeypatch, env):
    """Show holds b.mkv and c.mkv; with SAVE_BATCH = 1 Quark gets one request per file."""
    import quark_fakes
    import media_mcp.quark
    monkeypatch.setitem(quark_fakes.SHARE_SUB, "f-dir", [
        {"fid": "f-b", "file_name": "b.mkv", "dir": False, "size": 50, "share_fid_token": "t-b"},
        {"fid": "f-c", "file_name": "c.mkv", "dir": False, "size": 7, "share_fid_token": "t-c"},
    ])
    monkeypatch.setattr(media_mcp.quark, "SAVE_BATCH", 1)
    env.openlist.write_files = {"a.mkv": 100, "Show/b.mkv": 50, "Show/c.mkv": 7}


@pytest.mark.parametrize("named", [True, False])  # with and without save_as.save_as_top_fids (R6)
async def test_a_file_replaced_while_the_next_batch_of_its_folder_is_saved_is_not_recorded(env, monkeypatch, named):
    """R4: Show is saved in two batches; the file of the first batch is replaced by one with the same name and size
    while the second batch is saved."""
    env.quark.no_top_fids = not named
    _three_files_in_show(monkeypatch, env)
    t = env.make()
    job = await t.start(SHARE, "movie")
    jid = job["id"]
    original = env.quark.answer
    files = {"f-b": ("b.mkv", 50), "f-c": ("c.mkv", 7)}
    show_batches = []

    def replace_during_second_batch(request):
        resp = original(request)
        if request.url.path == "/open/v1/share/saveas":
            [fid] = json.loads(request.content)["fid_list"]
            if fid in files:
                show_batches.append(fid)
            if len(show_batches) == 2 and fid == show_batches[1]:
                name, size = files[show_batches[0]]
                env.quark.put_file(f"/media-mcp/{jid}/Show/{name}", size)
        return resp

    env.quark.answer = replace_during_second_batch
    out = await t.run(jid)
    assert out["status"] == "downloaded" and out["quark"]["saved_listing"] is None
    cleanup = out["quark_cleanup"]
    first = files[show_batches[0]][0]
    assert cleanup["status"] == "skipped" and f"changed while the next save batch ran ({first})" in cleanup["reason"]
    assert env.quark.deletes == [] and f"/media-mcp/{jid}" in env.quark.dirs


async def test_every_save_batch_is_listed_before_the_next_one(env, monkeypatch):
    _three_files_in_show(monkeypatch, env)
    t = env.make()
    job = await t.start(SHARE, "movie")
    order = []
    original = env.quark.answer

    def log(request):
        if request.url.path == "/open/v1/share/saveas":
            order.append(json.loads(request.content)["fid_list"][0])
        elif request.url.path == "/open/v1/file/list":
            order.append("list")
        return original(request)

    env.quark.answer = log
    out = await t.run(job["id"])
    assert out["quark_cleanup"]["status"] == "done" and env.quark.trash == [f"/media-mcp/{job['id']}"]
    assert order[0] == "list"  # Quark's own listing of the save folder before the job folder is made (M-1003)
    order = order[1:]
    assert order[:2] == ["f-a", "list"] and sorted(order[2:6:2]) == ["f-b", "f-c"] and order[3:6:2] == ["list"] * 2
    assert order[6:] == ["list"] * 4
    assert [e["name"] for e in out["quark"]["saved_listing"]["Show"]] == ["b.mkv", "c.mkv"]


# ---- review R5: the listed files must be tied to the save task's own file ids ----


async def test_a_file_replaced_before_the_first_listing_of_its_batch_is_not_recorded(env):
    """Quark wrote the batch, but before the first listing a.mkv is replaced by one with the same name and size."""
    t = env.make()
    job = await t.start(SHARE, "movie")
    jid = job["id"]
    original = env.quark.answer

    def replace_right_after_the_save(request):
        resp = original(request)
        if request.url.path == "/open/v1/share/saveas" and len(env.quark.saves) == 1:
            env.quark.put_file(f"/media-mcp/{jid}/a.mkv", 100)  # before the save task is even reported done
        return resp

    env.quark.answer = replace_right_after_the_save
    out = await t.run(jid)
    assert out["status"] == "downloaded" and out["quark"]["saved_listing"] is None
    cleanup = out["quark_cleanup"]
    assert cleanup["status"] == "skipped" and "is not the file Quark's save task saved" in cleanup["reason"]
    assert env.quark.deletes == [] and f"/media-mcp/{jid}" in env.quark.dirs


async def test_without_the_saved_file_ids_the_batch_listings_are_the_record(env):
    """R6 (B): the official API may not name the saved files; then the per-batch listings decide (residual risk
    accepted by the Owner 2026-12-21), and the job records that the task named none."""
    env.quark.no_top_fids = True
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["status"] == "downloaded" and out["quark"]["saved_listing"] is not None
    assert out["quark"]["saved_fids"] == {"": {}, "Show": {}}
    assert out["quark"]["save_tasks"] == [
        {"folder": "", "task_id": "task-1", "files": 1, "named_files": False},
        {"folder": "Show", "task_id": "task-2", "files": 1, "named_files": False},
    ]
    assert out["quark_cleanup"]["status"] == "done" and env.quark.trash == [f"/media-mcp/{job['id']}"]
    # only the two folders were looked up (no file ids to look up)
    assert len(env.quark.calls("/open/v1/file/info")) == 2


async def test_save_tasks_record_whether_the_files_were_named(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert [(s["task_id"], s["named_files"]) for s in out["quark"]["save_tasks"]] == [("task-1", True), ("task-2", True)]
    assert out["quark"]["saved_fids"][""] == {"a.mkv": env.quark.save_tops["task-1"][0]}


async def test_retry_keeps_the_folder_when_a_saved_file_id_points_elsewhere(env):
    t = env.make()
    out = await _failed_cleanup(env, t)
    jid = out["id"]
    a = out["quark"]["saved_fids"][""]["a.mkv"]
    env.quark.file_meta[a] = {**env.quark.file_meta[a], "path": "/Photos/a.mkv"}  # the saved file moved away
    res = await t.retry_cleanup(jid)
    assert res["quark_cleanup"]["status"] == "skipped" and "not one of the files saved" in res["quark_cleanup"]["reason"]
    assert len(env.quark.calls("/open/v1/file/delete")) == 1


def _on_drive_list(env, action):
    """Run action once, while the cleanup lists the drive (after the record was made)."""
    original = env.quark.answer
    done = []

    def answer(request):
        if request.url.path == "/open/v1/file/list" and not done:
            done.append(True)
            action()
        return original(request)

    env.quark.answer = answer


async def test_nas_is_checked_again_after_the_drive_checks(env):
    """#2: a NAS file disappears while the drive is being checked: nothing is sent."""
    t = env.make()
    out = await _failed_cleanup(env, t)
    jid = out["id"]
    _on_drive_list(env, lambda: os.remove(env.vs / "downloading" / jid / "a.mkv"))
    res = await t.retry_cleanup(jid)
    assert res["quark_cleanup"]["status"] == "skipped" and "no longer complete" in res["quark_cleanup"]["reason"]
    assert len(env.quark.calls("/open/v1/file/delete")) == 1 and env.quark.trash == []


async def test_organizing_starting_during_the_drive_checks_is_left_for_a_retry(env):
    t = env.make()
    out = await _failed_cleanup(env, t)
    jid = out["id"]
    _on_drive_list(env, lambda: env.jobs.update(jid, status="organizing"))
    res = await t.retry_cleanup(jid)
    assert res["quark_cleanup"]["status"] == "failed" and "cannot be checked now" in res["quark_cleanup"]["reason"]
    assert len(env.quark.calls("/open/v1/file/delete")) == 1 and env.jobs.get(jid)["status"] == "organizing"


@pytest.mark.parametrize("answer", [
    ok(None),  # #3: a success answer without data
    ok([]),  # data, but not an object
    httpx.Response(502, text="bad gateway"),
])
async def test_a_delete_answer_that_is_not_a_refusal_stays_unknown(env, answer):
    env.quark.delete_error = answer
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    cleanup = out["quark_cleanup"]
    assert out["status"] == "downloaded" and cleanup["status"] == "unknown" and "kept" not in out["events"][-1]["note"]
    env.quark.delete_error = None
    res = await t.retry_cleanup(job["id"])
    assert res["quark_cleanup"]["status"] == "unknown" and len(env.quark.calls("/open/v1/file/delete")) == 1


async def test_only_an_explicit_refusal_allows_another_delete(env):
    env.quark.delete_error = err(41001, "refused")  # Quark's error answer: not carried out
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["quark_cleanup"]["status"] == "failed"
    env.quark.delete_error = None
    assert (await t.retry_cleanup(job["id"]))["quark_cleanup"]["status"] == "done"
    assert len(env.quark.calls("/open/v1/file/delete")) == 2


@pytest.mark.parametrize("status", [5, -1, 99])
async def test_unknown_task_status_keeps_the_task_and_unknown(env, status):
    env.quark.delete_task_status = status
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    cleanup = out["quark_cleanup"]
    assert cleanup["status"] == "unknown" and cleanup["task_id"] == "del-1" and "failed_task_id" not in cleanup
    assert "unknown task status" in cleanup["reason"]
    res = await t.retry_cleanup(job["id"])
    assert res["quark_cleanup"]["status"] == "unknown" and res["quark_cleanup"]["task_id"] == "del-1"
    assert len(env.quark.calls("/open/v1/file/delete")) == 1


# ---- review R1 #1: the drive must show the recorded folders, where they were made, holding only the transfer ----


async def _failed_cleanup(env, t):
    env.quark.delete_error = err(41001, "refused")
    job = await t.start(SHARE, "movie", caller="ci")
    out = await t.run(job["id"])
    assert out["quark_cleanup"]["status"] == "failed"
    env.quark.delete_error = None
    return out


@pytest.mark.parametrize("tamper, why", [
    (lambda q, jid: q.files.__setitem__(f"/media-mcp/{jid}/mine.docx", 7), "not from it: mine.docx"),
    (lambda q, jid: q.files.__setitem__(f"/media-mcp/{jid}/Show/mine.docx", 7), "not from it: mine.docx"),
    (lambda q, jid: q.dirs.__setitem__(f"/media-mcp/{jid}/Photos", hexfid(77)), "not from it: Photos"),
    (lambda q, jid: q.files.__setitem__(f"/media-mcp/{jid}/a.mkv", 99), "other size: a.mkv"),
    (lambda q, jid: q.files.pop(f"/media-mcp/{jid}/Show/b.mkv"), "missing: b.mkv"),
    (lambda q, jid: setattr(q, "info_override", lambda path, d: {**d, "full_path": [{"file_name": "Elsewhere"}]}),
     "is now /Elsewhere/"),
])
async def test_retry_refuses_a_folder_that_is_not_only_the_transfer(env, tamper, why):
    t = env.make()
    out = await _failed_cleanup(env, t)
    jid = out["id"]
    tamper(env.quark, jid)
    res = await t.retry_cleanup(jid, caller="ci")
    assert res["quark_cleanup"]["status"] == "skipped" and why in res["quark_cleanup"]["reason"]
    assert len(env.quark.calls("/open/v1/file/delete")) == 1 and env.quark.trash == []  # only the refused first try
    assert cleanup_events(env)[-1]["outcome"] == "skipped"
    with pytest.raises(MediaMCPError, match="not deleted by a retry"):
        await t.retry_cleanup(jid)


async def test_automatic_cleanup_checks_the_drive_too(env):
    """Something not from the transfer is in the job folder before the automatic cleanup: kept."""
    original = env.quark.answer

    def add_foreign_file(request):
        resp = original(request)
        if request.url.path == "/open/v1/share/saveas":
            env.quark.files[f"{env.quark.path_of(json.loads(request.content)['to_pdir_fid'])}/notes.txt"] = 3
        return resp

    env.quark.answer = add_foreign_file
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["status"] == "downloaded" and out["quark_cleanup"]["status"] == "skipped"
    assert "not from it: notes.txt" in out["quark_cleanup"]["reason"] and env.quark.deletes == []


async def test_drive_lookup_failure_keeps_the_folder(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    jid = job["id"]
    original = env.quark.answer
    failing = [True]

    def info_fails_once_downloaded(request):  # file/info works while saving, fails in the cleanup
        if request.url.path == "/open/v1/file/info" and failing[0] and env.jobs.get(jid)["status"] == "downloaded":
            raise httpx.ConnectError("reset")
        return original(request)

    env.quark.answer = info_fails_once_downloaded
    out = await t.run(jid)
    assert out["quark_cleanup"]["status"] == "failed" and "could not confirm" in out["quark_cleanup"]["reason"]
    assert env.quark.deletes == [] and f"/media-mcp/{jid}" in env.quark.dirs
    failing[0] = False
    assert (await t.retry_cleanup(jid))["quark_cleanup"]["status"] == "done"


async def test_nested_share_folders_are_recorded_and_checked(env, monkeypatch):
    import quark_fakes
    monkeypatch.setitem(quark_fakes.SHARE_SUB, "f-dir", [
        {"fid": "f-s1", "file_name": "S1", "dir": True, "size": 0, "share_fid_token": "t-s1"},
    ])
    monkeypatch.setitem(quark_fakes.SHARE_SUB, "f-s1", [
        {"fid": "f-b", "file_name": "b.mkv", "dir": False, "size": 50, "share_fid_token": "t-b"},
    ])
    env.openlist.write_files = {"a.mkv": 100, "Show/S1/b.mkv": 50}
    t = env.make()
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    jid = job["id"]
    # Show has no files of its own but is made explicitly, so its fid is known
    assert set(out["quark"]["folder_fids"]) == {"", "Show", "Show/S1"}
    assert out["quark"]["folder_fids"]["Show"] == env.quark.made[f"/media-mcp/{jid}/Show"]
    assert out["quark_cleanup"]["status"] == "done" and env.quark.trash == [f"/media-mcp/{jid}"]
    # file/list: 1 of the save folder before the job folder is made (M-1003), 2 right after each folder's own save
    # ("" and Show/S1 hold files), 3 once all are saved (the record), 3 before the delete
    # file/info: the 2 saved files right after their save; before the delete 3 folders + 2 files
    assert len(env.quark.calls("/open/v1/file/info")) == 7 and len(env.quark.calls("/open/v1/file/list")) == 9
    assert set(out["quark"]["saved_fids"]) == {"", "Show", "Show/S1"} and out["quark"]["saved_fids"]["Show"] == {}
    assert out["quark"]["saved_fids"]["Show/S1"] == {"b.mkv": env.quark.save_tops["task-2"][0]}
    assert set(out["quark"]["saved_listing"]) == {"", "Show", "Show/S1"}


# ---- review R1 #2: a retry checks the NAS copy again ----


async def test_retry_keeps_the_drive_copy_when_the_nas_copy_is_gone(env):
    t = env.make()
    out = await _failed_cleanup(env, t)
    jid = out["id"]
    os.remove(env.vs / "downloading" / jid / "Show" / "b.mkv")
    res = await t.retry_cleanup(jid)
    assert res["quark_cleanup"]["status"] == "skipped" and "no longer complete" in res["quark_cleanup"]["reason"]
    assert "Show/b.mkv" in res["quark_cleanup"]["reason"] and env.quark.trash == []


def _organize_by_hand(env, jid, *, size=100):
    """What media_organize leaves: a.mkv moved into the library, Show/b.mkv left in staging."""
    target = env.vs / "Movie" / "X (2000)"
    target.mkdir(parents=True)
    os.rename(env.vs / "downloading" / jid / "a.mkv", target / "X (2000).mkv")
    if size != 100:
        (target / "X (2000).mkv").write_bytes(b"x" * size)
    env.jobs.update(jid, status="organized", organize_plan={
        "root": "VideoStation",
        "moves": [{"from": f"downloading/{jid}/a.mkv", "to": "Movie/X (2000)/X (2000).mkv", "size": 100}],
    })


async def test_retry_after_organize_checks_the_files_where_they_were_put(env):
    t = env.make()
    out = await _failed_cleanup(env, t)
    _organize_by_hand(env, out["id"])
    res = await t.retry_cleanup(out["id"])
    assert res["quark_cleanup"]["status"] == "done" and env.quark.trash == [f"/media-mcp/{out['id']}"]


async def test_retry_after_organize_keeps_the_drive_copy_when_a_library_file_changed(env):
    t = env.make()
    out = await _failed_cleanup(env, t)
    _organize_by_hand(env, out["id"], size=7)
    res = await t.retry_cleanup(out["id"])
    assert res["quark_cleanup"]["status"] == "skipped" and "7 instead of 100 bytes" in res["quark_cleanup"]["reason"]
    assert env.quark.trash == []


async def test_retry_while_organizing_is_not_done(env):
    t = env.make()
    out = await _failed_cleanup(env, t)
    env.jobs.update(out["id"], status="organizing")
    res = await t.retry_cleanup(out["id"])
    assert res["quark_cleanup"]["status"] == "failed" and "cannot be checked now" in res["quark_cleanup"]["reason"]
    assert env.quark.trash == [] and len(env.quark.calls("/open/v1/file/delete")) == 1


async def test_cleanup_switch_off_keeps_folders(env):
    t = env.make(quark_cleanup_enabled=False)
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["status"] == "downloaded" and out["quark_cleanup"]["status"] == "off"
    assert env.quark.deletes == []
    with pytest.raises(DisabledError):
        await t.retry_cleanup(job["id"])
    # switched on again: the checked folder can still be cleaned up by a retry
    res = await env.make().retry_cleanup(job["id"])
    assert res["quark_cleanup"]["status"] == "done" and env.quark.trash == [f"/media-mcp/{job['id']}"]


@pytest.mark.parametrize(
    "change, why",
    [
        ({"drive_dir": "/elsewhere/{id}"}, "is not '/media-mcp/"),  # not below the dedicated folder
        ({"drive_dir": "/media-mcp"}, "is not '/media-mcp/"),  # the dedicated folder itself
        ({"drive_dir": "/media-mcp/{id}/.."}, "is not '/media-mcp/"),
        ({"folder_fids": None}, "no recorded ids"),  # a job from before the ids were recorded
        ({"folder_fids": {"": "~enc|6Z1D"}}, "no recorded ids"),  # an encrypted file/list fid
        ({"folder_fid": "0"}, "no recorded ids"),  # the drive root
    ],
)
async def test_cleanup_only_targets_the_jobs_own_folder(env, change, why):
    t = env.make()
    out = await _failed_cleanup(env, t)
    sent = len(env.quark.requests)
    quark = {**out["quark"], **{k: v.format(id=out["id"]) if isinstance(v, str) else v for k, v in change.items()}}
    env.jobs.update(out["id"], quark=quark)
    res = await t.retry_cleanup(out["id"], caller="ci")
    assert res["quark_cleanup"]["status"] == "skipped" and why in res["quark_cleanup"]["reason"]
    assert len(env.quark.requests) == sent  # nothing was sent to Quark
    assert cleanup_events(env)[-1]["outcome"] == "skipped"


async def test_retry_refused_for_jobs_without_a_cleanup(env):
    job = env.jobs.create(type="movie", source=SHARE)
    with pytest.raises(MediaMCPError, match="not a Quark transfer"):
        await env.make().retry_cleanup(job["id"])
    env.jobs.update(job["id"], backend="quark", status="downloaded")  # downloaded before M-994
    with pytest.raises(MediaMCPError, match="has no Quark cleanup"):
        await env.make().retry_cleanup(job["id"])
    assert env.quark.requests == []
