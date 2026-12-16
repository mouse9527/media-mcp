import asyncio
import json
import os

import httpx
import pytest
from quark_fakes import COOKIE, SECRETS, FakeOpenList, FakeOpenListAdmin, FakeQuark, err, openlist_cookies, write_token

from media_mcp.config import Settings
from media_mcp.server import build_server
from media_mcp.errors import CapacityError, MediaMCPError, QuarkShareError
from media_mcp.jobs import JobStore
from media_mcp.openlist import OpenListClient
from media_mcp.quark import QuarkClient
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
    (tmp_path / "secret").mkdir()
    token = write_token(tmp_path / "secret")

    class Env:
        pass

    e = Env()
    e.tmp = tmp_path
    e.vs = vs
    e.quark = FakeQuark()
    e.admin = FakeOpenListAdmin()
    e.cookies = openlist_cookies(e.admin, token)
    e.openlist = FakeOpenList(str(vs))
    e.settings = Settings(
        storage_roots={"VideoStation": str(vs), "share": str(tmp_path / "share")},
        state_dir=str(tmp_path / "state"),
        min_free_bytes=0,
        min_free_percent=0,
        copy_poll_interval=0.001,
        copy_timeout=5,
    )
    e.jobs = JobStore(e.settings.state_dir)

    def make():
        return QuarkTransfer(
            e.settings,
            quark=QuarkClient(e.cookies, poll_interval=0, task_timeout=5, transport=httpx.MockTransport(e.quark.handler)),
            openlist=OpenListClient("http://ol", token="tok", transport=httpx.MockTransport(e.openlist.handler)),
            storage=Storage(e.settings.storage_roots),
            jobs=e.jobs,
        )

    def make_fixed(total, free, **overrides):
        settings = Settings(**{**e.settings.__dict__, **overrides})
        return QuarkTransfer(
            settings,
            quark=QuarkClient(e.cookies, poll_interval=0, task_timeout=5, transport=httpx.MockTransport(e.quark.handler)),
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
    assert list(env.quark.dirs) == ["/media-mcp", f"/media-mcp/{job_id}", f"/media-mcp/{job_id}/Show"]
    # file by file, folder by folder (M-917 review R2): only checked file ids, never a folder id
    assert [(s["fid_list"], s["pdir_fid"], s["to_pdir_fid"]) for s in env.quark.saves] == [
        (["f-a"], "0", env.quark.dirs[f"/media-mcp/{job_id}"]),
        (["f-b"], "f-dir", env.quark.dirs[f"/media-mcp/{job_id}/Show"]),
    ]
    # OpenList: cache refreshed down to the job folder, copy without overwrite into downloading/<job_id>
    assert env.openlist.refreshed == ["/mouse/quark", "/mouse/quark/media-mcp", f"/mouse/quark/media-mcp/{job_id}"]
    copies = [b for p, b in env.openlist.requests if p == "/api/fs/copy"]
    assert copies == [
        {"src_dir": f"/mouse/quark/media-mcp/{job_id}", "dst_dir": f"/local/downloading/{job_id}", "names": ["Show", "a.mkv"], "overwrite": False}
    ]
    assert ("/api/fs/mkdir", {"path": f"/local/downloading/{job_id}"}) in env.openlist.requests
    assert (env.vs / "downloading" / job_id / "Show" / "b.mkv").stat().st_size == 50

    # the job record never holds the cookie or the passcode
    text = job_file_text(env, job_id)
    assert "ci-secret" not in text and "pw12" not in text
    statuses = [e["status"] for e in done["events"]]
    assert statuses[0] == "queued" and statuses[-1] == "downloaded" and "downloading" in statuses


@pytest.mark.parametrize("bad_type", ["game", "other", "music"])
async def test_only_video_types(env, bad_type):
    with pytest.raises(MediaMCPError, match="movie, tv, anime"):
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
    env.quark.dirs[f"/media-mcp/{job['id']}"] = "d-existing"
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "already exists" in out["error"]
    assert env.quark.saves == []


async def test_quota_error_fails_job_with_clear_message(env):
    t = env.make()
    job = await t.start(SHARE, "anime")
    env.quark.save_error = err(400, 32003, "capacity limit[{0}]")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "capacity / membership" in out["error"]
    assert [p for p, _ in env.openlist.requests if p == "/api/fs/copy"] == []


async def test_cookie_expiring_mid_job(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.admin.cookie = "__puus=now-expired-cookie"  # the Quark login in OpenList expired
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "请在 OpenList 里重新登录夸克" in out["error"]
    assert "now-expired-cookie" not in job_file_text(env, job["id"])


async def test_nested_mount_refused_before_any_quark_call(env):
    """review R1 #2: a storage mounted at the save dir would make OpenList copy from another drive."""
    env.admin.extra.append({"id": 11, "mount_path": "/mouse/quark/media-mcp", "driver": "Quark", "disabled": False,
                            "addition": "{}"})
    with pytest.raises(MediaMCPError, match="OpenList routes QUARK_OPENLIST_SAVE_DIR"):
        await env.make().start(SHARE, "movie")
    assert env.quark.requests == [] and env.jobs.list()["jobs"] == []


async def test_backslash_save_dir_refused_before_writing(env):
    """review R2: a save dir OpenList would read differently (backslash = separator) never reaches a write,
    neither at preflight nor in the run."""
    env.admin.extra.append({"id": 11, "mount_path": "/mouse/quark/media", "driver": "Quark", "disabled": False,
                            "addition": "{}"})
    t = env.make()
    job = await t.start(SHARE, "movie")  # plain save dir: accepted
    env.cookies._save_dir = "/mouse/quark/media\\inbox"  # as if configured so (from_env refuses it)
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "not a plain OpenList path" in out["error"]
    assert env.quark.dirs == {} and env.quark.saves == []
    assert [p for p, _ in env.openlist.requests if p == "/api/fs/copy"] == []
    with pytest.raises(MediaMCPError, match="not a plain OpenList path"):
        await t.start(SHARE, "movie")


async def test_mount_added_after_preflight_stops_the_job_before_writing(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.admin.extra.append({"id": 11, "mount_path": "/mouse/quark/media-mcp", "driver": "Quark", "disabled": False,
                            "addition": "{}"})
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "OpenList routes QUARK_OPENLIST_SAVE_DIR" in out["error"]
    assert env.quark.dirs == {} and env.quark.saves == []  # nothing written to the drive
    assert [p for p, _ in env.openlist.requests if p == "/api/fs/copy"] == []


@pytest.mark.parametrize(
    "break_it,error",
    [
        (lambda e: setattr(e.admin, "down", httpx.ConnectError("refused")), "OpenList unreachable"),
        (lambda e: write_token(e.tmp / "secret", "stale-token"), "OpenList admin login failed"),
        (lambda e: setattr(e.admin, "driver", "QuarkTV"), "TV driver (QuarkTV)"),
        (lambda e: setattr(e.admin, "present", False), "Quark storage not found in OpenList"),
    ],
)
async def test_cookie_source_failing_mid_job(env, break_it, error):
    """Each failure of the OpenList side fails the job with its own message; nothing secret is stored."""
    t = env.make()
    job = await t.start(SHARE, "movie")
    break_it(env)
    out = await t.run(job["id"])
    assert out["status"] == "failed" and error in out["error"], out["error"]
    assert env.quark.saves == []
    text = job_file_text(env, job["id"])
    for piece in (*SECRETS, "stale-token"):
        assert piece not in text and piece not in out["error"]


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
    assert out["cookie_configured"] is True and out["logged_in"] is True and out["drive_free_bytes"] == 600
    assert out["cookie_source"] == "openlist" and out["openlist_storage"] == "mount /mouse/quark"
    assert "someone" not in json.dumps(out)
    env.admin.cookie = "__puus=expired"
    out = await env.make().status()
    assert out["cookie_configured"] is True and out["logged_in"] is False and "请在 OpenList 里重新登录夸克" in out["error"]
    env.admin.cookie = ""
    out = await env.make().status()
    assert out["cookie_configured"] is False and out["logged_in"] is False and "请在 OpenList 里重新登录夸克" in out["error"]
    env.admin.driver = "QuarkTV"
    out = await env.make().status()
    assert out["cookie_configured"] is False and "TV driver" in out["error"]
    env.admin.down = httpx.ConnectError("refused")
    out = await env.make().status()
    assert out["cookie_configured"] is False and "OpenList unreachable" in out["error"]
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
    tokens = [json.loads(r.content) for r in env.quark.requests if r.url.path.endswith("/sharepage/token")]
    assert tokens and all(b["passcode"] == "pw12" for b in tokens)
    assert "pw12" not in job_file_text(env, job["id"])


async def test_quark_lookup_error_stops_before_any_write(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.quark.list_error = httpx.ReadTimeout("timed out")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "ReadTimeout" in out["error"]
    assert env.quark.dirs == {} and env.quark.saves == []  # no mkdir, no save
    env.quark.list_error = err(500, 99999, "new format")
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and env.quark.dirs == {} and env.quark.saves == []


async def test_task_failure_echo_not_persisted(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.quark.task_error = httpx.Response(
        200, json={"status": 200, "code": 0, "data": {"status": 3, "message": f"bad request, cookie was {COOKIE}"}}
    )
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
    env.settings = Settings(**{**env.settings.__dict__, "copy_timeout": 0.05})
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
    env.quark.save_error = err(400, 32003, "capacity limit")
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
           "quark": {"openlist_dir": "/mouse/quark/media-mcp/j1"}}
    bak_only = [_done_task("j1", "a.mkv.bak")["name"]]
    assert QuarkTransfer._copy_terminal(job, [], bak_only) is False  # a.mkv not seen yet
    both = bak_only + [_done_task("j1", "a.mkv")["name"]]
    assert QuarkTransfer._copy_terminal(job, [], both) is True
    # a same-prefix sibling directory / other job never counts
    other = [_done_task("j10", "a.mkv")["name"], "copy [/mouse/quark](/media-mcp/j1/a.mkv2) to [/local](/downloading/j1)"]
    assert QuarkTransfer._copy_terminal({**job, "copy_names": ["a.mkv"]}, [], other) is False
    # unparsable names never count as finished
    assert QuarkTransfer._copy_terminal({**job, "copy_names": ["a.mkv"]}, [], ["something /j1/a.mkv"]) is False
    assert QuarkTransfer._task_src(_done_task("j1", "Show (2020)")["name"]) == "/mouse/quark/media-mcp/j1/Show (2020)"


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
