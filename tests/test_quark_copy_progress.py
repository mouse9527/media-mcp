"""M-1017: the copy onto the NAS is judged by its progress, goes on being watched after a restart, and a transfer that
failed although its files did arrive can be taken back (tool quark_transfer_recheck).

Time is a fake clock: every pause of the watch moves it on and runs `on_tick`, where a test lets OpenList write."""

import asyncio
import json
import os

import httpx
import pytest
from quark_fakes import SECRETS, write_tokens
from test_quark_transfer import (  # noqa: F401 (env: fixture)
    SHARE, _failed_cleanup, _organize_by_hand, cleanup_events, env, job_file_text,
)

import media_mcp.server as server_module
from media_mcp.auth import Caller
from media_mcp.config import Settings
from media_mcp.errors import MediaMCPError, NotFoundError
from media_mcp.openlist import OpenListClient
from media_mcp.server import build_server, create_app

TICK = 600  # seconds between two looks
HOUR = 3600


class Clock:
    def __init__(self, on_tick=None):
        self.now, self.ticks, self.on_tick = 1000.0, 0, on_tick

    def __call__(self):
        return self.now

    async def sleep(self, seconds):
        self.now += seconds
        self.ticks += 1
        assert self.ticks < 2000, "the watch never ends"
        if self.on_tick:
            self.on_tick(self.ticks)
        await asyncio.sleep(0)


def watched(env, on_tick=None, **settings):
    """A transfer whose copy is watched with a fake clock: a look every 10 minutes, failed after 1 hour of nothing."""
    t = env.make(**{"copy_poll_interval": TICK, "copy_stall_timeout": HOUR, **settings})
    t._clock = Clock(on_tick)
    t._sleep = t._clock.sleep
    return t


def running_copy(env):
    """OpenList takes the copy and keeps its tasks running; nothing is written yet."""
    env.openlist.copy_state = 1
    env.openlist.write_files = {}


def write(env, jid, rel, size):
    path = env.vs / "downloading" / jid / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"x" * size)


def write_total(env, jid, n):
    """The first n bytes of the share on the NAS: a.mkv (100), then Show/b.mkv (50)."""
    write(env, jid, "a.mkv", min(n, 100))
    if n > 100:
        write(env, jid, "Show/b.mkv", min(n - 100, 50))


def finish_tasks(env):
    for task in env.openlist.tasks:
        task["state"] = 2


def arrive(env, jid):
    write_total(env, jid, 150)
    finish_tasks(env)


def events(env, name):
    env.audit.flush()
    path = os.path.join(env.settings.state_dir, "audit.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        return [r for r in map(json.loads, f) if r.get("event") == name]


# ---- progress keeps it going, a long standstill fails it ----


async def test_a_copy_that_moves_for_more_than_24_hours_is_not_failed(env):
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime")
    jid = job["id"]

    def one_byte_per_look(n):
        assert env.jobs.get(jid)["status"] == "downloading"
        write_total(env, jid, n)
        if n >= 150:
            finish_tasks(env)

    t._clock.on_tick = one_byte_per_look
    out = await t.run(jid)
    assert out["status"] == "downloaded", out["error"]
    assert t._clock.ticks * TICK > 24 * HOUR
    assert out["progress"] == {"files": 2, "bytes": 150} and out["quark_cleanup"]["status"] == "done"
    assert events(env, "job_failed") == []


async def test_task_progress_alone_keeps_a_big_file_going(env):
    """Nothing new to see on the NAS for 5 hours, but OpenList's task gets further."""
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime")

    def percent(n):
        env.openlist.tasks[0]["progress"] = n * 3.3
        if n == 30:
            arrive(env, job["id"])

    t._clock.on_tick = percent
    out = await t.run(job["id"])
    assert out["status"] == "downloaded" and t._clock.ticks * TICK >= 5 * HOUR


async def test_gaps_between_files_shorter_than_the_limit_do_not_add_up(env):
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime")

    def every_50_minutes(n):
        if n % 5 == 0:
            write_total(env, job["id"], n * 5)
        if n == 30:
            finish_tasks(env)

    t._clock.on_tick = every_50_minutes
    assert (await t.run(job["id"]))["status"] == "downloaded"


async def test_a_file_started_over_is_progress(env):
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime")
    sizes = [90] * 5 + [1] * 5 + [2] * 5  # OpenList starts the file again: smaller than before for hours

    def restart_file(n):
        if n <= len(sizes):
            write_total(env, job["id"], sizes[n - 1])
        else:
            arrive(env, job["id"])

    t._clock.on_tick = restart_file
    assert (await t.run(job["id"]))["status"] == "downloaded"


async def test_no_progress_for_the_limit_fails_and_says_how_long_and_how_much(env):
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime", caller="ci")
    jid = job["id"]
    t._clock.on_tick = lambda n: write_total(env, jid, min(n, 10) * 4)  # stops at 40 bytes after 10 looks
    out = await t.run(jid)
    assert out["status"] == "failed" and t._clock.ticks == 16  # 6 looks = 1 hour of nothing
    assert "no progress for 60 min" in out["error"] and "2 unfinished task(s)" in out["error"]
    assert "holds 1/2 file(s), 40/150 bytes" in out["error"]
    assert out["progress"]["stalled_seconds"] == HOUR and out["progress"]["last_progress_at"]
    assert out["nas_hold"] is True  # OpenList still has the tasks
    assert "quark_transfer_recheck(job_id)" in out["events"][-1]["note"]
    [event] = events(env, "job_failed")
    assert event["job_id"] == jid and event["caller"] == "ci" and event["reason"] == out["error"]
    assert event["step"] == "copy to the NAS" and event["nas_hold"] is True
    assert event["progress"]["bytes"] == 40 and event["progress"]["stalled_seconds"] == HOUR
    assert (event["file_count"], event["total_bytes"], event["stall_timeout_seconds"]) == (2, 150, HOUR)


async def test_openlist_reporting_a_failed_file_fails_at_once(env):
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime")

    def second_file_fails(n):
        write_total(env, job["id"], n)
        if n == 2:
            env.openlist.tasks[0].update(state=7, error="no space left")

    t._clock.on_tick = second_file_fails
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "OpenList copy failed: no space left" in out["error"]
    assert t._clock.ticks == 2


async def test_a_failed_file_counts_even_when_the_next_query_fails(env):
    """Review R1 #4: `done` reports the failed file, then `undone` does not answer, while the other file still grows."""
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime")
    real = t._openlist.copy_tasks

    async def undone_fails(which="undone"):
        if which == "undone" and t._clock.ticks >= 2:
            raise MediaMCPError("OpenList: request failed (ReadTimeout)")
        return await real(which)

    def second_file_fails(n):
        write_total(env, job["id"], n)
        if n == 2:
            env.openlist.tasks[0].update(state=7, error="no space left")

    t._openlist.copy_tasks = undone_fails
    t._clock.on_tick = second_file_fails
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "OpenList copy failed: no space left" in out["error"]
    assert t._clock.ticks == 2 and out["nas_hold"] is True


# ---- queries that fail ----


async def test_a_short_outage_of_the_queries_is_survived(env):
    """50 minutes without an answer, then 20 minutes of nothing: together more than the limit, but neither is."""
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime")

    def outage(n):
        env.openlist.tasks_fail = 2 <= n <= 6
        if n == 1:
            write_total(env, job["id"], 10)
        if n == 9:
            arrive(env, job["id"])

    t._clock.on_tick = outage
    out = await t.run(job["id"])
    assert out["status"] == "downloaded", out["error"]
    assert any("status query failed (1x), still waiting" in e.get("note", "") for e in out["events"])


async def test_bytes_arriving_while_openlist_does_not_answer_are_progress(env):
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime")

    def no_answers_for_10_hours(n):
        env.openlist.tasks_fail = n < 60
        write_total(env, job["id"], n * 2)
        if n == 75:
            finish_tasks(env)

    t._clock.on_tick = no_answers_for_10_hours
    assert (await t.run(job["id"]))["status"] == "downloaded"


@pytest.mark.parametrize("flapping", [False, True])
async def test_failing_queries_are_no_progress_and_end_as_status_unknown(env, flapping):
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime")

    def fail(n):
        env.openlist.tasks_fail = not flapping or n % 2 == 1

    t._clock.on_tick = fail
    out = await t.run(job["id"])
    assert out["status"] == "failed"
    assert ("status unknown for 60 min" in out["error"]) or flapping and "no progress for 60 min" in out["error"]
    assert "0/150 bytes" in out["error"] and t._clock.ticks <= 13
    assert out["nas_hold"] is True or flapping


async def test_a_nas_that_cannot_be_read_is_neither_progress_nor_failure(env):
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime")
    real = t._storage.tree_stats

    def broken(n):
        def fail(*a, **kw):
            raise OSError(5, "I/O error")
        t._storage.tree_stats = fail if 2 <= n <= 6 else real
        if n == 1:
            write_total(env, job["id"], 10)
        if n == 9:
            arrive(env, job["id"])

    t._clock.on_tick = broken
    out = await t.run(job["id"])
    assert out["status"] == "downloaded", out["error"]
    assert any("the NAS could not be read (OSError)" in e.get("note", "") for e in out["events"])


async def test_a_look_stuck_for_hours_does_not_count_as_standstill(env):
    """The NAS hangs (hard mount) and the look only comes back 5 hours later: the copy gets its full time again."""
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime")

    def hang(n):
        if n == 2:
            t._clock.now += 5 * HOUR
        if n == 5:
            arrive(env, job["id"])

    t._clock.on_tick = hang
    assert (await t.run(job["id"]))["status"] == "downloaded"


async def test_openlist_restart_that_loses_its_tasks(env):
    """An empty task list is no proof that the copy ended: the standstill rule decides, not 3 looks."""
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime")

    def restart(n):
        if n == 1:
            write_total(env, job["id"], 10)
        env.openlist.tasks_fail = n == 2
        if n == 3:
            env.openlist.tasks.clear()

    t._clock.on_tick = restart
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "no progress for 60 min" in out["error"]
    assert "lists no unfinished task" in out["error"] and "10/150 bytes" in out["error"]
    assert t._clock.ticks == 8  # 1 look with bytes, 1 without an answer, 6 of nothing


async def test_finished_tasks_with_missing_files_fail_after_the_settle_time(env):
    running_copy(env)
    t = watched(env, copy_poll_interval=10)
    job = await t.start(SHARE, "anime")

    def finished_early(n):
        if n == 1:
            write_total(env, job["id"], 100)
            finish_tasks(env)

    t._clock.on_tick = finished_early
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "tasks ended" in out["error"] and "1/2 file(s), 100/150 bytes" in out["error"]
    assert out["nas_hold"] is False and t._clock.ticks == 13  # 2 minutes at 10 s


async def test_a_file_that_shows_late_on_the_nas_is_still_a_success(env):
    running_copy(env)
    t = watched(env, copy_poll_interval=10)
    job = await t.start(SHARE, "anime")

    def shows_after_a_minute(n):
        if n == 1:
            write_total(env, job["id"], 100)
            finish_tasks(env)
        if n == 7:
            write_total(env, job["id"], 150)

    t._clock.on_tick = shows_after_a_minute
    assert (await t.run(job["id"]))["status"] == "downloaded"


@pytest.mark.parametrize("data", [{"content": []}, ["x"], "busy"])
async def test_a_task_list_of_another_shape_is_a_failed_query(data):
    client = OpenListClient("http://ol", token="tok", transport=httpx.MockTransport(
        lambda r: httpx.Response(200, json={"code": 200, "message": "success", "data": data})))
    with pytest.raises(MediaMCPError, match="unexpected shape"):
        await client.copy_tasks("undone")


# ---- media-mcp restarts ----


async def _stopped_while_copying(env, at_tick, on_tick=lambda n: None):
    """media-mcp is stopped (its tasks cancelled) in the middle of a copy; OpenList goes on. Returns the job."""
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime", caller="ci")

    def tick(n):
        on_tick(n)
        if n == at_tick:
            raise asyncio.CancelledError

    t._clock.on_tick = tick
    with pytest.raises(asyncio.CancelledError):
        await t.run(job["id"])
    out = env.jobs.get(job["id"])
    assert out["status"] == "downloading" and out["copy_started"] is True
    return out


async def test_a_restarted_media_mcp_goes_on_watching(env):
    out = await _stopped_while_copying(env, 3)
    jid = out["id"]
    write_total(env, jid, 60)  # OpenList went on meanwhile
    t = watched(env)

    def go_on(n):
        write_total(env, jid, min(150, 60 + n * 5))
        if n == 18:
            finish_tasks(env)

    t._clock.on_tick = go_on
    assert await t.resume() == {"copies": 1, "failed": 0}
    await t.wait_idle()
    done = env.jobs.get(jid)
    assert done["status"] == "downloaded" and done["error"] == "" and done["dest"] == f"downloading/{jid}"
    assert any("watching the OpenList copy again" in e.get("note", "") for e in done["events"])
    # finished the normal way: checked file by file, then the automatic cleanup
    assert done["quark_cleanup"]["status"] == "done" and env.quark.trash == [f"/media-mcp/{jid}"]
    assert len([1 for p, _ in env.openlist.requests if p == "/api/fs/copy"]) == 1  # nothing copied again


async def test_a_copy_that_finished_while_media_mcp_was_down(env):
    out = await _stopped_while_copying(env, 1)
    arrive(env, out["id"])
    t = watched(env)
    await t.resume()
    await t.wait_idle()
    assert env.jobs.get(out["id"])["status"] == "downloaded" and t._clock.ticks == 0


async def test_a_restart_does_not_start_the_standstill_over(env):
    out = await _stopped_while_copying(env, 5)  # 4 looks after the first one without progress
    assert out["progress"]["stalled_seconds"] == 4 * TICK
    t = watched(env)
    await t.resume()
    await t.wait_idle()
    done = env.jobs.get(out["id"])
    assert done["status"] == "failed" and "no progress for 60 min" in done["error"] and t._clock.ticks == 2
    assert done["progress"]["last_progress_at"] == out["progress"]["last_progress_at"]


async def test_resume_with_an_unanswered_copy_request(env):
    """Stopped right after the copy request was sent: its answer was never recorded, the files decide."""
    out = await _stopped_while_copying(env, 1)
    env.jobs.update(out["id"], copy_submit_unknown=True)
    t = watched(env, lambda n: arrive(env, out["id"]) if n == 5 else None)
    await t.resume()
    await t.wait_idle()
    assert env.jobs.get(out["id"])["status"] == "downloaded"


async def test_resume_with_an_unanswered_copy_request_that_may_still_be_queued(env):
    """Review R1 #2: every file is there, but no task shows that the request was carried out: not downloaded, and the
    NAS reservation stays."""
    out = await _stopped_while_copying(env, 1)
    env.jobs.update(out["id"], copy_submit_unknown=True)
    write_total(env, out["id"], 150)
    env.openlist.tasks.clear()
    t = watched(env)
    await t.resume()
    await t.wait_idle()
    done = env.jobs.get(out["id"])
    assert done["status"] == "failed" and done["nas_hold"] is True and "2/2 file(s), 150/150 bytes" in done["error"]
    assert env.quark.deletes == []


# review R1 #3: the automatic cleanup after a restart stays on the authorization the job started with


def _authorize_again(env):
    write_tokens(env.tmp / "state", access_token="ci-secret-access-B", grant="ci-grant-2")
    env.quark.valid_access.add("ci-secret-access-B")


def _authorize_again_before_the_delete(env, t):
    """The Owner authorizes again when everything was checked: after the last look at the NAS, right before the delete."""
    real, looks = t._nas_still_complete, []

    def check(job):
        real(job)
        looks.append(job)
        if len(looks) == 2:
            _authorize_again(env)

    t._nas_still_complete = check


def _copied_elsewhere(env, jid, **fields):
    """Somebody copies the same Quark files to another place with OpenList (by default: finished)."""
    env.openlist.tasks += [
        {"id": f"other-{n}", "state": 2, "error": "", **fields,
         "name": f"copy [/mouse/quark](/media-mcp/{jid}/{n}) to [/local](/elsewhere)"} for n in ("Show", "a.mkv")]


async def test_resume_does_not_take_a_copy_to_another_place_for_the_unanswered_request(env):
    """Review R2."""
    out = await _stopped_while_copying(env, 1)
    env.jobs.update(out["id"], copy_submit_unknown=True)
    write_total(env, out["id"], 150)
    env.openlist.tasks.clear()
    _copied_elsewhere(env, out["id"])
    t = watched(env)
    await t.resume()
    await t.wait_idle()
    done = env.jobs.get(out["id"])
    assert done["status"] == "failed" and done["nas_hold"] is True and "no progress for 60 min" in done["error"]
    assert env.quark.deletes == []


async def test_a_failed_copy_to_another_place_does_not_fail_the_job(env):
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime")

    def other_fails(n):
        write_total(env, job["id"], n * 10)
        if n == 2:
            _copied_elsewhere(env, job["id"], state=7, error="no space left")
        if n == 15:
            finish_tasks(env)

    t._clock.on_tick = other_fails
    out = await t.run(job["id"])
    assert out["status"] == "downloaded", out["error"]


async def test_the_progress_of_a_copy_to_another_place_is_not_the_jobs(env):
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime")

    def only_the_other_moves(n):
        if n == 1:
            _copied_elsewhere(env, job["id"], state=1)
        for task in env.openlist.tasks:
            if task["id"].startswith("other-"):
                task["progress"] = n

    t._clock.on_tick = only_the_other_moves
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "no progress for 60 min" in out["error"] and t._clock.ticks == 6


async def test_the_authorization_is_named_on_the_job_by_a_digest_only(env):
    out = await _stopped_while_copying(env, 1)
    assert len(out["quark"]["auth_id"]) == 16 and "ci-grant" not in job_file_text(env, out["id"])


@pytest.mark.parametrize("when", ["while down", "before the delete"])
async def test_after_a_restart_a_new_authorization_keeps_the_drive_copy(env, when):
    out = await _stopped_while_copying(env, 1)
    jid = out["id"]
    arrive(env, jid)
    t = watched(env)
    if when == "while down":
        _authorize_again(env)
    else:
        _authorize_again_before_the_delete(env, t)
    await t.resume()
    await t.wait_idle()
    done = env.jobs.get(jid)
    assert done["status"] == "downloaded" and done["error"] == ""  # watching needs no authorization
    assert done["quark_cleanup"]["status"] == "failed" and "authorization changed" in done["quark_cleanup"]["reason"]
    assert env.quark.calls("/open/v1/file/delete") == [] and f"/media-mcp/{jid}" in env.quark.dirs
    # a retry is a new decision: checked and deleted on the authorization of now
    assert (await t.retry_cleanup(jid))["quark_cleanup"]["status"] == "done"


async def test_after_a_restart_a_job_without_its_authorization_keeps_the_drive_copy(env):
    out = await _stopped_while_copying(env, 1)
    jid = out["id"]
    env.jobs.update(jid, quark={k: v for k, v in out["quark"].items() if k != "auth_id"})  # started by an older version
    arrive(env, jid)
    t = watched(env)
    sent = len(env.quark.requests)
    await t.resume()
    await t.wait_idle()
    done = env.jobs.get(jid)
    assert done["status"] == "downloaded" and done["quark_cleanup"]["status"] == "failed"
    assert "which Quark authorization" in done["quark_cleanup"]["reason"] and len(env.quark.requests) == sent
    assert cleanup_events(env)[-1]["outcome"] == "failed"
    assert (await t.agent_cleanup(jid))["result"] == "deleted"


@pytest.mark.parametrize("call", ["retry_cleanup", "agent_cleanup"])
async def test_retry_and_agent_cleanup_check_and_delete_on_one_authorization(env, call):
    t = env.make()
    out = await _failed_cleanup(env, t)
    refused = len(env.quark.calls("/open/v1/file/delete"))
    _authorize_again_before_the_delete(env, t)
    await getattr(t, call)(out["id"])
    state = env.jobs.get(out["id"])["quark_cleanup"]
    assert state["status"] == "failed" and "authorization changed" in state["reason"]
    assert len(env.quark.calls("/open/v1/file/delete")) == refused and env.quark.trash == []


async def test_a_transfer_that_could_not_be_picked_up_is_tried_again(env):
    """M-1035: the NAS does not take the first record after a restart. What was picked up already is not started twice."""
    out = await _stopped_while_copying(env, 1)
    arrive(env, out["id"])
    t = watched(env)
    env.jobs.create(type="movie", source="x", job_id="waiting", extra={"backend": "quark", "quark": {}})
    real, fails = env.jobs.update, [1]

    def update(job_id, **kw):
        if job_id == out["id"] and fails:
            fails.pop()
            raise OSError(116, "Stale file handle")
        return real(job_id, **kw)

    env.jobs.update = update
    with pytest.raises(MediaMCPError, match=f"could not pick up Quark transfer.*{out['id']}"):
        await t.resume()
    assert env.jobs.get("waiting")["status"] == "failed"  # the other one was not kept from it
    assert await t.resume() == {"copies": 1, "failed": 0}
    assert await t.resume() == {"copies": 0, "failed": 0}
    await t.wait_idle()
    assert env.jobs.get(out["id"])["status"] == "downloaded"


async def test_resume_only_touches_unfinished_quark_transfers(env):
    t = watched(env)
    queued = await t.start(SHARE, "anime", caller="ci")
    env.jobs.create(type="movie", source="magnet:?xt=urn:btih:1", job_id="aria2-job", extra={"backend": "aria2"})
    env.jobs.create(type="movie", source="x", job_id="old-job")
    for jid, status in (("q-done", "downloaded"), ("q-failed", "failed")):
        env.jobs.create(type="movie", source="x", job_id=jid)
        env.jobs.update(jid, status=status, backend="quark", copy_started=True)
    before = {j: env.jobs.get(j) for j in ("aria2-job", "old-job", "q-done", "q-failed")}
    sent = len(env.quark.requests)
    assert await env.make().resume() == {"copies": 0, "failed": 1}
    assert {j: env.jobs.get(j) for j in before} == before
    out = env.jobs.get(queued["id"])  # nobody works on it, and its passcode was only in memory
    assert out["status"] == "failed" and "restarted before the copy to the NAS was started" in out["error"]
    assert out["nas_hold"] is False and len(env.quark.requests) == sent
    assert events(env, "job_failed")[-1]["job_id"] == queued["id"]


async def test_the_app_resumes_copies_at_startup_and_leaves_them_at_shutdown(env):
    out = await _stopped_while_copying(env, 1)
    source = env.make()
    settings = Settings(**{**env.settings.__dict__, "copy_stall_timeout": 60})
    app = create_app(settings, quark=source._quark, openlist=source._openlist, storage=source._storage, jobs=env.jobs)
    inbox, sent = asyncio.Queue(), asyncio.Queue()
    server = asyncio.create_task(app({"type": "lifespan", "asgi": {"version": "3.0"}}, inbox.get, sent.put))
    await inbox.put({"type": "lifespan.startup"})
    assert (await asyncio.wait_for(sent.get(), 10))["type"] == "lifespan.startup.complete"
    arrive(env, out["id"])
    for _ in range(1000):
        if env.jobs.get(out["id"]).get("quark_cleanup", {}).get("status") == "done":
            break
        await asyncio.sleep(0.01)
    assert env.jobs.get(out["id"])["status"] == "downloaded"
    await inbox.put({"type": "lifespan.shutdown"})
    assert (await asyncio.wait_for(sent.get(), 10))["type"] == "lifespan.shutdown.complete"
    await server


# ---- take a failed transfer back ----


async def _failed_while_copying(env, *, arrived=True):
    """The copy stood still for an hour -> failed; OpenList then finished it after all (`arrived`)."""
    running_copy(env)
    t = watched(env)
    job = await t.start(SHARE, "anime", caller="ci")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and out["nas_hold"] is True and "quark_cleanup" not in out
    if arrived:
        arrive(env, out["id"])
    return t, out


async def test_a_failed_transfer_whose_files_arrived_is_taken_back(env):
    t, out = await _failed_while_copying(env)
    jid = out["id"]
    write(env, jid, "@eaDir/a.mkv/SYNOINDEX_MEDIA_INFO", 468)  # the NAS's own index files do not matter
    sent, copies = len(env.quark.requests), len(env.openlist.tasks)
    res = await t.recheck(jid, caller="sub-owner", caller_label="owner")
    assert res["status"] == "downloaded" and res["file_count"] == 2 and res["total_bytes"] == 150
    assert res["previous_error"] == out["error"] and "quark_drive_cleanup(job_id)" in res["next"]
    job = env.jobs.get(jid)
    assert job["status"] == "downloaded" and job["error"] == "" and job["nas_hold"] is False
    assert job["dest"] == f"downloading/{jid}" and job["progress"] == {"files": 2, "bytes": 150}
    assert job["recheck"]["by"] == "sub-owner" and job["recheck"]["previous_error"] == out["error"]
    assert job["events"][-1]["status"] == "downloaded" and "taken back" in job["events"][-1]["note"]
    # nothing transferred again, nothing deleted in the drive, no cleanup started
    assert len(env.quark.requests) == sent and len(env.openlist.tasks) == copies
    assert env.quark.deletes == [] and f"/media-mcp/{jid}" in env.quark.dirs
    assert "quark_cleanup" not in job and cleanup_events(env) == []
    [event] = events(env, "quark_transfer_recheck")
    assert event["outcome"] == "downloaded" and event["caller"] == "sub-owner" and event["caller_label"] == "owner"
    assert event["job_caller"] == "ci" and event["files"] == 2 and event["bytes"] == 150
    assert "match the share by name and size" in event["checked"] and event["previous_error"] == out["error"]
    with open(os.path.join(env.settings.state_dir, "audit.jsonl"), encoding="utf-8") as f:
        text = f.read() + job_file_text(env, jid)
    assert not any(piece in text for piece in SECRETS)

    with pytest.raises(MediaMCPError, match="only a failed transfer"):
        await t.recheck(jid)


@pytest.mark.parametrize("older", [False, True])
async def test_after_it_the_agent_can_delete_the_drive_copy_by_the_usual_checks(env, older):
    t, out = await _failed_while_copying(env)
    jid = out["id"]
    if older:  # a job from before `made_fid`: only the NAS check allows the delete (M-1003)
        env.jobs.update(jid, quark={k: v for k, v in out["quark"].items() if k != "made_fid"})
    assert (await t.agent_cleanup(jid))["result"] != "deleted"  # not while it is failed (nas_hold)
    await t.recheck(jid)
    res = await t.agent_cleanup(jid, caller="sub-owner")
    assert res["result"] == "deleted" and env.quark.trash == [f"/media-mcp/{jid}"]
    assert env.jobs.get(jid)["status"] == "downloaded"


async def test_after_it_a_nas_file_that_changed_still_keeps_the_drive_copy(env):
    t, out = await _failed_while_copying(env)
    await t.recheck(out["id"])
    write(env, out["id"], "a.mkv", 7)
    assert (await t.agent_cleanup(out["id"]))["result"] == "refused" and env.quark.deletes == []


async def _refused(env, t, jid, why):
    before = env.jobs.get(jid)
    sent, deletes = len(env.quark.requests), len(env.quark.deletes)
    with pytest.raises(MediaMCPError, match=why):
        await t.recheck(jid, caller="sub-owner")
    assert env.jobs.get(jid) == before and before["status"] != "downloaded"  # nothing written at all
    assert len(env.quark.requests) == sent and len(env.quark.deletes) == deletes
    event = events(env, "quark_transfer_recheck")[-1]
    assert event["outcome"] == "refused" and event["caller"] == "sub-owner" and event["reason"]


def _unpacked(env, jid):
    write(env, jid, "a/episode 1.mkv", 400)


def _moved_away(env, jid):
    os.rename(env.vs / "downloading" / jid, env.vs / "elsewhere")


@pytest.mark.parametrize("change, why", [
    (lambda e, jid: os.remove(e.vs / "downloading" / jid / "Show" / "b.mkv"), r"1 missing \(Show/b.mkv\)"),
    (lambda e, jid: write(e, jid, "a.mkv", 99), "a.mkv: 99 instead of 100 bytes"),
    (_unpacked, r"1 not in the share \(a/episode 1.mkv\)"),
    (_moved_away, "cannot be read"),
    (lambda e, jid: os.rename(e.vs, e.tmp / "unmounted"), "not mounted"),
    (lambda e, jid: e.jobs.update(jid, manifest=None), "no per-file list"),
])
async def test_files_that_do_not_match_are_refused(env, change, why):
    t, out = await _failed_while_copying(env)
    change(env, out["id"])
    await _refused(env, t, out["id"], why)


async def test_still_writing_is_refused_even_with_every_file_at_its_size(env):
    t, out = await _failed_while_copying(env, arrived=False)
    write_total(env, out["id"], 150)
    await _refused(env, t, out["id"], r"still copying .* \(2 unfinished task\(s\)\)")
    finish_tasks(env)
    assert (await t.recheck(out["id"]))["status"] == "downloaded"  # once it is finished


@pytest.mark.parametrize("folder", ["unpacked", "Show/extras"])
async def test_a_folder_that_cannot_be_listed_is_refused(env, monkeypatch, folder):
    """Review R1 #1: all files of the share are there, but nobody can say what else is."""
    t, out = await _failed_while_copying(env)
    write(env, out["id"], f"{folder}/x.mkv", 5)
    real = os.scandir

    def scandir(path="."):
        if str(path).endswith(folder):
            raise PermissionError(13, "Permission denied", str(path))
        return real(path)

    monkeypatch.setattr(os, "scandir", scandir)
    await _refused(env, t, out["id"], f"folder {folder} cannot be read \\(EACCES\\)")


async def _unanswered_request(env):
    """The copy request got no answer and OpenList shows no task, but somebody put every file there."""
    env.openlist.copy_lost_before_enqueue = True
    t = watched(env)
    job = await t.start(SHARE, "anime", caller="ci")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and out["copy_submit_unknown"] is True and out["nas_hold"] is True
    write_total(env, out["id"], 150)
    return t, out


async def test_an_unanswered_copy_request_that_may_still_be_queued_is_refused(env):
    """Review R1 #2: the reservation stays too (_refused: the job record is untouched)."""
    t, out = await _unanswered_request(env)
    await _refused(env, t, out["id"], "may still be queued")
    assert env.jobs.get(out["id"])["nas_hold"] is True


async def test_a_finished_copy_to_another_place_is_not_the_unanswered_request(env):
    """Review R2: same sources, another target: the request may still be queued."""
    t, out = await _unanswered_request(env)
    _copied_elsewhere(env, out["id"])
    await _refused(env, t, out["id"], "may still be queued")
    assert env.jobs.get(out["id"])["nas_hold"] is True and await t.release_holds() == []


async def test_an_unanswered_copy_request_is_over_once_every_item_has_a_finished_task(env):
    t, out = await _unanswered_request(env)
    names = [f"copy [/mouse/quark](/media-mcp/{out['id']}/{n}) to [/local](/downloading/{out['id']})" for n in ("Show", "a.mkv")]
    env.openlist.tasks.append({"id": "t0", "name": names[0], "state": 2, "error": ""})
    await _refused(env, t, out["id"], "may still be queued")
    env.openlist.tasks.append({"id": "t1", "name": names[1], "state": 2, "error": ""})
    assert (await t.recheck(out["id"]))["status"] == "downloaded"


async def test_an_unanswered_copy_request_whose_reservation_was_released(env):
    t, out = await _unanswered_request(env)
    env.jobs.update(out["id"], nas_hold=False)  # an operator checked OpenList (README)
    assert (await t.recheck(out["id"]))["status"] == "downloaded"


async def test_openlist_not_answering_is_refused(env):
    t, out = await _failed_while_copying(env)
    env.openlist.tasks_fail = True
    await _refused(env, t, out["id"], "cannot be asked now")


@pytest.mark.parametrize("change, why", [
    (lambda e, jid: write(e, jid, "a.mkv", 100 + 1), "101 instead of 100"),
    (lambda e, jid: e.openlist.tasks[0].update(state=1), "still copying"),
])
async def test_a_change_between_the_two_checks_is_refused(env, change, why):
    t, out = await _failed_while_copying(env)
    t._clock.on_tick = lambda n: change(env, out["id"])
    await _refused(env, t, out["id"], why)


async def test_only_transfers_that_failed_while_copying(env):
    t = watched(env)
    other = env.jobs.create(type="movie", source="magnet:?xt=urn:btih:1")
    env.jobs.update(other["id"], status="failed")
    await _refused(env, t, other["id"], "not a Quark transfer")
    job = await t.start(SHARE, "movie")
    await _refused(env, t, job["id"], "is queued; only a failed transfer")
    env.openlist.hide_jobs = True  # fails before the copy
    await t.run(job["id"])
    await _refused(env, t, job["id"], "before anything was copied")
    with pytest.raises(NotFoundError):
        await t.recheck("20261221-000000-000000")
    with pytest.raises(MediaMCPError, match="invalid job_id"):
        await t.recheck("../x")


async def test_a_job_that_failed_later_while_organizing_is_not_taken_back(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    assert (await t.run(job["id"]))["status"] == "downloaded"
    env.jobs.update(job["id"], status="organizing")
    env.jobs.update(job["id"], status="failed", error="organize failed")
    await _refused(env, t, job["id"], "but later")


async def test_taken_back_it_is_organized_like_any_other(env):
    t, out = await _failed_while_copying(env)
    await t.recheck(out["id"])
    _organize_by_hand(env, out["id"])
    assert (await t.agent_cleanup(out["id"]))["result"] == "deleted"


async def test_two_calls_at_once_take_it_back_once(env):
    t, out = await _failed_while_copying(env)
    results = await asyncio.gather(t.recheck(out["id"]), t.recheck(out["id"]), return_exceptions=True)
    assert sorted(type(r).__name__ for r in results) == ["ConflictError", "dict"]
    assert sorted(e["outcome"] for e in events(env, "quark_transfer_recheck")) == ["downloaded", "refused"]


async def test_the_tool(env, monkeypatch):
    monkeypatch.setattr(server_module, "caller_from_context", lambda ctx: Caller(sub="sub-mouse", label="mouse"))
    t, out = await _failed_while_copying(env)
    mcp = build_server(env.settings, quark=t._quark, openlist=t._openlist, storage=t._storage, jobs=env.jobs)
    tool = next(x for x in await mcp.list_tools() if x.name == "quark_transfer_recheck")
    assert set(tool.inputSchema["properties"]) == {"job_id"}
    text = " ".join((tool.description or "").split())
    for phrase in ("name and size", "nothing changes", "never deleted by this", "Nothing is downloaded again"):
        assert phrase in text, phrase
    assert "quark_transfer_recheck(job_id)" in mcp.instructions
    await mcp.call_tool("quark_transfer_recheck", {"job_id": out["id"]})
    assert env.jobs.get(out["id"])["status"] == "downloaded"
    status = await mcp.call_tool("media_job_status", {"job_id": out["id"]})
    blocks = status[0] if isinstance(status, tuple) else status
    assert json.loads(blocks[0].text)["recheck"]["at"].endswith("+08:00")  # Beijing time for the caller
    assert events(env, "quark_transfer_recheck")[-1]["caller_label"] == "mouse"


# ---- settings ----


def test_the_old_total_limit_is_ignored():
    s = Settings.from_env({"OPENLIST_COPY_TIMEOUT": "86400"})
    assert s == Settings.from_env({}) and s.copy_stall_timeout == 3600 and not hasattr(s, "copy_timeout")
    assert Settings.from_env({"OPENLIST_COPY_STALL_TIMEOUT": "7200"}).copy_stall_timeout == 7200
    with pytest.raises(ValueError):
        Settings.from_env({"OPENLIST_COPY_STALL_TIMEOUT": "0"})
