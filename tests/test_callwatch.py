"""M-1035: every tool call is answered before its caller gives up (120 s), and the answer is true: refused = nothing was changed
and nothing will be; still running = it goes on, and media_job_status shows how it ends. Times are scaled down."""

import asyncio
import json
import threading
import time

import httpx
import pytest
from test_pipeline import GAME_URL, MOUSE, Env

import media_mcp.audit as audit_module
import media_mcp.callwatch as callwatch
import media_mcp.pipeline as pipeline_module
import media_mcp.server as server_module
from media_mcp.callwatch import CallerWatch
from media_mcp import rollback_check
from media_mcp.errors import BackendError, CallTimeError

SPARE = 0.8  # how much later than the limit an answer may come on a busy CI runner


@pytest.fixture
def env(tmp_path):
    return Env(tmp_path)


def limit(monkeypatch, seconds):
    monkeypatch.setattr(callwatch, "CALL_LIMIT", seconds)


def tools(monkeypatch, env):
    """The MCP server on the parts of `env`; returns `call(tool, **arguments)`."""
    monkeypatch.setattr(server_module, "caller_from_context", lambda ctx: MOUSE)
    mcp = server_module.build_server(env.settings, storage=env.storage, jobs=env.jobs, audit=env.audit, guard=env.guard,
                                     pipeline=env.pipeline)

    async def call(tool, **arguments):
        result = await mcp.call_tool(tool, arguments)
        blocks = result[0] if isinstance(result, tuple) else result
        return json.loads(next(b.text for b in blocks if getattr(b, "type", "") == "text"))

    return call


def downloaded_game(env, n):
    """A finished download of one game, not organized yet."""
    job_id = env.jobs.create(type="game", source="https://g.example.org/x.nsp", caller="sub-mouse")["id"]
    staging = env.share / ".media-mcp" / "downloading" / job_id
    staging.mkdir(parents=True)
    (staging / f"Game {n} [0100ABCD1234{n}000][v0].nsp").write_bytes(b"x" * 10)
    env.jobs.update(job_id, status="downloaded", backend="aria2",
                    staging={"root": "share", "path": f".media-mcp/downloading/{job_id}",
                             "aria2_dir": f"/share/.media-mcp/downloading/{job_id}"})
    return job_id


def placed(env):
    folder = env.share / "games"
    return sorted(p.name[:6] for p in folder.iterdir()) if folder.exists() else []


def slow(monkeypatch, target, name, seconds):
    real = getattr(target, name)

    def wrapper(*args, **kw):
        time.sleep(seconds)
        return real(*args, **kw)

    monkeypatch.setattr(target, name, wrapper)


class Hang:
    """`target.name` hangs in its worker thread (a NAS that does not answer) until the `with` block ends or `go_on()`."""

    def __init__(self, monkeypatch, target, name, error=None):
        self._event, self.reached = threading.Event(), threading.Event()
        real = getattr(target, name)

        def wrapper(*args, **kw):
            self.reached.set()
            assert self._event.wait(20)
            if error is not None:
                raise error
            return real(*args, **kw)

        monkeypatch.setattr(target, name, wrapper)

    def go_on(self):
        self._event.set()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.go_on()


async def until(predicate, seconds=5.0):
    for _ in range(int(seconds / 0.01)):
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not reached")


# ---- the limit ----


def test_the_limit_is_below_what_callers_wait():
    assert callwatch.CALL_LIMIT <= 115.0  # they give up after 120 s


async def test_five_organize_calls_at_once_each_get_a_clear_answer_in_time(env, monkeypatch):
    """M-1026 review R8, at a hundredth of the time: each looks through the games folders for 24.5 s, one after the other. The
    fifth would be answered after 122.5 s; its caller has gone by then and must not find its files moved all the same."""
    call = tools(monkeypatch, env)
    jobs = {downloaded_game(env, n): f"Game {n}" for n in (0, 2, 4, 6, 8)}
    slow(monkeypatch, pipeline_module, "game_library", 0.245)
    limit(monkeypatch, 1.15)
    took = {}

    async def organize(job_id):
        began = time.monotonic()
        try:
            return await call("media_organize", job_id=job_id)
        except Exception as exc:
            return str(exc)
        finally:
            took[job_id] = time.monotonic() - began

    answers = dict(zip(jobs, await asyncio.gather(*map(organize, jobs)), strict=True))
    assert max(took.values()) < 1.15 + SPARE
    moved = [j for j, a in answers.items() if isinstance(a, dict)]
    refused = [j for j in jobs if j not in moved]
    assert moved and refused, answers
    assert all(answers[j]["status"] == "done" for j in moved)
    assert all("nothing was started, saved or moved" in answers[j] for j in refused)
    await asyncio.sleep(0.6)  # what was refused does not happen later
    assert placed(env) == sorted(jobs[j] for j in moved)
    assert all(env.jobs.get(j)["status"] == "downloaded" for j in refused)
    lines = [(e["job_id"], e["outcome"]) for e in env.audit_events() if e["event"] == "media_organize"]
    assert sorted(lines) == sorted([(j, "moved") for j in moved] + [(j, "refused") for j in refused])  # one line each
    for job_id in refused:  # and one after the other they all get there
        assert (await call("media_organize", job_id=job_id))["status"] == "done"
    assert len(placed(env)) == 5


async def test_reading_the_games_ends_with_the_call(env, monkeypatch):
    """The read gives up by itself soon after the call, so the next one does not wait long for its turn."""
    call = tools(monkeypatch, env)
    seconds = []

    def library(storage, timeout):
        seconds.append(timeout)
        return []

    monkeypatch.setattr(pipeline_module, "game_library", library)
    await call("media_organize", job_id=downloaded_game(env, 2), dry_run=True)
    limit(monkeypatch, 5.0)
    await call("media_organize", job_id=downloaded_game(env, 4), dry_run=True)
    assert seconds[0] == env.settings.games_check_timeout and 4.0 < seconds[1] <= 6.0


@pytest.mark.parametrize("where", ["record", "turn", "targets"])
async def test_an_organize_that_is_late_before_the_first_move_moves_nothing(env, monkeypatch, where):
    call = tools(monkeypatch, env)
    job_id = downloaded_game(env, 2)
    limit(monkeypatch, 0.4)
    began = time.monotonic()
    if where == "turn":
        async with env.pipeline._organize_lock:
            with pytest.raises(Exception, match="nothing was started, saved or moved"):
                await call("media_organize", job_id=job_id)
            assert time.monotonic() - began < 0.4 + SPARE
    else:
        target, name = (env.jobs, "get") if where == "record" else (env.pipeline, "_conflicts")
        with Hang(monkeypatch, target, name):
            with pytest.raises(Exception, match="nothing was started, saved or moved"):
                await call("media_organize", job_id=job_id)
            assert time.monotonic() - began < 0.4 + SPARE
    await until(lambda: not env.pipeline._organize_lock.locked())
    await asyncio.sleep(0.1)
    assert placed(env) == [] and env.jobs.get(job_id)["status"] == "downloaded"
    assert [e["outcome"] for e in env.audit_events()] == ["refused"]


@pytest.mark.parametrize("where", ["quota", "pool lock"])
async def test_a_download_that_is_late_starts_nothing(env, monkeypatch, where):
    call = tools(monkeypatch, env)
    limit(monkeypatch, 0.4)
    target, name = (env.pipeline.quota, "check") if where == "quota" else (env.guard, "admit")
    with Hang(monkeypatch, target, name):
        with pytest.raises(Exception, match="nothing was started, saved or moved"):
            await call("media_download", type="game", source=GAME_URL)
    await asyncio.sleep(0.3)
    assert env.jobs.all() == [] and env.aria2_fake.calls == []
    assert [(e["event"], e["outcome"]) for e in env.audit_events()] == [("media_download", "refused")]


async def test_every_other_tool_is_answered_in_time_too(env, monkeypatch):
    call = tools(monkeypatch, env)
    job_id = downloaded_game(env, 2)
    limit(monkeypatch, 0.3)
    with Hang(monkeypatch, env.storage, "list"):  # only reads: stopped
        # not "nothing was started": that would be taken for an answer about a job that is running
        with pytest.raises(Exception, match="says nothing about any job or file"):
            await call("storage_list", root="share")
    with Hang(monkeypatch, env.jobs, "get"):  # may change something: goes on
        out = await call("media_job_cancel", job_id=job_id)
        assert (out["job_id"], out["still_running"]) == (job_id, True) and "media_job_status" in out["next"]
    await until(lambda: env.jobs.get(job_id)["status"] == "cancelled")


async def test_refusals_do_not_wait_for_an_audit_file_that_hangs(env, monkeypatch):
    """M-1026 review R6: the NAS that makes the calls late hangs for the audit log as well."""
    call = tools(monkeypatch, env)
    jobs = [downloaded_game(env, n) for n in (0, 2, 4, 6, 8)]
    limit(monkeypatch, 0.4)
    file = threading.Event()
    env.audit._writer.submit(file.wait, 20)
    began = time.monotonic()
    try:
        async with env.pipeline._organize_lock:
            out = await asyncio.gather(*(call("media_organize", job_id=j) for j in jobs), return_exceptions=True)
        assert time.monotonic() - began < 0.4 + SPARE and all("nothing was" in str(o) for o in out)
    finally:
        file.set()
    assert {e["job_id"] for e in env.audit_events()} == set(jobs)


def test_the_lines_waiting_for_the_audit_file_are_limited(tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(audit_module, "MAX_WAITING", 3)
    log, file = audit_module.AuditLog(str(tmp_path)), threading.Event()
    log._writer.submit(file.wait, 20)
    with caplog.at_level("INFO", logger="media_mcp.audit"):
        for n in range(5):
            log.write(event="x", n=n)
    file.set()
    assert [r["n"] for r in log.tail()] == [0, 1, 2]
    assert '"n": 4' in caplog.text and caplog.text.count("audit line not written") == 2  # all of them are in the log


# ---- accepted: it goes on, and the caller can see how it ends ----


async def test_files_that_are_being_moved_are_not_stopped(env, monkeypatch):
    call = tools(monkeypatch, env)
    job_id = downloaded_game(env, 2)
    limit(monkeypatch, 1.0)
    with Hang(monkeypatch, env.pipeline, "_execute"):
        began = time.monotonic()
        out = await call("media_organize", job_id=job_id)
        assert time.monotonic() - began < 1.0 + SPARE
        assert (out["job_id"], out["status"], out["still_running"]) == (job_id, "accepted", True)
        assert (await call("media_job_status", job_id=job_id))["status"] == "organizing"
    await until(lambda: env.jobs.get(job_id)["status"] == "done")
    assert placed(env) == ["Game 2"] and [e["outcome"] for e in env.audit_events()] == ["moved"]


@pytest.mark.parametrize("written", [True, False])
async def test_a_job_id_given_before_the_job_is_written_can_be_looked_up(env, monkeypatch, written):
    """M-1026 review R7 #1: the first record hangs until after the answer, and may fail then."""
    call = tools(monkeypatch, env)
    limit(monkeypatch, 1.0)
    with Hang(monkeypatch, env.jobs, "_write", None if written else OSError(5, "Input/output error")):
        out = await call("media_download", type="game", source=GAME_URL)
        assert out["still_running"] is True and env.jobs.all() == []
        status = await call("media_job_status", job_id=out["job_id"])
        assert status["status"] == "unknown" and "not written" in status["note"]
        assert [(c["tool"], c["state"]) for c in status["calls"]] == [("media_download", "running")]
        assert status["calls"][0]["since"].endswith("+08:00")
    if written:
        await until(lambda: (env.jobs.all() or [{}])[0].get("status") == "downloaded")
        assert "calls" not in await call("media_job_status", job_id=out["job_id"])
    else:
        await until(lambda: callwatch.calls_of(out["job_id"])[0]["state"] == "failed")
        [failed] = (await call("media_job_status", job_id=out["job_id"]))["calls"]
        assert "could not be recorded" in failed["error"] and "nothing was started" in failed["error"]
        assert env.jobs.all() == [] and env.aria2_fake.calls == []


@pytest.mark.parametrize("how", ["hangs", "error"])
async def test_a_call_that_goes_on_can_be_looked_up_while_the_nas_gives_no_record(env, monkeypatch, how):
    """Review R1 #2: the NAS that keeps the first record from being written cannot be read either."""
    call = tools(monkeypatch, env)
    limit(monkeypatch, 1.0)
    monkeypatch.setattr(server_module, "STATUS_READ", 0.2)
    with Hang(monkeypatch, env.jobs, "_write"):
        out = await call("media_download", type="game", source=GAME_URL)
        with monkeypatch.context() as nas:
            read = Hang(nas, env.jobs, "get", OSError(116, "Stale file handle"))
            if how == "error":
                read.go_on()
            with read:
                began = time.monotonic()
                status = await call("media_job_status", job_id=out["job_id"])
                assert time.monotonic() - began < 0.2 + SPARE
        assert status["status"] == "unknown" and status["calls"][0]["state"] == "running"
        assert ("within 0.2 s" if how == "hangs" else "OSError") in status["note"]
    await until(lambda: (env.jobs.all() or [{}])[0].get("status") == "downloaded")


async def test_a_record_that_cannot_be_read_says_nothing_about_the_job(env, monkeypatch):
    call = tools(monkeypatch, env)
    job_id = downloaded_game(env, 2)
    with monkeypatch.context() as nas:
        Hang(nas, env.jobs, "get", OSError(116, "Stale file handle")).go_on()
        with pytest.raises(Exception, match="cannot be read.*says nothing about the job"):
            await call("media_job_status", job_id=job_id)
    with pytest.raises(Exception, match="not found"):
        await call("media_job_status", job_id="nobody-knows-it")


async def test_an_organize_whose_first_record_fails_after_the_answer_is_told_apart(env, monkeypatch):
    """Review R1 #1: the record says `downloaded` while the write hangs and also after it failed."""
    call = tools(monkeypatch, env)
    job_id = downloaded_game(env, 2)
    limit(monkeypatch, 1.0)
    with monkeypatch.context() as nas, Hang(nas, env.jobs, "_write", OSError(5, "Input/output error")):
        out = await call("media_organize", job_id=job_id)
        assert out["still_running"] is True
        status = await call("media_job_status", job_id=job_id)
        assert status["status"] == "downloaded"
        assert [(c["tool"], c["state"]) for c in status["calls"]] == [("media_organize", "running")]
    await until(lambda: callwatch.calls_of(job_id)[0]["state"] == "failed")
    await env.pipeline.wait_idle()
    status = await call("media_job_status", job_id=job_id)
    assert status["status"] == "downloaded" and "nothing was moved" in status["calls"][0]["error"] and placed(env) == []
    assert [e["outcome"] for e in env.audit_events()] == ["failed"]
    assert (status["calls"][0]["call_id"], status["calls"][0]["state"]) == (out["call_id"], "failed")
    assert (await call("media_organize", job_id=job_id))["status"] == "done"  # as the error says
    [still] = (await call("media_job_status", job_id=job_id))["calls"]  # whoever made the first call still finds it
    assert (still["call_id"], still["state"]) == (out["call_id"], "failed")


@pytest.mark.parametrize("tool", ["media_organize", "quark_drive_cleanup"])
async def test_another_call_that_ends_well_does_not_wipe_out_a_failure(monkeypatch, tool):
    """Review R2 #1: e.g. a cleanup of the Quark drive that finds the folder deleted already, answered in time or not."""
    async def work(error=None):
        await asyncio.sleep(0.05)
        if error is not None:
            raise error

    limit(monkeypatch, 0.0)
    out = await CallerWatch(accepted=True, job_id=f"job-{tool}", tool="media_organize").run(work(BackendError("nothing was moved")))
    await callwatch.finish(5)
    await CallerWatch(accepted=True, job_id=f"job-{tool}", tool=tool).run(work())
    await callwatch.finish(5)
    limit(monkeypatch, 5.0)
    await CallerWatch(accepted=True, job_id=f"job-{tool}", tool=tool).run(work())
    [failed] = callwatch.calls_of(f"job-{tool}")
    assert (failed["call_id"], failed["state"], failed["error"]) == (out["call_id"], "failed", "nothing was moved")


async def test_asking_again_and_again_leaves_one_thread_on_the_nas(env, monkeypatch):
    """Review R2 #2: a read that hangs cannot be stopped, so nobody starts another one of the same job."""
    call = tools(monkeypatch, env)
    job_id = downloaded_game(env, 2)
    limit(monkeypatch, 1.0)
    monkeypatch.setattr(server_module, "STATUS_READ", 0.05)
    with Hang(monkeypatch, env.pipeline, "_execute"):
        await call("media_organize", job_id=job_id)
        real, reads, nas = env.jobs.get, [], threading.Event()

        def get(job):
            reads.append(job)
            assert nas.wait(20)
            return real(job)

        with monkeypatch.context() as hung:
            hung.setattr(env.jobs, "get", get)
            try:
                for _ in range(5):
                    several = await asyncio.gather(*(call("media_job_status", job_id=job_id) for _ in range(4)))
                    assert all(s["status"] == "unknown" and s["calls"][0]["state"] == "running" for s in several)
                assert reads == [job_id]
            finally:
                nas.set()
        await asyncio.sleep(0.1)
        monkeypatch.setattr(server_module, "STATUS_READ", 0.8)
        assert (await call("media_job_status", job_id=job_id))["status"] == "organizing"  # a new read once that one ended
    await until(lambda: env.jobs.get(job_id)["status"] == "done")


async def test_a_second_call_on_the_job_does_not_hide_the_first(env, monkeypatch):
    call = tools(monkeypatch, env)
    job_id = downloaded_game(env, 2)
    limit(monkeypatch, 1.0)
    with Hang(monkeypatch, env.pipeline, "_execute"):
        await call("media_organize", job_id=job_id)
        assert (await call("media_job_cancel", job_id=job_id))["still_running"] is True  # waits for the job
        assert [c["tool"] for c in callwatch.calls_of(job_id)] == ["media_organize", "media_job_cancel"]
    await until(lambda: [c["state"] for c in callwatch.calls_of(job_id)] == ["failed"])
    assert "already done" in callwatch.calls_of(job_id)[0]["error"] and placed(env) == ["Game 2"]


async def unfinished(env, client=("127.0.0.1", 1)):
    app = server_module.create_app(env.settings, storage=env.storage, jobs=env.jobs, audit=env.audit, guard=env.guard,
                                   pipeline=env.pipeline)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app, client=client), base_url="http://t") as http:
        return await http.get(server_module.UNFINISHED_PATH)


async def test_a_rollback_sees_a_move_nobody_was_told_about(env, monkeypatch, capsys):
    """Review R2 #3: accepted, its first record hangs, and the caller is gone without an answer. The records show nothing."""
    job_id = downloaded_game(env, 2)
    env.jobs.update(job_id, type="movie", backend="quark")  # a type the records do not make anybody wait for
    waiting = downloaded_game(env, 4)
    watch, second = (CallerWatch(tool="media_organize", job_id=j) for j in (job_id, waiting))
    monkeypatch.setenv("MEDIA_MCP_STATE_DIR", str(env.state))
    env.jobs.update(waiting, type="movie")
    (env.share / ".media-mcp" / "downloading" / job_id / "film.mkv").write_bytes(b"x")

    async def rollback():
        """The command, with the answer the running server gives now."""
        answer = await unfinished(env)
        assert answer.status_code == 200
        monkeypatch.setattr(rollback_check.httpx, "get", lambda url, **kw: httpx.Response(
            200, json=answer.json(), request=httpx.Request("GET", url)))
        return await asyncio.to_thread(rollback_check.main), capsys.readouterr().out

    async def move(job, gate):
        w = watch if job == job_id else second
        async with gate:
            await w.commit_here(job)
            await asyncio.to_thread(env.jobs.update, job, status="organizing")
            await asyncio.to_thread(env.jobs.update, job, status="organized")

    gate = asyncio.Lock()
    with Hang(monkeypatch, env.jobs, "_write") as nas:
        calls = [asyncio.create_task(w.run(move(j, gate))) for w, j in ((watch, job_id), (second, waiting))]
        await asyncio.to_thread(nas.reached.wait, 5)
        calls[0].cancel()
        with pytest.raises(asyncio.CancelledError):
            await calls[0]
        assert rollback_check.check(str(env.state)) == ([], [])
        code, text = await rollback()
        assert code == 1 and f"WAIT {job_id}: media_organize" in text
        assert f"WAIT {waiting}: media_organize" in text  # waits for its turn and may begin any moment
    await asyncio.gather(calls[1])
    await callwatch.finish(5)
    await asyncio.sleep(0)
    code, text = await rollback()
    assert code == 0 and "ok:" in text


async def test_who_is_not_in_the_pod_does_not_see_the_unfinished_calls(env):
    assert (await unfinished(env, client=("10.1.2.3", 1))).status_code == 403


def test_no_rollback_when_the_running_server_cannot_be_asked(env, monkeypatch, capsys):
    downloaded_game(env, 2)
    monkeypatch.setenv("MEDIA_MCP_STATE_DIR", str(env.state))
    for answer in (httpx.ConnectError("refused"), httpx.Response(404), httpx.Response(200, json={})):
        def get(url, answer=answer, **kw):
            if isinstance(answer, Exception):
                raise answer
            answer.request = httpx.Request("GET", url)
            return answer

        monkeypatch.setattr(rollback_check.httpx, "get", get)
        assert rollback_check.main() == 2 and "do not go back" in capsys.readouterr().out


def test_the_failed_calls_kept_are_limited(monkeypatch):
    async def fails():
        await asyncio.sleep(0.05)
        raise BackendError("no")

    async def calls():
        for n in range(4):
            assert (await CallerWatch(accepted=True, job_id=f"job-{n}").run(fails()))["still_running"] is True
        await callwatch.finish(5)
        await asyncio.sleep(0)

    monkeypatch.setattr(callwatch, "_left", {})
    monkeypatch.setattr(callwatch, "MAX_FAILED", 2)
    limit(monkeypatch, 0.0)
    asyncio.run(calls())
    assert [c["job_id"] for c in callwatch._left.values()] == ["job-2", "job-3"]


async def test_a_download_whose_record_breaks_off_is_settled(env, monkeypatch):
    """The NAS stops taking the record while the job is handed to aria2: nobody would look after it until a restart."""
    real, broken = env.jobs._write, [True]

    def write(job):
        if broken and (job.get("aria2") or {}).get("gid"):
            broken.clear()
            raise OSError(5, "Input/output error")
        return real(job)

    monkeypatch.setattr(env.jobs, "_write", write)
    with pytest.raises(OSError):
        await env.pipeline.download(source=GAME_URL, type="game", name="", dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    [job] = env.jobs.all()
    assert job["status"] == "failed" and "interrupted before aria2 confirmed" in job["error"]


async def test_a_move_whose_outcome_cannot_be_recorded_does_not_stay_organizing(env, monkeypatch):
    job_id = downloaded_game(env, 2)
    real, fails = env.jobs._write, [1, 2, 3]

    def write(job):
        if job["status"] in ("done", "failed") and fails:
            fails.pop()
            raise OSError(5, "Input/output error")
        return real(job)

    monkeypatch.setattr(env.jobs, "_write", write)
    with pytest.raises(BackendError, match="could not be recorded .* Do not repeat it"):
        await env.pipeline.organize(job_id, caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(job_id)
    assert job["status"] == "failed" and "1 in the library: share/games/Game 2" in job["error"] and not fails
    assert placed(env) == ["Game 2"]


@pytest.mark.parametrize("accepted", [True, False])
async def test_a_cancelled_request_leaves_nothing_half_done(env, monkeypatch, accepted):
    job_id = downloaded_game(env, 2)
    watch = CallerWatch()
    with Hang(monkeypatch, env.pipeline, "_execute" if accepted else "_conflicts") as step:
        call = asyncio.create_task(watch.run(env.pipeline.organize(job_id, caller=MOUSE, watch=watch)))
        await asyncio.to_thread(step.reached.wait, 5)
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(call, 2)
    await callwatch.finish(5)
    assert env.jobs.get(job_id)["status"] == ("done" if accepted else "downloaded")
    assert placed(env) == (["Game 2"] if accepted else [])


async def test_a_late_commit_is_refused_even_when_nobody_noticed_yet(monkeypatch):
    limit(monkeypatch, 0.0)
    watch = CallerWatch()
    with pytest.raises(CallTimeError):
        await watch.commit_here("job")
    assert watch.accepted is False


async def test_an_organize_refused_by_its_own_last_look_is_in_the_audit_log_too(env, monkeypatch):
    job_id = downloaded_game(env, 2)
    limit(monkeypatch, 0.0)
    with pytest.raises(CallTimeError):
        await env.pipeline.organize(job_id, caller=MOUSE)
    [line] = env.audit_events()
    assert (line["event"], line["outcome"], line["job_id"]) == ("media_organize", "refused", job_id)
    assert env.jobs.get(job_id)["status"] == "downloaded" and placed(env) == []


# ---- stop and restart ----


async def test_a_normal_stop_lets_the_moves_end(env, monkeypatch):
    monkeypatch.setattr(server_module, "caller_from_context", lambda ctx: MOUSE)
    job_id = downloaded_game(env, 2)
    slow(monkeypatch, env.pipeline, "_execute", 2.0)
    limit(monkeypatch, 1.0)
    app = server_module.create_app(env.settings, storage=env.storage, jobs=env.jobs, audit=env.audit, guard=env.guard,
                                   pipeline=env.pipeline).app
    async with app.router.lifespan_context(app):
        watch = CallerWatch()
        out = await watch.run(env.pipeline.organize(job_id, caller=MOUSE, watch=watch))
        assert out["still_running"] is True and env.jobs.get(job_id)["status"] == "organizing"
    assert env.jobs.get(job_id)["status"] == "done" and placed(env) == ["Game 2"]


async def test_where_the_files_are_is_not_guessed_while_the_nas_does_not_answer(env, monkeypatch):
    job_id = downloaded_game(env, 2)
    plan = {"root": "share", "moves": [{"from": f".media-mcp/downloading/{job_id}/x.nsp", "to": "games/x.nsp"}]}
    env.jobs.update(job_id, status="organizing", organize_plan=plan)
    real, answers = env.storage.is_there, []

    def is_there(root, path):
        answers.append(path)
        if len(answers) < 3:
            raise OSError(116, "Stale file handle")
        return real(root, path)

    monkeypatch.setattr(env.storage, "is_there", is_there)
    await env.pipeline.resume()
    await env.pipeline.wait_idle()
    job = env.jobs.get(job_id)
    assert job["status"] == "failed" and job["organize_result"]["missing"] == ["share/games/x.nsp"] and len(answers) == 4


async def test_a_start_without_the_job_records_picks_the_jobs_up_later(env, monkeypatch):
    """Review R1 #3: a Quark transfer was being organized; the NAS does not list the jobs when media-mcp starts."""
    monkeypatch.setattr(server_module, "caller_from_context", lambda ctx: MOUSE)
    monkeypatch.setattr(server_module, "RESUME_RETRY", 0.05)
    other = downloaded_game(env, 2)
    (env.vs / "Movie" / "a.mkv").write_bytes(b"x")
    job_id = env.jobs.create(type="movie", source="https://pan.quark.cn/s/x", extra={"backend": "quark"})["id"]
    env.jobs.update(job_id, status="organizing", organize_plan={"root": "VideoStation", "moves": [
        {"from": f"downloading/{job_id}/a.mkv", "to": "Movie/a.mkv"}, {"from": f"downloading/{job_id}/b.mkv", "to": "Movie/b.mkv"}]})
    real_all, stale, looks = env.jobs.all, [True], []

    def all_jobs(*args):
        looks.append(args)
        if stale:
            raise OSError(116, "Stale file handle")
        return real_all(*args)

    monkeypatch.setattr(env.jobs, "all", all_jobs)
    real_build, built = server_module.build, []
    monkeypatch.setattr(server_module, "build", lambda *a, **kw: built.append(real_build(*a, **kw)) or built[0])
    app = server_module.create_app(env.settings, storage=env.storage, jobs=env.jobs, audit=env.audit, guard=env.guard,
                                   pipeline=env.pipeline).app
    mcp = built[0][0]
    async with app.router.lifespan_context(app):
        await until(lambda: len(looks) > 6)  # three kinds of jobs, tried again
        assert env.jobs.get(job_id)["status"] == "organizing"
        with pytest.raises(Exception, match="does not give it the job records yet"):
            await mcp.call_tool("media_organize", {"job_id": other})
        assert env.jobs.get(other)["status"] == "downloaded"
        await mcp.call_tool("media_job_status", {"job_id": job_id})  # looking works
        stale.clear()
        await until(lambda: env.jobs.get(job_id)["status"] == "failed")
        result = env.jobs.get(job_id)["organize_result"]
        assert result["at_target"] == ["VideoStation/Movie/a.mkv"] and result["missing"] == ["VideoStation/Movie/b.mkv"]
        await until(lambda: built[0][3]._tasks == {} and len(looks) > 8)
        await asyncio.sleep(0.2)
        count = len(looks)
        await mcp.call_tool("media_organize", {"job_id": other})
        assert env.jobs.get(other)["status"] == "done" and len(looks) == count  # picked up once, then no more tries


@pytest.mark.parametrize("type, backend", [("movie", "quark"), ("tv", "aria2"), ("game", "quark")])
def test_no_older_image_takes_over_while_files_are_being_moved(env, type, backend):
    """Review R1 #4: whatever its type; the call may have been answered long ago."""
    job_id = env.jobs.create(type=type, source="x", extra={"backend": backend, "copy_started": True})["id"]
    env.jobs.update(job_id, status="organizing")
    [line] = rollback_check.check(str(env.state))[0]
    assert job_id in line and "being moved" in line
    env.jobs.update(job_id, status="done")
    assert rollback_check.check(str(env.state)) == ([], [])


@pytest.mark.parametrize("backend", ["aria2", "quark"])
async def test_a_look_for_the_files_in_jellyfin_goes_on_after_a_restart(env, monkeypatch, backend):
    """For a Quark transfer as well: it would stay `ingesting` until somebody called media_ingest again."""
    job_id = env.jobs.create(type="movie", source="x", extra={"backend": backend})["id"]
    env.jobs.update(job_id, status="ingesting")
    looked = []

    async def watch(job):
        looked.append(job)

    monkeypatch.setattr(env.pipeline, "_ingest_watch", watch)
    assert (await env.pipeline.resume())["ingests"] == 1
    await env.pipeline.wait_idle()
    assert looked == [job_id]
