"""M-1024: OpenList may show what Quark just made only after a while. The transfer looks again for a limited time, in the
background; the folder is made once, nothing is saved before it shows, and nothing is sent twice."""

import asyncio
import json
import os

import httpx
import pytest
from quark_fakes import err, ok
from test_quark_agent_cleanup import NO_NAME
from test_quark_copy_progress import arrive, events, running_copy, watched, write_total
from test_quark_transfer import SHARE, env  # noqa: F401 (env: fixture)

from media_mcp import quark_transfer, rollback_check
from media_mcp.callwatch import CallerWatch
from media_mcp.errors import BackendError, CallerGoneError, ConflictError, QuarkUnavailableError
from media_mcp.localtime import job_view
from media_mcp.quark import PAN_SHARE_DETAIL

FOREVER = 10**6


def waiting(env, on_tick=None):  # noqa: F811
    """A transfer with a fake clock and the default times: a look every 10 seconds, for up to 2 minutes."""
    return watched(env, on_tick, copy_poll_interval=10, openlist_show_timeout=120)


def folders_made(env, jid):  # noqa: F811
    bodies = [json.loads(r.content) for r in env.quark.calls("/open/v1/dir")]
    return [b["dir_path"] for b in bodies].count(f"media-mcp/{jid}")


def copies(env):  # noqa: F811
    return [b for p, b in env.openlist.requests if p == "/api/fs/copy"]


@pytest.mark.parametrize("error", [False, True])
async def test_a_folder_that_shows_up_late_is_waited_for(env, error):  # noqa: F811
    env.openlist.late_folder, env.openlist.late_folder_error = 5, error
    t = waiting(env)
    job = await t.start(SHARE, "anime")

    def nothing_saved_meanwhile(n):
        if env.openlist.late_folder:
            assert env.quark.saves == [] and copies(env) == []
            assert job_view(env.jobs.get(job["id"]))["download_started"] is False

    t._clock.on_tick = nothing_saved_meanwhile
    out = await t.run(job["id"])
    assert out["status"] == "downloaded", out["error"]
    assert t._clock.ticks == 5
    assert any("waiting up to 2 min for OpenList to show the new Quark folder" in e.get("note", "") for e in out["events"])
    assert folders_made(env, job["id"]) == 1 and len(env.quark.saves) == 2 and len(copies(env)) == 1


@pytest.mark.parametrize("error, why", [(False, "at last OpenList answered without it"), (True, "OpenList could not list it")])
async def test_a_folder_that_never_shows_up_fails_after_the_limit(env, error, why):  # noqa: F811
    env.openlist.late_folder, env.openlist.late_folder_error = FOREVER, error
    t = waiting(env)
    job = await t.start(SHARE, "anime")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "OpenList does not show the new Quark folder" in out["error"]
    assert "looked 13 time(s) in 2 min" in out["error"] and why in out["error"] and "Nothing was saved" in out["error"]
    assert folders_made(env, job["id"]) == 1 and env.quark.saves == [] and copies(env) == []

    # nothing was saved: another transfer of the same share is no second save
    env.openlist.late_folder = 0
    again = await t.start(SHARE, "anime")
    assert (await t.run(again["id"]))["status"] == "downloaded"
    assert len(env.quark.saves) == 2 and len(copies(env)) == 1
    assert {s["to_pdir_fid"] for s in env.quark.saves} == {
        env.quark.made[f"/media-mcp/{again['id']}"], env.quark.made[f"/media-mcp/{again['id']}/Show"]}


async def test_another_folder_showing_up_is_not_taken_for_the_job_folder(env):  # noqa: F811
    """Waiting does not loosen the check: only a folder with the job's own name counts."""
    env.openlist.hide_jobs = True
    real = env.openlist.listing
    env.openlist.listing = lambda path: real(path) or [{"name": "20261221-000000-000000", "is_dir": True, "size": 0}]
    t = waiting(env)
    job = await t.start(SHARE, "anime")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "does not show the new Quark folder" in out["error"] and env.quark.saves == []


async def test_submit_answers_at_once_and_a_restart_while_waiting_saves_nothing_twice(env):  # noqa: F811
    env.openlist.late_folder = FOREVER
    t = env.make(copy_poll_interval=0.01, openlist_show_timeout=60)
    job = await asyncio.wait_for(t.submit(SHARE, "anime"), 5)
    assert job["status"] == "queued"
    for _ in range(500):
        if "waiting up to" in env.jobs.get(job["id"])["events"][-1].get("note", ""):
            break
        await asyncio.sleep(0.01)
    else:
        raise AssertionError("never waited")
    with pytest.raises(ConflictError):  # the same share again while the first one is still waiting
        await t.submit(SHARE, "anime")
    await t.shutdown()
    assert env.jobs.get(job["id"])["status"] == "downloading" and env.quark.saves == []

    env.openlist.late_folder = 0
    t = env.make()
    assert await t.resume() == {"copies": 0, "failed": 1}
    failed = env.jobs.get(job["id"])
    assert failed["status"] == "failed" and "nothing was saved into it" in failed["error"]
    assert "start the transfer again" in failed["error"] and env.quark.saves == [] and copies(env) == []

    again = await t.submit(SHARE, "anime")
    await t.wait_idle()
    assert env.jobs.get(again["id"])["status"] == "downloaded"
    assert len(env.quark.saves) == 2 and len(copies(env)) == 1 and folders_made(env, job["id"]) == 1


async def test_saved_files_that_show_up_late_are_all_copied(env):  # noqa: F811
    env.openlist.late_files = 3  # only `Show` at first: copying that alone would lose a.mkv
    t = waiting(env)
    job = await t.start(SHARE, "anime")
    out = await t.run(job["id"])
    assert out["status"] == "downloaded", out["error"]
    assert t._clock.ticks == 3 and [c["names"] for c in copies(env)] == [["Show", "a.mkv"]]
    assert len(env.quark.saves) == 2


async def test_saved_files_that_never_show_up_are_not_copied_in_part(env):  # noqa: F811
    env.openlist.late_files = FOREVER
    t = waiting(env)
    job = await t.start(SHARE, "anime")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "does not show all the saved files" in out["error"]
    assert "missing a.mkv" in out["error"] and copies(env) == [] and not out.get("copy_started")


# ---- review R1 #1: a share that is saved but was never copied is not saved a second time ----


async def _stopped_when(env, t, share, reached):  # noqa: F811
    """Submit, wait until `reached(job)`, then stop media-mcp. Returns the job as it was left."""
    job = await t.submit(share, "anime")
    for _ in range(500):
        if reached(env.jobs.get(job["id"])):
            break
        await asyncio.sleep(0.01)
    else:
        raise AssertionError("not reached")
    with pytest.raises(ConflictError):  # the same share while this one is still at work
        await t.submit(share, "anime")
    await t.shutdown()
    return env.jobs.get(job["id"])


async def _saved_but_never_shown(env, **settings):  # noqa: F811
    env.openlist.late_files = FOREVER
    t = env.make(**settings)
    job = await t.start(SHARE, "anime")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and "goes on with them instead of saving them twice" in out["error"]
    assert len(env.quark.saves) == 2 and copies(env) == []
    env.openlist.late_files = 0
    return t, out


async def test_restart_after_the_save_goes_on_with_the_copy(env):  # noqa: F811
    env.quark.passcode = "pw12"
    env.openlist.late_files = FOREVER
    t = env.make(copy_poll_interval=0.01, openlist_show_timeout=60)
    left = await _stopped_when(env, t, SHARE + "?pwd=pw12",
                               lambda j: "OpenList to show the saved files" in j["events"][-1].get("note", ""))
    assert left["status"] == "downloading" and not left.get("copy_started") and len(env.quark.saves) == 2

    env.openlist.late_files = 0
    asked = len(env.quark.calls(PAN_SHARE_DETAIL))
    t = env.make()
    assert await t.resume() == {"copies": 1, "failed": 0}
    await t.wait_idle()
    done = env.jobs.get(left["id"])
    assert done["status"] == "downloaded", done["error"]
    assert len(env.quark.saves) == 2 and len(copies(env)) == 1 and folders_made(env, left["id"]) == 1
    assert len(env.quark.calls(PAN_SHARE_DETAIL)) == asked  # neither the share nor its passcode is needed any more
    assert done["quark_cleanup"]["status"] == "done" and env.quark.trash == [f"/media-mcp/{left['id']}"]


async def test_restart_right_after_the_last_save_goes_on_and_keeps_the_drive_copy(env):  # noqa: F811
    """Stopped before the record of what the folders held was made: copied all the same, but not deleted by itself."""
    t = env.make()
    hang = asyncio.Event()

    async def stuck(*args, **kwargs):
        await hang.wait()

    t._drive_snapshot = stuck
    left = await _stopped_when(env, t, SHARE, lambda j: (j.get("quark") or {}).get("save_tasks"))
    assert left["quark"]["saved_listing"] is None and left["quark"]["saved_listing_refuted"] is False
    t = env.make()
    assert await t.resume() == {"copies": 1, "failed": 0}
    await t.wait_idle()
    done = env.jobs.get(left["id"])
    assert done["status"] == "downloaded" and len(env.quark.saves) == 2 and len(copies(env)) == 1
    assert done["quark_cleanup"]["status"] == "skipped" and "media-mcp stopped before" in done["quark_cleanup"]["reason"]
    assert (await t.agent_cleanup(left["id"]))["result"] == "deleted"  # its own check: every file is on the NAS


async def _stopped_while_saving(env):  # noqa: F811
    """Quark carries out every save, but media-mcp stops before it hears of the last one."""
    t = env.make()
    real, hang = t._quark.save, asyncio.Event()

    async def answer_lost(*args, **kwargs):
        await real(*args, **kwargs)
        if len(env.quark.saves) == 2:
            await hang.wait()

    t._quark.save = answer_lost
    # not before Quark's answer is on the job: the file is there a moment earlier
    left = await _stopped_when(env, t, SHARE, lambda j: ((j.get("quark") or {}).get("saving") or {}).get("open") == {"task_id": "task-2"})
    assert "save_tasks" not in left["quark"] and f"/media-mcp/{left['id']}/Show/b.mkv" in env.quark.files
    assert [e["name"] for e in left["quark"]["saving"]["listed"][""]] == ["a.mkv"]
    return left


async def test_restart_while_saving_goes_on_when_quark_has_every_file(env):  # noqa: F811
    left = await _stopped_while_saving(env)
    t = env.make()
    assert await t.resume() == {"copies": 1, "failed": 0}
    await t.wait_idle()
    done = env.jobs.get(left["id"])
    assert done["status"] == "downloaded", done["error"]
    assert len(env.quark.saves) == 2 and len(copies(env)) == 1
    # no record of the save: not deleted by itself, but by the agent after the NAS check
    assert done["quark_cleanup"]["status"] == "skipped"
    assert (await t.agent_cleanup(left["id"]))["result"] == "deleted"


async def test_restart_while_saving_with_a_part_saved_is_neither_copied_nor_saved_again(env):  # noqa: F811
    left = await _stopped_while_saving(env)
    folder = f"/media-mcp/{left['id']}"
    del env.quark.files[f"{folder}/Show/b.mkv"]  # the last save did not get through
    t = env.make()
    await t.resume()
    await t.wait_idle()
    failed = env.jobs.get(left["id"])
    assert failed["status"] == "failed" and "missing: b.mkv" in failed["error"] and copies(env) == []
    with pytest.raises(ConflictError, match="Not saving this share a second time") as exc:
        await t.start(SHARE, "anime")
    assert folder in str(exc.value) and "missing: b.mkv" in str(exc.value)
    assert len(env.quark.saves) == 2 and env.jobs.list()["total"] == 1
    env.quark.put_file(f"{folder}/Show/b.mkv", 50)  # it did, only later
    assert (await t.start(SHARE, "anime"))["id"] == left["id"]
    assert (await t.run(left["id"]))["status"] == "downloaded" and len(env.quark.saves) == 2


def _rename(q, folder):
    del q.files[f"{folder}/a.mkv"]
    q.put_file(f"{folder}/other.mkv", 100)


def _swap(q, folder):
    """Another file with the same name and size: only Quark's created_at tells (review R3)."""
    q.put_file(f"{folder}/a.mkv", 100)


@pytest.mark.parametrize("change, why", [(_rename, "not from it: other.mkv"), (_swap, "replaced or changed since the save: a.mkv")])
async def test_a_file_changed_while_media_mcp_was_down_is_not_copied(env, change, why):  # noqa: F811
    """Reviews R2, R3: the same number of files and bytes, but not the files that were saved."""
    env.openlist.late_files = FOREVER
    t = env.make(copy_poll_interval=0.01, openlist_show_timeout=60)
    left = await _stopped_when(env, t, SHARE, lambda j: "OpenList to show the saved files" in j["events"][-1].get("note", ""))
    folder = f"/media-mcp/{left['id']}"
    change(env.quark, folder)
    env.openlist.late_files = 0
    t = env.make()
    assert await t.resume() == {"copies": 1, "failed": 0}
    await t.wait_idle()
    out = env.jobs.get(left["id"])
    assert out["status"] == "failed" and why in out["error"] and copies(env) == []


async def test_a_file_swapped_after_a_restart_in_the_middle_of_the_save_is_not_copied(env):  # noqa: F811
    """No final record of the save, but the first folder was listed right after its own."""
    left = await _stopped_while_saving(env)
    _swap(env.quark, f"/media-mcp/{left['id']}")
    t = env.make()
    await t.resume()
    await t.wait_idle()
    out = env.jobs.get(left["id"])
    assert out["status"] == "failed" and "not the ones saved" in out["error"] and copies(env) == []


async def test_transferring_again_goes_on_with_the_saved_files(env):  # noqa: F811
    t, failed = await _saved_but_never_shown(env)
    results = await asyncio.gather(t.start(SHARE, "tv", caller="ci"), t.start(SHARE, "tv", caller="ci"), return_exceptions=True)
    assert sorted(type(r).__name__ for r in results) == ["ConflictError", "dict"]
    again = next(r for r in results if isinstance(r, dict))
    assert again["id"] == failed["id"] and again["status"] == "queued" and again["continued"] == 1 and again["type"] == "tv"
    out = await t.run(again["id"])
    assert out["status"] == "downloaded" and out["error"] == "", out["error"]
    assert len(env.quark.saves) == 2 and len(copies(env)) == 1 and env.jobs.list()["total"] == 1
    assert out["quark_cleanup"]["status"] == "done"


async def test_continued_job_survives_a_restart_before_it_ran(env):  # noqa: F811
    t, failed = await _saved_but_never_shown(env)
    assert (await t.start(SHARE, "anime"))["id"] == failed["id"]
    t = env.make()
    assert await t.resume() == {"copies": 1, "failed": 0}
    await t.wait_idle()
    assert env.jobs.get(failed["id"])["status"] == "downloaded" and len(env.quark.saves) == 2


def _delete_in_the_app(env, folder):  # noqa: F811
    for paths in (env.quark.dirs, env.quark.files):
        for p in [p for p in paths if p == folder or p.startswith(folder + "/")]:
            del paths[p]


async def test_a_folder_our_own_delete_removed_is_saved_anew(env):  # noqa: F811
    t, failed = await _saved_but_never_shown(env)
    assert (await t.agent_cleanup(failed["id"]))["result"] == "deleted"  # Quark reports the delete finished
    again = await t.start(SHARE, "anime")
    assert again["id"] != failed["id"] and "continued" not in again
    assert (await t.run(again["id"]))["status"] == "downloaded" and len(env.quark.saves) == 4
    assert env.jobs.get(failed["id"])["status"] == "failed"


@pytest.mark.parametrize("answer", [err(41001, "file not found"), err(99999, "something new")])
@pytest.mark.parametrize("moved", [False, True])
async def test_a_refused_lookup_does_not_show_that_the_folder_is_gone(env, moved, answer):  # noqa: F811
    """Review R4: Quark has no known answer for "does not exist", so a refusal may be anything."""
    t, failed = await _saved_but_never_shown(env)
    folder = f"/media-mcp/{failed['id']}"
    if moved:
        _move(env.quark, folder, "/Keep")
    else:
        _delete_in_the_app(env, folder)
    env.quark.info_error = answer
    with pytest.raises(ConflictError) as exc:
        await t.start(SHARE, "anime")
    assert "does not list" in str(exc.value) and "may have been moved or deleted" in str(exc.value)
    assert env.jobs.list()["total"] == 1 and len(env.quark.saves) == 2


@pytest.mark.parametrize("change, why", [
    (lambda q, f: q.put_file(f"{f}/notes.txt", 3), "not from it: notes.txt"),
    (lambda q, f: q.put_file(f"{f}/a.mkv", 99), "other size: a.mkv"),
    (lambda q, f: q.files.pop(f"{f}/a.mkv"), "missing: a.mkv"),
    (lambda q, f: _swap(q, f), "replaced or changed since the save: a.mkv"),
    (lambda q, f: setattr(q, "info_error", err(41001, "?")), "refuses to look it up by the id the job recorded"),
])
async def test_an_earlier_save_that_is_not_certain_is_refused_not_repeated(env, change, why):  # noqa: F811
    t, failed = await _saved_but_never_shown(env)
    folder = f"/media-mcp/{failed['id']}"
    change(env.quark, folder)
    before = env.jobs.get(failed["id"])
    with pytest.raises(ConflictError) as exc:
        await t.start(SHARE, "anime")
    text = str(exc.value)
    assert why in text and folder in text and "look at that folder in the Quark App" in text
    assert "give_up_job_id=" not in text  # there is something to look at: not for the user's word alone
    with pytest.raises(ConflictError, match="give_up_job_id is not for this case|give_up_job_id=") as exc:
        await t.start(SHARE, "anime", give_up=failed["id"])
    assert len(env.quark.saves) == 2
    assert env.jobs.list()["total"] == 1 and len(env.quark.saves) == 2 and env.jobs.get(failed["id"]) == before
    with pytest.raises(ConflictError):  # nor by asking once more
        await t.start(SHARE, "anime")
    assert len(env.quark.saves) == 2


async def test_an_extra_file_taken_out_again_lets_the_job_go_on(env):  # noqa: F811
    t, failed = await _saved_but_never_shown(env)
    extra = f"/media-mcp/{failed['id']}/notes.txt"
    env.quark.put_file(extra, 3)
    with pytest.raises(ConflictError):
        await t.start(SHARE, "anime")
    del env.quark.files[extra]
    assert (await t.start(SHARE, "anime"))["id"] == failed["id"]


async def test_a_changed_share_does_not_save_the_files_that_are_there_again(env, monkeypatch):  # noqa: F811
    import quark_fakes
    t, failed = await _saved_but_never_shown(env)
    monkeypatch.setattr(quark_fakes, "SHARE_ROOT", [*quark_fakes.SHARE_ROOT, {
        "fid": "f-c", "file_name": "c.mkv", "dir": False, "size": 5, "share_fid_token": "t-c"}])
    with pytest.raises(ConflictError, match="still holds files of this share"):
        await t.start(SHARE, "anime")
    assert (await t.agent_cleanup(failed["id"]))["result"] == "deleted"
    assert (await t.start(SHARE, "anime"))["id"] != failed["id"]


def _move(q, old, new):
    for paths in (q.dirs, q.files, q.created, q.file_fids):
        for p in [p for p in paths if p == old or p.startswith(old + "/")]:
            paths[new + p[len(old):]] = paths.pop(p)
    for meta in q.file_meta.values():
        if meta["path"].startswith(old + "/"):
            meta["path"] = new + meta["path"][len(old):]


async def test_a_moved_folder_is_found_by_its_id_and_not_saved_again(env):  # noqa: F811
    """Review R3: not in its place does not mean gone."""
    t, failed = await _saved_but_never_shown(env)
    folder = f"/media-mcp/{failed['id']}"
    _move(env.quark, folder, "/Keep")
    with pytest.raises(ConflictError) as exc:
        await t.start(SHARE, "anime")
    assert f"the folder made as {folder} is now /Keep" in str(exc.value) and env.jobs.list()["total"] == 1
    _move(env.quark, "/Keep", folder)  # moved back: goes on
    assert (await t.start(SHARE, "anime"))["id"] == failed["id"]


async def test_a_folder_quark_still_knows_but_does_not_list_is_not_certainly_gone(env):  # noqa: F811
    t, failed = await _saved_but_never_shown(env)
    folder = f"/media-mcp/{failed['id']}"
    real = t._quark.list_folder

    async def without_it(fid, *args, **kwargs):
        return [e for e in await real(fid, *args, **kwargs) if e["name"] != failed["id"]]

    t._quark.list_folder = without_it
    with pytest.raises(ConflictError, match="does not list it in its place"):
        await t.start(SHARE, "anime")
    assert folder in env.quark.dirs and len(env.quark.saves) == 2


async def test_a_refused_save_can_be_repeated_at_once(env):  # noqa: F811
    t = env.make()
    env.quark.save_error = err(32003, "capacity limit")  # Quark says no: nothing can arrive any more
    first = await t.start(SHARE, "anime")
    assert (await t.run(first["id"]))["quark"]["saving"]["open"] is None
    env.quark.save_error = None
    again = await t.start(SHARE, "anime")
    assert again["id"] != first["id"] and (await t.run(again["id"]))["status"] == "downloaded"


async def test_a_save_request_without_an_answer_stays_uncertain(env):  # noqa: F811
    """However long ago: only the user can say that the share is to be saved again."""
    t = env.make()
    env.quark.save_error = httpx.Response(503, text="gateway")
    first = await t.start(SHARE, "anime")
    assert (await t.run(first["id"]))["quark"]["saving"]["open"] == {"task_id": ""}
    env.quark.save_error = None
    path = os.path.join(env.settings.state_dir, "jobs", f"{first['id']}.json")
    with open(path, encoding="utf-8") as f:
        record = json.load(f)
    record.update(created_at="2026-01-01T00:00:00+00:00", updated_at="2026-01-01T00:00:00+00:00")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(record, f)
    with pytest.raises(ConflictError, match="got no answer and may still be carried out"):
        await t.start(SHARE, "anime")
    assert env.jobs.list()["total"] == 1 and env.quark.saves == []


@pytest.mark.parametrize("answer, anew, why", [
    (ok({"status": 1}), False, "still running. Wait and call this again later"),  # our own timeout ended nothing at Quark
    (ok({"status": 2}), False, "was carried out"),  # done, but nothing to see: somebody has to look
    (ok({"status": 9}), False, "unknown task status"),
    (ok({"status": 3}), True, ""),
])
async def test_the_result_of_the_save_task_decides(env, answer, anew, why):  # noqa: F811
    env.quark.saves_pending = True
    env.quark.task_error = ok({"status": 1})
    t = env.make(task_timeout=0)
    first = await t.start(SHARE, "anime")
    out = await t.run(first["id"])
    assert "did not finish" in out["error"] and out["quark"]["saving"]["open"] == {"task_id": "task-1"}
    env.quark.task_error = answer
    if anew:
        assert (await t.start(SHARE, "anime"))["id"] != first["id"]
        return
    with pytest.raises(ConflictError) as exc:
        await t.start(SHARE, "anime")
    assert why in str(exc.value) and env.jobs.list()["total"] == 1 and len(env.quark.saves) == 1
    # review R8: nobody is led to delete a folder by hand, least of all while Quark is saving into it
    assert "deletes that folder" not in str(exc.value) and "in the Quark App, call this again" not in str(exc.value)


@pytest.mark.parametrize("answer, result, why", [
    ({"status": 1}, "failed", "still saving into it"),
    ({"status": 2}, "refused", "its files are somewhere else now"),
    ({"status": 3}, "deleted", ""),
])
async def test_deleting_the_empty_folder_is_no_way_around_an_open_save(env, answer, result, why):  # noqa: F811
    env.quark.saves_pending = True
    env.quark.task_error = ok({"status": 1})
    t = env.make(task_timeout=0)
    first = await t.start(SHARE, "anime")
    await t.run(first["id"])
    original = env.quark.answer

    def save_task(request):  # the delete task is answered as usual
        if request.url.path == "/open/v1/task/query" and json.loads(request.content)["task_id"].startswith("task-"):
            return ok(answer)
        return original(request)

    env.quark.answer = save_task
    out = await t.agent_cleanup(first["id"])
    assert out["result"] == result and why in out.get("reason", "")
    if result == "deleted":
        assert (await t.start(SHARE, "anime"))["id"] != first["id"]
        return
    with pytest.raises(ConflictError):
        await t.start(SHARE, "anime")
    assert env.quark.deletes == [] and len(env.quark.saves) == 1


async def test_deleting_a_folder_with_only_a_part_does_not_allow_a_second_save(env):  # noqa: F811
    """The user took a file out of the folder; the agent then deleted the rest."""
    env.quark.info_override = NO_NAME  # no record of the save: the agent's check takes a part of the share's files
    t, failed = await _saved_but_never_shown(env)
    env.quark.info_override = None
    folder = f"/media-mcp/{failed['id']}"
    _move(env.quark, f"{folder}/a.mkv", "/a.mkv")
    out = await t.agent_cleanup(failed["id"])
    assert out["result"] == "deleted" and out["freed_bytes"] == 50
    with pytest.raises(ConflictError, match="Not saving this share a second time"):
        await t.start(SHARE, "anime")
    assert env.jobs.list()["total"] == 1 and len(rollback_check.check(env.settings.state_dir)[1]) == 1


async def test_an_unknown_error_for_the_save_request_stays_uncertain(env):  # noqa: F811
    t = env.make()
    env.quark.save_error = err(99999, "something new")
    first = await t.start(SHARE, "anime")
    assert (await t.run(first["id"]))["quark"]["saving"]["open"] == {"task_id": ""}
    env.quark.save_error = None
    with pytest.raises(ConflictError, match="may still be carried out") as exc:
        await t.start(SHARE, "anime")
    assert "quark_drive_cleanup" not in str(exc.value)  # no advice that leads nowhere


async def test_deleting_the_empty_folder_does_not_settle_a_save_without_an_answer(env):  # noqa: F811
    """Review R5: Quark saved the file but its answer was lost, the user moved the file away, the agent deleted the empty
    folder: saving the share again would make a second copy."""
    original = env.quark.answer

    def answer_lost(request):
        response = original(request)
        return httpx.Response(503, text="gateway") if request.url.path == "/open/v1/share/saveas" else response

    env.quark.answer = answer_lost
    t = env.make()
    first = await t.start(SHARE, "anime")
    assert (await t.run(first["id"]))["quark"]["saving"]["open"] == {"task_id": ""}
    env.quark.answer = original
    _move(env.quark, f"/media-mcp/{first['id']}/a.mkv", "/a.mkv")
    assert (await t.agent_cleanup(first["id"]))["result"] == "deleted"
    assert env.jobs.get(first["id"])["quark_cleanup"]["nothing_saved"] is False
    for _ in range(2):
        with pytest.raises(ConflictError, match="Not saving this share a second time") as exc:
            await t.start(SHARE, "anime")
    assert "use another source" in str(exc.value)
    assert env.jobs.list()["total"] == 1 and len(env.quark.saves) == 1 and "/a.mkv" in env.quark.files
    [note] = rollback_check.check(env.settings.state_dir)[1]
    assert first["id"] in note and "Do NOT transfer this share again" in note and "not known" in note


async def test_deleting_the_folder_of_a_refused_save_lets_the_share_be_saved(env):  # noqa: F811
    t = env.make()
    env.quark.save_error = err(32003, "capacity limit")
    first = await t.start(SHARE, "anime")
    await t.run(first["id"])
    env.quark.save_error = None
    assert (await t.agent_cleanup(first["id"]))["result"] == "deleted"
    assert env.jobs.get(first["id"])["quark_cleanup"]["nothing_saved"] is True
    assert (await t.start(SHARE, "anime"))["id"] != first["id"]
    assert rollback_check.check(env.settings.state_dir)[1] == []


# ---- the user's word (Owner 2026-12-22) ----


async def _no_answer(env, t):  # noqa: F811
    """A transfer whose save request never got an answer, and nothing is to be seen in its folder."""
    env.quark.saves_pending = True
    original = env.quark.answer

    def answer_lost(request):
        response = original(request)
        return httpx.Response(503, text="gateway") if request.url.path == "/open/v1/share/saveas" else response

    env.quark.answer = answer_lost
    job = await t.start(SHARE, "anime")
    out = await t.run(job["id"])
    env.quark.answer, env.quark.saves_pending = original, False
    assert out["status"] == "failed" and out["quark"]["saving"]["open"] == {"task_id": ""}
    return out


async def test_a_part_that_is_there_is_not_left_to_the_user_although_a_save_got_no_answer(env):  # noqa: F811
    """Review R7: both files were saved, the second answer was lost, then one file was moved away."""
    original = env.quark.answer

    def second_answer_lost(request):
        response = original(request)
        lost = request.url.path == "/open/v1/share/saveas" and len(env.quark.saves) == 2
        return httpx.Response(503, text="gateway") if lost else response

    env.quark.answer = second_answer_lost
    t = env.make()
    old = await t.start(SHARE, "anime")
    assert (await t.run(old["id"]))["quark"]["saving"]["open"] == {"task_id": ""}
    env.quark.answer = original
    folder = f"/media-mcp/{old['id']}"
    _move(env.quark, f"{folder}/a.mkv", "/a.mkv")
    for give_up in ("", old["id"]):
        with pytest.raises(ConflictError, match="missing: a.mkv") as exc:
            await t.start(SHARE, "anime", give_up=give_up)
        assert "give_up_job_id=" not in str(exc.value) and "quark_drive_cleanup" not in str(exc.value)
        assert "Do not suggest deleting the folder" in str(exc.value) and "use another source" in str(exc.value)
    assert env.jobs.list()["total"] == 1 and len(env.quark.saves) == 2
    _move(env.quark, "/a.mkv", f"{folder}/a.mkv")  # put back: goes on
    assert (await t.start(SHARE, "anime"))["id"] == old["id"]


async def test_a_job_cleaned_up_meanwhile_makes_the_call_start_over(env):  # noqa: F811
    """Review R7: between the look and the writing another call settled the old job. No job may be left behind."""
    env.quark.saves_pending = True
    env.quark.task_error = ok({"status": 1})
    t = env.make(task_timeout=0)
    old = await t.start(SHARE, "anime")
    await t.run(old["id"])
    env.quark.saves_pending, env.quark.task_error = False, None
    original, status = env.quark.answer, [9]  # an unknown state: the user may decide

    def save_task(request):
        if request.url.path == "/open/v1/task/query" and json.loads(request.content)["task_id"] == "task-1":
            return ok({"status": status[0]})
        return original(request)

    env.quark.answer = save_task
    real = t.release_holds

    async def cleaned_up_meanwhile():
        t.release_holds = real
        status[0] = 3  # Quark says now that the save failed
        assert (await t.agent_cleanup(old["id"]))["result"] == "deleted"
        return await real()

    t.release_holds = cleaned_up_meanwhile
    with pytest.raises(ConflictError, match="changed meanwhile; nothing was started, try again"):
        await t.start(SHARE, "anime", give_up=old["id"])
    assert env.jobs.list()["total"] == 1 and "saved_again_as" not in env.jobs.get(old["id"])
    assert (await t.start(SHARE, "anime"))["id"] != old["id"]  # settled: no word needed any more


def _gone(env, jid):  # noqa: F811
    _delete_in_the_app(env, f"/media-mcp/{jid}")


def _elsewhere(env, jid):  # noqa: F811
    _move(env.quark, f"/media-mcp/{jid}", "/Keep")


@pytest.mark.parametrize("case", ["no answer", "deleted", "moved"])
async def test_the_user_may_have_an_uncertain_share_saved_again(env, case):  # noqa: F811
    if case == "no answer":
        t = env.make()
        old = await _no_answer(env, t)
    else:
        t, old = await _saved_but_never_shown(env)
        (_gone if case == "deleted" else _elsewhere)(env, old["id"])
    files, saves = dict(env.quark.files), len(env.quark.saves)
    with pytest.raises(ConflictError) as exc:  # not without the argument
        await t.start(SHARE, "anime")
    text = str(exc.value)
    assert f'give_up_job_id="{old["id"]}"' in text and "Ask the user first" in text
    assert "网盘里可能多出一份，要自己在夸克 App 里删" in text and "Only when they clearly said" in text
    assert len(env.quark.saves) == saves and env.jobs.list()["total"] == 1

    new = await t.start(SHARE, "anime", caller="ci", give_up=old["id"])
    assert new["id"] != old["id"] and new["saved_again"]["instead_of"] == [old["id"]] and new["saved_again"]["by"] == "ci"
    [record] = env.jobs.get(old["id"])["saved_again_as"]
    assert record["job_id"] == new["id"] and record["by"] == "ci" and record["at"]
    assert env.jobs.get(old["id"])["status"] == "failed"
    assert (await t.run(new["id"]))["status"] == "downloaded"
    assert env.quark.deletes == [{"action_type": 1, "exclude_fids": [],
                                  "fid_list": [env.quark.made[f"/media-mcp/{new['id']}"]]}]  # only the new job's own
    assert files.items() <= env.quark.files.items()  # what the old one left is not touched


async def test_the_users_word_counts_for_one_call(env):  # noqa: F811
    """Review R4: after it, an ordinary retry is checked against the earlier job as before."""
    t = env.make()
    old = await _no_answer(env, t)
    env.quark.save_error = err(32003, "capacity limit")  # the second save certainly brings nothing
    new = await t.start(SHARE, "anime", give_up=old["id"])
    assert (await t.run(new["id"]))["status"] == "failed"
    env.quark.save_error = None
    for _ in range(2):
        with pytest.raises(ConflictError, match="Not saving this share a second time") as exc:
            await t.start(SHARE, "anime")
        assert old["id"] in str(exc.value) and new["id"] not in str(exc.value)
    assert env.jobs.list()["total"] == 2 and len(env.quark.saves) == 1
    third = await t.start(SHARE, "anime", give_up=old["id"])  # asked again, answered again
    assert [r["job_id"] for r in env.jobs.get(old["id"])["saved_again_as"]] == [new["id"], third["id"]]


async def test_a_new_job_that_cannot_be_written_leaves_no_claim(env):  # noqa: F811
    """Review R8: neither a mark on the old job nor a queued job nobody runs."""
    t = env.make()
    old = await _no_answer(env, t)
    before = env.jobs.get(old["id"])
    real = env.jobs._write

    def disk_full(job):
        if job["id"] != old["id"]:
            raise OSError("no space left on device")
        real(job)

    env.jobs._write = disk_full
    with pytest.raises(BackendError, match="could not be recorded on the NAS .* nothing was started"):
        await t.start(SHARE, "anime", give_up=old["id"])
    env.jobs._write = real
    assert env.jobs.get(old["id"]) == before and env.jobs.list()["total"] == 1
    assert events(env, "quark_saved_again") == []


@pytest.mark.parametrize("stopped", ["before the audit log", "before the mark"])
async def test_stopped_right_after_the_new_job_was_written(env, stopped):  # noqa: F811
    """Review R8: the new job is complete and says what it is; the old job's mark and the audit log are made up for."""
    class Stopped(BaseException):
        pass

    def stop(*args, **kwargs):
        raise Stopped

    t = env.make()
    old = await _no_answer(env, t)
    if stopped == "before the audit log":
        t._note_saved_again = stop
    else:
        env.jobs.update = stop
    with pytest.raises(Stopped):
        await t.start(SHARE, "anime", caller="ci", give_up=old["id"])
    if stopped == "before the mark":
        del env.jobs.update
    [new] = [j for j in env.jobs.all() if j["id"] != old["id"]]
    assert new["status"] == "queued" and new["backend"] == "quark" and new["manifest"] and new["staging"]
    assert new["saved_again"]["instead_of"] == [old["id"]] and "saved_again_as" not in env.jobs.get(old["id"])

    for _ in range(2):  # a second start adds nothing
        assert (await env.make().resume())["copies"] == 0
    [mark] = env.jobs.get(old["id"])["saved_again_as"]
    assert mark == {"job_id": new["id"], "at": new["saved_again"]["at"], "by": "ci", "audited": True}
    assert env.jobs.get(new["id"])["status"] == "failed"  # nobody ran it, and nothing was saved
    logged = events(env, "quark_saved_again")
    assert {(e["job_id"], e["instead_of"], e["caller"]) for e in logged} == {(new["id"], old["id"], "ci")}
    assert len(env.quark.saves) == 1
    with pytest.raises(ConflictError, match="Ask the user first"):  # and the word is used up
        await t.start(SHARE, "anime")


async def test_an_old_job_that_cannot_be_marked_does_not_stop_the_accepted_one(env):  # noqa: F811
    t = env.make()
    old = await _no_answer(env, t)

    def fails(*args, **kwargs):
        raise OSError("stale file handle")

    env.jobs.update = fails
    new = await t.start(SHARE, "anime", give_up=old["id"])
    del env.jobs.update
    assert new["status"] == "queued" and "saved_again_as" not in env.jobs.get(old["id"])
    assert (await t.run(new["id"]))["status"] == "downloaded"
    await env.make().resume()
    assert [m["job_id"] for m in env.jobs.get(old["id"])["saved_again_as"]] == [new["id"]]


async def test_an_audit_entry_that_could_not_be_written_is_made_up_for(env):  # noqa: F811
    """Review R9: audit.jsonl cannot be written for a while; the accepted job goes on, the entry is not forgotten."""
    t = env.make()
    old = await _no_answer(env, t)
    path = os.path.join(env.settings.state_dir, "audit.jsonl")
    env.audit.flush()
    if os.path.exists(path):
        os.rename(path, path + ".before")
    os.mkdir(path)  # opening it for writing fails
    new = await t.start(SHARE, "anime", caller="ci", give_up=old["id"])
    assert (await t.run(new["id"]))["status"] == "downloaded"
    [mark] = env.jobs.get(old["id"])["saved_again_as"]
    assert mark["job_id"] == new["id"] and mark["audited"] is False

    await env.make().resume()  # still not writable: still open, and nothing is added
    assert env.jobs.get(old["id"])["saved_again_as"] == [mark]
    env.audit.flush()
    os.rmdir(path)
    for _ in range(2):  # written once, not again at every start
        await env.make().resume()
        [entry] = events(env, "quark_saved_again")
        assert (entry["job_id"], entry["instead_of"], entry["caller"]) == (new["id"], old["id"], "ci")
        assert entry["decided_at"] == new["saved_again"]["at"]
    assert env.jobs.get(old["id"])["saved_again_as"] == [{**mark, "audited": True}]


def test_audit_record_says_whether_the_line_is_in_the_file(tmp_path):
    from media_mcp.audit import AuditLog

    log = AuditLog(str(tmp_path))
    assert log.record(event="a") is True
    with open(log.path, "a", encoding="utf-8") as f:
        f.write('{"event": "torn')  # a write that failed half way
    assert log.record(event="b") is True
    log.write(event="c")
    assert [r["event"] for r in log.tail()] == ["a", "b", "c"]
    log.flush()
    os.unlink(log.path)
    os.mkdir(log.path)
    assert log.record(event="d") is False and log.write(event="e")["event"] == "e"


async def test_every_job_in_the_way_has_to_be_named(env):  # noqa: F811
    t = env.make()
    first = await _no_answer(env, t)
    env.quark.save_error = httpx.Response(503, text="gateway")
    second = await t.start(SHARE, "anime", give_up=first["id"])
    await t.run(second["id"])
    env.quark.save_error = None
    for ids in ("", first["id"], second["id"]):
        with pytest.raises(ConflictError) as exc:
            await t.start(SHARE, "anime", give_up=ids)
        assert f'give_up_job_id="{second["id"]},{first["id"]}"' in str(exc.value) or \
               f'give_up_job_id="{first["id"]},{second["id"]}"' in str(exc.value)
    third = await t.start(SHARE, "anime", give_up=f"{first['id']}, {second['id']}")
    assert set(third["saved_again"]["instead_of"]) == {first["id"], second["id"]}


async def test_the_users_word_does_not_reach_other_refusals(env):  # noqa: F811
    t = env.make()
    old = await _no_answer(env, t)
    with pytest.raises(ConflictError, match="does not keep this share from being saved"):
        await t.start(SHARE, "anime", give_up="20261221-000000-000000")
    new = await t.start(SHARE, "anime", give_up=old["id"])
    with pytest.raises(ConflictError):  # the same share in a running job
        await t.start(SHARE, "anime", give_up=old["id"])
    assert (await t.run(new["id"]))["status"] == "downloaded"
    with pytest.raises(ConflictError):  # ... or a finished one
        await t.start(SHARE, "anime", give_up=old["id"])


async def test_a_job_that_can_go_on_goes_on_whatever_the_user_said(env):  # noqa: F811
    t, failed = await _saved_but_never_shown(env)
    again = await t.start(SHARE, "anime", give_up=failed["id"])
    assert again["id"] == failed["id"] and "saved_again" not in again and len(env.quark.saves) == 2


async def test_save_tool_passes_the_users_word_on_and_writes_it_down(env, monkeypatch):  # noqa: F811
    import media_mcp.server as server_module
    from media_mcp.auth import Caller

    monkeypatch.setattr(server_module, "caller_from_context", lambda ctx: Caller(sub="sub-mouse", label="mouse"))
    t = env.make()
    old = await _no_answer(env, t)
    mcp = server_module.build_server(env.settings, quark=t._quark, openlist=t._openlist, storage=t._storage, jobs=env.jobs,
                                     audit=env.audit)
    tool = next(x for x in await mcp.list_tools() if x.name == "quark_share_save")
    assert set(tool.inputSchema["properties"]) == {"type", "share_url", "passcode", "candidate_id", "user_confirmed",
                                                   "folder_id", "select", "give_up_job_id", "season"}
    text = " ".join(tool.description.split())
    for phrase in ("there may then be a second copy in the Quark drive which they have to delete themselves",
                   "clearly said to save it again", "Never pass it on your own", "counts for this one call"):
        assert phrase in text, phrase
    with pytest.raises(Exception, match="Ask the user first"):
        await mcp.call_tool("quark_share_save", {"type": "anime", "share_url": SHARE})
    result = await mcp.call_tool("quark_share_save", {"type": "anime", "share_url": SHARE, "give_up_job_id": old["id"]})
    blocks = result[0] if isinstance(result, tuple) else result
    out = json.loads(blocks[0].text)
    assert out["saved_again"]["instead_of"] == [old["id"]] and "网盘里可能多出一份" in out["saved_again"]["notice"]
    assert f"/media-mcp/{old['id']}" in out["saved_again"]["notice"]
    refused, accepted = events(env, "quark_share_save")
    assert refused["outcome"] == "refused" and "saved_again" not in refused
    assert accepted["outcome"] == "accepted" and accepted["caller"] == "sub-mouse"
    assert accepted["saved_again"]["instead_of"] == [old["id"]] and accepted["job_id"] == out["job_id"]
    [again] = events(env, "quark_saved_again")
    assert (again["job_id"], again["instead_of"], again["caller"]) == (out["job_id"], old["id"], "sub-mouse")
    for _ in range(500):
        if env.jobs.get(out["job_id"])["status"] in ("downloaded", "failed"):
            break
        await asyncio.sleep(0.01)


async def test_a_copy_that_arrived_wrong_is_not_saved_again_by_itself(env):  # noqa: F811
    """Review R3: rejected by the file by file check, and the files are still in the drive."""
    env.openlist.write_files = {"a.mkv": 90, "Show/b.mkv": 60}
    t = env.make()
    job = await t.start(SHARE, "anime")
    out = await t.run(job["id"])
    assert out["status"] == "failed" and out["copy_rejected"] is True
    with pytest.raises(ConflictError) as exc:
        await t.start(SHARE, "anime")
    text = str(exc.value)
    assert "still holds them" in text and "Try quark_transfer_recheck(job_id) first" in text
    assert len(env.quark.saves) == 2 and len(copies(env)) == 1 and env.jobs.list()["total"] == 1
    [note] = rollback_check.check(env.settings.state_dir)[1]
    assert job["id"] in note and "not with exactly the share's files" in note and "quark_transfer_recheck" in note
    # put right on the NAS it is taken back; else the user decides
    arrive(env, job["id"])
    assert (await t.recheck(job["id"]))["status"] == "downloaded"
    assert env.jobs.get(job["id"])["copy_rejected"] is False


async def test_a_copy_that_arrived_wrong_whose_drive_folder_is_not_found_stays_refused(env):  # noqa: F811
    env.openlist.write_files = {"a.mkv": 90, "Show/b.mkv": 60}
    t = env.make()
    job = await t.start(SHARE, "anime")
    await t.run(job["id"])
    _delete_in_the_app(env, f"/media-mcp/{job['id']}")
    with pytest.raises(ConflictError, match="may still hold them"):
        await t.start(SHARE, "anime")


async def test_rollback_check_names_failed_transfers_that_may_still_be_in_the_drive(env):  # noqa: F811
    t, failed = await _saved_but_never_shown(env)
    stop, notes = rollback_check.check(env.settings.state_dir)
    assert stop == [] and len(notes) == 1
    assert failed["id"] in notes[0] and f"/media-mcp/{failed['id']}" in notes[0]
    assert "Do NOT transfer this share again with the older version" in notes[0]
    # gone on with before the rollback: nothing left to know about
    again = await t.start(SHARE, "anime")
    assert len(rollback_check.check(env.settings.state_dir)[0]) == 1  # queued: wait for it
    await t.run(again["id"])
    assert rollback_check.check(env.settings.state_dir) == ([], [])


async def test_no_second_save_while_quark_cannot_say_whether_the_first_is_there(env):  # noqa: F811
    t, failed = await _saved_but_never_shown(env)
    env.quark.drive_list_error = httpx.ConnectError("reset")
    with pytest.raises(QuarkUnavailableError):
        await t.start(SHARE, "anime")
    assert env.jobs.list()["total"] == 1 and len(env.quark.saves) == 2
    env.quark.drive_list_error = None
    assert (await t.start(SHARE, "anime"))["id"] == failed["id"]


# ---- together with M-1025 (a part of a share, calls with a time limit and a caller that may hang up) ----


async def test_an_earlier_job_counts_only_for_the_files_it_was_to_save(env):  # noqa: F811
    env.openlist.write_files = {"Show/b.mkv": 50}
    t = env.make()
    first = await t.start(SHARE, "anime", select=["Show"])
    real = env.openlist.listing
    env.openlist.listing = lambda path: [] if path.endswith(first["id"]) else real(path)  # the saved files never show up
    out = await t.run(first["id"])
    assert out["status"] == "failed" and len(env.quark.saves) == 1, out["error"]
    del env.openlist.listing
    with pytest.raises(ConflictError, match="another link or selection"):  # its file and one more
        await t.start(SHARE, "anime")
    other = await t.start(SHARE, "anime", select=["a.mkv"])
    assert other["id"] != first["id"]  # no file in common
    again = await t.start(SHARE, "anime", select=["Show"])
    assert again["id"] == first["id"] and again["continued"] == 1
    assert (await t.run(first["id"]))["status"] == "downloaded" and len(env.quark.saves) == 1


async def test_a_look_that_takes_too_long_saves_nothing_again(env, monkeypatch):  # noqa: F811
    monkeypatch.setattr(quark_transfer, "EARLIER_CHECK", 0.0)
    t, failed = await _saved_but_never_shown(env)
    again = await t.start(SHARE, "anime")  # goes on: the background looks before it copies
    assert again["id"] == failed["id"]
    _rename(env.quark, f"/media-mcp/{failed['id']}")
    out = await t.run(failed["id"])
    assert out["status"] == "failed" and "not from it: other.mkv" in out["error"] and copies(env) == []
    assert len(env.quark.saves) == 2


@pytest.mark.parametrize("give_up", [False, True])
async def test_a_look_that_takes_too_long_is_not_replaced_by_the_record(env, monkeypatch, give_up):  # noqa: F811
    """Review R7: an unanswered save on record does not stand in for looking at the folder."""
    t = env.make()
    old = await _no_answer(env, t)
    monkeypatch.setattr(quark_transfer, "EARLIER_CHECK", 0.0)
    again = await t.start(SHARE, "anime", give_up=old["id"] if give_up else "")
    assert again["id"] == old["id"] and "saved_again" not in again  # looked at in the background
    out = await t.run(old["id"])
    assert out["status"] == "failed" and "got no answer" in out["error"]
    assert len(env.quark.saves) == 1 and copies(env) == []


async def test_going_on_unchecked_does_not_record_the_save_as_complete(env, monkeypatch):  # noqa: F811
    """Review R7: only a part had arrived; recorded as complete, the cleanup would delete the only copy there is."""
    left = await _stopped_while_saving(env)
    del env.quark.files[f"/media-mcp/{left['id']}/Show/b.mkv"]
    t = env.make()
    await t.resume()
    await t.wait_idle()
    monkeypatch.setattr(quark_transfer, "EARLIER_CHECK", 0.0)
    again = await t.start(SHARE, "anime")
    assert again["id"] == left["id"] and "save_tasks" not in again["quark"]
    out = await t.run(left["id"])
    assert out["status"] == "failed" and "missing: b.mkv" in out["error"] and "save_tasks" not in out["quark"]
    kept = await t.agent_cleanup(left["id"])
    assert kept["result"] == "refused" and env.quark.deletes == []
    assert "did not record (Show)" in kept["reason"] or "never finished saving" in kept["reason"]
    assert f"/media-mcp/{left['id']}/a.mkv" in env.quark.files


async def test_a_caller_that_hung_up_starts_and_records_nothing(env):  # noqa: F811
    async def gone():
        return True

    t, failed = await _saved_but_never_shown(env)
    before = env.jobs.get(failed["id"])
    with pytest.raises(CallerGoneError):
        await t.start(SHARE, "anime", watch=CallerWatch(gone))
    assert env.jobs.get(failed["id"]) == before
    _gone(env, failed["id"])
    with pytest.raises(CallerGoneError):
        await t.start(SHARE, "anime", give_up=failed["id"], watch=CallerWatch(gone))
    assert env.jobs.get(failed["id"]) == before and env.jobs.list()["total"] == 1


async def test_a_running_copy_keeps_marks_for_the_slow_notice(env):  # noqa: F811
    running_copy(env)
    t = waiting(env)
    job = await t.start(SHARE, "anime")

    def two_looks(n):
        if n == 1:
            write_total(env, job["id"], 40)
        else:
            view = job_view(env.jobs.get(job["id"]))
            assert view["download_started"] is True and "pace" not in view and "slow" not in view
            arrive(env, job["id"])

    t._clock.on_tick = two_looks
    out = await t.run(job["id"])
    assert out["status"] == "downloaded" and [m["bytes"] for m in out["pace"]] == [0]  # one mark, from the first look
