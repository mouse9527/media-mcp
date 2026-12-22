"""M-1024: OpenList may show what Quark just made only after a while. The transfer looks again for a limited time, in the
background; the folder is made once, nothing is saved before it shows, and nothing is sent twice."""

import asyncio
import json

import httpx
import pytest
from quark_fakes import err
from test_quark_copy_progress import arrive, running_copy, watched, write_total
from test_quark_transfer import SHARE, env  # noqa: F401 (env: fixture)

from media_mcp import quark_transfer, rollback_check
from media_mcp.errors import ConflictError, QuarkUnavailableError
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
    left = await _stopped_when(env, t, SHARE, lambda j: len(env.quark.files) >= 2)
    assert "save_tasks" not in left["quark"] and left["quark"]["saving"]["sent"] is True
    return left


async def test_restart_while_saving_goes_on_when_quark_has_every_file(env):  # noqa: F811
    left = await _stopped_while_saving(env)
    t = env.make()
    assert await t.resume() == {"copies": 1, "failed": 0}
    await t.wait_idle()
    done = env.jobs.get(left["id"])
    assert done["status"] == "downloaded", done["error"]
    assert len(env.quark.saves) == 2 and len(copies(env)) == 1 and "saving" not in done["quark"]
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
    with pytest.raises(ConflictError, match="Not saving them a second time") as exc:
        await t.start(SHARE, "anime")
    assert folder in str(exc.value) and "missing: b.mkv" in str(exc.value)
    assert len(env.quark.saves) == 2 and env.jobs.list()["total"] == 1
    env.quark.put_file(f"{folder}/Show/b.mkv", 50)  # it did, only later
    assert (await t.start(SHARE, "anime"))["id"] == left["id"]
    assert (await t.run(left["id"]))["status"] == "downloaded" and len(env.quark.saves) == 2


async def test_a_file_renamed_while_media_mcp_was_down_is_not_copied(env):  # noqa: F811
    """Review R2: the same number of files and bytes, but not the share's files."""
    env.openlist.late_files = FOREVER
    t = env.make(copy_poll_interval=0.01, openlist_show_timeout=60)
    left = await _stopped_when(env, t, SHARE, lambda j: "OpenList to show the saved files" in j["events"][-1].get("note", ""))
    folder = f"/media-mcp/{left['id']}"
    del env.quark.files[f"{folder}/a.mkv"]
    env.quark.put_file(f"{folder}/other.mkv", 100)
    env.openlist.late_files = 0
    t = env.make()
    assert await t.resume() == {"copies": 1, "failed": 0}
    await t.wait_idle()
    out = env.jobs.get(left["id"])
    assert out["status"] == "failed" and "not from it: other.mkv" in out["error"] and copies(env) == []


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


@pytest.mark.parametrize("by", ["user", "agent"])
async def test_a_folder_that_is_certainly_gone_is_saved_anew(env, by):  # noqa: F811
    t, failed = await _saved_but_never_shown(env)
    if by == "user":
        _delete_in_the_app(env, f"/media-mcp/{failed['id']}")
    else:
        assert (await t.agent_cleanup(failed["id"]))["result"] == "deleted"
    again = await t.start(SHARE, "anime")
    assert again["id"] != failed["id"] and "continued" not in again
    assert (await t.run(again["id"]))["status"] == "downloaded" and len(env.quark.saves) == 4
    assert env.jobs.get(failed["id"])["status"] == "failed"


@pytest.mark.parametrize("change, why", [
    (lambda q, f: q.put_file(f"{f}/notes.txt", 3), "not from it: notes.txt"),
    (lambda q, f: q.put_file(f"{f}/a.mkv", 99), "other size: a.mkv"),
    (lambda q, f: q.files.pop(f"{f}/a.mkv"), "missing: a.mkv"),
    (lambda q, f: setattr(q, "info_error", err(41001, "?")), "unexpected API answer"),
])
async def test_an_earlier_save_that_is_not_certain_is_refused_not_repeated(env, change, why):  # noqa: F811
    t, failed = await _saved_but_never_shown(env)
    folder = f"/media-mcp/{failed['id']}"
    change(env.quark, folder)
    before = env.jobs.get(failed["id"])
    with pytest.raises(ConflictError) as exc:
        await t.start(SHARE, "anime")
    text = str(exc.value)
    assert why in text and folder in text and "look at that folder in the Quark App first" in text
    assert env.jobs.list()["total"] == 1 and len(env.quark.saves) == 2 and env.jobs.get(failed["id"]) == before
    # the way out: the user deletes the folder, then the share is saved anew
    env.quark.info_error = None
    _delete_in_the_app(env, folder)
    assert (await t.start(SHARE, "anime"))["id"] != failed["id"]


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


async def test_a_refused_save_can_be_repeated_at_once_an_unanswered_one_only_later(env, monkeypatch):  # noqa: F811
    t = env.make()
    env.quark.save_error = err(32003, "capacity limit")  # Quark says no: nothing can arrive any more
    first = await t.start(SHARE, "anime")
    assert (await t.run(first["id"]))["status"] == "failed"
    second = await t.start(SHARE, "anime")
    assert second["id"] != first["id"]
    env.quark.save_error = httpx.Response(503, text="gateway")  # no answer: it may still be carried out
    assert (await t.run(second["id"]))["status"] == "failed"
    env.quark.save_error = None
    with pytest.raises(ConflictError, match="may still be carried out; try again in a while"):
        await t.start(SHARE, "anime")
    monkeypatch.setattr(quark_transfer, "SAVE_SETTLE", 0)
    assert (await t.start(SHARE, "anime"))["id"] not in (first["id"], second["id"])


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
