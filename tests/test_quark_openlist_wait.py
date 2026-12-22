"""M-1024: OpenList may show what Quark just made only after a while. The transfer looks again for a limited time, in the
background; the folder is made once, nothing is saved before it shows, and nothing is sent twice."""

import asyncio
import json

import pytest
from test_quark_copy_progress import arrive, running_copy, watched, write_total
from test_quark_transfer import SHARE, env  # noqa: F401 (env: fixture)

from media_mcp.errors import ConflictError
from media_mcp.localtime import job_view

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
    assert "2 file(s) / folder(s) expected" in out["error"] and copies(env) == [] and not out.get("copy_started")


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
