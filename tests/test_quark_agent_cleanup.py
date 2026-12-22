"""M-1003: the calling agent decides when a transfer's own Quark job folder is deleted (tool quark_drive_cleanup).

Same delete path as the automatic cleanup (M-994); the check before it compares what is in the drive with the
job's files on the NAS, so transfers without the record of the save (job 20261221-101948-d202b6) and folders left
by a transfer that failed before saving (job 20261221-095202-d3eae8) can be deleted too -- and nothing else."""

import asyncio
import os

import httpx
import pytest
from quark_fakes import SECRETS, err, hexfid, now_ms, ok
from test_quark_transfer import (  # noqa: F401 (env: fixture)
    SHARE, _failed_cleanup, _organize_by_hand, cleanup_events, env, job_file_text,
)

from media_mcp.audit import flush_all
from media_mcp.errors import ConflictError, DisabledError, MediaMCPError, NotFoundError

NO_NAME = lambda path, d: {**d, "full_path": [{"fid": "x"} for _ in d.get("full_path") or []]}  # noqa: E731


async def _kept_without_record(env, t):
    """Like job 20261221-101948-d202b6: downloaded and checked file by file, but the record of what the folders
    held right after the save could not be made -> the automatic cleanup kept the folder (skipped)."""
    env.quark.info_override = NO_NAME
    job = await t.start(SHARE, "anime", caller="ci")
    out = await t.run(job["id"])
    env.quark.info_override = None
    assert out["status"] == "downloaded" and out["quark"]["saved_listing"] is None
    assert out["quark_cleanup"]["status"] == "skipped" and out["quark_cleanup"]["verified"] is True
    assert env.quark.deletes == [] and f"/media-mcp/{job['id']}" in env.quark.dirs
    # the evidence was missing (Quark's answer could not be read), nothing was seen not to match
    assert out["quark"]["saved_listing_error"].startswith("Quark: ") and out["quark"]["saved_listing_refuted"] is False
    return out


async def _failed_before_saving(env, t):
    """Like job 20261221-095202-d3eae8: the job folder was made, OpenList did not show it, the job failed before
    saving; the empty folder stays in the drive. M-1003: the fid `dir` returned is recorded at once (`made_fid`)."""
    env.openlist.hide_jobs = True
    job = await t.start(SHARE, "anime", caller="ci")
    out = await t.run(job["id"])
    env.openlist.hide_jobs = False
    assert out["status"] == "failed" and "folder_fid" not in out["quark"] and not out.get("copy_started")
    assert f"/media-mcp/{job['id']}" in env.quark.dirs and env.quark.saves == []
    assert out["quark"]["made_fid"] == env.quark.dirs[f"/media-mcp/{job['id']}"]
    return out


def _audit_text(env):
    flush_all()
    with open(os.path.join(env.settings.state_dir, "audit.jsonl"), encoding="utf-8") as f:
        return f.read()


# ---- an older transfer without the record of the save: deleted once its files are on the NAS ----


async def test_transfer_without_a_record_of_the_save_is_deleted_after_the_nas_check(env):
    t = env.make()
    out = await _kept_without_record(env, t)
    jid, folder_fid = out["id"], out["quark"]["folder_fid"]
    env.quark.dirs["/media-mcp/older-job"] = hexfid(91)  # other things in the drive: never touched
    env.quark.dirs["/Photos"] = hexfid(92)

    res = await t.agent_cleanup(jid, caller="sub-owner", caller_label="owner")
    assert res["result"] == "deleted" and res["folder"] == f"/media-mcp/{jid}"
    assert res["freed_bytes"] == 150 and res["freed_human"] and "on the NAS" in res["basis"]
    assert env.quark.deletes == [{"action_type": 1, "fid_list": [folder_fid], "exclude_fids": []}]
    assert env.quark.trash == [f"/media-mcp/{jid}"]
    assert "/media-mcp/older-job" in env.quark.dirs and "/Photos" in env.quark.dirs
    job = env.jobs.get(jid)
    assert job["status"] == "downloaded" and job["error"] == ""  # the job's status is not changed
    assert job["quark_cleanup"]["status"] == "done" and job["quark_cleanup"]["trigger"] == "agent"
    assert job["quark_cleanup"]["bytes"] == 150 and job["quark_cleanup"]["fids"] == [folder_fid]
    # the NAS copy is untouched
    assert (env.vs / "downloading" / jid / "a.mkv").stat().st_size == 100
    assert (env.vs / "downloading" / jid / "Show" / "b.mkv").stat().st_size == 50

    event = cleanup_events(env)[-1]
    assert event["trigger"] == "agent" and event["caller"] == "sub-owner" and event["caller_label"] == "owner"
    assert event["job_id"] == jid and event["job_caller"] == "ci" and event["outcome"] == "done"
    assert event["fids"] == [folder_fid] and event["freed_bytes"] == 150 and event["folder_bytes"] == 150
    assert not any(piece in _audit_text(env) + job_file_text(env, jid) for piece in SECRETS)

    # called again: already deleted, nothing is sent
    sent = len(env.quark.requests)
    again = await t.agent_cleanup(jid, caller="sub-owner")
    assert again["result"] == "already_deleted" and "已删除" in again["message"] and again["freed_bytes"] == 0
    assert len(env.quark.requests) == sent and len(env.quark.deletes) == 1
    assert cleanup_events(env)[-1]["outcome"] == "already_deleted"


async def test_after_organize_the_files_are_checked_where_they_were_put(env):
    t = env.make()
    out = await _kept_without_record(env, t)
    _organize_by_hand(env, out["id"])
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == "deleted" and env.quark.trash == [f"/media-mcp/{out['id']}"]
    assert env.jobs.get(out["id"])["status"] == "organized"


# ---- what does not match the NAS keeps the folder ----


def _nas_file(env, jid, rel):
    return env.vs / "downloading" / jid / rel


@pytest.mark.parametrize("tamper, why", [
    (lambda e, jid: _nas_file(e, jid, "a.mkv").write_bytes(b"x" * 7), "7 instead of 100 bytes"),
    (lambda e, jid: os.remove(_nas_file(e, jid, "Show/b.mkv")), "Show/b.mkv: missing"),
    (lambda e, jid: e.quark.files.__setitem__(f"/media-mcp/{jid}/notes.txt", 3), "notes.txt: not in the share's file list"),
    (lambda e, jid: e.quark.files.__setitem__(f"/media-mcp/{jid}/a.mkv", 99), "99 bytes in the drive, 100 in the share"),
    (lambda e, jid: e.quark.dirs.__setitem__(f"/media-mcp/{jid}/Photos", hexfid(77)), "did not record (Photos)"),
    (lambda e, jid: setattr(e.quark, "info_override", lambda p, d: {**d, "full_path": [{"missing": "Elsewhere"}]}),
     "is now /Elsewhere/"),
])
async def test_a_folder_that_does_not_match_the_nas_is_kept(env, tamper, why):
    t = env.make()
    out = await _kept_without_record(env, t)
    jid = out["id"]
    tamper(env, jid)
    res = await t.agent_cleanup(jid, caller="sub-owner")
    assert res["result"] == "refused" and why in res["reason"], res
    assert env.quark.deletes == [] and env.quark.trash == []
    assert env.jobs.get(jid)["status"] == "downloaded" and res["freed_bytes"] == 0
    event = cleanup_events(env)[-1]
    assert event["trigger"] == "agent" and event["outcome"] == "skipped" and event["fids"] == []


async def test_a_nas_that_cannot_be_read_keeps_the_folder(env):
    t = env.make()
    out = await _kept_without_record(env, t)
    os.rename(env.vs, env.tmp / "vs-unmounted")
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == "failed" and "not mounted" in res["reason"] and "could not confirm" in res["reason"]
    assert env.quark.deletes == [] and env.jobs.get(out["id"])["status"] == "downloaded"
    os.rename(env.tmp / "vs-unmounted", env.vs)
    assert (await t.agent_cleanup(out["id"]))["result"] == "deleted"


# ---- only media-mcp's own job folders ----


async def test_only_a_quark_transfers_own_folder(env):
    t = env.make()
    other = env.jobs.create(type="movie", source="magnet:?xt=urn:btih:1")
    with pytest.raises(MediaMCPError, match="not a Quark transfer"):
        await t.agent_cleanup(other["id"])
    with pytest.raises(NotFoundError):
        await t.agent_cleanup("20261221-000000-000000")
    with pytest.raises(MediaMCPError, match="invalid job_id"):
        await t.agent_cleanup("../media-mcp")
    assert env.quark.requests == []


@pytest.mark.parametrize("drive_dir", ["/elsewhere/{id}", "/media-mcp", "/media-mcp/{id}/..", "/Photos"])
async def test_a_job_record_naming_another_folder_is_refused_before_any_request(env, drive_dir):
    t = env.make()
    out = await _kept_without_record(env, t)
    env.jobs.update(out["id"], quark={**out["quark"], "drive_dir": drive_dir.format(id=out["id"])})
    sent = len(env.quark.requests)
    with pytest.raises(MediaMCPError, match="is not '/media-mcp/"):
        await t.agent_cleanup(out["id"])
    assert len(env.quark.requests) == sent and env.quark.deletes == []


@pytest.mark.parametrize("status", ["queued", "downloading", "organizing"])
async def test_refused_while_transferring_or_organizing(env, status):
    t = env.make()
    out = await _kept_without_record(env, t)
    env.jobs.update(out["id"], status=status)
    sent = len(env.quark.requests)
    with pytest.raises(ConflictError, match=status):
        await t.agent_cleanup(out["id"])
    assert len(env.quark.requests) == sent and env.jobs.get(out["id"])["status"] == status


async def test_cleanup_switch_off(env):
    t = env.make()
    out = await _kept_without_record(env, t)
    with pytest.raises(DisabledError):
        await env.make(quark_cleanup_enabled=False).agent_cleanup(out["id"])
    assert env.quark.deletes == []


# ---- folders of failed transfers ----


async def test_empty_folder_of_a_transfer_that_failed_before_saving_is_deleted_by_its_recorded_fid(env):
    t = env.make()
    out = await _failed_before_saving(env, t)
    jid = out["id"]
    env.quark.dirs["/media-mcp/older-job"] = hexfid(91)
    fid = env.quark.dirs[f"/media-mcp/{jid}"]
    made = len(env.quark.calls("/open/v1/dir"))
    res = await t.agent_cleanup(jid, caller="sub-owner")
    assert res["result"] == "deleted" and res["freed_bytes"] == 0 and res["basis"] == "the folder is empty"
    assert env.quark.deletes == [{"action_type": 1, "fid_list": [fid], "exclude_fids": []}]
    assert env.quark.trash == [f"/media-mcp/{jid}"] and set(env.quark.dirs) == {"/media-mcp", "/media-mcp/older-job"}
    assert len(env.quark.calls("/open/v1/dir")) == made  # nothing looked up or made by path
    job = env.jobs.get(jid)
    assert job["status"] == "failed" and job["error"] == out["error"]  # unchanged
    assert cleanup_events(env)[-1]["fids"] == [fid]


# ---- review R1 #1: without proof that media-mcp made the folder, nothing is looked up, made or deleted ----


async def test_old_record_without_the_made_fid_is_refused_read_only(env):
    """Job 20261221-095202-d3eae8 failed before `made_fid` existed: its folder cannot be shown to be media-mcp's."""
    t = env.make()
    out = await _failed_before_saving(env, t)
    jid = out["id"]
    q = dict(out["quark"])
    q.pop("made_fid")
    env.jobs.update(jid, quark=q)
    sent = len(env.quark.requests)
    with pytest.raises(MediaMCPError, match="cannot be shown that /media-mcp/.* is media-mcp's"):
        await t.agent_cleanup(jid)
    assert len(env.quark.requests) == sent and env.quark.deletes == []
    assert f"/media-mcp/{jid}" in env.quark.dirs and "quark_cleanup" not in env.jobs.get(jid)  # nothing written


@pytest.mark.parametrize("stale_openlist", [False, True])
async def test_a_folder_that_existed_before_the_transfer_is_never_deleted(env, stale_openlist):
    """review R2 #1: also when OpenList's listing misses it -- Quark's own listing is checked before `dir`."""
    t = env.make()
    job = await t.start(SHARE, "movie")
    jid = job["id"]
    env.quark.dirs[f"/media-mcp/{jid}"] = hexfid(80)  # someone else's folder of that name, empty
    env.openlist.hide_jobs = stale_openlist
    out = await t.run(jid)
    env.openlist.hide_jobs = False
    assert out["status"] == "failed" and "already exists" in out["error"]
    assert "made_fid" not in out["quark"] and "folder_fid" not in out["quark"]
    sent = len(env.quark.requests)
    with pytest.raises(MediaMCPError, match="it is kept"):
        await t.agent_cleanup(jid)
    assert len(env.quark.requests) == sent and env.quark.deletes == [] and f"/media-mcp/{jid}" in env.quark.dirs


@pytest.mark.parametrize("quark", [
    {"made_fid": "~enc|6Z1D"},  # an encrypted file/list fid
    {"made_fid": "0"},  # the drive root
    {"folder_fid": hexfid(1), "made_fid": hexfid(2)},  # two different folders
])
async def test_only_a_plain_recorded_fid_proves_the_folder(env, quark):
    t = env.make()
    out = await _failed_before_saving(env, t)
    env.jobs.update(out["id"], quark={**out["quark"], **quark})
    sent = len(env.quark.requests)
    with pytest.raises(MediaMCPError, match="it is kept"):
        await t.agent_cleanup(out["id"])
    assert len(env.quark.requests) == sent and env.quark.deletes == []


async def test_failed_before_saving_but_not_empty_is_kept(env):
    t = env.make()
    out = await _failed_before_saving(env, t)
    env.quark.put_file(f"/media-mcp/{out['id']}/notes.txt", 3)
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == "refused" and "never finished saving" in res["reason"]
    assert env.quark.deletes == []


async def test_made_but_never_saved_into_even_with_share_like_files_is_kept(env):
    """review R2 #2: the job made the folder but never saved: a file of the share's name and size is still not its."""
    t = env.make()
    out = await _failed_before_saving(env, t)
    env.quark.put_file(f"/media-mcp/{out['id']}/a.mkv", 100)
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == "refused" and "never finished saving" in res["reason"]
    assert env.quark.deletes == []


async def test_failed_before_saving_and_folder_gone_is_not_made_again(env):
    t = env.make()
    out = await _failed_before_saving(env, t)
    del env.quark.dirs[f"/media-mcp/{out['id']}"]
    made = len(env.quark.calls("/open/v1/dir"))
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == "failed" and "could not confirm" in res["reason"]
    assert env.quark.deletes == [] and f"/media-mcp/{out['id']}" not in env.quark.dirs
    assert len(env.quark.calls("/open/v1/dir")) == made


async def _saved_then_failed(env, t, *, record=True):
    """The save finished, then the job failed before copying anything to the NAS (OpenList could not list the saved
    folder). record=False: like the production shape of 20261221-101948-d202b6, no record of the save."""
    job = await t.start(SHARE, "movie", caller="ci")
    jid = job["id"]
    env.openlist.list_fail = {f"/mouse/quark/media-mcp/{jid}"}
    if not record:
        env.quark.info_override = NO_NAME
    out = await t.run(jid)
    env.quark.info_override = None
    env.openlist.list_fail = set()
    assert out["status"] == "failed" and not out.get("copy_started") and out["quark"]["save_tasks"]
    assert isinstance(out["quark"]["saved_listing"], dict) is record
    return out


@pytest.mark.parametrize("record", [True, False])
async def test_folder_of_a_transfer_that_failed_before_copying_to_the_nas_is_deleted(env, record):
    t = env.make()
    out = await _saved_then_failed(env, t, record=record)
    jid = out["id"]
    res = await t.agent_cleanup(jid)
    assert res["result"] == "deleted" and "failed before copying" in res["basis"] and res["freed_bytes"] == 150
    assert env.quark.trash == [f"/media-mcp/{jid}"] and env.jobs.get(jid)["status"] == "failed"


async def test_save_never_finished_keeps_a_folder_with_files(env):
    """review R2 #2: the first save task failed; a.mkv may be in the drive but no save into the folder finished."""
    t = env.make()
    job = await t.start(SHARE, "movie", caller="ci")
    env.quark.task_error = ok({"status": 3})
    out = await t.run(job["id"])
    env.quark.task_error = None
    assert out["status"] == "failed" and "save_tasks" not in out["quark"]
    assert any(p.startswith(f"/media-mcp/{job['id']}/") for p in env.quark.files)
    res = await t.agent_cleanup(job["id"])
    assert res["result"] == "refused" and "never finished saving" in res["reason"]
    assert env.quark.deletes == []


# ---- review R1 #2: no NAS check is no ownership check: unrecorded sub-folders and foreign files keep the folder ----


@pytest.mark.parametrize("record", [True, False])
@pytest.mark.parametrize("tamper, why, seen_by_record", [
    (lambda q, jid: q.dirs.__setitem__(f"/media-mcp/{jid}/Photos", hexfid(77)), "did not record (Photos)",
     "not from it: Photos"),
    (lambda q, jid: q.put_file(f"/media-mcp/{jid}/mine.docx", 7), "mine.docx: not in the share's file list",
     "not from it: mine.docx"),
    (lambda q, jid: q.put_file(f"/media-mcp/{jid}/a.mkv", 99), "a.mkv: 99 bytes in the drive, 100 in the share",
     "other size: a.mkv"),
])
async def test_failed_transfer_folder_with_anything_not_its_own_is_kept(env, record, tamper, why, seen_by_record):
    t = env.make()
    out = await _saved_then_failed(env, t, record=record)
    tamper(env.quark, out["id"])
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == "refused" and (seen_by_record if record else why) in res["reason"], res
    assert env.quark.deletes == [] and env.quark.trash == []


async def test_failed_transfer_whose_sub_folders_were_not_recorded_is_kept(env, monkeypatch):
    """The save failed after a sub-folder was made but before `folder_fids` was recorded: its content is not seen."""
    t = env.make()
    original = env.quark.answer

    def fail_second_save(request):
        if request.url.path == "/open/v1/task/query" and len(env.quark.saves) == 2:
            return ok({"status": 3})
        return original(request)

    env.quark.answer = fail_second_save
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    env.quark.answer = original
    assert out["status"] == "failed" and "folder_fids" not in out["quark"]
    assert f"/media-mcp/{job['id']}/Show" in env.quark.dirs
    res = await t.agent_cleanup(job["id"])
    assert res["result"] == "refused" and "did not record (Show)" in res["reason"]
    assert env.quark.deletes == []


async def test_failed_job_whose_copy_may_still_run_is_kept(env):
    t = env.make()
    out = await _kept_without_record(env, t)
    env.jobs.update(out["id"], status="failed", copy_started=True, nas_hold=True)
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == "failed" and "OpenList may still be copying" in res["reason"]
    assert env.quark.deletes == []


# ---- a failed delete is reported as it is and changes nothing else ----


@pytest.mark.parametrize("failure, status", [
    (err(41001, "file not found"), "failed"),  # refused: certainly not deleted, another call checks and tries again
    (httpx.ConnectError("connection reset"), "unknown"),  # no answer: it may have been carried out, never resent
])
async def test_a_failed_delete_is_returned_and_the_job_status_stays(env, failure, status):
    t = env.make()
    out = await _kept_without_record(env, t)
    jid = out["id"]
    env.quark.delete_error = failure
    res = await t.agent_cleanup(jid, caller="sub-owner")
    assert res["result"] == status and res["reason"] and res["freed_bytes"] == 0
    job = env.jobs.get(jid)
    assert job["status"] == "downloaded" and job["error"] == "" and job["dest"] == f"downloading/{jid}"
    assert env.quark.trash == [] and cleanup_events(env)[-1]["outcome"] == status
    assert cleanup_events(env)[-1]["freed_bytes"] == 0

    env.quark.delete_error = None
    again = await t.agent_cleanup(jid, caller="sub-owner")
    if status == "unknown":
        # the shared rule: no second delete while the first may still be carried out
        assert again["result"] == "unknown" and len(env.quark.calls("/open/v1/file/delete")) == 1
        return
    assert again["result"] == "deleted" and env.quark.trash == [f"/media-mcp/{jid}"]


async def test_a_failed_delete_of_a_failed_job_keeps_it_failed(env):
    t = env.make()
    out = await _failed_before_saving(env, t)
    env.quark.delete_error = err(41001, "refused")
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == "failed" and env.jobs.get(out["id"])["status"] == "failed"
    assert env.jobs.get(out["id"])["error"] == out["error"]


# ---- shared with the automatic cleanup ----


async def test_a_folder_the_automatic_cleanup_deleted_is_already_deleted(env):
    t = env.make()
    job = await t.start(SHARE, "movie", caller="ci")
    out = await t.run(job["id"])
    assert out["quark_cleanup"]["status"] == "done" and out["quark_cleanup"]["trigger"] == "auto"
    assert cleanup_events(env)[-1]["freed_bytes"] == 150  # the automatic cleanup records the freed space too
    sent = len(env.quark.requests)
    res = await t.agent_cleanup(job["id"])
    assert res["result"] == "already_deleted" and len(env.quark.requests) == sent and len(env.quark.deletes) == 1


async def test_a_retry_after_the_agent_kept_it_is_refused(env):
    """What the agent's check kept (skipped) is not deleted by quark_cleanup_retry either."""
    t = env.make()
    out = await _kept_without_record(env, t)
    _nas_file(env, out["id"], "a.mkv").write_bytes(b"x" * 7)
    assert (await t.agent_cleanup(out["id"]))["result"] == "refused"
    with pytest.raises(MediaMCPError, match="not deleted by a retry"):
        await t.retry_cleanup(out["id"])
    assert env.quark.deletes == []


# ---- review R1 #3: with the record of the save, the automatic cleanup's check, never a weaker one ----


async def test_with_the_record_of_the_save_a_replaced_file_keeps_the_folder(env):
    t = env.make()
    out = await _failed_cleanup(env, t)  # the record exists; Quark refused the automatic delete
    jid = out["id"]
    assert isinstance(out["quark"]["saved_listing"], dict)
    env.quark.put_file(f"/media-mcp/{jid}/a.mkv", 100)  # same name and size, another file
    res = await t.agent_cleanup(jid)
    assert res["result"] == "refused" and "not the ones saved" in res["reason"], res
    assert len(env.quark.calls("/open/v1/file/delete")) == 1 and env.quark.trash == []  # only the refused first try


async def test_with_the_record_of_the_save_a_matching_folder_is_deleted(env):
    t = env.make()
    out = await _failed_cleanup(env, t)
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == "deleted" and "record of the save" in res["basis"] and res["freed_bytes"] == 150
    assert env.quark.trash == [f"/media-mcp/{out['id']}"]


# ---- review R1 #4: concurrent calls: one delete, the other reports already deleted ----


async def test_concurrent_calls_delete_once_and_the_other_is_already_deleted(env):
    t = env.make()
    out = await _kept_without_record(env, t)
    a, b = await asyncio.gather(t.agent_cleanup(out["id"], caller="a"), t.agent_cleanup(out["id"], caller="b"))
    assert sorted([a["result"], b["result"]]) == ["already_deleted", "deleted"]
    assert sorted([a["freed_bytes"], b["freed_bytes"]]) == [0, 150]
    assert len(env.quark.deletes) == 1
    events = cleanup_events(env)[-2:]
    assert sorted(e["outcome"] for e in events) == ["already_deleted", "done"]
    assert {e["caller"] for e in events} == {"a", "b"}


# ---- review R2 #1: a job from before `made_fid`: Quark's created_at of the folder must not predate the job ----


async def test_old_job_with_only_folder_fid_is_deleted_when_quark_made_the_folder_after_the_job_started(env):
    t = env.make()
    out = await _kept_without_record(env, t)
    jid = out["id"]
    q = dict(out["quark"])
    q.pop("made_fid")  # recorded like 20261221-101948-d202b6: folder_fid only
    env.jobs.update(jid, quark=q)
    res = await t.agent_cleanup(jid)
    assert res["result"] == "deleted" and env.quark.trash == [f"/media-mcp/{jid}"]


@pytest.mark.parametrize("change, why", [
    (lambda e, path: setattr(e.quark, "folder_created_at", False), "no creation time"),
    (lambda e, path: e.quark.created.__setitem__(path, now_ms() - 3_600_000), "before this job started"),
])
async def test_old_job_folder_not_shown_to_be_made_by_it_is_kept(env, change, why):
    t = env.make()
    out = await _kept_without_record(env, t)
    jid = out["id"]
    q = dict(out["quark"])
    q.pop("made_fid")
    env.jobs.update(jid, quark=q)
    change(env, f"/media-mcp/{jid}")
    res = await t.agent_cleanup(jid)
    assert res["result"] == "refused" and why in res["reason"], res
    assert env.quark.deletes == []


# ---- review R2 #3: a record not made because something was seen not to match is never checked a weaker way ----


async def test_a_replacement_seen_during_the_save_keeps_the_folder(env):
    t = env.make()
    job = await t.start(SHARE, "movie")
    jid = job["id"]
    original = env.quark.answer

    def replace_a_during_the_second_save(request):
        if request.url.path == "/open/v1/share/saveas" and len(env.quark.saves) == 1:
            env.quark.put_file(f"/media-mcp/{jid}/a.mkv", 100)  # same name and size, another file
        return original(request)

    env.quark.answer = replace_a_during_the_second_save
    out = await t.run(jid)
    env.quark.answer = original
    assert out["status"] == "downloaded" and out["quark"]["saved_listing"] is None
    assert out["quark"]["saved_listing_refuted"] is True and out["quark_cleanup"]["status"] == "skipped"
    res = await t.agent_cleanup(jid)
    assert res["result"] == "refused" and "seen not to hold exactly" in res["reason"], res
    assert env.quark.deletes == []


@pytest.mark.parametrize("error, result", [
    ("Quark: file/info full_path holds an entry without file_name; cannot confirm the folder", "deleted"),  # d202b6
    ("Quark lists the saved entries without created_at; they cannot be told apart later", "deleted"),
    # review R3 #2: an explicit Quark answer (e.g. no such file for a fid the save task named) is evidence
    ("Quark: unexpected API answer, the API may have changed [file info: errno 41001]", "refused"),
    ("Quark: request failed", "refused"),  # not one of the known unreadable-field errors
    ("a file in the Quark folder . changed while the other folders were saved", "refused"),
    ("internal error (KeyError)", "refused"),
])
async def test_older_records_without_the_flag_fall_back_only_on_a_quark_answer_error(env, error, result):
    t = env.make()
    out = await _kept_without_record(env, t)
    q = dict(out["quark"])
    q.pop("saved_listing_refuted")
    q["saved_listing_error"] = error
    env.jobs.update(out["id"], quark=q)
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == result, res


# ---- review R3 #2: what the save task named is not there any more = seen, not missing ----


@pytest.mark.parametrize("failure, refuted, result", [
    (err(41001, "file not found"), True, "refused"),  # Quark says the saved file is not there: kept
    (httpx.ConnectError("reset"), False, "deleted"),  # no answer: evidence missing, the NAS check decides
])
async def test_a_named_saved_file_quark_reports_missing_keeps_the_folder(env, failure, refuted, result):
    t = env.make()
    job = await t.start(SHARE, "movie")
    env.quark.info_error = failure  # file/info of the fids the save tasks named
    out = await t.run(job["id"])
    env.quark.info_error = None
    assert out["status"] == "downloaded" and out["quark"]["saved_listing"] is None
    assert out["quark"]["saved_listing_refuted"] is refuted
    res = await t.agent_cleanup(job["id"])
    assert res["result"] == result, res
    if refuted:
        assert "seen not to hold exactly" in res["reason"] and env.quark.deletes == []


# ---- review R3 #1: a job from before `made_fid` is tied to its folder only by having saved into it ----


async def test_old_job_that_never_saved_into_its_folder_is_kept_even_when_empty(env):
    t = env.make()
    out = await _failed_before_saving(env, t)
    q = dict(out["quark"])
    q["folder_fid"] = q.pop("made_fid")  # an older record: only folder_fid, no save
    env.jobs.update(out["id"], quark=q)
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == "refused" and "never finished saving into it" in res["reason"]
    assert env.quark.deletes == []


# ---- review R4 #1: a job from before `made_fid` needs the finished save, the folder's created_at AND the NAS check ----


def _as_older_record(env, out):
    """The record as a job from before `made_fid` keeps it (like 20261221-101948-d202b6): folder_fid only."""
    q = dict(out["quark"])
    fid = q.pop("made_fid")
    q.setdefault("folder_fid", fid)
    assert q["folder_fid"] == fid
    env.jobs.update(out["id"], quark=q)


@pytest.mark.parametrize("record", [True, False])
async def test_old_job_that_failed_before_copying_to_the_nas_is_kept(env, record):
    """With or without the record of the save: no NAS copy, so nothing to check each file against -> kept."""
    t = env.make()
    out = await _saved_then_failed(env, t, record=record)
    _as_older_record(env, out)
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == "refused" and "failed before copying anything to the NAS" in res["reason"], res
    assert env.quark.deletes == [] and env.quark.trash == [] and env.jobs.get(out["id"])["status"] == "failed"
    assert cleanup_events(env)[-1]["outcome"] == "skipped"


async def test_old_job_whose_folder_is_empty_is_kept(env):
    """Saved and copied, but the folder holds nothing now: no file was checked on the NAS -> kept."""
    t = env.make()
    out = await _kept_without_record(env, t)
    _as_older_record(env, out)
    for p in [p for p in env.quark.files if p.startswith(f"/media-mcp/{out['id']}/")]:
        del env.quark.files[p]
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == "refused" and "holds no file to check" in res["reason"], res
    assert env.quark.deletes == []


@pytest.mark.parametrize("nas_ok", [True, False])
async def test_old_job_with_the_record_of_the_save_is_deleted_only_after_the_nas_check(env, nas_ok):
    t = env.make()
    out = await _failed_cleanup(env, t)  # the record of the save exists; Quark refused the automatic delete
    assert isinstance(out["quark"]["saved_listing"], dict)
    _as_older_record(env, out)
    if not nas_ok:
        _nas_file(env, out["id"], "a.mkv").write_bytes(b"x" * 7)
    res = await t.agent_cleanup(out["id"])
    if nas_ok:
        assert res["result"] == "deleted" and env.quark.trash == [f"/media-mcp/{out['id']}"], res
    else:
        assert res["result"] == "refused" and "no longer complete" in res["reason"], res
        assert env.quark.trash == [] and len(env.quark.calls("/open/v1/file/delete")) == 1  # only the refused try


@pytest.mark.parametrize("nas_ok", [True, False])
async def test_old_job_without_the_record_of_the_save_is_deleted_only_after_the_nas_check(env, nas_ok):
    t = env.make()
    out = await _kept_without_record(env, t)
    _as_older_record(env, out)
    if not nas_ok:
        os.remove(_nas_file(env, out["id"], "Show/b.mkv"))
    res = await t.agent_cleanup(out["id"])
    if nas_ok:
        assert res["result"] == "deleted" and "on the NAS" in res["basis"], res
    else:
        assert res["result"] == "refused" and "Show/b.mkv: missing" in res["reason"], res
        assert env.quark.deletes == []
