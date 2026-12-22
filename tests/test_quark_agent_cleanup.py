"""M-1003: the calling agent decides when a transfer's own Quark job folder is deleted (tool quark_drive_cleanup).

Same delete path as the automatic cleanup (M-994); the check before it compares what is in the drive with the
job's files on the NAS, so transfers without the record of the save (job 20261221-101948-d202b6) and folders left
by a transfer that failed before saving (job 20261221-095202-d3eae8) can be deleted too -- and nothing else."""

import os

import httpx
import pytest
from quark_fakes import SECRETS, err, hexfid, ok
from test_quark_transfer import SHARE, _organize_by_hand, cleanup_events, env, job_file_text  # noqa: F401 (fixture)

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
    return out


async def _failed_before_saving(env, t):
    """Like job 20261221-095202-d3eae8: the job folder was made, OpenList did not show it, the job failed before
    saving; its fid was never recorded and the empty folder stays in the drive."""
    env.openlist.hide_jobs = True
    job = await t.start(SHARE, "anime", caller="ci")
    out = await t.run(job["id"])
    env.openlist.hide_jobs = False
    assert out["status"] == "failed" and "folder_fid" not in out["quark"] and not out.get("copy_started")
    assert f"/media-mcp/{job['id']}" in env.quark.dirs and env.quark.saves == []
    return out


def _audit_text(env):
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


async def test_empty_folder_of_a_transfer_that_failed_before_saving_is_deleted_by_its_path(env):
    t = env.make()
    out = await _failed_before_saving(env, t)
    jid = out["id"]
    env.quark.dirs["/media-mcp/older-job"] = hexfid(91)
    fid = env.quark.dirs[f"/media-mcp/{jid}"]
    res = await t.agent_cleanup(jid, caller="sub-owner")
    assert res["result"] == "deleted" and res["freed_bytes"] == 0 and res["basis"] == "the folder is empty"
    assert env.quark.deletes == [{"action_type": 1, "fid_list": [fid], "exclude_fids": []}]
    assert env.quark.trash == [f"/media-mcp/{jid}"] and set(env.quark.dirs) == {"/media-mcp", "/media-mcp/older-job"}
    job = env.jobs.get(jid)
    assert job["status"] == "failed" and job["error"] == out["error"]  # unchanged
    assert cleanup_events(env)[-1]["fids"] == [fid]


async def test_failed_before_saving_but_not_empty_is_kept(env):
    t = env.make()
    out = await _failed_before_saving(env, t)
    env.quark.put_file(f"/media-mcp/{out['id']}/notes.txt", 3)
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == "refused" and "only an empty folder is deleted" in res["reason"]
    assert env.quark.deletes == []


async def test_failed_before_saving_and_folder_gone_is_kept(env):
    t = env.make()
    out = await _failed_before_saving(env, t)
    del env.quark.dirs[f"/media-mcp/{out['id']}"]
    res = await t.agent_cleanup(out["id"])
    assert res["result"] == "refused" and "the drive has no folder" in res["reason"]
    assert env.quark.deletes == [] and f"/media-mcp/{out['id']}" not in env.quark.dirs  # not made again


async def test_folder_of_a_transfer_that_failed_before_copying_to_the_nas_is_deleted(env):
    t = env.make()
    job = await t.start(SHARE, "movie", caller="ci")
    env.quark.task_error = ok({"status": 3})  # the first save task fails: files are in the drive, none on the NAS
    out = await t.run(job["id"])
    env.quark.task_error = None
    jid = out["id"]
    assert out["status"] == "failed" and not out.get("copy_started") and out["quark"]["folder_fid"]
    assert any(p.startswith(f"/media-mcp/{jid}/") for p in env.quark.files)  # the save put files in the drive
    res = await t.agent_cleanup(jid)
    # the first batch (a.mkv into the job folder) was saved, then the task failed
    assert res["result"] == "deleted" and "failed before copying" in res["basis"] and res["freed_bytes"] == 100
    assert env.quark.trash == [f"/media-mcp/{jid}"] and env.jobs.get(jid)["status"] == "failed"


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
