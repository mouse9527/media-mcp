"""M-1047: once a job's content is in the library, the agent deletes what is left in the job's own staging dir
(tool media_staging_cleanup). It decides; these are the bounds that hold whatever it decides.

It only deletes on NFS, where it can prove which file went, so these tests run on a real NFS mount (ci/nfs.sh, a step of its own in the
workflow) and are skipped elsewhere; test_staging_cleanup_local.py has what holds on a local disk."""

import asyncio
import errno
import os
import pathlib
import shutil
import threading
import time

import httpx
import pytest
from test_extract import Unpack, zip_bytes
from test_multi_season_and_versions import library, quark_job
from test_pipeline import MOUSE, Env, env  # noqa: F401 (env: fixture)
from test_quark_agent_cleanup import _kept_without_record
from test_replace import FOLDER, NEW, exchange, ingested as scanned, shop, show, transfer  # noqa: F401 (fixtures)
from test_quark_transfer import _failed_cleanup, _organize_by_hand, env as quark_env  # noqa: F401 (fixture)

from media_mcp import callwatch, in_library, rollback_check, staging_cleanup, storage
from media_mcp.auth import Caller
from media_mcp.callwatch import CallerWatch
from media_mcp.errors import BackendError, CallTimeError, ConflictError, MediaMCPError, NotFoundError
from media_mcp.guards import duplicate_refusal
from media_mcp.jobs import MAX_CLEANED_SHOWN, JobClaims, cleaned_files
from media_mcp.localtime import job_view
from media_mcp.pipeline import Pipeline
from media_mcp.quark_transfer import drive_delete_open
from media_mcp.server import CLEAN_UP, build_server
from media_mcp.staging_cleanup import StagingCleaner

PACK = ["S2/第07集 4K.mp4", "S2/第08集 4K.mp4", "S2/第09集 4K.mp4"]
FILES = [*PACK, "more.zip", "readme.txt"]
LEFT = sorted(FILES[1:])
SHOW = "Show (2019) [tmdbid-1]"
PLACED = f"{SHOW}/Season 02/Show S02E07.mp4"


@pytest.fixture(autouse=True)
def quick(monkeypatch):
    monkeypatch.setattr(staging_cleanup, "RETRY", 0.01)


def cleaner(env, claims=None, pipeline=None):  # noqa: F811
    pipeline = pipeline or env.pipeline
    return StagingCleaner(env.settings, storage=pipeline._storage, jobs=env.jobs, audit=env.audit, pipeline=pipeline,
                          jellyfin=pipeline._jellyfin, claims=claims or JobClaims())


async def ingested(env, jid):  # noqa: F811
    await env.pipeline.ingest(jid, caller=MOUSE)
    await env.pipeline.wait_idle()
    return env.jobs.get(jid)["status"]


async def part_organized(env, files=FILES, chosen=PACK[:1], ingest=True, **kw):  # noqa: F811
    """A job with one episode in the library, seen by Jellyfin, and the other files left in its staging dir."""
    jid, staging = quark_job(env, files)
    await env.pipeline.organize(jid, caller=MOUSE, files=chosen, leave_archives=True,
                                **{"title": "Show", "year": 2019, "tmdb_id": 1, "season": 2, **kw})
    if ingest:
        assert await ingested(env, jid) == "done"
    return jid, staging


def there(folder):
    return sorted(str(p.relative_to(folder)) for p in folder.rglob("*") if p.is_symlink() or not p.is_dir())


def paths(entries):
    return [e["path"] for e in entries]


MOUNT, _, EXPORT = os.environ.get("MEDIA_MCP_TEST_NFS", "").partition("=")  # ci/nfs.sh: where the tests run, and the server's side of it


pytestmark = pytest.mark.skipif(not MOUNT, reason="needs the NFS mount of ci/nfs.sh")


def other(path):
    """The same path as another machine sees and changes it: on a real NFS mount the server's side, else the path itself."""
    return pathlib.Path(str(path).replace(MOUNT, EXPORT, 1)) if MOUNT and str(path).startswith(f"{MOUNT}/") else path


def work(env, jid):  # noqa: F811
    """The job's folder in `.cleaning`, whatever its name is now."""
    [found] = other(env.vs / "downloading" / ".cleaning").glob(f"{jid}.*")
    return found


def aside(env, jid):  # noqa: F811
    return [f for folder in (env.vs / "downloading" / ".cleaning").glob(f"{jid}.*") for f in there(folder)]


def events(env):  # noqa: F811
    return [e for e in env.audit_events() if e["event"] == "media_staging_cleanup"]


async def delete(env, jid, **kw):  # noqa: F811
    c = cleaner(env, **kw)
    try:
        return await c.cleanup(jid, caller=MOUSE, dry_run=False)
    finally:
        await c.wait_idle()  # its audit line


class Killed(BaseException):
    """media-mcp is gone at this point: nothing after it runs."""


async def killed(env, monkeypatch, jid, method, after=False):  # noqa: F811
    """A run cut off when it calls this storage method, or right after that did its work."""
    real = getattr(env.storage, method)

    def dies(*a):
        if after:
            real(*a)
        raise Killed

    with monkeypatch.context() as m:
        m.setattr(env.storage, method, dies)
        c = cleaner(env)
        m.setattr(c, "_catch_up", lambda *a: asyncio.sleep(0))
        with pytest.raises(Killed):
            await c.cleanup(jid, caller=MOUSE, dry_run=False)


async def restarted(env):  # noqa: F811
    c = cleaner(env)
    while True:  # as create_app does: until then no tool changes anything
        try:
            await c.resume()
            break
        except OSError:
            continue
    await c.wait_idle()


# ---- looking, without deleting ----


async def test_the_look_lists_everything_and_deletes_nothing(env):  # noqa: F811
    jid, staging = await part_organized(env)
    other = env.vs / "Anime" / SHOW / "Season 02" / "Show S02E08.mkv"
    other.write_bytes(b"o" * 7)
    before = env.jobs.get(jid)
    out = await cleaner(env).cleanup(jid, caller=MOUSE)  # dry_run is the default
    assert out["dry_run"] is True and out["result"] == "nothing_deleted_yet" and out["folder"] == f"VideoStation/downloading/{jid}"
    assert [f["path"] for f in out["files"]] == LEFT and out["file_count"] == 4 and out["bytes"] == 40
    videos = {v["file"]: v for v in out["videos"]}
    assert videos[PACK[1]]["episode"] == "S02E08"
    assert [f["file"] for f in videos[PACK[1]]["in_library"]] == [f"VideoStation/Anime/{SHOW}/Season 02/Show S02E08.mkv"]
    assert videos[PACK[2]]["in_library"] == [] and out["library"]["checked"] is True
    [archive] = out["archives"]
    assert archive["file"] == "more.zip" and archive["unpacked"] is False and "没查到" in archive["note"]
    assert out["organized"] == {"files": 1, "in_jellyfin": 1} and "dry_run=false" in out["next"]
    assert there(staging) == LEFT and env.jobs.get(jid) == before and events(env) == []


@pytest.mark.parametrize("how", ["slow", "broken"])
async def test_a_library_that_cannot_be_read_is_not_an_empty_one(env, monkeypatch, how):  # noqa: F811
    jid, _ = await part_organized(env)
    if how == "slow":
        monkeypatch.setattr(in_library, "LOOK_TIMEOUT", 0)
    else:
        async def look(*a, **k):
            raise RuntimeError("x")
        monkeypatch.setattr(in_library, "look", look)
    out = await cleaner(env).cleanup(jid, caller=MOUSE)
    assert out["library"]["checked"] is False and "没查到" in out["library"]["reason"] and len(out["files"]) == 4
    assert all(v["in_library"] is None and v["note"].startswith("没查到") for v in out.get("videos", []))
    assert ("videos" in out) is (how == "slow")


async def test_a_season_nobody_states_comes_from_the_organized_files_or_is_not_known(env):  # noqa: F811
    jid, _ = await part_organized(env, ["第07集.mp4", "第08集.mp4"], ["第07集.mp4"])  # filed into season 2
    [video] = (await cleaner(env).cleanup(jid, caller=MOUSE))["videos"]
    assert video["episode"] == "S02E08" and video["in_library"] == []
    # the organized file said its season itself: that says nothing about the other one
    jid, _ = await part_organized(env, ["Other S03E01.mp4", "第08集.mp4"], ["Other S03E01.mp4"], title="Other")
    [video] = (await cleaner(env).cleanup(jid, caller=MOUSE))["videos"]
    assert video["episode"] is None and video["in_library"] is None and video["note"].startswith("没查到")


# ---- deleting ----


async def test_what_is_left_is_deleted_and_recorded(env):  # noqa: F811
    jid, staging = await part_organized(env)
    neighbour, theirs = quark_job(env, PACK)
    out = await delete(env, jid)
    assert out["result"] == "deleted" and out["deleted"] == [{"path": p, "size": 10} for p in LEFT] and out["bytes"] == 40
    assert not staging.exists() and library(env) == [PLACED] and there(theirs) == sorted(PACK)
    job = env.jobs.get(jid)
    state = job["staging_cleanup"]
    assert job["status"] == "done" and state["status"] == "done" and state["by"] == "sub-mouse" and state["by_label"] == "mouse"
    assert [f["path"] for f in state["files"]] == LEFT and state["bytes"] == 40 and state["left"] == []
    assert not {"deleting", "audit_due"} & set(state) and not state["taken"] and not (staging.parent / ".cleaning").exists()
    assert "deleted 4 file(s)" in job["events"][-1]["note"] and job["partial"]["left"] == []
    [event] = events(env)
    assert event["outcome"] == "done" and event["caller"] == "sub-mouse" and event["job_caller"] == "sub-mouse"
    assert event["deleted"] == state["files"] and event["run"] == f"{jid}/1" and event["deleted_bytes"] == 40 and event["folder"] == f"VideoStation/downloading/{jid}"
    with pytest.raises(ConflictError, match="what was left of it was deleted"):
        await env.pipeline.organize(jid, caller=MOUSE, title="Show", year=2019)

    again = await delete(env, jid)  # no error, nothing deleted, nothing recorded
    assert again["result"] == "nothing_left" and again["file_count"] == 0 and again["deleted_before"]["file_count"] == 4
    assert again["deleted_before"]["files"] == out["deleted"]
    assert (await cleaner(env).cleanup(jid, caller=MOUSE))["result"] == "nothing_left"
    assert env.jobs.get(jid) == job and len(events(env)) == 1

    assert "没入库的 4 个文件后来清理掉了" in duplicate_refusal(env.jobs.get(jid), "分享")


async def test_after_everything_was_organized(env):  # noqa: F811
    jid, staging = await part_organized(env, chosen=None)
    index = staging / "S2" / "@eaDir" / "x.mp4"  # what the NAS writes next to the files goes too, and is listed like any file
    index.mkdir(parents=True)
    (index / "SYNOINDEX_MEDIA_INFO").write_bytes(b"idx")
    name = "S2/@eaDir/x.mp4/SYNOINDEX_MEDIA_INFO"
    look = await cleaner(env).cleanup(jid, caller=MOUSE)
    assert look["files"][0] == {"path": name, "size": 3, "index": True} and look["bytes"] == 23
    out = await delete(env, jid)
    assert out["result"] == "deleted" and paths(out["deleted"]) == [name, "more.zip", "readme.txt"] and out["bytes"] == 23
    assert events(env)[0]["deleted"] == look["files"] == out["deleted"]
    assert not staging.exists() and len(library(env)) == 3 and "partial" not in env.jobs.get(jid)


async def test_a_long_list_can_be_read_to_its_end(env, monkeypatch):  # noqa: F811
    monkeypatch.setattr(staging_cleanup, "PAGE", 2)
    monkeypatch.setattr(staging_cleanup, "AUDIT_PART", 3)
    jid, _ = await part_organized(env)

    async def all_pages(key=None):
        seen, offset = [], 0
        while offset is not None:
            out = await cleaner(env).cleanup(jid, caller=MOUSE, offset=offset)
            page = out[key] if key else out
            assert len(page["files"]) <= 2 and page["file_count"] == 4 and page["bytes"] == 40
            seen, offset = seen + page["files"], page.get("next_offset")
        return seen

    listed = await all_pages()
    assert paths(listed) == LEFT
    out = await delete(env, jid)
    assert out["file_count"] == 4 and len(out["deleted"]) == 2 and "offset=2" in out["next"]
    assert await all_pages("deleted_before") == listed
    first, second = events(env)
    assert first["deleted"] + second["deleted"] == listed and (first["part"], second["part"], first["parts"]) == (1, 2, 2)


async def test_archives_and_what_was_unpacked(tmp_path):
    unpack = Unpack(tmp_path, {"a.zip": zip_bytes([("S01E01.mkv", b"1" * 100), ("S01E02.mkv", b"2" * 100)])})
    await unpack.run()
    await unpack.pipeline.organize(unpack.job_id, caller=MOUSE, title="Show", year=2019, tmdb_id=1,
                                   files=["_extracted/a.zip/S01E01.mkv"])
    assert await ingested(unpack, unpack.job_id) == "done"
    look = await cleaner(unpack).cleanup(unpack.job_id, caller=MOUSE)
    assert look["archives"] == [{"file": "a.zip", "unpacked": True, "files_in_it": 2, "organized": 1}]
    assert [v["episode"] for v in look["videos"]] == ["S01E02"]
    out = await delete(unpack, unpack.job_id)
    assert paths(out["deleted"]) == ["_extracted/a.zip/S01E02.mkv", "a.zip"] and not unpack.staging.exists()
    assert library(unpack, "TV") == [f"{SHOW}/Season 01/Show S01E01.mkv"]


async def test_other_types_in_the_share_export(env):  # noqa: F811
    job = env.jobs.create(type="other", source="x", caller="sub-mouse")
    folder = env.share / ".media-mcp" / "downloading" / job["id"]
    folder.mkdir(parents=True)
    for name in ("a.iso", "b.iso"):
        (folder / name).write_bytes(b"x")
    env.jobs.update(job["id"], status="downloaded", target={"category": "software/windows"},
                    staging={"root": "share", "path": f".media-mcp/downloading/{job['id']}", "aria2_dir": "/x"})
    await env.pipeline.organize(job["id"], caller=MOUSE, files=["a.iso"])
    look = await cleaner(env).cleanup(job["id"], caller=MOUSE)
    assert "没查到" in look["library"]["reason"] and "videos" not in look and "quark_drive_copy" not in look
    assert paths((await delete(env, job["id"]))["deleted"]) == ["b.iso"]
    assert not folder.exists() and (env.share / "software" / "windows" / "a.iso").exists()


# ---- refused ----


@pytest.mark.parametrize("fields, why", [
    ({"status": "queued"}, "is queued: it is still being downloaded"),
    ({"status": "downloading"}, "is downloading"),
    ({"status": "downloaded"}, "nothing of it is in the library yet"),
    ({"status": "downloaded", "extract": {"status": "running"}}, "are being unpacked"),
    ({"status": "organizing"}, "is organizing"),
    ({"status": "ingesting"}, "is ingesting"),
    ({"status": "failed"}, "is failed"),
    ({"status": "cancelled"}, "is cancelled"),
    ({"quark_cleanup": {"status": "deleting", "task_id": "t"}}, "Call quark_drive_cleanup"),
    ({"quark_cleanup": {"status": "unknown"}}, "no task Quark could be asked about"),
    ({"organize_plan": {"root": "VideoStation", "moves": []}}, "no file of it was put into the library"),
    ({"staging": {"root": "VideoStation", "local_path": "downloading/20260101-000000-abcdef"}}, "does not record"),
    ({"staging": {"root": "VideoStation", "local_path": "Anime"}}, "does not record"),
    ({"staging": {"root": "VideoStation", "local_path": "downloading/../Anime"}}, "does not record"),
    ({"staging": {"root": "share", "local_path": "switch/games"}}, "does not record"),
])
async def test_refused(env, fields, why):  # noqa: F811
    jid, staging = await part_organized(env)
    env.jobs.update(jid, **fields)
    before = env.jobs.get(jid)
    with pytest.raises(ConflictError, match=why):
        await cleaner(env).cleanup(jid, caller=MOUSE)
    with pytest.raises(ConflictError, match=why):
        await delete(env, jid)
    assert there(staging) == LEFT and library(env) == [PLACED] and env.jobs.get(jid) == before
    [event] = events(env)  # the look is not in the audit log
    assert event["outcome"] == "refused" and event["reason"]


async def test_only_by_job_id(env):  # noqa: F811
    for bad in ("../Anime", "downloading/x", ""):
        with pytest.raises(MediaMCPError, match="invalid job_id"):
            await delete(env, bad)
    with pytest.raises(NotFoundError):
        await delete(env, "20260101-000000-abcdef")


async def test_a_library_that_lost_the_files(env):  # noqa: F811
    jid, staging = await part_organized(env, chosen=PACK[:2])
    placed = [env.vs / "Anime" / p for p in library(env)]
    placed[0].unlink()
    look = await cleaner(env).cleanup(jid, caller=MOUSE)
    assert look["organized"] == {"files": 1, "missing": [f"VideoStation/Anime/{PLACED}"], "missing_count": 1, "in_jellyfin": 1}  # told, the agent decides
    placed[1].unlink()
    with pytest.raises(ConflictError, match="none of the files it put into the library is there any more"):
        await delete(env, jid)
    assert len(there(staging)) == 3


async def test_files_jellyfin_has_not_shown_are_not_in_the_library_yet(tmp_path):
    e = Env(tmp_path, settings={"ingest_timeout": 0.05})
    jid, staging = await part_organized(e, chosen=PACK[:2], ingest=False)
    for scanned in (False, True):  # only moved; then a scan that found none of them
        if scanned:
            e.jf_fake.not_scanned = {"Show S02E07.mp4", "Show S02E08.mp4"}
            assert await ingested(e, jid) == "organized"
        for dry_run in (True, False):
            with pytest.raises(ConflictError, match="media_ingest"):
                await cleaner(e).cleanup(jid, caller=MOUSE, dry_run=dry_run)
        assert len(there(staging)) == 3
    e.jf_fake.not_scanned = {"Show S02E08.mp4"}  # one of the two is enough
    assert await ingested(e, jid) == "organized"
    assert (await cleaner(e).cleanup(jid, caller=MOUSE))["organized"] == {"files": 2, "in_jellyfin": 1}
    (e.vs / "Anime" / PLACED).unlink()  # but it must be there still
    with pytest.raises(ConflictError, match="media_ingest"):
        await delete(e, jid)


async def test_a_part_jellyfin_showed_before_counts_after_the_next_part(env):  # noqa: F811
    jid, staging = await part_organized(env)
    await env.pipeline.organize(jid, caller=MOUSE, title="Show", year=2019, season=2, files=PACK[1:2])
    assert env.jobs.get(jid)["status"] == "organized"
    assert (await delete(env, jid))["result"] == "deleted" and not staging.exists()


def test_only_quarks_answer_ends_a_drive_delete():
    old = {"created_at": "2020-01-01T00:00:00+00:00", "updated_at": "2020-01-01T00:00:00+00:00"}  # time settles nothing
    for state in ({"status": "unknown"}, {"status": "unknown", "task_id": "t"}, {"status": "deleting", "task_id": "t"}):
        assert drive_delete_open({**old, "quark_cleanup": state})
    assert not any(drive_delete_open({**old, "quark_cleanup": {"status": s}}) for s in ("done", "failed", "skipped", "off", "pending"))
    assert not drive_delete_open(old)


@pytest.mark.parametrize("what", ["its Quark drive cleanup", "unpacking its archives"])
async def test_not_together_with_other_work_on_the_job(env, what):  # noqa: F811
    jid, staging = await part_organized(env)
    claims = JobClaims()
    with claims.hold(jid, what):
        with pytest.raises(ConflictError, match=f"{what} is still running"):
            await delete(env, jid, claims=claims)
    assert there(staging) == LEFT
    assert (await delete(env, jid, claims=claims))["result"] == "deleted"


async def test_a_call_while_the_job_is_being_organized_does_not_take_what_that_leaves(env, monkeypatch):  # noqa: F811
    jid, staging = await part_organized(env)
    started, go = threading.Event(), threading.Event()
    real = env.storage.move_no_replace

    def slow(*a):
        started.set()
        go.wait(5)
        real(*a)

    monkeypatch.setattr(env.storage, "move_no_replace", slow)
    organizing = asyncio.create_task(env.pipeline.organize(jid, caller=MOUSE, title="Show", year=2019, season=2, files=PACK[1:2]))
    await asyncio.to_thread(started.wait, 5)
    with pytest.raises(ConflictError, match="is organizing"):
        await delete(env, jid)
    go.set()
    await organizing
    assert there(staging) == sorted([PACK[2], "more.zip", "readme.txt"])


# ---- links and paths ----


async def test_links_are_deleted_and_not_followed(env):  # noqa: F811
    jid, staging = await part_organized(env)
    outside = env.vs / "Movie" / "Mine (2000)"
    outside.mkdir()
    (outside / "Mine.mkv").write_bytes(b"m")
    (staging / "folder").symlink_to(outside, target_is_directory=True)
    (staging / "file.mkv").symlink_to(outside / "Mine.mkv")
    (staging / "nowhere").symlink_to("/does/not/exist")
    look = await cleaner(env).cleanup(jid, caller=MOUSE)
    assert [f["path"] for f in look["files"] if f.get("link")] == ["file.mkv", "folder", "nowhere"] and look["file_count"] == 7
    out = await delete(env, jid)
    assert out["result"] == "deleted" and out["bytes"] == 40 and not staging.exists()
    assert (outside / "Mine.mkv").read_bytes() == b"m"


@pytest.mark.parametrize("which", ["job", "parent"])
async def test_a_staging_folder_that_is_a_link(env, which):  # noqa: F811
    jid, staging = await part_organized(env)
    folder = staging if which == "job" else staging.parent
    elsewhere = env.vs / "elsewhere"
    folder.rename(elsewhere)
    folder.symlink_to(elsewhere, target_is_directory=True)
    before = there(elsewhere)
    for dry_run in (True, False):
        with pytest.raises(MediaMCPError, match="symlink"):
            await cleaner(env).cleanup(jid, caller=MOUSE, dry_run=dry_run)
    assert there(elsewhere) == before and "staging_cleanup" not in env.jobs.get(jid)


@pytest.mark.parametrize("which", ["inner", "job", "parent"])
@pytest.mark.parametrize("when", ["listed", "opened"])
async def test_a_folder_replaced_by_a_link_meanwhile(env, monkeypatch, which, when):  # noqa: F811
    """Whichever folder on the way is swapped, before it is opened or after: what the link leads to stays as it is, nothing goes."""
    jid, staging = await part_organized(env)
    folder = {"inner": staging / "S2", "job": staging, "parent": staging.parent}[which]
    decoy = env.vs / "decoy"
    shutil.copytree(folder, decoy)  # the same names and sizes
    before = there(decoy)

    def swap():
        folder.rename(env.vs / "moved")
        folder.symlink_to(decoy, target_is_directory=True)

    if when == "listed":
        real = env.storage.isolate
        monkeypatch.setattr(env.storage, "isolate", lambda *a: (swap(), real(*a))[1])
    else:
        real_rename, left = os.rename, [swap]

        def rename(*a, **kw):
            if kw.get("src_dir_fd") is not None and left:
                left.pop()()
            return real_rename(*a, **kw)

        monkeypatch.setattr(os, "rename", rename)
    out = await delete(env, jid)
    assert there(decoy) == before and library(env) == [PLACED] and out["result"] == "incomplete" and out["deleted"] == []


@pytest.mark.parametrize("what", ["replaced", "longer", "new", "new folder"])
async def test_a_folder_that_is_not_as_listed_ends_the_run(env, monkeypatch, what):  # noqa: F811
    """Something changed between the last look and the move: nothing at all is deleted, and somebody is told where it is."""
    jid, staging = await part_organized(env)
    real = env.storage.isolate

    def changed(*a):
        if what == "replaced":  # the same name and size
            (staging / "tmp").write_bytes(b"n" * 10)
            os.replace(staging / "tmp", staging / "readme.txt")
        elif what == "longer":
            (staging / "readme.txt").write_bytes(b"n" * 20)
        elif what == "new":
            (staging / "new.mkv").write_bytes(b"n")
        else:
            (staging / "new.mkv").mkdir()
        return real(*a)

    with monkeypatch.context() as m:
        m.setattr(env.storage, "isolate", changed)
        out = await delete(env, jid)
    name = "new.mkv" if what.startswith("new") else "readme.txt"
    folder = work(env, jid)
    named = f"VideoStation/downloading/.cleaning/{folder.name}/{name}"
    assert out["result"] == "incomplete" and out["file_count"] == 0 and [e["kept_as"] for e in out["left"] if "kept_as" in e] == [named]
    assert "by hand" in out["reason"] and not staging.exists()
    [wait] = rollback_check.check(str(env.state))[0]
    assert named in wait and "by hand" in wait
    look = await cleaner(env).cleanup(jid, caller=MOUSE)
    assert [e["kept_as"] for e in look["unexpected"]] == [named] and "nothing will be" in look["next"]
    again = await delete(env, jid)  # nothing goes on before somebody took it away
    assert again["file_count"] == 0 and named in str(again["left"]) and folder.exists()
    (folder / name).rename(other(env.vs) / "mine")
    out = await delete(env, jid)
    assert out["result"] == "deleted" and out["file_count"] == (4 if what.startswith("new") else 3)
    assert not (staging.parent / ".cleaning").exists() and rollback_check.check(str(env.state), env.storage)[0] == []


@pytest.mark.parametrize("what", ["file", "folder"])
@pytest.mark.parametrize("nth", [1, 3])
async def test_nothing_is_overwritten(env, monkeypatch, what, nth):  # noqa: F811
    """The name the folder is to get, in the first move or before a deletion, is taken: that one stays, and the run ends."""
    jid, staging = await part_organized(env)
    real, names = env.storage._new_name, []

    def taken(path):
        names.append(real(path))
        if len(names) == nth:
            there_already = staging.parent / ".cleaning" / names[-1]
            there_already.parent.mkdir(exist_ok=True)
            if what == "file":
                there_already.write_bytes(b"mine")
            else:
                there_already.mkdir()
                (there_already / "f").write_bytes(b"mine")
        return names[-1]

    monkeypatch.setattr(env.storage, "_new_name", taken)
    out = await delete(env, jid)
    mine = staging.parent / ".cleaning" / names[nth - 1]
    assert (mine if what == "file" else mine / "f").read_bytes() == b"mine" and len(names) == nth
    assert out["result"] == "incomplete" and out["file_count"] == max(0, nth - 2)
    kept = there(staging) if nth == 1 else [f for f in aside(env, jid) if f in LEFT]
    assert len(kept) == 4 - out["file_count"] and str(mine).endswith(out["left"][-1]["kept_as"].partition("/")[2])


# ---- a NAS that cannot be read ----


@pytest.mark.parametrize("how", ["root", "empty mount", "folder", "library", "job"])
async def test_a_nas_that_cannot_be_read_deletes_nothing(env, monkeypatch, how):  # noqa: F811
    jid, staging = await part_organized(env)
    before = env.jobs.get(jid)
    away = env.vs.parent / "away"

    def fails(*a, **k):
        raise OSError(errno.ESTALE, "Stale file handle")

    if how in ("root", "empty mount"):
        env.vs.rename(away)
        if how == "empty mount":
            env.vs.mkdir()
    else:
        monkeypatch.setattr(*{"folder": (env.storage, "job_files"), "library": (env.storage, "file_size"),
                              "job": (env.jobs, "get")}[how], fails)
    c = cleaner(env)
    monkeypatch.setattr(c, "_catch_up", lambda *a: asyncio.sleep(0))
    for dry_run in (True, False):
        with pytest.raises(BackendError, match="cannot be read now .*nothing was deleted"):
            await c.cleanup(jid, caller=MOUSE, dry_run=dry_run)
    monkeypatch.undo()
    if away.exists():
        if env.vs.exists():
            env.vs.rmdir()
        away.rename(env.vs)
    assert there(staging) == LEFT and env.jobs.get(jid) == before


async def test_an_unreadable_folder_inside(env, monkeypatch):  # noqa: F811
    jid, staging = await part_organized(env)
    real = os.open

    def opens(path, *a, **kw):
        if path == "S2":
            raise PermissionError(errno.EACCES, "denied", str(path))
        return real(path, *a, **kw)

    monkeypatch.setattr(os, "open", opens)
    with pytest.raises(BackendError, match="cannot be read now"):
        await delete(env, jid)
    monkeypatch.undo()
    assert there(staging) == LEFT


# ---- half way ----


def refuse(monkeypatch, call, name="", ino=0):
    """The NAS refuses this call (in an open folder) for this name, or for the file with this inode whatever its name is."""
    real = getattr(os, call)

    def refused(path, *a, **kw):
        folder = kw.get("dir_fd", kw.get("src_dir_fd"))
        if folder is not None and (name == str(path).rstrip("/") if name else
                                   os.stat(path, dir_fd=folder, follow_symlinks=False).st_ino == ino):
            raise PermissionError(errno.EACCES, "denied")
        return real(path, *a, **kw)

    monkeypatch.setattr(os, call, refused)


async def test_a_folder_that_cannot_be_moved_stays(env, monkeypatch):  # noqa: F811
    jid, staging = await part_organized(env)
    with monkeypatch.context() as m:
        refuse(m, "rename", jid)
        out = await delete(env, jid)
    assert out["result"] == "incomplete" and out["file_count"] == 0 and "NAS reported an error" in out["reason"]
    job = env.jobs.get(jid)
    assert there(staging) == LEFT and sorted(job["partial"]["left"]) == LEFT  # media_organize can still place them
    assert (await delete(env, jid))["file_count"] == 4


async def test_a_file_that_cannot_be_deleted_is_named_and_done_by_the_next_call(env, monkeypatch):  # noqa: F811
    jid, staging = await part_organized(env)
    with monkeypatch.context() as m:
        refuse(m, "unlink", ino=(staging / "more.zip").stat().st_ino)
        out = await delete(env, jid)
    assert out["result"] == "incomplete" and out["file_count"] == 3 and not staging.exists() and "more.zip" in out["reason"]
    assert out["left"] == [{"path": "more.zip", "size": 10, "set_aside": True, "reason": "the NAS refused it (EACCES)"}]
    assert aside(env, jid) == ["more.zip"] and len(rollback_check.check(str(env.state))[0]) == 1
    job = env.jobs.get(jid)
    assert job["staging_cleanup"]["status"] == "incomplete" and events(env)[-1]["outcome"] == "incomplete"
    look = await cleaner(env).cleanup(jid, caller=MOUSE)  # still listed, although its folder is gone
    assert look["files"] == [{"path": "more.zip", "size": 10, "set_aside": True}] and look["bytes"] == 10
    out = await delete(env, jid)
    assert out["result"] == "deleted" and paths(out["deleted"]) == ["more.zip"] and aside(env, jid) == []
    state = env.jobs.get(jid)["staging_cleanup"]
    assert state["status"] == "done" and state["file_count"] == 4 and state["bytes"] == 40 and "reason" not in state
    assert rollback_check.check(str(env.state), env.storage)[0] == []


async def test_what_an_earlier_run_left_was_organized_since(env, monkeypatch):  # noqa: F811
    jid, staging = await part_organized(env, PACK[:2])
    with monkeypatch.context() as m:
        refuse(m, "rename", jid)
        assert (await delete(env, jid))["result"] == "incomplete"
    await env.pipeline.organize(jid, caller=MOUSE, title="Show", year=2019, season=2)
    assert not staging.exists() and env.jobs.get(jid)["staging_cleanup"]["status"] == "incomplete"
    assert (await delete(env, jid))["result"] == "nothing_left" and len(library(env)) == 2
    state = env.jobs.get(jid)["staging_cleanup"]
    assert state["status"] == "done" and state["left"] == [] and state["files"] == [] and "reason" not in state


async def test_media_mcp_stops_in_the_middle(env, monkeypatch):  # noqa: F811
    jid, staging = await part_organized(env)
    first, real = cleaner(env), os.unlink

    def unlink(path, **kw):
        if kw.get("dir_fd") is not None:
            first._stop.set()  # this file still goes, the next one does not
        return real(path, **kw)

    with monkeypatch.context() as m:
        m.setattr(os, "unlink", unlink)
        out = await first.cleanup(jid, caller=MOUSE, dry_run=False)
    assert out["result"] == "incomplete" and out["file_count"] == 1 and "media-mcp stopped" in out["reason"]
    assert library(env) == [PLACED]
    await restarted(env)  # the audit line the first one could not write any more
    assert events(env)[-1]["deleted"] == out["deleted"] and len(aside(env, jid)) == 3
    out = await delete(env, jid)
    assert out["result"] == "deleted" and out["file_count"] == 3 and not staging.exists()


@pytest.mark.parametrize("method, after, every, deleted, vanished, in_staging", [
    ("isolate", False, 2, 0, 0, 4),  # the list is recorded, nothing is moved
    ("isolate", True, 2, 0, 0, 0),  # all are moved, which ones is not recorded
    ("delete_isolated", False, 2, 0, 0, 0),  # recorded, none is deleted
    ("delete_isolated", True, 0, 4, 0, 0),  # all are deleted and noted on the way
    ("delete_isolated", True, 2, 0, 4, 0),  # all are deleted, too fast to be noted: nobody can say that it was media-mcp
])
async def test_a_crash_at_any_point(env, monkeypatch, method, after, every, deleted, vanished, in_staging):  # noqa: F811
    """What media-mcp is known to have deleted is on the record, nothing more is deleted by the restart, the next call does the rest."""
    monkeypatch.setattr(staging_cleanup, "RECORD_EVERY", every)
    jid, staging = await part_organized(env)
    await killed(env, monkeypatch, jid, method, after)
    assert "is being cleaned up" in rollback_check.check(str(env.state))[0][0]
    assert cleaned_files(env.jobs.get(jid)) == {}  # nothing relies on it before it is settled
    real, fails = env.jobs.all, [OSError(errno.ESTALE, "Stale file handle")] * 2
    monkeypatch.setattr(env.jobs, "all", lambda *a: real(*a) if not fails else (_ for _ in ()).throw(fails.pop()))
    before = (there(staging), aside(env, jid))
    await restarted(env)  # the NAS does not answer at first
    state = env.jobs.get(jid)["staging_cleanup"]
    assert state["status"] == "incomplete" and "call media_staging_cleanup again" in state["reason"]
    assert state["file_count"] == deleted and len(state["vanished"]) == vanished and (there(staging), aside(env, jid)) == before
    assert len(there(staging)) == in_staging and len(state["left"]) == 4 - deleted - vanished
    [event] = events(env)
    assert event["trigger"] == "cut_off" and event["deleted_count"] == deleted and event["caller"] == "sub-mouse"
    assert len(event["vanished"]) == vanished
    out = await delete(env, jid)
    rest = 4 - deleted - vanished
    assert out["result"] == ("deleted" if rest else "nothing_left") and out["file_count"] == rest
    assert not staging.exists() and aside(env, jid) == [] and library(env) == [PLACED]
    state = env.jobs.get(jid)["staging_cleanup"]
    assert state["status"] == "done" and sorted(paths(state["files"])) == (LEFT if not vanished else [])


async def test_a_note_the_nas_did_not_take_is_made_up_for(env, monkeypatch):  # noqa: F811
    monkeypatch.setattr(staging_cleanup, "RECORD_EVERY", 0)
    jid, _ = await part_organized(env)
    real, notes = env.jobs.update, []

    def update(job_id, **kw):
        if (kw.get("staging_cleanup") or {}).get("deleted_now"):
            notes.append(len(kw["staging_cleanup"]["deleted_now"]))
            if len(notes) < 3:
                raise OSError(errno.EIO, "I/O error")
        return real(job_id, **kw)

    monkeypatch.setattr(env.jobs, "update", update)
    out = await delete(env, jid)
    assert out["file_count"] == 4 and paths(out["deleted"]) == LEFT and notes == [1, 2, 3, 4]


async def test_no_look_before_a_cut_off_run_is_settled(env, monkeypatch):  # noqa: F811
    """The files are in `.cleaning` and that is not recorded: a list made now would be empty."""
    jid, _ = await part_organized(env)
    await killed(env, monkeypatch, jid, "isolate", after=True)
    c = cleaner(env)
    with pytest.raises(ConflictError, match="not settled yet"):
        await c.cleanup(jid, caller=MOUSE)
    await c.wait_idle()  # that call had it settled, for the next one
    look = await c.cleanup(jid, caller=MOUSE)
    assert look["files"] == [{"path": p, "size": 10, "set_aside": True} for p in LEFT] and look["bytes"] == 40
    assert paths((await delete(env, jid))["deleted"]) == LEFT


@pytest.mark.parametrize("method, after", [("isolate", True), ("delete_isolated", False)])
async def test_files_taken_from_the_work_folder_meanwhile_are_not_called_deleted(env, monkeypatch, method, after):  # noqa: F811
    jid, staging = await part_organized(env)
    await killed(env, monkeypatch, jid, method, after)
    (staging.parent / ".cleaning").rename(env.vs / "elsewhere")
    await restarted(env)
    job = env.jobs.get(jid)
    assert job["staging_cleanup"]["file_count"] == 0 and paths(job["staging_cleanup"]["vanished"]) == LEFT and cleaned_files(job) == {}
    assert events(env)[-1]["deleted"] == [] and paths(events(env)[-1]["vanished"]) == LEFT
    assert (await delete(env, jid))["file_count"] == 0 and not staging.exists() and len(there(env.vs / "elsewhere")) == 4


async def test_some_deleted_then_the_work_folder_loses_the_rest(env, monkeypatch):  # noqa: F811
    jid, staging = await part_organized(env)
    with monkeypatch.context() as m:
        refuse(m, "unlink", ino=(staging / "more.zip").stat().st_ino)
        await delete(env, jid)
    shutil.rmtree(staging.parent / ".cleaning")
    out = await delete(env, jid)
    assert out["file_count"] == 0
    state = env.jobs.get(jid)["staging_cleanup"]
    assert state["status"] == "done" and state["file_count"] == 3 and paths(state["vanished"]) == ["more.zip"]


@pytest.mark.parametrize("when", ["before", "during"])
async def test_a_work_folder_that_becomes_a_link_at_the_end(env, monkeypatch, when):  # noqa: F811
    """The empty folder of the same name below the link's target is not this job's."""
    jid, staging = await part_organized(env)
    decoy, cleaning = env.vs / "decoy", staging.parent / ".cleaning"
    decoy.mkdir()

    def swap(name):
        (decoy / name).mkdir()
        cleaning.rename(env.vs / "moved")
        cleaning.symlink_to(decoy, target_is_directory=True)

    if when == "before":
        real_tidy = env.storage.remove_empty_work
        monkeypatch.setattr(env.storage, "remove_empty_work", lambda *a: (swap(work(env, jid).name), real_tidy(*a)))
    else:
        real_rmdir = os.rmdir

        def rmdir(path, **kw):
            if str(path).startswith(f"{jid}.") and not cleaning.is_symlink():
                swap(path)
            return real_rmdir(path, **kw)

        monkeypatch.setattr(os, "rmdir", rmdir)
    assert (await delete(env, jid))["result"] == "incomplete"  # nobody can look into the work folder now
    assert cleaning.is_symlink() and len(list(decoy.iterdir())) == 1
    monkeypatch.undo()
    with pytest.raises(MediaMCPError, match="symlink"):
        rollback_check.check(str(env.state), env.storage)  # main: exit 2, do not go back
    cleaning.unlink()
    await delete(env, jid)
    state = env.jobs.get(jid)["staging_cleanup"]
    assert state["status"] == "done" and state["file_count"] == 4  # what it had deleted was not forgotten


def meddle(monkeypatch, env, jid, call, nth, act):  # noqa: F811
    """Right before the `nth` file is worked on (rename: before its check, unlink: after it) somebody else does something."""
    real, calls = getattr(os, call), []

    def meddling(path, *a, **kw):
        if str(path).startswith(f"{jid}.") if call == "rename" else kw.get("dir_fd") is not None:
            calls.append(path)
            if len(calls) == nth:
                act(work(env, jid))
        return real(path, *a, **kw)

    monkeypatch.setattr(os, call, meddling)


@pytest.mark.parametrize("call", ["rename", "unlink"])
async def test_a_file_moved_away_right_before_it_is_deleted_keeps_its_content(env, monkeypatch, call):  # noqa: F811
    """Into the library, say: nothing is written into it and it does not count as deleted. In the last moment it ends the run."""
    jid, _ = await part_organized(env)
    saved = other(env.vs) / "Movie" / "saved.zip"
    with monkeypatch.context() as m:
        meddle(m, env, jid, call, 3, lambda folder: os.replace(folder / "more.zip", saved))
        out = await delete(env, jid)
    assert saved.read_bytes() == b"x" * 10 and paths(out["vanished"]) == ["more.zip"]
    assert (out["result"], out["file_count"]) == (("deleted", 3) if call == "rename" else ("incomplete", 2))
    assert "more.zip" not in cleaned_files(env.jobs.get(jid))
    if call == "unlink":
        assert paths(out["left"]) == ["readme.txt"] and paths((await delete(env, jid))["deleted"]) == ["readme.txt"]


@pytest.mark.parametrize("call", ["rename", "unlink"])
@pytest.mark.parametrize("which", ["job", "all"])
async def test_the_whole_folder_moved_away_ends_the_deleting(env, monkeypatch, call, which):  # noqa: F811
    """Review R5: into the library, while the third of four files is worked on. The ones after it stay, whatever was open before."""
    jid, staging = await part_organized(env)
    saved = other(env.vs) / "Movie" / "Saved"
    with monkeypatch.context() as m:
        meddle(m, env, jid, call, 3, lambda folder: os.replace(folder if which == "job" else folder.parent, saved))
        out = await delete(env, jid)
    kept = there(saved)
    assert len(kept) == (2 if call == "rename" else 1)  # looked at already: that one alone cannot be saved (Owner 2026-12-23)
    assert out["result"] == "incomplete" and out["file_count"] == 2 and "somebody moved it" in out["reason"]
    assert paths(out["vanished"]) == ["more.zip", "readme.txt"] and set(cleaned_files(env.jobs.get(jid))) == set(PACK[1:])
    out = await delete(env, jid)
    assert out["result"] == "nothing_left" and there(saved) == kept


def holding(folder, content):
    return [p for p in folder.rglob("*") if p.is_file() and p.read_bytes() == content]


async def test_a_file_put_in_the_place_of_the_next_one(env, monkeypatch):  # noqa: F811
    """Before it was looked at: the new file is not touched, the old one does not count as deleted, and nothing goes on."""
    jid, _ = await part_organized(env)
    saved = other(env.vs) / "Movie" / "saved.zip"

    def replace(folder):
        os.replace(folder / "more.zip", saved)
        (folder / "more.zip").write_bytes(b"n" * 10)

    with monkeypatch.context() as m:
        meddle(m, env, jid, "rename", 3, replace)
        out = await delete(env, jid)
    [kept] = holding(work(env, jid), b"n" * 10)
    assert saved.read_bytes() == b"x" * 10
    assert out["result"] == "incomplete" and out["file_count"] == 2 and paths(out["vanished"]) == ["more.zip"]
    assert len(out["left"]) == 2 and out["left"][0]["path"] == "readme.txt" and out["left"][1]["kept_as"].endswith(kept.name)
    assert kept.name in str(rollback_check.check(str(env.state), env.storage)[0])
    kept.unlink()
    assert paths((await delete(env, jid))["deleted"]) == ["readme.txt"]


@pytest.mark.parametrize("how", ["swapped", "overwritten"])
async def test_a_file_put_in_the_place_of_one_in_the_last_moment(env, monkeypatch, how):  # noqa: F811
    """Review R7: after the last look. The new file is lost, nobody can prevent that; but what was deleted is not taken for the listed
    file, whether that one was moved away or is gone, and nothing goes on."""
    jid, _ = await part_organized(env)
    saved = other(env.vs) / "Movie" / "saved.zip"

    def replace(folder):
        name = folder / "more.zip"
        if how == "swapped":
            os.replace(name, saved)
            name.write_bytes(b"n" * 10)
        else:
            (other(env.vs) / "new").write_bytes(b"n" * 10)
            os.replace(other(env.vs) / "new", name)

    with monkeypatch.context() as m:
        meddle(m, env, jid, "unlink", 3, replace)
        out = await delete(env, jid)
    job = env.jobs.get(jid)
    assert out["result"] == "incomplete" and out["file_count"] == 2 and "does not count as deleted" in out["reason"]
    assert paths(out["vanished"]) == ["more.zip"] and "more.zip" not in cleaned_files(job) and paths(out["left"]) == ["readme.txt"]
    assert events(env)[-1]["outcome"] == "incomplete" and paths(events(env)[-1]["vanished"]) == ["more.zip"]
    if how == "swapped":
        assert saved.read_bytes() == b"x" * 10
    assert paths((await delete(env, jid))["deleted"]) == ["readme.txt"]


def fails_after_deleting(monkeypatch, env, jid, step, code, name="more.zip"):  # noqa: F811
    """The NAS answers with an error once this file is deleted: to the listing that would say which file it was, to the one that
    would say that it is gone, to the look whether the folder is still in place; or to the deletion itself, which it carried out."""
    real_unlink, real_inodes, real_still, gone, listings = os.unlink, storage._inodes, env.storage._still_there, [], []

    def unlink(path, **kw):
        real_unlink(path, **kw)
        if path == name and kw.get("dir_fd") is not None:
            gone.append(path)
            if step == "unlink":
                raise OSError(code, "error")

    def inodes(folder):
        if gone and step in ("which", "gone"):
            listings.append(folder)
            if len(listings) == (1 if step == "which" else 2):
                raise OSError(code, "error")
        return real_inodes(folder)

    def still(*a):
        if gone and step == "in place":
            gone.clear()
            raise OSError(code, "error")
        return real_still(*a)

    monkeypatch.setattr(os, "unlink", unlink)
    monkeypatch.setattr(storage, "_inodes", inodes)
    monkeypatch.setattr(env.storage, "_still_there", still)


@pytest.mark.parametrize("step", ["unlink", "which", "gone", "in place"])
@pytest.mark.parametrize("code", [errno.EIO, errno.ESTALE, errno.EACCES])
async def test_an_error_after_a_file_was_deleted_ends_the_run(env, monkeypatch, step, code):  # noqa: F811
    """Review R9: nobody knows which file went, so nothing goes on, the file is named and does not count as deleted. That the NAS refuses
    a deletion (EACCES from unlink) is no such error: nothing was deleted then."""
    if (step, code) == ("unlink", errno.EACCES):
        pytest.skip("a refusal, see test_a_file_that_cannot_be_deleted_is_named_and_done_by_the_next_call")
    jid, _ = await part_organized(env)
    with monkeypatch.context() as m:
        fails_after_deleting(m, env, jid, step, code)
        out = await delete(env, jid)
    assert out["result"] == "incomplete" and out["file_count"] == 2 and paths(out["deleted"]) == PACK[1:]
    assert f"/.cleaning/{jid}." in out["reason"] and "/more.zip: " in out["reason"] and "does not count as deleted" in out["reason"]
    assert paths(out["vanished"]) == ["more.zip"] and paths(out["left"]) == ["readme.txt"]
    job = env.jobs.get(jid)
    assert job["staging_cleanup"]["status"] == "incomplete" and set(cleaned_files(job)) == set(PACK[1:])
    assert events(env)[-1]["outcome"] == "incomplete"
    assert paths((await delete(env, jid))["deleted"]) == ["readme.txt"] and "more.zip" not in cleaned_files(env.jobs.get(jid))


async def test_an_error_after_the_last_file_was_deleted_is_no_success(env, monkeypatch):  # noqa: F811
    """Nothing is left then, and still the run is not done."""
    jid, _ = await part_organized(env)
    with monkeypatch.context() as m:
        fails_after_deleting(m, env, jid, "which", errno.EIO, name="readme.txt")
        out = await delete(env, jid)
    assert out["result"] == "incomplete" and out["file_count"] == 3 and paths(out["vanished"]) == ["readme.txt"] and out["left"] == []
    assert env.jobs.get(jid)["staging_cleanup"]["status"] == "incomplete" and "/readme.txt: " in out["reason"]


# ---- a deleted file the NAS has not removed yet (M-1059) ----


def held_open(monkeypatch, name="more.zip"):
    """Another program has this file open while it is deleted: then NFS keeps it as `.nfs...` until the function this returns is called,
    however fast or slow the machine is."""
    real, held = os.unlink, []

    def unlink(path, **kw):
        if path == name and kw.get("dir_fd") is not None:
            held.append(os.open(path, os.O_RDONLY, dir_fd=kw["dir_fd"]))
        real(path, **kw)

    def let_go():
        while held:
            os.close(held.pop())

    monkeypatch.setattr(os, "unlink", unlink)
    return let_go


BY_HAND = ("by hand", "Move each", "delete it")  # what rollback_check says about a file nobody knows


def nfs_files(env, jid):  # noqa: F811
    """As the server has them."""
    return [p for folder in other(env.vs / "downloading" / ".cleaning").glob(f"{jid}.*") for p in folder.rglob(".nfs*")]


async def removed(env, jid):  # noqa: F811
    for _ in range(1000):
        if not nfs_files(env, jid):
            return
        await asyncio.sleep(0.01)
    raise AssertionError("still there although nobody holds it any more")


@pytest.mark.parametrize("step", ["", "unlink", "which", "gone"])
async def test_an_nfs_temporary_file_that_goes_after_a_while(env, monkeypatch, step):  # noqa: F811
    """It is there for the first five looks of the step that deletes it, and only that step makes it go: whoever does not wait there finds it
    afterwards, every time. An error still ends the run, for the right reason; without one all is well."""
    jid, staging = await part_organized(env)
    mine = f".nfs{(staging / 'more.zip').stat().st_ino:016x}"
    with monkeypatch.context() as m:
        let_go, real, real_step, deleting, seen = held_open(m), storage._inodes, storage._unlink_that, [], []

        def step_of(*a):
            deleting.append(a)
            try:
                return real_step(*a)
            finally:
                deleting.clear()

        def inodes(folder):
            out = real(folder)
            if deleting and any(n.startswith(mine) for n in out):
                seen.append(folder)
                if len(seen) == 5:
                    let_go()
            return out

        m.setattr(storage, "_unlink_that", step_of)
        m.setattr(storage, "_inodes", inodes)
        if step:
            fails_after_deleting(m, env, jid, step, errno.EIO)
        try:
            out = await delete(env, jid)
        finally:
            let_go()
    assert "does not know" not in str(out) and ".nfs" not in str(out)
    assert len(seen) >= 5 and nfs_files(env, jid) == []
    if not step:
        assert out["result"] == "deleted" and out["file_count"] == 4
        return
    assert out["result"] == "incomplete" and paths(out["deleted"]) == PACK[1:] and paths(out["vanished"]) == ["more.zip"]
    assert paths(out["left"]) == ["readme.txt"] and "/more.zip: " in out["reason"]
    assert set(cleaned_files(env.jobs.get(jid))) == set(PACK[1:])
    assert paths((await delete(env, jid))["deleted"]) == ["readme.txt"]


@pytest.mark.parametrize("step", ["", "unlink", "which", "gone"])
async def test_an_nfs_temporary_file_that_stays(env, monkeypatch, step):  # noqa: F811
    """Longer than anybody waits: it is called what it is, nothing goes on before it is gone, and it never counts as deleted."""
    monkeypatch.setattr(storage, "GONE_WAIT", 0.2)
    jid, _ = await part_organized(env)
    with monkeypatch.context() as m:
        let_go = held_open(m)
        if step:
            fails_after_deleting(m, env, jid, step, errno.EIO)
        out = await delete(env, jid)
    try:
        assert "does not know" not in str(out)
        [file] = nfs_files(env, jid)
        where = f"VideoStation/downloading/.cleaning/{file.parent.name}/{file.name}"

        def told(answer, *more):
            text = str(answer)
            assert where in text and "by itself" in text and "again" in text, text
            assert not any(wrong in text for wrong in ("does not know", "by hand", "kept_as", *more)), text

        assert out["result"] == "incomplete" and paths(out["deleted"]) == PACK[1:] and "vanished" not in out
        assert paths(out["left"]) == ["readme.txt", "more.zip"] and out["left"][1]["nfs_temporary"] == where
        assert "/more.zip: " in out["reason"] and "does not count as deleted" in out["reason"]
        told(out)
        for _ in range(2):  # however often it is called
            look = await cleaner(env).cleanup(jid, caller=MOUSE)
            assert paths(look["files"]) == ["readme.txt"] and paths(look["nfs_temporary"]) == ["more.zip"]
            told(look, "dry_run=false")
            again = await delete(env, jid)
            assert again["result"] == "incomplete" and again["file_count"] == 0 and paths(again["left"]) == ["readme.txt", "more.zip"]
            told(again)
        job = env.jobs.get(jid)
        assert job["staging_cleanup"]["status"] == "incomplete" and set(cleaned_files(job)) == set(PACK[1:])
        assert events(env)[-1]["outcome"] == "incomplete" and events(env)[-1]["vanished"] == []
        told(job_view(job)["staging_cleanup"])
        told(rollback_check.check(str(env.state))[0])
        assert not any(wrong in line for wrong in BY_HAND for line in rollback_check.check(str(env.state), env.storage)[0])
        assert nfs_files(env, jid) == [file] and file.read_bytes() == b"x" * 10 and aside(env, jid) == [file.name, "readme.txt"]
    finally:
        let_go()
    await removed(env, jid)
    out = await delete(env, jid)
    assert out["result"] == "deleted" and paths(out["deleted"]) == ["readme.txt"] and paths(out["vanished"]) == ["more.zip"]
    state = env.jobs.get(jid)["staging_cleanup"]
    assert state["status"] == "done" and state["nfs_temporary"] == [] and set(cleaned_files(env.jobs.get(jid))) == {*PACK[1:], "readme.txt"}
    assert rollback_check.check(str(env.state), env.storage)[0] == []


@pytest.mark.parametrize("dry_run", [True, False])
async def test_an_nfs_temporary_file_that_goes_while_the_next_call_looks(env, monkeypatch, dry_run):  # noqa: F811
    """The listing still has it, and then it is gone: that is what the call waits for, not a NAS that cannot be read."""
    monkeypatch.setattr(storage, "GONE_WAIT", 0.2)
    jid, _ = await part_organized(env)
    with monkeypatch.context() as m:
        let_go = held_open(m)
        await delete(env, jid)
    real, went = os.listdir, []

    def listdir(folder="."):
        names = real(folder)
        for name in [n for n in names if n.startswith(".nfs") and isinstance(folder, int)]:
            let_go()
            for _ in range(1000):
                try:
                    os.stat(name, dir_fd=folder, follow_symlinks=False)
                except FileNotFoundError:
                    went.append(name)
                    break
                time.sleep(0.01)
        return names

    try:
        with monkeypatch.context() as m:
            m.setattr(os, "listdir", listdir)
            out = await cleaner(env).cleanup(jid, caller=MOUSE, dry_run=dry_run)
    finally:
        let_go()
    assert went and "nfs_temporary" not in out  # more than once when the listing still has it for a moment
    if dry_run:
        assert paths(out["files"]) == ["readme.txt"] and "dry_run=false" in out["next"]
        out = await delete(env, jid)
    assert out["result"] == "deleted" and paths(out["deleted"]) == ["readme.txt"] and paths(out["vanished"]) == ["more.zip"]
    assert "more.zip" not in cleaned_files(env.jobs.get(jid))


@pytest.mark.parametrize("to", ["in the same folder", "next to it"])
@pytest.mark.parametrize("dry_run", [True, False])
async def test_an_unknown_file_with_an_nfs_temporary_name_moved_while_the_call_looks(env, monkeypatch, to, dry_run):  # noqa: F811
    """Review R1: the listing has it under a complete .nfs... name, and right after that somebody gives it another one. It is found there
    and ends everything; that its first name is gone does not mean that it was a deleted file."""
    jid, staging = await part_organized(env)
    with monkeypatch.context() as m:
        refuse(m, "unlink", ino=(staging / "more.zip").stat().st_ino)
        await delete(env, jid)  # more.zip is left, and the next call would delete it
    [folder] = (env.vs / "downloading" / ".cleaning").glob(f"{jid}.*")
    (folder / "new").write_bytes(b"n" * 10)
    stray = folder / f".nfs{(folder / 'new').stat().st_ino:016x}00000001"
    (folder / "new").rename(stray)
    moved = folder / "mine.mkv" if to == "in the same folder" else folder.parent / f"{jid}.mine"
    real, went = os.listdir, []

    def listdir(where="."):
        names = real(where)
        if stray.name in names and isinstance(where, int):
            stray.rename(moved)
            went.append(names)
        return names

    with monkeypatch.context() as m:
        m.setattr(os, "listdir", listdir)
        out = await cleaner(env).cleanup(jid, caller=MOUSE, dry_run=dry_run)
    named = f"VideoStation/downloading/.cleaning/{moved.relative_to(folder.parent)}"
    assert len(went) == 1 and [e["kept_as"] for e in out["unexpected" if dry_run else "left"] if "kept_as" in e] == [named]
    assert "by hand" in out["next" if dry_run else "reason"] and (dry_run or out["file_count"] == 0)
    assert moved.read_bytes() == b"n" * 10 and (folder / "more.zip").exists() and "more.zip" not in cleaned_files(env.jobs.get(jid))


@pytest.mark.parametrize("name", [".nfs-notes", f".nfs{1:016x}00000001"])
async def test_a_file_that_goes_in_every_look_is_an_error(env, monkeypatch, name):  # noqa: F811
    """Somebody is changing the folder: nothing is deleted."""
    monkeypatch.setattr(storage, "LOOK_WAIT", 0.2)
    jid, staging = await part_organized(env)
    real = os.listdir
    monkeypatch.setattr(os, "listdir", lambda folder=".": [*real(folder), *([name] if isinstance(folder, int) else [])])
    with pytest.raises(BackendError, match="cannot be read now"):
        await delete(env, jid)
    monkeypatch.undo()
    assert there(staging) == LEFT


@pytest.mark.parametrize("what", ["inode of a listed file", "its own inode", "another name of a listed file"])
async def test_a_file_that_only_looks_like_an_nfs_temporary_one(env, monkeypatch, what):  # noqa: F811
    """The name proves nothing: untouched, named, and nothing is deleted before somebody took it away."""
    jid, staging = await part_organized(env)
    real, listed = env.storage.isolate, staging / "more.zip"

    def put(*a):
        if what == "another name of a listed file":
            made = staging / f".nfs{listed.stat().st_ino:016x}00000001"
            os.link(listed, made)
        else:
            (staging / "new").write_bytes(b"n" * 10)
            ino = (listed if what == "inode of a listed file" else staging / "new").stat().st_ino
            made = staging / f".nfs{ino:016x}00000001"
            (staging / "new").rename(made)
        return real(*a)

    with monkeypatch.context() as m:
        m.setattr(env.storage, "isolate", put)
        out = await delete(env, jid)
    for answer in (out, await delete(env, jid)):
        [stray] = nfs_files(env, jid)
        assert answer["result"] == "incomplete" and answer["file_count"] == 0 and "does not know" in answer["reason"] and "by hand" in answer["reason"]
        assert [e["kept_as"].rpartition("/")[2] for e in answer["left"] if "kept_as" in e] == [stray.name] and "nfs_temporary" not in str(answer["left"])
    look = await cleaner(env).cleanup(jid, caller=MOUSE)
    assert "nfs_temporary" not in look and len(look["unexpected"]) == 1
    assert stray.read_bytes() == (b"x" if what == "another name of a listed file" else b"n") * 10 and cleaned_files(env.jobs.get(jid)) == {}
    stray.rename(other(env.vs) / "mine")
    assert (await delete(env, jid))["file_count"] == 4


async def test_another_file_under_the_name_of_an_nfs_temporary_one(env, monkeypatch):  # noqa: F811
    """Put there while the run has ended and the file has not gone: from then on it is a file nobody knows."""
    monkeypatch.setattr(storage, "GONE_WAIT", 0.2)
    jid, _ = await part_organized(env)
    with monkeypatch.context() as m:
        let_go = held_open(m)
        await delete(env, jid)
    try:
        [file] = nfs_files(env, jid)
        (other(env.vs) / "new").write_bytes(b"n" * 10)
        os.replace(other(env.vs) / "new", file)
        out = await delete(env, jid)
        assert out["file_count"] == 0 and "by hand" in out["reason"] and [e["kept_as"].rpartition("/")[2] for e in out["left"] if "kept_as" in e] == [file.name]
        assert file.read_bytes() == b"n" * 10 and paths(out["vanished"]) == ["more.zip"] and "more.zip" not in cleaned_files(env.jobs.get(jid))
    finally:
        let_go()


async def test_killed_while_an_nfs_temporary_file_is_there(env, monkeypatch):  # noqa: F811
    monkeypatch.setattr(staging_cleanup, "RECORD_EVERY", 0)
    jid, _ = await part_organized(env)
    with monkeypatch.context() as m:
        let_go, real = held_open(m), storage._wait_gone

        def dies(folder, *a):
            if any(n.startswith(f".nfs{ino:016x}") for n in os.listdir(folder)):
                raise Killed
            return real(folder, *a)

        ino = (env.vs / "downloading" / jid / "more.zip").stat().st_ino
        m.setattr(storage, "_wait_gone", dies)
        c = cleaner(env)
        m.setattr(c, "_catch_up", lambda *a: asyncio.sleep(0))
        with pytest.raises(Killed):
            await c.cleanup(jid, caller=MOUSE, dry_run=False)
    try:
        [file] = nfs_files(env, jid)
        waits = rollback_check.check(str(env.state), env.storage)[0]  # review R1: before the restart has recorded anything
        assert file.name in str(waits) and "media_staging_cleanup" in waits[-1] and not any(wrong in w for wrong in BY_HAND for w in waits), waits
        await restarted(env)
        waits = rollback_check.check(str(env.state), env.storage)[0]
        assert file.name in str(waits) and not any(wrong in w for wrong in BY_HAND for w in waits), waits
        job = env.jobs.get(jid)
        state = job["staging_cleanup"]
        assert state["status"] == "incomplete" and set(cleaned_files(job)) == set(PACK[1:]) and state["stuck"] == [] and state["vanished"] == []
        assert "media-mcp stopped" in state["reason"] and "by itself" in state["reason"] and state["left"][-1]["path"] == "more.zip"
        assert state["left"][-1]["nfs_temporary"].endswith(nfs_files(env, jid)[0].name)
    finally:
        let_go()
    await removed(env, jid)
    out = await delete(env, jid)
    assert paths(out["deleted"]) == ["readme.txt"] and paths(out["vanished"]) == ["more.zip"]


async def test_going_back_before_a_cut_off_run_is_settled_names_nothing_to_move(env, monkeypatch):  # noqa: F811
    """Not even a file that turns out to be unknown: until this version has looked, nobody can say. Then it is named."""
    jid, _ = await part_organized(env)
    await killed(env, monkeypatch, jid, "delete_isolated")
    stray = work(env, jid) / "mine.mkv"
    stray.write_bytes(b"n")
    waits = rollback_check.check(str(env.state), env.storage)[0]
    assert len(waits) == 2 and "mine.mkv" in waits[1] and "keep this version running" in waits[1]
    assert not any(wrong in w for wrong in BY_HAND for w in waits)
    await restarted(env)
    waits = rollback_check.check(str(env.state), env.storage)[0]
    assert "mine.mkv" in waits[0] and "by hand" in waits[0] and "more.zip" not in waits[0]
    assert "more.zip" in waits[1] and "mine.mkv" not in waits[1] and not any(wrong in waits[1] for wrong in BY_HAND)


async def test_waiting_for_an_nfs_temporary_file_does_not_hold_the_answer_back(env, monkeypatch):  # noqa: F811
    """The caller has its answer in time (M-1035) and the record says how it ended."""
    monkeypatch.setattr(storage, "GONE_WAIT", 3)
    jid, _ = await part_organized(env)
    let_go = held_open(monkeypatch)
    fails_after_deleting(monkeypatch, env, jid, "which", errno.EIO)
    c = cleaner(env)
    try:
        began = time.monotonic()
        out = await as_tool_call(c, jid, monkeypatch, 1.5)
        assert out["still_running"] is True and time.monotonic() - began < 2.5
        async with env.pipeline.job_lock(jid):  # until the run has ended
            pass
        await c.wait_idle()
        state = env.jobs.get(jid)["staging_cleanup"]
        assert state["status"] == "incomplete" and paths(state["left"]) == ["readme.txt", "more.zip"] and "by itself" in state["reason"]
    finally:
        let_go()


def test_the_wait_for_an_nfs_temporary_file_is_short():
    """One file at most is waited for once something went wrong, and that leaves the call far below its limit."""
    assert storage.GONE_WAIT <= 5 and storage.LOOK_WAIT <= 5 < callwatch.CALL_LIMIT < 120


@pytest.mark.parametrize("what", ["edited", "after the proof"])
async def test_what_nobody_can_prevent_or_notice(env, monkeypatch, what):  # noqa: F811
    """README "What cannot be ruled out": something written into a file in the instant before it is deleted; and another file put in the
    place of the .nfs... one, between the look that says which file it is and its removal."""
    jid, staging = await part_organized(env)
    saved = other(env.vs) / "Movie" / "saved.zip"
    if what == "edited":
        def edit(folder):
            with open(folder / "more.zip", "r+b") as f:
                f.write(b"edited")

        meddle(monkeypatch, env, jid, "unlink", 3, edit)
    else:
        real_close, real_unlink, now = os.close, os.unlink, []

        def unlink(path, **kw):
            real_unlink(path, **kw)
            if path == "more.zip":
                now.append(path)

        def close(fd):
            if now:
                now.clear()
                [held] = work(env, jid).glob(".nfs*")
                os.replace(held, saved)
                held.write_bytes(b"n" * 10)
            real_close(fd)

        monkeypatch.setattr(os, "unlink", unlink)
        monkeypatch.setattr(os, "close", close)
    out = await delete(env, jid)
    assert out["result"] == "deleted" and out["file_count"] == 4 and library(env) == [PLACED]
    assert what == "edited" or saved.read_bytes() == b"x" * 10  # it is still there, where it was moved


async def test_only_folders_are_moved(env, monkeypatch):  # noqa: F811
    """Review R8: a file that is moved could replace another one. None is; and a folder never replaces a file."""
    jid, _ = await part_organized(env)
    real, moved = os.rename, []

    def rename(src, dst, **kw):
        moved.append(str(src))
        return real(src, dst, **kw)

    monkeypatch.setattr(os, "rename", rename)
    assert (await delete(env, jid))["file_count"] == 4
    assert len(moved) == 5 and all(src.endswith("/") and src.startswith(jid) for src in moved)


@pytest.mark.parametrize("how", ["refused", "moved away", "killed"])
async def test_two_names_of_one_file_are_not_mixed_up(env, monkeypatch, how):  # noqa: F811
    """Review R8: a.zip and b.zip are the same file (hard links). What happens to one is not recorded for the other."""
    jid, staging = await part_organized(env, [PACK[0], "a.zip"])
    os.link(staging / "a.zip", staging / "b.zip")
    saved = other(env.vs) / "Movie" / "saved.zip"
    if how == "killed":
        await killed(env, monkeypatch, jid, "delete_isolated")
        await restarted(env)
        os.unlink(work(env, jid) / "a.zip")
        out = await delete(env, jid)
        assert paths(out["deleted"]) == ["b.zip"] and paths(out["vanished"]) == ["a.zip"]
        return
    with monkeypatch.context() as m:
        if how == "refused":
            refuse(m, "unlink", "a.zip")
        else:
            meddle(m, env, jid, "rename", 1, lambda folder: os.replace(folder / "a.zip", saved))
        out = await delete(env, jid)
    assert paths(out["deleted"]) == ["b.zip"] and set(cleaned_files(env.jobs.get(jid))) == {"b.zip"}
    if how == "refused":
        assert paths(out["left"]) == ["a.zip"] and aside(env, jid) == ["a.zip"]
        assert paths((await delete(env, jid))["deleted"]) == ["a.zip"]
    else:
        assert paths(out["vanished"]) == ["a.zip"] and saved.read_bytes() == b"x" * 10


async def test_a_file_that_is_written_to_again_is_not_the_listed_one(env, monkeypatch):  # noqa: F811
    """The same file and size, other content."""
    jid, _ = await part_organized(env)

    def edit(folder):
        with open(folder / "more.zip", "r+b") as f:
            f.write(b"edited")

    with monkeypatch.context() as m:
        meddle(m, env, jid, "rename", 3, edit)
        out = await delete(env, jid)
    assert out["result"] == "incomplete" and out["file_count"] == 2 and "more.zip" not in cleaned_files(env.jobs.get(jid))
    assert len(holding(work(env, jid), b"editedxxxx")) == 1


async def test_another_name_of_a_file_keeps_its_content(env):  # noqa: F811
    jid, staging = await part_organized(env)
    mine = env.vs / "Movie" / "mine.zip"
    os.link(staging / "more.zip", mine)
    assert (await delete(env, jid))["file_count"] == 4 and mine.read_bytes() == b"x" * 10


async def test_a_link_whose_removal_was_refused(env, monkeypatch):  # noqa: F811
    jid, staging = await part_organized(env)
    (staging / "z-link").symlink_to("/does/not/exist")
    with monkeypatch.context() as m:
        refuse(m, "unlink", ino=(staging / "z-link").lstat().st_ino)
        assert (await delete(env, jid))["file_count"] == 4
    out = await delete(env, jid)
    assert out["result"] == "deleted" and paths(out["deleted"]) == ["z-link"] and aside(env, jid) == []


@pytest.mark.parametrize("what", ["file", "folder", "link"])
@pytest.mark.parametrize("when", ["first", "later"])
async def test_something_unknown_in_the_work_folder_stops_everything(env, what, when):  # noqa: F811
    """Whatever it is and whether or not the record knows of it: untouched, named, and no rollback."""
    jid, staging = await part_organized(env)
    cleaning = staging.parent / ".cleaning"
    if when == "later":
        await delete(env, jid)  # done, nothing left
        assert rollback_check.check(str(env.state), env.storage)[0] == []
    cleaning.mkdir()
    stray = cleaning / f"{jid}.stray"
    {"file": lambda: stray.write_bytes(b"s"), "folder": stray.mkdir, "link": lambda: stray.symlink_to("/nowhere")}[what]()
    named = f"VideoStation/downloading/.cleaning/{jid}.stray"
    look = await cleaner(env).cleanup(jid, caller=MOUSE)
    assert [e["kept_as"] for e in look["unexpected"]] == [named]
    [wait] = rollback_check.check(str(env.state), env.storage)[0] if when == "later" else [named + "by hand"]
    assert named in wait and "by hand" in wait  # the record says done, the folder does not
    out = await delete(env, jid)
    assert out["result"] == "incomplete" and out["file_count"] == 0 and named in str(out["left"]) and "by hand" in out["reason"]
    assert os.path.lexists(stray) and there(staging) == (LEFT if when == "first" else [])
    assert named in rollback_check.check(str(env.state))[0][0]  # now the record says so as well
    stray.rmdir() if what == "folder" else stray.unlink()
    out = await delete(env, jid)
    assert env.jobs.get(jid)["staging_cleanup"]["status"] == "done" and not cleaning.exists()
    assert out["result"] == ("deleted" if when == "first" else "nothing_left")
    assert rollback_check.check(str(env.state), env.storage)[0] == []


async def test_a_rollback_looks_into_every_work_folder(env):  # noqa: F811
    """Also one no job says anything about."""
    (env.state / "none" / "jobs").mkdir(parents=True)
    assert rollback_check.check(str(env.state / "none"), env.storage) == ([], [])
    stray = env.share / ".media-mcp" / "downloading" / ".cleaning" / "20260101-000000-abcdef.1"
    stray.mkdir(parents=True)
    (stray / "game.nsp").write_bytes(b"g")
    [wait] = rollback_check.check(str(env.state / "none"), env.storage)[0]
    assert "share/.media-mcp/downloading/.cleaning/20260101-000000-abcdef.1/game.nsp" in wait


async def test_the_next_call_settles_a_cut_off_run_too(env, monkeypatch):  # noqa: F811
    jid, _ = await part_organized(env)
    monkeypatch.setattr(staging_cleanup, "RECORD_EVERY", 0)
    await killed(env, monkeypatch, jid, "delete_isolated", after=True)
    await delete(env, jid)
    assert env.jobs.get(jid)["staging_cleanup"]["file_count"] == 4 and events(env)[0]["deleted_count"] == 4


async def test_a_file_that_disappeared_was_not_deleted_by_media_mcp(env, monkeypatch):  # noqa: F811
    jid, staging = await part_organized(env)
    real = env.storage.isolate

    def moved_away(*a):
        (staging / "more.zip").rename(env.vs / "more.zip")
        return real(*a)

    with monkeypatch.context() as m:
        m.setattr(env.storage, "isolate", moved_away)
        out = await delete(env, jid)
    assert out["result"] == "deleted" and out["file_count"] == 3 and out["vanished"] == [{"path": "more.zip", "size": 10}]
    assert (env.vs / "more.zip").exists() and "nothing shows that media-mcp deleted them" in out["next"]
    state = env.jobs.get(jid)["staging_cleanup"]
    assert "more.zip" not in cleaned_files(env.jobs.get(jid)) and state["file_count"] == 3 and paths(state["vanished"]) == ["more.zip"]
    [event] = events(env)
    assert paths(event["vanished"]) == ["more.zip"] and "more.zip" not in paths(event["deleted"])


async def test_the_audit_line_is_not_lost(env, monkeypatch):  # noqa: F811
    """The run is on the job, then the audit log cannot be written, then media-mcp restarts."""
    jid, _ = await part_organized(env)
    with monkeypatch.context() as m:
        m.setattr(env.audit, "record", lambda **line: False)
        m.setattr(staging_cleanup, "RETRY", 60)
        m.setattr(staging_cleanup, "SHUTDOWN_WAIT", 0.05)
        c = cleaner(env)
        out = await c.cleanup(jid, caller=MOUSE, dry_run=False)  # answered without it
        assert out["result"] == "deleted"
        await asyncio.sleep(0.05)
        await c.shutdown()
    assert events(env) == [] and env.jobs.get(jid)["staging_cleanup"]["audit_due"]
    assert "audit_due" not in job_view(env.jobs.get(jid))["staging_cleanup"]
    await restarted(env)
    [event] = events(env)
    assert event["deleted"] == out["deleted"] and "audit_due" not in env.jobs.get(jid)["staging_cleanup"]
    await restarted(env)
    assert len(events(env)) == 1


async def test_the_outcome_is_recorded_once_the_nas_takes_it(env, monkeypatch):  # noqa: F811
    jid, _ = await part_organized(env)
    real, failures = env.jobs.update, [1, 2]

    def update(job_id, **kw):
        if (kw.get("staging_cleanup") or {}).get("status") == "done" and failures:
            failures.pop()
            raise OSError(errno.EIO, "I/O error")
        return real(job_id, **kw)

    monkeypatch.setattr(env.jobs, "update", update)
    assert (await delete(env, jid))["result"] == "deleted"
    assert failures == [] and env.jobs.get(jid)["staging_cleanup"]["status"] == "done"


async def test_nothing_goes_when_the_nas_does_not_take_the_record(env, monkeypatch):  # noqa: F811
    jid, staging = await part_organized(env)
    real = env.jobs.update

    def update(job_id, **kw):
        out = real(job_id, **kw)
        if (kw.get("staging_cleanup") or {}).get("status") == "deleting":
            raise OSError(errno.EIO, "I/O error")  # written all the same
        return out

    monkeypatch.setattr(env.jobs, "update", update)
    assert not env.jobs.get(jid).get("staging_cleanup")
    with pytest.raises(BackendError, match="nothing was deleted"):
        await delete(env, jid)
    assert there(staging) == LEFT and env.jobs.get(jid)["staging_cleanup"] is None


# ---- every call is answered in time ----


def as_tool_call(c, jid, monkeypatch, limit=0.2, caller=MOUSE):
    """The deleting call as server.py makes it, with this many seconds until it has to be answered."""
    with monkeypatch.context() as m:
        m.setattr(callwatch, "CALL_LIMIT", limit)
        watch = CallerWatch(job_id=jid, tool="media_staging_cleanup")
    return watch.run(c.cleanup(jid, caller=caller, dry_run=False, watch=watch))


async def test_too_late_before_the_first_file_goes_nothing_is_deleted_later_either(env, monkeypatch):  # noqa: F811
    """The NAS hangs while the list is recorded: the call is refused, and what comes after that touches nothing."""
    jid, staging = await part_organized(env)
    go, real = threading.Event(), env.jobs.update

    def slow(job_id, **kw):
        if (kw.get("staging_cleanup") or {}).get("status") == "deleting":
            go.wait(10)
        return real(job_id, **kw)

    monkeypatch.setattr(env.jobs, "update", slow)
    c = cleaner(env)
    with pytest.raises(CallTimeError, match="nothing was started"):
        await as_tool_call(c, jid, monkeypatch)
    assert not callwatch.calls_of(jid) and not callwatch.unfinished_calls()  # it cannot change anything any more
    go.set()
    async with env.pipeline.job_lock(jid):
        pass
    await c.wait_idle()
    job = env.jobs.get(jid)
    assert there(staging) == LEFT and not job.get("staging_cleanup") and job["events"][-1]["note"].endswith("nothing was deleted")
    assert (await delete(env, jid))["result"] == "deleted"


async def test_a_call_that_waits_for_its_turn_too_long(env, monkeypatch):  # noqa: F811
    jid, staging = await part_organized(env)
    c = cleaner(env)
    async with env.pipeline.job_lock(jid):
        with pytest.raises(CallTimeError):
            await as_tool_call(c, jid, monkeypatch, 0.05)
    await c.wait_idle()
    assert there(staging) == LEFT and not env.jobs.get(jid).get("staging_cleanup")


async def test_a_long_run_goes_on_and_is_known_everywhere(env, monkeypatch):  # noqa: F811
    jid, staging = await part_organized(env)
    go, calls = threading.Event(), []
    real = env.storage.isolate

    def slow(*a):
        calls.append(a)
        go.wait(10)
        return real(*a)

    monkeypatch.setattr(env.storage, "isolate", slow)
    c = cleaner(env)
    out = await as_tool_call(c, jid, monkeypatch, 0.5)
    assert out["still_running"] is True and out["job_id"] == jid
    [known] = callwatch.calls_of(jid)  # media_job_status and rollback_check ask for it here
    assert known["state"] == "running" and known["call_id"] == out["call_id"]
    assert [u["tool"] for u in callwatch.unfinished_calls()] == ["media_staging_cleanup"]
    assert job_view(env.jobs.get(jid))["staging_cleanup"]["status"] == "deleting"
    with pytest.raises(ConflictError, match="is running or was cut off"):
        await c.cleanup(jid, caller=MOUSE)
    second = asyncio.create_task(c.cleanup(jid, caller=Caller(sub="sub-2", label="two"), dry_run=False))
    await asyncio.sleep(0.05)
    go.set()
    assert (await second)["result"] == "nothing_left" and len(calls) == 1 and not staging.exists()  # it waited for its turn
    await c.wait_idle()
    assert env.jobs.get(jid)["staging_cleanup"]["status"] == "done" and callwatch.calls_of(jid) == []


async def test_a_refusal_does_not_wait_for_the_audit_log(env, monkeypatch):  # noqa: F811
    jid, staging = await part_organized(env)
    env.audit.flush()
    go, real = threading.Event(), env.audit._append
    monkeypatch.setattr(env.audit, "_append", lambda *a, **kw: (go.wait(10), real(*a, **kw))[1])
    env.jobs.update(jid, status="ingesting")
    began = time.monotonic()
    with pytest.raises(ConflictError, match="is ingesting"):
        await cleaner(env).cleanup(jid, caller=MOUSE, dry_run=False)
    assert time.monotonic() - began < 5 and there(staging) == LEFT
    go.set()
    assert events(env)[-1]["outcome"] == "refused"


# ---- together with the copy in the Quark drive ----


def in_jellyfin(quark_env, jid):  # noqa: F811
    plan = quark_env.jobs.get(jid)["organize_plan"]
    quark_env.jobs.update(jid, status="done", organize_plan={**plan, "moves": [{**m, "kind": "video"} for m in plan["moves"]]})


async def quark_part(quark_env):  # noqa: F811
    """A transfer with its drive copy still there: a.mkv in the library, Show/b.mkv (50 bytes) left on the NAS."""
    t = quark_env.make()
    jid = (await _failed_cleanup(quark_env, t))["id"]
    quark_env.jobs.update(jid, type="tv")
    pipeline = Pipeline(quark_env.settings, aria2=None, jellyfin=None, storage=t._storage, jobs=quark_env.jobs, guard=None,
                        audit=quark_env.audit)
    await pipeline.organize(jid, caller=MOUSE, title="Show", files=["a.mkv"], episode_overrides={"a.mkv": "S01E01"})
    quark_env.jobs.update(jid, status="done")  # as after media_ingest
    return t, jid, cleaner(quark_env, claims=t._claims, pipeline=pipeline), quark_env.vs / "downloading" / jid


@pytest.mark.parametrize("by", ["retry", "agent"])
@pytest.mark.parametrize("first", ["nas", "drive"])
@pytest.mark.parametrize("damaged", [False, True])
async def test_either_copy_can_go_first(quark_env, by, first, damaged):  # noqa: F811
    """Both go in either order; a file on the NAS that was not the share's keeps the drive copy in either order."""
    t, jid, c, staging = await quark_part(quark_env)
    if damaged:
        (staging / "Show" / "b.mkv").write_bytes(b"x" * 7)

    async def drive():
        await (t.retry_cleanup(jid) if by == "retry" else t.agent_cleanup(jid))

    if first == "drive":
        await drive()
    look = await c.cleanup(jid, caller=MOUSE)
    assert ("deleted already" == look["quark_drive_copy"]) is (first == "drive" and not damaged)
    assert (await c.cleanup(jid, caller=MOUSE, dry_run=False))["result"] == "deleted" and not staging.exists()
    await c.wait_idle()
    if first == "nas":
        assert len(rollback_check.check(quark_env.settings.state_dir)[1]) == 1  # the older version could not delete it any more
        await drive()
    state = quark_env.jobs.get(jid)["quark_cleanup"]
    if damaged:
        assert state["status"] == "skipped" and "7 instead of 50 bytes" in state["reason"] and quark_env.quark.trash == []
    else:
        assert state["status"] == "done" and quark_env.quark.trash == [f"/media-mcp/{jid}"]
        assert rollback_check.check(quark_env.settings.state_dir) == ([], [])


async def test_a_file_somebody_else_deleted_still_keeps_the_drive_copy(quark_env):  # noqa: F811
    t, jid, c, staging = await quark_part(quark_env)
    (staging / "Show" / "b.mkv").unlink()
    await c.cleanup(jid, caller=MOUSE, dry_run=False)
    res = await t.agent_cleanup(jid)
    assert res["result"] == "refused" and "Show/b.mkv: missing" in res["reason"] and quark_env.quark.trash == []


async def test_a_file_that_disappeared_during_the_cleanup_keeps_the_drive_copy(quark_env, monkeypatch):  # noqa: F811
    t, jid, c, staging = await quark_part(quark_env)
    real = t._storage.isolate

    def moved_away(*a):
        (staging / "Show" / "b.mkv").rename(quark_env.vs / "b.mkv")
        return real(*a)

    monkeypatch.setattr(t._storage, "isolate", moved_away)
    assert paths((await c.cleanup(jid, caller=MOUSE, dry_run=False))["vanished"]) == ["Show/b.mkv"]
    res = await t.agent_cleanup(jid)
    assert res["result"] == "refused" and "Show/b.mkv: missing" in res["reason"] and quark_env.quark.trash == []


async def test_a_file_replaced_in_the_last_moment_keeps_the_drive_copy(quark_env, monkeypatch):  # noqa: F811
    """Review R7: what was deleted was another file, so nothing speaks for deleting the drive copy."""
    t, jid, c, _ = await quark_part(quark_env)
    saved = other(quark_env.vs) / "saved.mkv"

    def replace(folder):
        name = folder / "Show" / "b.mkv"
        os.replace(name, saved)
        name.write_bytes(b"n" * 50)

    with monkeypatch.context() as m:
        meddle(m, quark_env, jid, "unlink", 1, replace)
        out = await c.cleanup(jid, caller=MOUSE, dry_run=False)
    await c.wait_idle()
    assert out["result"] == "incomplete" and paths(out["vanished"]) == ["Show/b.mkv"] and saved.stat().st_size == 50
    res = await t.agent_cleanup(jid)
    assert res["result"] == "refused" and "Show/b.mkv: missing" in res["reason"] and quark_env.quark.trash == []


async def test_an_error_after_a_file_was_deleted_keeps_the_drive_copy(quark_env, monkeypatch):  # noqa: F811
    t, jid, c, _ = await quark_part(quark_env)
    with monkeypatch.context() as m:
        m.setattr(quark_env, "storage", t._storage, raising=False)
        fails_after_deleting(m, quark_env, jid, "which", errno.EIO, name="b.mkv")
        out = await c.cleanup(jid, caller=MOUSE, dry_run=False)
    await c.wait_idle()
    assert out["result"] == "incomplete" and paths(out["vanished"]) == ["Show/b.mkv"]
    res = await t.agent_cleanup(jid)
    assert res["result"] == "refused" and "Show/b.mkv: missing" in res["reason"] and quark_env.quark.trash == []


async def test_an_nfs_temporary_file_keeps_the_drive_copy(quark_env, monkeypatch):  # noqa: F811
    """While it is there and when it is gone."""
    monkeypatch.setattr(storage, "GONE_WAIT", 0.2)
    t, jid, c, _ = await quark_part(quark_env)

    async def kept():
        res = await t.agent_cleanup(jid)
        assert res["result"] == "refused" and "Show/b.mkv: missing" in res["reason"] and quark_env.quark.trash == []

    with monkeypatch.context() as m:
        let_go = held_open(m, "b.mkv")
        out = await c.cleanup(jid, caller=MOUSE, dry_run=False)
    try:
        await c.wait_idle()
        assert out["result"] == "incomplete" and [e["path"] for e in out["left"] if "nfs_temporary" in e] == ["Show/b.mkv"]
        await kept()
    finally:
        let_go()
    await removed(quark_env, jid)
    assert (await c.cleanup(jid, caller=MOUSE, dry_run=False))["file_count"] == 0
    await c.wait_idle()
    state = quark_env.jobs.get(jid)["staging_cleanup"]
    assert state["status"] == "done" and paths(state["vanished"]) == ["Show/b.mkv"]
    await kept()


async def test_a_work_folder_that_was_taken_away_keeps_the_drive_copy(quark_env, monkeypatch):  # noqa: F811
    t, jid, c, staging = await quark_part(quark_env)

    def dies(*a):
        raise Killed

    with monkeypatch.context() as m:
        m.setattr(t._storage, "delete_isolated", dies)
        m.setattr(c, "_catch_up", lambda *a: asyncio.sleep(0))
        with pytest.raises(Killed):
            await c.cleanup(jid, caller=MOUSE, dry_run=False)
    (staging.parent / ".cleaning").rename(quark_env.vs / "elsewhere")
    await c.cleanup(jid, caller=MOUSE, dry_run=False)
    await c.wait_idle()
    res = await t.agent_cleanup(jid)
    assert res["result"] == "refused" and "Show/b.mkv: missing" in res["reason"] and quark_env.quark.trash == []


async def test_killed_before_it_could_say_so_keeps_the_drive_copy(quark_env, monkeypatch):  # noqa: F811
    """The file is deleted and nothing proves that it was media-mcp: the user is told, the drive copy stays."""
    t, jid, c, staging = await quark_part(quark_env)
    real = t._storage.delete_isolated

    def dies(*a):
        real(*a)
        raise Killed

    with monkeypatch.context() as m:
        m.setattr(t._storage, "delete_isolated", dies)
        m.setattr(c, "_catch_up", lambda *a: asyncio.sleep(0))
        with pytest.raises(Killed):
            await c.cleanup(jid, caller=MOUSE, dry_run=False)
    await c.cleanup(jid, caller=MOUSE, dry_run=False)
    await c.wait_idle()
    assert paths(quark_env.jobs.get(jid)["staging_cleanup"]["vanished"]) == ["Show/b.mkv"]
    res = await t.agent_cleanup(jid)
    assert res["result"] == "refused" and "Show/b.mkv: missing" in res["reason"] and quark_env.quark.trash == []


async def test_not_while_quark_may_still_be_deleting(quark_env):  # noqa: F811
    """The call that sent the delete is over and holds nothing any more; Quark goes on."""
    t, jid, c, staging = await quark_part(quark_env)
    quark_env.quark.delete_task_error = httpx.ConnectError("reset")
    assert (await t.agent_cleanup(jid))["result"] == "unknown"
    for dry_run in (True, False):
        with pytest.raises(ConflictError, match="has not confirmed how that ended"):
            await c.cleanup(jid, caller=MOUSE, dry_run=dry_run)
    assert there(staging) == ["Show/b.mkv"]
    quark_env.quark.delete_task_error = None
    assert (await t.agent_cleanup(jid))["result"] == "deleted"  # asks Quark, sends nothing again
    assert (await c.cleanup(jid, caller=MOUSE, dry_run=False))["result"] == "deleted" and len(quark_env.quark.trash) == 1


async def test_the_checks_of_the_drive_stay_the_same(quark_env):  # noqa: F811
    t, jid, c, _ = await quark_part(quark_env)
    await c.cleanup(jid, caller=MOUSE, dry_run=False)
    quark_env.quark.files[f"/media-mcp/{jid}/mine.docx"] = 7
    res = await t.agent_cleanup(jid)
    assert res["result"] == "refused" and "mine.docx" in res["reason"] and quark_env.quark.trash == []


async def test_a_transfer_without_the_record_of_the_save(quark_env):  # noqa: F811
    t = quark_env.make()
    jid = (await _kept_without_record(quark_env, t))["id"]
    _organize_by_hand(quark_env, jid)
    in_jellyfin(quark_env, jid)
    pipeline = Pipeline(quark_env.settings, aria2=None, jellyfin=None, storage=t._storage, jobs=quark_env.jobs, guard=None,
                        audit=quark_env.audit)
    assert (await delete(quark_env, jid, claims=t._claims, pipeline=pipeline))["deleted"] == [{"path": "Show/b.mkv", "size": 50}]
    assert (await t.agent_cleanup(jid))["result"] == "deleted"


async def test_when_only_unpacked_files_were_organized_the_library_must_still_hold_one(quark_env, monkeypatch):  # noqa: F811
    """Then every file of the share was deleted here and none is left on the NAS to compare."""
    t = quark_env.make()
    jid = (await _failed_cleanup(quark_env, t))["id"]
    target = quark_env.vs / "Movie" / "X (2000)" / "X (2000).mkv"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"x" * 9)
    quark_env.jobs.update(jid, status="done", organize_plan={"root": "VideoStation", "moves": [
        {"from": f"downloading/{jid}/_extracted/x.zip/x.mkv", "to": "Movie/X (2000)/X (2000).mkv", "size": 9}]})
    in_jellyfin(quark_env, jid)
    pipeline = Pipeline(quark_env.settings, aria2=None, jellyfin=None, storage=t._storage, jobs=quark_env.jobs, guard=None,
                        audit=quark_env.audit)
    assert (await delete(quark_env, jid, claims=t._claims, pipeline=pipeline))["file_count"] == 2
    away = quark_env.vs.parent / "away"
    quark_env.vs.rename(away)  # the NAS is gone: that is no "deleted here"
    assert (await t.agent_cleanup(jid))["result"] == "failed"
    away.rename(quark_env.vs)
    target.rename(quark_env.vs / "x.mkv")
    res = await t.agent_cleanup(jid)
    assert res["result"] == "refused" and "none of the files this job put into the library" in res["reason"]
    (quark_env.vs / "x.mkv").rename(target)
    with monkeypatch.context() as m:
        m.setattr(t._storage, "file_size", lambda *a: (_ for _ in ()).throw(OSError(errno.ESTALE, "stale")))
        assert (await t.agent_cleanup(jid))["result"] == "failed"
    assert quark_env.quark.trash == []
    assert (await t.agent_cleanup(jid))["result"] == "deleted"


# ---- library files that were exchanged for files of the job (M-1050) ----


async def test_exchange_then_the_scan_then_everything_goes(shop):  # noqa: F811
    """The replaced files are listed as such, go with the rest, and nothing in the library is touched."""
    e = shop
    await exchange(e, files=NEW[:2])
    with pytest.raises(ConflictError, match="has not confirmed the new ones|media_ingest"):  # the old ones may still be needed
        await delete(e, e.jid)
    assert (await scanned(e))["status"] == "done"
    kept = library(e)
    old = [f"_replaced/Anime/{FOLDER}/0{n}.mkv.old" for n in (5, 6)]
    look = await cleaner(e).cleanup(e.jid, caller=MOUSE)
    assert [f["path"] for f in look["files"] if f.get("replaced")] == old and look["replaced_count"] == 2
    assert "cannot be undone" in look["next"] and [v["file"] for v in look["videos"]] == [NEW[2]]
    out = await delete(e, e.jid)
    assert out["result"] == "deleted" and set(paths(out["deleted"])) == {*old, NEW[2]} and not e.staging.exists() and library(e) == kept
    assert "cleaned up" in (await show(e, undo=True))["episodes"][0]["refused"]
    stop, notes = rollback_check.check(str(e.state), e.storage)
    assert stop == [] and "cannot put them back" not in str(notes)  # there is nothing left to put back


@pytest.mark.parametrize("state", ["half", "lost"])
async def test_not_while_an_exchange_stopped_half_way(shop, state):  # noqa: F811
    """The only copy of an episode may be in the folder."""
    e = shop
    await exchange(e, files=NEW[:1])
    assert (await scanned(e))["status"] == "done"
    rep = e.jobs.get(e.jid)["replace"]
    e.jobs.update(e.jid, replace={**rep, "swaps": [{**rep["swaps"][0], "state": state}]})
    before = there(e.staging)
    for dry_run in (True, False):
        with pytest.raises(ConflictError, match="stopped half way"):
            await cleaner(e).cleanup(e.jid, caller=MOUSE, dry_run=dry_run)
    assert there(e.staging) == before and "staging_cleanup" not in e.jobs.get(e.jid)


@pytest.mark.parametrize("first", ["drive", "nas"])
async def test_exchange_then_the_drive_copy_and_the_job_folder(transfer, first):  # noqa: F811
    """The check of the drive copy does not mind the replaced files, whether they are there or not."""
    e = transfer
    await exchange(e, **e.numbers)
    e.jobs.update(e.jid, status="done")  # as after media_ingest
    c, staging = cleaner(e, claims=e.transfer._claims), e.vs / "downloading" / e.jid
    old = [f"_replaced/TV/Show (2019)/Show S01E0{n}.mp4.old" for n in (1, 2)]

    async def drive():
        assert (await e.transfer.agent_cleanup(e.jid))["result"] == "deleted"

    if first == "drive":
        await drive()
    out = await c.cleanup(e.jid, caller=MOUSE, dry_run=False)
    await c.wait_idle()
    assert out["result"] == "deleted" and paths(out["deleted"]) == old and not staging.exists()
    if first == "nas":
        await drive()
    assert e.quark.trash == [f"/media-mcp/{e.jid}"]
    assert sorted(p.name for p in e.old.rglob("*") if p.is_file()) == ["Show S01E01.mkv", "Show S01E02.mkv"]


# ---- what tools show ----


async def test_the_status_shows_a_short_record(tmp_path):
    e = Env(tmp_path)
    many = [f"extra/{i:03d}.txt" for i in range(MAX_CLEANED_SHOWN + 5)]
    jid, _ = await part_organized(e, [*PACK, *many])
    await delete(e, jid)
    view = job_view(e.jobs.get(jid))["staging_cleanup"]
    assert len(view["files"]) == MAX_CLEANED_SHOWN and view["files_not_shown"] == 7 and view["file_count"] == len(many) + 2
    assert e.jobs.list()["jobs"][0]["staging_cleanup"] == {"status": "done", "file_count": len(many) + 2, "bytes": 10 * (len(many) + 2)}


async def test_the_tool_text(tmp_path):
    mcp = build_server(Env(tmp_path).settings)
    tools = {t.name: t for t in await mcp.list_tools()}
    tool = tools["media_staging_cleanup"]
    assert set(tool.inputSchema["properties"]) == {"job_id", "dry_run", "offset"}  # no path
    assert tool.inputSchema["properties"]["dry_run"]["default"] is True
    text = " ".join(tool.description.split())
    for phrase in ("you decide", "No need to ask the user first", "ask only when you cannot tell", "tell the user what was deleted",
                   "没查到", "does not mean none", "before or after this"):
        assert phrase in text, phrase
    for text in (mcp.instructions, *(tools[n].description for n in ("media_organize", "media_ingest", "media_job_status"))):
        assert CLEAN_UP.strip() in text and "{CLEAN_UP}" not in text
