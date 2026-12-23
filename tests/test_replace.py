"""M-1050: worse episodes in the library are exchanged for the ones of a finished download, once the user agreed to the list."""

import asyncio
import json
import os
import threading

import httpx
import pytest
from s4_fakes import JF_VS, LIB_IDS, FakeJellyfin
from test_mediainfo import mkv, mp4
from test_multi_season_and_versions import library, quark_job
from test_pipeline import MOUSE, env  # noqa: F401 (env: fixture)
from test_quark_transfer import _failed_cleanup, env as quark_env  # noqa: F401 (fixture)

from media_mcp import callwatch, in_library
from media_mcp import replace as replace_module
from media_mcp import rollback_check
from media_mcp.auth import Caller
from media_mcp.callwatch import CallerWatch
from media_mcp.errors import BackendError, CallerGoneError, CallTimeError, ConflictError, MediaMCPError, NotFoundError, PathError
from media_mcp.jellyfin import JellyfinClient
from media_mcp.jobs import JobClaims
from media_mcp.localtime import job_view
from media_mcp.pipeline import Pipeline
from media_mcp.replace import Replacer, belongs_to

SHOW = {"title": "Show", "year": 2019}
FOLDER = "Show (2019) [tmdbid-7]"
NEW = ["S1/第05集 4K.mp4", "S1/第06集 4K.mp4", "S1/第07集 4K.mp4"]


class Crash(BaseException):
    """media-mcp is killed right here."""


def replacer(env, **kw):  # noqa: F811
    return Replacer(env.settings, storage=env.storage, jobs=env.jobs, audit=env.audit, pipeline=env.pipeline,
                    jellyfin=env.pipeline._jellyfin, claims=kw.get("claims") or JobClaims())


def put(env, rel, content):  # noqa: F811
    path = env.vs / "Anime" / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path


@pytest.fixture
def shop(env):  # noqa: F811
    """Episodes 5, 6 and 7 as .mkv right in the series folder (only Jellyfin says which they are), and a transfer that brought better
    ones as .mp4."""
    for n in (5, 6, 7):
        put(env, f"{FOLDER}/0{n}.mkv", mkv(data=n))
        env.jf_fake.numbered[f"0{n}.mkv"] = (1, n)
    env.jf_fake.refreshed = [LIB_IDS["Anime"]]
    env.jid, env.staging = quark_job(env, NEW)
    for i, name in enumerate(NEW):
        (env.staging / name).write_bytes(mp4(data=1000 + i))
    env.r = replacer(env)
    return env


async def show(env, r=None, **kw):  # noqa: F811
    return await (r or env.r).replace(env.jid, caller=MOUSE, dry_run=True, **{**SHOW, **kw})


async def yes(env, plan, r=None, caller=MOUSE, **kw):  # noqa: F811
    return await (r or env.r).replace(env.jid, caller=caller, plan_id=plan["plan_id"], user_confirmed=True, **kw)


async def exchange(env, **kw):  # noqa: F811
    return await yes(env, await show(env, **kw))


async def ingested(env):  # noqa: F811
    await env.pipeline.ingest(env.jid, caller=MOUSE)
    await env.pipeline.wait_idle()
    return env.jobs.get(env.jid)


def everything(env):  # noqa: F811
    """{path: content} of the library and the job folder; a file under two names is there twice."""
    return {str(p.relative_to(env.vs)): p.read_bytes() for p in env.vs.rglob("*") if p.is_file()}


# ---- the whole way ----


async def test_from_the_series_folder_into_the_season_folder(shop):
    before = everything(shop)
    plan = await show(shop, files=NEW[:2])
    assert everything(shop) == before and shop.jobs.get(shop.jid)["status"] == "downloaded"  # only looked
    assert plan["possible"] == 2 and "refused" not in plan and "ask" in plan["next"]
    one = plan["episodes"][0]
    assert one["episode"] == "S01E05" and "warnings" in one
    assert one["old"] == [{"file": f"VideoStation/Anime/{FOLDER}/05.mkv", "size": len(mkv(data=5)), "resolution": "1920x1080",
                           "resolution_from": "file", "duration": "0:21:40",
                           "moves_to": f"VideoStation/downloading/{shop.jid}/_replaced/Anime/{FOLDER}/05.mkv.old"}]
    assert one["new"] == {"size": len(mp4(data=1000)), "resolution": "3840x2160", "resolution_from": "file", "duration": "0:20:00",
                          "moves_to": f"VideoStation/Anime/{FOLDER}/Season 01/Show S01E05.mp4", "subtitles": 0}

    out = await yes(shop, plan)
    assert out["result"] == "done" and [e["episode"] for e in out["exchanged"]] == ["S01E05", "S01E06"] and "media_ingest" in out["next"]
    assert library(shop) == [f"{FOLDER}/07.mkv", f"{FOLDER}/Season 01/Show S01E05.mp4", f"{FOLDER}/Season 01/Show S01E06.mp4"]
    after = everything(shop)
    assert sorted(after.values()) == sorted(before.values())  # every file is still there, once
    assert after[f"downloading/{shop.jid}/_replaced/Anime/{FOLDER}/05.mkv.old"] == mkv(data=5)
    assert after[f"Anime/{FOLDER}/07.mkv"] == before[f"Anime/{FOLDER}/07.mkv"]

    job = shop.jobs.get(shop.jid)
    assert job["status"] == "organized" and job["partial"]["left"] == [NEW[2]] and job["replace"]["by"] == "sub-mouse"
    seen = job_view(job)["replace"]
    assert seen["status"] == "done" and seen["episodes"][0]["old"] == [
        {"was": f"Anime/{FOLDER}/05.mkv", "kept_as": f"downloading/{shop.jid}/_replaced/Anime/{FOLDER}/05.mkv.old"}]
    line = shop.audit_events()[-1]
    assert (line["event"], line["outcome"], line["caller"], line["user_confirmed"]) == ("media_replace", "done", "sub-mouse", True)
    assert line["episodes"][1]["old"] == [f"Anime/{FOLDER}/06.mkv"] and line["episodes"][1]["old_kept_as"][0].endswith("06.mkv.old")

    job = await ingested(shop)
    assert job["status"] == "done", job["events"]
    assert job["ingest"]["replaced"] == {"episodes_exchanged": 2, "episodes_before": 3, "episodes_now": 3, "episodes_added": [],
                                         "problems": []}


async def test_a_done_job_that_still_has_files(shop):
    """The case behind M-1050: a part was organized and is done, the worse episodes were left out."""
    await shop.pipeline.organize(shop.jid, caller=MOUSE, files=[NEW[2]], **SHOW)
    os.remove(shop.vs / "Anime" / FOLDER / "07.mkv")
    assert (await ingested(shop))["status"] == "done"
    plan = await shop.r.replace(shop.jid, caller=MOUSE, dry_run=True)  # the title is on the job
    assert [e["episode"] for e in plan["episodes"]] == ["S01E05", "S01E06"]
    await yes(shop, plan)
    job = await ingested(shop)
    assert job["status"] == "done" and len(job["organize_plan"]["moves"]) == 3
    assert len(job["ingest"]["expected"]) == 2  # only the exchanged ones were looked for
    # all of it back: the job is done as before
    out = await exchange(shop, undo=True)
    assert out["result"] == "done" and out["status"] == "done" and "jellyfin_scan" in out["next"]
    assert library(shop) == [f"{FOLDER}/05.mkv", f"{FOLDER}/06.mkv", f"{FOLDER}/Season 01/Show S01E07.mp4"]
    assert (shop.staging / NEW[0]).exists() and shop.jobs.get(shop.jid)["partial"]["left"] == NEW[:2]


async def test_the_same_name_in_the_same_place(shop):
    """Nothing in Jellyfin's list changes but the data of the file; done only once it has read the new one."""
    old = put(shop, f"{FOLDER}/Season 01/Show S01E05.mp4", mp4(1280, 720, data=3))
    os.remove(shop.vs / "Anime" / FOLDER / "05.mkv")
    await exchange(shop, files=NEW[:1])
    assert old.read_bytes() == mp4(data=1000)
    shop.jf_fake.stale["Show S01E05.mp4"] = len(mp4(1280, 720, data=3))
    job = await ingested(shop)
    assert job["status"] == "organized" and "still has the data of the replaced file" in job["ingest"]["error"]
    shop.jf_fake.stale.clear()
    assert (await ingested(shop))["status"] == "done"
    await exchange(shop, undo=True)
    assert old.read_bytes() == mp4(1280, 720, data=3) and (shop.staging / NEW[0]).read_bytes() == mp4(data=1000)


async def test_ingest_is_not_done_while_jellyfin_lists_a_replaced_file(shop):
    shop.jf_fake.ghosts.add(f"Anime/{FOLDER}/05.mkv")
    await exchange(shop, files=NEW[:1])
    job = await ingested(shop)
    assert job["status"] == "organized" and "S01E05: the replaced file is still listed" in job["ingest"]["error"]
    shop.jf_fake.ghosts.clear()
    job = await ingested(shop)
    assert job["status"] == "done" and job["ingest"]["replaced"]["problems"] == []


async def test_ingest_points_out_an_episode_that_is_there_twice(shop):
    await exchange(shop, files=NEW[:1])
    put(shop, f"{FOLDER}/Other S01E05.mkv", b"x")
    job = await ingested(shop)
    assert job["status"] == "organized" and "there is another file of this episode" in job["ingest"]["error"]


async def test_a_number_jellyfin_has_not_read_yet_is_not_a_wrong_one(shop):
    await exchange(shop, files=NEW[:1])
    shop.jf_fake.unread = {"Show S01E05.mp4"}
    job = await ingested(shop)
    assert job["status"] == "organized" and "has not read its season / episode yet" in job["ingest"]["error"]
    shop.jf_fake.unread = set()
    assert (await ingested(shop))["status"] == "done"


async def test_an_episode_nobody_exchanged_is_missing_afterwards(shop):
    """Review R1 #5: 05 itself is fine, but Jellyfin lost 07."""
    os.rename(shop.vs / "Anime" / FOLDER / "07.mkv", shop.vs / "Anime" / FOLDER / "Show S01E07.mkv")
    await exchange(shop, files=NEW[:1])
    shop.jf_fake.not_scanned = {"Show S01E07.mkv"}
    job = await ingested(shop)
    assert job["status"] == "organized" and "S01E07: in Jellyfin before the exchange, now missing" in job["ingest"]["error"]
    assert (job["ingest"]["replaced"]["episodes_before"], job["ingest"]["replaced"]["episodes_now"]) == (3, 2)
    # a second exchange before that is cleared up does not make the smaller number the new measure
    await exchange(shop, files=NEW[1:2])
    job = await ingested(shop)
    assert job["status"] == "organized" and "S01E07: in Jellyfin before the exchange, now missing" in job["ingest"]["error"]
    shop.jf_fake.not_scanned = set()
    assert (await ingested(shop))["status"] == "done"


async def test_another_episode_that_was_added_meanwhile_is_no_problem(shop):
    await exchange(shop, files=NEW[:1])
    put(shop, f"{FOLDER}/Season 01/Show S01E08.mkv", b"x")
    job = await ingested(shop)
    assert job["status"] == "done" and job["ingest"]["replaced"]["episodes_added"] == ["S01E08"]


@pytest.mark.parametrize("change, why", [
    (lambda p: p.unlink(), "S01E05: the new file is not on the NAS"),
    (lambda p: p.write_bytes(b"x"), "S01E05: the file on the NAS is not the new one any more"),
])
async def test_the_new_file_has_to_be_on_the_nas_not_only_in_jellyfin(shop, change, why):
    """Review R2 #3."""
    await exchange(shop, files=NEW[:1])
    new = shop.vs / "Anime" / FOLDER / "Season 01" / "Show S01E05.mp4"
    shop.jf_fake.stale["Show S01E05.mp4"] = new.stat().st_size
    change(new)
    if not new.exists():
        shop.jf_fake.ghosts.add(f"Anime/{FOLDER}/Season 01/Show S01E05.mp4")
    job = await ingested(shop)
    assert job["status"] == "organized" and why in job["ingest"]["error"]


async def test_another_episode_only_jellyfin_still_has(shop):
    await exchange(shop, files=NEW[:1])
    os.remove(shop.vs / "Anime" / FOLDER / "07.mkv")
    shop.jf_fake.ghosts.add(f"Anime/{FOLDER}/07.mkv")
    job = await ingested(shop)
    assert job["status"] == "organized" and "S01E07: in Jellyfin before the exchange, now missing" in job["ingest"]["error"]


async def test_without_the_number_from_before_it_is_not_verified(shop):
    await exchange(shop, files=NEW[:1])
    shop.jobs.update(shop.jid, replace={**shop.jobs.get(shop.jid)["replace"], "listed_before": {}})
    job = await ingested(shop)
    assert job["status"] == "organized" and "未验证" in job["ingest"]["error"]


async def test_a_copy_that_only_the_nas_shows(shop):
    """Review R1 #2, afterwards: Jellyfin has not numbered it, so its list looks fine."""
    await exchange(shop, files=NEW[:1])
    extra = put(shop, f"{FOLDER}/Extra.mkv", b"x")
    job = await ingested(shop)
    assert job["status"] == "organized" and "Extra.mkv cannot be told" in job["ingest"]["error"]
    os.remove(extra)
    put(shop, f"{FOLDER}/Season 01/Show S01E05.avi", b"x")  # the fake Jellyfin does not list .avi at all
    job = await ingested(shop)
    assert "there is another file of this episode" in job["ingest"]["error"]


# ---- only after the user agreed ----


async def test_nothing_moves_without_the_users_word(shop):
    before, plan = everything(shop), await show(shop)
    for kw in ({}, {"user_confirmed": True}, {"plan_id": plan["plan_id"]}, {"files": NEW}, {"undo": True}):
        with pytest.raises(MediaMCPError, match="only exchanged after the user agreed"):
            await shop.r.replace(shop.jid, caller=MOUSE, **kw)
    with pytest.raises(NotFoundError, match="not known for this job"):
        await shop.r.replace(shop.jid, caller=MOUSE, plan_id="r-0123456789ab", user_confirmed=True)
    with pytest.raises(NotFoundError):  # somebody else's list
        await yes(shop, plan, caller=Caller(sub="sub-other", label="other"))
    with pytest.raises(NotFoundError):  # after a restart
        await yes(shop, plan, r=replacer(shop))
    assert everything(shop) == before and shop.jobs.get(shop.jid)["status"] == "downloaded"
    refused = [e for e in shop.audit_events() if e["event"] == "media_replace"]
    assert len(refused) == 8 and {e["outcome"] for e in refused} == {"refused"}
    await yes(shop, plan)
    with pytest.raises(NotFoundError):  # one yes, one exchange
        await yes(shop, plan)


async def test_one_yes_is_one_try_also_for_two_calls_at_once(shop, monkeypatch):
    """Review R1 #4: the first call fails and puts everything back; the second one waited with the same plan_id."""
    before, plan, real, calls = everything(shop), await show(shop), shop.storage.move_no_replace, []

    def fails_once(root, src, dst):
        calls.append(src)
        if len(calls) == 1:
            raise PathError("NAS said no")
        real(root, src, dst)

    monkeypatch.setattr(shop.storage, "move_no_replace", fails_once)
    first, second = await asyncio.gather(yes(shop, plan), yes(shop, plan), return_exceptions=True)
    assert first["result"] == "failed" and isinstance(second, NotFoundError) and "used up meanwhile" in str(second)
    assert len(calls) == 1 and everything(shop) == before


async def test_an_old_yes_does_not_count_for_a_new_list_of_the_same_files(shop):
    old, other = await show(shop), await show(shop)
    assert old["plan_id"] != other["plan_id"]
    async with shop.pipeline.organize_lock:
        waiting = asyncio.create_task(yes(shop, old))
        await asyncio.sleep(0.05)
        shop.r._plans.clear()  # what the exchange of another call does
        new = await show(shop)
    with pytest.raises(NotFoundError):
        await waiting
    assert (await yes(shop, new))["result"] == "done"
    with pytest.raises(NotFoundError):
        await yes(shop, other)


@pytest.mark.parametrize("what", ["library", "job", "second copy"])
async def test_a_file_that_changed_since_the_list_was_shown(shop, what):
    plan = await show(shop, files=NEW[:1])
    if what == "library":
        put(shop, f"{FOLDER}/05.mkv", b"another file")
    elif what == "job":
        (shop.staging / NEW[0]).write_bytes(b"another file")
    else:
        put(shop, f"{FOLDER}/Season 01/Show S01E05.mkv", b"another file")
    before = everything(shop)
    with pytest.raises(ConflictError, match="not the ones of that list any more"):
        await yes(shop, plan)
    assert everything(shop) == before and shop.jobs.get(shop.jid)["status"] == "downloaded"


# ---- what is not exchanged ----


async def refused(env, **kw):  # noqa: F811
    before = everything(env)
    out = await show(env, **kw)
    assert "plan_id" not in out and out["refused"] and everything(env) == before
    return {e["file"]: e.get("refused", "") for e in out["episodes"]}


async def test_another_season_or_an_episode_that_is_not_there(shop):
    for name in ("第05集.mp4", "S1/第09集.mp4"):
        (shop.staging / name).write_bytes(b"x")
    assert "the library does not hold S02E05" in (await refused(shop, files=["第05集.mp4"], season=2))["第05集.mp4"]
    why = await refused(shop, files=["S1/第09集.mp4", NEW[0]])
    assert "the library does not hold S01E09" in why["S1/第09集.mp4"] and why[NEW[0]] == ""  # it says which could be
    assert "does not hold" in (await refused(shop, files=NEW[:1], title="Other"))[NEW[0]]


@pytest.mark.parametrize("name, call, why", [
    ("S01E06.mp4", {"episode_overrides": {"S01E06.mp4": "S01E05"}}, "its name says episode 6, not S01E05"),
    ("第06集.mp4", {"episode_overrides": {"第06集.mp4": "S01E05"}}, "its name says episode 6"),
    ("S02E05.mp4", {"episode_overrides": {"S02E05.mp4": "S01E05"}}, "says season 2, not S01E05"),
    ("Season 2/05集 第05集.mp4", {"episode_overrides": {"Season 2/05集 第05集.mp4": "S01E05"}}, "says season 2"),
    ("Season 2/第05集.mp4", {}, "says season 2, not S01E05"),  # only the default season
    ("Season 2/第05集.mp4", {"season": 1}, "says season 2, not S01E05"),
    ("Season 2/finale.mp4", {"episode_overrides": {"Season 2/finale.mp4": "S01E05"}}, "says season 2"),
    # review R2 #1: one source being right does not make up for another one that says something else
    ("Season 2/Show S01E05.mp4", {}, "says season 2, not S01E05"),
    ("Season 1/Show S02E05.mp4", {"episode_overrides": {"Season 1/Show S02E05.mp4": "S01E05"}}, "says season 2"),
    ("Season 2/Season 1/第05集.mp4", {}, "says season 2"),
    ("第二季 第05集.mp4", {}, "says season 2"),
    ("Season 1/第2季 第05集.mp4", {}, "says season 2"),
    ("Show S01E05 第06集.mp4", {}, "says episode 6"),
    ("Specials/Show S01E05.mp4", {}, "says season 0"),
    ("S01E05E06.mp4", {"episode_overrides": {"S01E05E06.mp4": "S01E05"}}, "holds several episodes"),
])
async def test_the_callers_number_does_not_beat_the_name(shop, name, call, why):
    """Review R1 #1."""
    (shop.staging / name).parent.mkdir(parents=True, exist_ok=True)
    (shop.staging / name).write_bytes(b"x")
    assert why in (await refused(shop, files=[name], **call))[name]


async def test_a_library_file_whose_name_and_folder_disagree(shop):
    os.remove(shop.vs / "Anime" / FOLDER / "05.mkv")
    put(shop, f"{FOLDER}/Season 02/Show S01E05.mkv", b"x")
    assert "says season 2" in (await refused(shop, files=NEW[:1]))[NEW[0]]


async def test_a_special_is_no_exception(shop):
    """Review R3 #2: the folder says season 1, so it is not taken for S00; where nothing says otherwise it is."""
    put(shop, f"{FOLDER}/Season 00/Show S00E01.mkv", b"x")
    for folder in ("S1", "Specials"):
        (shop.staging / folder).mkdir(exist_ok=True)
        (shop.staging / folder / "film.mp4").write_bytes(b"x")
    why = await refused(shop, files=["S1/film.mp4"], episode_overrides={"S1/film.mp4": "S00E01"})
    assert "says season 1, not S00E01" in why["S1/film.mp4"]
    plan = await show(shop, files=["Specials/film.mp4"], episode_overrides={"Specials/film.mp4": "S00E01"})
    assert plan["possible"] == 1


async def test_a_number_that_was_not_read_from_the_name_is_pointed_out(shop):
    for name in ("finale.mp4", "第06集.mp4"):
        (shop.staging / name).write_bytes(mp4())
    [one] = (await show(shop, files=["finale.mp4"], episode_overrides={"finale.mp4": "S01E05"}))["episodes"]
    assert one["episode"] == "S01E05" and any("what the caller says" in w for w in one["warnings"])
    [one] = (await show(shop, files=["第06集.mp4"]))["episodes"]
    assert any("season 1 was assumed" in w for w in one["warnings"])
    [one] = (await show(shop, files=["第06集.mp4"], season=1))["episodes"]
    assert not any("assumed" in w for w in one["warnings"])


async def test_a_library_video_nobody_can_number_may_be_another_old_copy(shop):
    """Review R1 #2: 05.mkv is known for certain, and still the episode may be there twice."""
    plan = await show(shop, files=NEW[:1])
    put(shop, f"{FOLDER}/old rip.mkv", b"x")
    why = (await refused(shop, files=NEW[:1]))[NEW[0]]
    assert "没查到" in why and "an old copy could stay behind" in why
    before = everything(shop)
    with pytest.raises(ConflictError):
        await yes(shop, plan)
    assert everything(shop) == before
    shop.jf_fake.numbered["old rip.mkv"] = (1, 5)  # once Jellyfin knows it, both leave
    assert len((await show(shop, files=NEW[:1]))["episodes"][0]["old"]) == 2


@pytest.mark.parametrize("what", ["down", "knows nothing"])
async def test_without_jellyfin_nothing_could_be_checked_afterwards(shop, monkeypatch, what):
    for n in (5, 6, 7):  # the names alone would do
        os.rename(shop.vs / "Anime" / FOLDER / f"0{n}.mkv", shop.vs / "Anime" / FOLDER / f"Show S01E0{n}.mkv")
    if what == "down":
        async def unavailable():
            raise BackendError("Jellyfin: HTTP 503")
        monkeypatch.setattr(shop.pipeline._jellyfin, "libraries", unavailable)
    else:
        shop.jf_fake.refreshed = []
    assert "Jellyfin does not say which episodes it has" in (await refused(shop, files=NEW[:1]))[NEW[0]]


async def test_an_episode_nobody_can_be_sure_about(shop, monkeypatch):
    shop.jf_fake.numbered.pop("05.mkv")
    assert "没查到" in (await refused(shop, files=NEW[:1]))[NEW[0]]  # 05.mkv states no season
    put(shop, f"{FOLDER}/Show S01E05.mkv", b"x")
    shop.jf_fake.numbered["Show S01E05.mkv"] = (1, 9)  # its name and Jellyfin disagree
    assert "没查到" in (await refused(shop, files=NEW[:1]))[NEW[0]]
    monkeypatch.setattr(shop.storage, "find_files", lambda root, path, *a: ([], f"{root}/{path} could not be read (EIO)"))
    assert "could not be read" in (await refused(shop, files=NEW[1:2]))[NEW[1]]


async def test_files_with_several_episodes(shop):
    put(shop, f"{FOLDER}/Show S01E05E06.mkv", b"x")
    os.remove(shop.vs / "Anime" / FOLDER / "05.mkv")
    assert "also holds S01E06" in (await refused(shop, files=NEW[:1]))[NEW[0]]
    (shop.staging / "S1" / "Show S01E06E07.mp4").write_bytes(b"x")
    assert "holds several episodes" in (await refused(shop, files=["S1/Show S01E06E07.mp4"]))["S1/Show S01E06E07.mp4"]


async def test_two_new_files_for_one_episode(shop):
    (shop.staging / "S1" / "第05集 1080p.mkv").write_bytes(b"x")
    why = await refused(shop)
    assert "several of the files asked for are S01E05" in why[NEW[0]] and "several" in why["S1/第05集 1080p.mkv"] and not why[NEW[1]]
    assert (await exchange(shop, files=NEW[:1]))["result"] == "done"


async def test_two_files_of_the_episode_in_the_library_both_leave(shop):
    put(shop, f"{FOLDER}/Season 01/Show S01E05.mkv", mkv(1280, 720, data=9))
    plan = await show(shop, files=NEW[:1])
    [one] = plan["episodes"]
    assert len(one["old"]) == 2 and any("holds 2 files of this episode" in w for w in one["warnings"])
    await yes(shop, plan)
    assert [p for p in library(shop) if "05" in p] == [f"{FOLDER}/Season 01/Show S01E05.mp4"]
    assert (await ingested(shop))["status"] == "done"
    await exchange(shop, undo=True)
    assert [p for p in library(shop) if "05" in p] == [f"{FOLDER}/05.mkv", f"{FOLDER}/Season 01/Show S01E05.mkv"]


async def test_a_target_that_is_taken_by_something_else(shop):
    (shop.staging / "S1" / "第06集 4K.srt").write_bytes(b"new")
    put(shop, f"{FOLDER}/Season 01/Show S01E06.srt", b"somebody's")
    assert "is not one of the files that would be replaced" in (await refused(shop, files=NEW[1:2]))[NEW[1]]


async def test_only_the_series_the_job_was_organized_into(shop):
    put(shop, "Other (2020)/Season 01/Other S01E06.mkv", b"x")
    await shop.pipeline.organize(shop.jid, caller=MOUSE, files=[NEW[0]], **SHOW)
    why = await refused(shop, title="Other", year=2020, files=[NEW[1]])
    assert "not the same series" in why[NEW[1]]


async def test_a_file_this_job_put_there_itself(shop):
    (shop.staging / "S1" / "第05集 1080p.mkv").write_bytes(b"x")
    await exchange(shop, files=NEW[:1])
    assert "by this very job" in (await refused(shop, files=["S1/第05集 1080p.mkv"]))["S1/第05集 1080p.mkv"]


async def test_links_are_not_followed(shop):
    away = shop.share / "05.mkv"
    os.rename(shop.vs / "Anime" / FOLDER / "05.mkv", away)
    os.symlink(away, shop.vs / "Anime" / FOLDER / "05.mkv")
    assert (await refused(shop, files=NEW[:1]))[NEW[0]]
    os.rename(shop.vs / "Anime" / FOLDER, shop.vs / "TV" / "elsewhere")
    os.symlink(shop.vs / "TV" / "elsewhere", shop.vs / "Anime" / FOLDER)
    assert (await refused(shop, files=NEW[1:2]))[NEW[1]]
    (shop.staging / "S1" / "link.mp4").symlink_to(away)
    with pytest.raises(MediaMCPError, match="symlinks"):
        await show(shop)


@pytest.mark.parametrize("fields, why", [
    ({"status": "downloading"}, "still being downloaded"),
    ({"status": "organizing"}, "being moved right now"),
    ({"status": "ingesting"}, "Jellyfin is still looking"),
    ({"status": "failed"}, "is failed"),
    ({"status": "cancelled"}, "is cancelled"),
    ({"extract": {"status": "running"}}, "are being unpacked"),
    ({"type": "movie"}, "only episodes of a series"),
    ({"staging": {"root": "VideoStation", "local_path": "downloading/other-job"}}, "does not record"),
])
async def test_not_while_something_else_happens_to_the_job(shop, fields, why):
    plan = await show(shop)
    before = everything(shop)
    shop.jobs.update(shop.jid, **fields)
    with pytest.raises(MediaMCPError, match=why):
        await show(shop)
    with pytest.raises(MediaMCPError, match=why):
        await yes(shop, plan)
    assert everything(shop) == before


async def test_not_during_a_cleanup_and_no_cleanup_meanwhile(shop):
    claims = JobClaims()
    shop.r = replacer(shop, claims=claims)
    plan = await show(shop)
    with claims.hold(shop.jid, "the Quark cleanup"), pytest.raises(ConflictError, match="the Quark cleanup is still running"):
        await yes(shop, plan)
    real = shop.storage.move_once

    def move_once(root, move):
        with pytest.raises(ConflictError, match="replacing library files is still running"):
            claims.take(shop.jid, "the Quark cleanup")
        assert shop.jobs.get(shop.jid)["status"] == "organizing"
        real(root, move)

    shop.storage.move_once = move_once
    assert (await yes(shop, plan))["result"] == "done"


async def test_archives_come_first(shop):
    (shop.staging / "more.zip").write_bytes(b"x")
    with pytest.raises(MediaMCPError, match="not unpacked"):
        await show(shop)


# ---- what the user gets to see ----


async def test_a_shorter_or_worse_new_file_is_pointed_out(shop):
    (shop.staging / NEW[0]).write_bytes(mp4(1280, 720, 300))
    (shop.staging / NEW[1]).write_bytes(mp4(moov_last=False, data=500)[:-100])
    (shop.staging / NEW[2]).write_bytes(b"not a video")
    shop.jf_fake.seconds["07.mkv"] = 1500
    put(shop, f"{FOLDER}/07.mkv", b"no header")
    plan = await show(shop)
    first, second, third = (e["warnings"] for e in plan["episodes"])
    assert any("0:16:40 shorter" in w and "0:05:00 instead of 0:21:40" in w for w in first) and any("lower resolution" in w for w in first)
    assert any("cut off" in w for w in second)
    assert any("没查到" in w for w in third)
    assert plan["episodes"][2]["new"]["resolution"] == "2160p" and plan["episodes"][2]["new"]["resolution_from"] == "name"
    assert plan["episodes"][2]["new"]["duration"] == "没查到" and plan["episodes"][2]["old"][0]["duration"] == "0:25:00"  # from Jellyfin
    assert plan["episodes"][2]["old"][0]["resolution"] == "没查到" and plan["plan_id"]  # told, not decided


async def test_no_warning_without_a_reason(shop):
    (shop.staging / NEW[0]).write_bytes(mp4(seconds=1290))
    assert "warnings" not in (await show(shop, files=NEW[:1]))["episodes"][0]


async def test_what_belongs_to_the_files_goes_with_them(shop):
    for name in ("05.chs.ass", "05.nfo", "05-thumb.jpg"):
        put(shop, f"{FOLDER}/{name}", name.encode())
    for name in ("tvshow.nfo", "05.5.nfo"):
        put(shop, f"{FOLDER}/{name}", b"other")
    put(shop, f"{FOLDER}/05.5.mkv", b"special")
    shop.jf_fake.numbered["05.5.mkv"] = (0, 1)
    (shop.staging / "S1" / "第05集 4K.cht.ass").write_bytes(b"new")
    plan = await show(shop, files=NEW[:1])
    [one] = plan["episodes"]
    assert sorted(os.path.basename(f) for f in one["leaves_with_the_old_file"]) == ["05-thumb.jpg", "05.chs.ass", "05.nfo"]
    assert one["new"]["subtitles"] == 1
    before = everything(shop)
    await yes(shop, plan)
    assert [p.removeprefix(f"{FOLDER}/") for p in library(shop)] == [
        "05.5.mkv", "05.5.nfo", "06.mkv", "07.mkv", "Season 01/Show S01E05.cht.ass", "Season 01/Show S01E05.mp4", "tvshow.nfo"]
    # a later organize does not take the replaced files for a part of the download
    out = await shop.pipeline.organize(shop.jid, caller=MOUSE, dry_run=True, **SHOW)
    assert [f["file"] for f in out["files"]] == NEW[1:] and out["plan"]["left_in_staging"] == []
    # put back, although Jellyfin wrote a new .nfo where the old one was
    put(shop, f"{FOLDER}/05.nfo", b"written by Jellyfin")
    plan = await show(shop, undo=True)
    assert plan["episodes"][0]["stays_in_the_job_folder"][0].endswith("05.nfo.old")
    await yes(shop, plan)
    after = everything(shop)
    kept = f"downloading/{shop.jid}/_replaced/Anime/{FOLDER}/05.nfo.old"
    assert shop.jobs.get(shop.jid)["status"] == "organized"  # one of the library's files is still in the job folder
    with pytest.raises(ConflictError, match="no file in the library that Jellyfin has not shown"):
        await shop.pipeline.ingest(shop.jid, caller=MOUSE)
    assert after.pop(kept) == b"05.nfo" and after.pop(f"Anime/{FOLDER}/05.nfo") == b"written by Jellyfin"
    assert before.pop(f"Anime/{FOLDER}/05.nfo") == b"05.nfo" and after == before


def test_a_file_belongs_to_the_longest_name():
    files = ["a/Show 1.mkv", "a/Show 1.5.mkv", "a/Show 1.nfo", "a/Show 1.5.nfo", "a/Show 1-thumb.jpg", "a/Show 10.nfo", "b/Show 1.nfo"]
    assert belongs_to("a/Show 1.mkv", files) == ["a/Show 1.nfo", "a/Show 1-thumb.jpg"]
    assert belongs_to("a/Show 1.5.mkv", files) == ["a/Show 1.5.nfo"]


# ---- failures and restarts: no file is ever lost ----


@pytest.mark.parametrize("kind", [PathError, OSError])
async def test_the_new_file_cannot_be_placed(shop, monkeypatch, kind):
    before, real = everything(shop), shop.storage.move_no_replace

    def fails(root, src, dst):
        if src.endswith(NEW[1]):
            raise kind(5, "NAS said no")
        real(root, src, dst)

    monkeypatch.setattr(shop.storage, "move_no_replace", fails)
    out = await exchange(shop)
    assert out["result"] == "incomplete" and [e["episode"] for e in out["exchanged"]] == ["S01E05"]
    assert out["not_changed"] == ["S01E06", "S01E07"] and out["stopped_half_way"] == []
    assert "S01E06" in out["reason"] and "is as it was before" in out["reason"]
    after = everything(shop)
    assert after[f"Anime/{FOLDER}/06.mkv"] == before[f"Anime/{FOLDER}/06.mkv"] and sorted(after.values()) == sorted(before.values())
    assert shop.jobs.get(shop.jid)["replace"]["status"] == "incomplete" and shop.jobs.get(shop.jid)["status"] == "organized"
    monkeypatch.undo()
    assert (await exchange(shop, files=NEW[1:]))["result"] == "done"
    assert (await ingested(shop))["status"] == "done"


async def test_the_first_one_fails_and_the_job_is_as_before(shop, monkeypatch):
    before = everything(shop)
    monkeypatch.setattr(shop.storage, "move_no_replace", lambda *a: (_ for _ in ()).throw(PathError("no")))
    out = await exchange(shop)
    assert out["result"] == "failed" and out["status"] == "downloaded" and everything(shop) == before
    job = shop.jobs.get(shop.jid)
    assert job["organize_plan"] is None and job["partial"] is None


async def test_an_episode_that_cannot_even_be_put_back(shop, monkeypatch):
    before, real, calls = everything(shop), shop.storage.move_no_replace, []

    def works_once(root, src, dst):
        calls.append(src)
        if len(calls) > 1:
            raise OSError(5, "NAS gone")
        real(root, src, dst)

    monkeypatch.setattr(shop.storage, "move_no_replace", works_once)
    out = await exchange(shop, files=NEW[:1])
    assert out["result"] == "failed" and "could not be brought back" in out["reason"]
    [stopped] = out["stopped_half_way"]
    assert stopped["state"] == "half" and [f["is_at"] for f in stopped["files"]] == ["to", "from"]
    assert sorted(everything(shop).values()) == sorted(before.values())
    monkeypatch.undo()

    job = shop.jobs.get(shop.jid)
    assert job["status"] == "organized"  # not `downloaded`: cancelling would delete the old file with the download
    with pytest.raises(ConflictError):
        await shop.pipeline.cancel(shop.jid, caller=MOUSE)
    shop.jobs.update(shop.jid, status="downloaded", backend="aria2")
    with pytest.raises(ConflictError, match="put them back first"):
        await shop.pipeline.cancel(shop.jid, caller=MOUSE)
    shop.jobs.update(shop.jid, status="organized")
    # review R1 #3: nothing may take the new file elsewhere, or call this job finished, before that is settled
    half = everything(shop)
    for call in ({}, {"dry_run": True}, {"files": NEW[:1], "episode_overrides": {NEW[0]: "S03E01"}}, {"files": NEW[1:]}):
        with pytest.raises(ConflictError, match="the exchange of S01E05 stopped half way"):
            await shop.pipeline.organize(shop.jid, caller=MOUSE, **SHOW, **call)
    with pytest.raises(ConflictError, match="stopped half way"):
        await shop.pipeline.ingest(shop.jid, caller=MOUSE)
    assert everything(shop) == half
    assert "stopped half way" in rollback_check.check(str(shop.state))[0][0]
    # the user decides against it
    assert (await exchange(shop, undo=True))["result"] == "done"
    assert everything(shop) == before and shop.jobs.get(shop.jid)["status"] == "downloaded"
    assert rollback_check.check(str(shop.state)) == ([], [])


async def stop_half_way(shop, monkeypatch, name):
    """The exchange stops after the old file left the library."""
    real = shop.storage.move_no_replace

    def fails(root, src, dst):
        if src.endswith(name) or src.endswith(".old"):
            raise OSError(5, "NAS gone")
        real(root, src, dst)

    with monkeypatch.context() as m:
        m.setattr(shop.storage, "move_no_replace", fails)
        out = await exchange(shop, files=[name])
    assert out["stopped_half_way"][0]["state"] == "half"


def settle_again(shop):
    """What a restart records of the files as they are now."""
    rep = shop.jobs.get(shop.jid)["replace"]
    swaps = [{**s, "state": shop.r._state(s)} for s in rep["swaps"]]
    shop.jobs.update(shop.jid, replace={**rep, "swaps": swaps})
    return [s["state"] for s in swaps]


@pytest.mark.parametrize("others_exchanged", [False, True])
async def test_a_job_is_never_done_while_a_file_of_an_exchange_is_missing(shop, monkeypatch, others_exchanged):
    """Review R2 #2: 05 is out of the library and its old file is lost; that 06 is fine does not make the job done."""
    if others_exchanged:
        await exchange(shop, files=NEW[1:2])
    await stop_half_way(shop, monkeypatch, NEW[0])
    kept = shop.staging / "_replaced" / "Anime" / FOLDER / "05.mkv.old"
    os.remove(kept)
    assert settle_again(shop)[-1] == "lost"
    before = everything(shop)
    for call in ({"files": NEW[2:]}, {"files": NEW[2:], "dry_run": True}, {}):
        with pytest.raises(ConflictError, match="S01E05 stopped half way.*A file of S01E05 is missing: tell the user"):
            await shop.pipeline.organize(shop.jid, caller=MOUSE, **SHOW, **call)
    with pytest.raises(ConflictError, match="A file of S01E05 is missing"):
        await shop.pipeline.ingest(shop.jid, caller=MOUSE)
    assert everything(shop) == before and shop.jobs.get(shop.jid)["status"] == "organized"
    # also a job that is being looked up in Jellyfin already
    job = shop.jobs.get(shop.jid)
    checked = await in_library.check_replaced(shop.storage, shop.pipeline._jellyfin, JF_VS, job)
    assert "S01E05: its exchange is not finished (lost)" in checked["problems"]

    # review R3 #1: neither finished nor put back, also when the other file could take the place, now or after a failure
    for call in ({"files": NEW[:1]}, {"files": NEW[:1], "undo": True}):
        why = (await refused(shop, **call))[NEW[0]]
        assert "05.mkv.old" in why and "tell the user" in why
    assert settle_again(shop)[-1] == "lost" and everything(shop) == before

    kept.write_bytes(mkv(data=5))  # somebody brought it back
    stat = next(m for m in shop.jobs.get(shop.jid)["replace"]["swaps"][-1]["out"])
    os.utime(kept, ns=(stat["mtime"], stat["mtime"]))
    assert (await exchange(shop, files=NEW[:1]))["result"] == "done"
    assert (await ingested(shop))["status"] == "done"


async def test_the_new_file_of_a_half_exchange_is_missing(shop, monkeypatch):
    await stop_half_way(shop, monkeypatch, NEW[0])
    os.remove(shop.staging / NEW[0])
    assert settle_again(shop) == ["lost"]
    for call in ({"files": NEW[:1]}, {"undo": True}):
        assert "tell the user" in (await refused(shop, **call))[NEW[0]]
    assert (shop.staging / "_replaced" / "Anime" / FOLDER / "05.mkv.old").exists()


async def test_a_new_file_that_was_changed_is_not_put_back(shop):
    await exchange(shop, files=NEW[:1])
    put(shop, f"{FOLDER}/Season 01/Show S01E05.mp4", b"edited")
    assert "missing or was changed" in (await refused(shop, undo=True))[NEW[0]]


async def test_a_done_job_with_a_half_exchange_is_not_done(shop, monkeypatch):
    await shop.pipeline.organize(shop.jid, caller=MOUSE, files=[NEW[2]], **SHOW)
    os.remove(shop.vs / "Anime" / FOLDER / "07.mkv")
    assert (await ingested(shop))["status"] == "done"
    await stop_half_way(shop, monkeypatch, NEW[0])
    assert shop.jobs.get(shop.jid)["status"] == "organized"
    assert (await exchange(shop, undo=True))["status"] == "done"


def crash_before(env, monkeypatch, n):  # noqa: F811
    """Killed right before the n-th move; "link": in the middle of the first one; "record": after all of them."""
    if n == "record":
        monkeypatch.setattr(env.r, "_settle", lambda *a: (_ for _ in ()).throw(Crash()))
        return
    if n == "link":
        monkeypatch.setattr(os, "unlink", lambda *a, **k: (_ for _ in ()).throw(Crash()))
        return
    real, calls = env.storage.move_once, []

    def move_once(root, move):
        calls.append(move)
        if len(calls) == n:
            raise Crash()
        real(root, move)

    monkeypatch.setattr(env.storage, "move_once", move_once)


@pytest.mark.parametrize("then", ["finish", "undo"])
@pytest.mark.parametrize("n, states", [
    (1, ["back", "back"]), ("link", ["half", "back"]), (2, ["half", "back"]), (3, ["done", "back"]), (4, ["done", "half"]),
    ("record", ["done", "done"]),
])
async def test_restart_in_the_middle(shop, monkeypatch, n, states, then):
    before = everything(shop)
    shop.jobs.update(shop.jid, backend="aria2")
    plan = await show(shop, files=NEW[:2])
    crash_before(shop, monkeypatch, n)
    with pytest.raises(Crash):
        await yes(shop, plan)
    monkeypatch.undo()
    assert shop.jobs.get(shop.jid)["status"] == "organizing" and "exchanged" in rollback_check.check(str(shop.state))[0][0]
    cut_off = everything(shop)
    assert set(cut_off.values()) == set(before.values())

    await shop.pipeline.resume()  # leaves it to the other one
    await shop.pipeline._settle_interrupted(shop.jid)
    assert shop.jobs.get(shop.jid)["status"] == "organizing"
    shop.r = replacer(shop)
    assert await shop.r.resume() == {"exchanges": 1} and await shop.r.resume() == {"exchanges": 1}  # once each
    await shop.r.wait_idle()
    job = shop.jobs.get(shop.jid)
    assert everything(shop) == cut_off  # only looked
    assert [s["state"] for s in job["replace"]["swaps"]] == states
    assert job["status"] == ("downloaded" if states == ["back", "back"] else "organized")
    assert job["replace"]["status"] == ("done" if states == ["done", "done"] else "incomplete")
    assert "restarted" in job["events"][-1]["note"] and shop.audit_events()[-1]["trigger"] == "restart"

    rest = [f for f, s in zip(NEW, states) if s != "done"]
    if then == "finish":
        if rest:
            plan = await show(shop, files=rest)
            assert [("unfinished" in e) for e in plan["episodes"]] == [s == "half" for s in states if s != "done"]
            assert (await yes(shop, plan))["result"] == "done"
        assert library(shop) == [f"{FOLDER}/07.mkv", f"{FOLDER}/Season 01/Show S01E05.mp4", f"{FOLDER}/Season 01/Show S01E06.mp4"]
        assert (await ingested(shop))["status"] == "done"
    elif states != ["back", "back"]:
        assert (await exchange(shop, undo=True))["result"] == "done"
        assert everything(shop) == before and shop.jobs.get(shop.jid)["status"] == "downloaded"
    if then == "finish":
        assert sorted(everything(shop).values()) == sorted(before.values())


async def test_the_outcome_is_recorded_once_the_nas_takes_it(shop, monkeypatch):
    monkeypatch.setattr(replace_module, "RETRY", 0.01)
    real, failed = shop.jobs.update, []

    def update(job_id, **kw):
        if kw.get("status") == "organized" and len(failed) < 3:
            failed.append(1)
            raise OSError(5, "NAS busy")
        return real(job_id, **kw)

    monkeypatch.setattr(shop.jobs, "update", update)
    assert (await exchange(shop))["result"] == "done" and len(failed) == 3
    assert shop.jobs.get(shop.jid)["status"] == "organized"


async def test_the_nas_does_not_take_the_first_record(shop, monkeypatch):
    before, plan = everything(shop), await show(shop)
    monkeypatch.setattr(shop.jobs, "update", lambda *a, **k: (_ for _ in ()).throw(OSError(5, "NAS busy")))
    with pytest.raises(BackendError, match="nothing was moved"):
        await yes(shop, plan)
    monkeypatch.undo()
    assert everything(shop) == before and shop.jobs.get(shop.jid)["status"] == "downloaded"


async def test_stopping_media_mcp_ends_after_the_episode_at_hand(shop, monkeypatch):
    real = shop.storage.move_once

    def move_once(root, move):
        real(root, move)
        shop.r._stop.set()

    monkeypatch.setattr(shop.storage, "move_once", move_once)
    out = await exchange(shop)
    assert [e["episode"] for e in out["exchanged"]] == ["S01E05"] and out["not_changed"] == ["S01E06", "S01E07"]
    assert out["stopped_half_way"] == [] and "stopped before the rest" in out["reason"]


# ---- answered in time ----


async def in_time(env, plan, gone=None):  # noqa: F811
    """As the tool does it (server.py)."""
    watch = CallerWatch(gone, job_id=env.jid, tool="media_replace")
    return await watch.run(yes(env, plan, watch=watch))


async def test_a_call_whose_turn_comes_too_late_moves_nothing_later_either(shop, monkeypatch):
    before, plan = everything(shop), await show(shop)
    monkeypatch.setattr(callwatch, "CALL_LIMIT", 0.05)
    async with shop.pipeline.organize_lock:
        with pytest.raises(CallTimeError, match="nothing was started, saved or moved"):
            await in_time(shop, plan)
    await callwatch.finish(5)
    assert everything(shop) == before and shop.jobs.get(shop.jid)["status"] == "downloaded"


async def test_a_slow_exchange_goes_on_after_the_answer(shop, monkeypatch):
    plan, real = await show(shop), shop.storage.move_once
    go = threading.Event()

    def move_once(root, move):
        assert go.wait(20)
        real(root, move)

    monkeypatch.setattr(shop.storage, "move_once", move_once)
    monkeypatch.setattr(callwatch, "CALL_LIMIT", 2.0)
    out = await in_time(shop, plan)
    assert out["still_running"] is True and job_view(shop.jobs.get(shop.jid))["replace"]["status"] == "running"
    [call] = callwatch.calls_of(shop.jid)
    assert (call["tool"], call["state"], call["call_id"]) == ("media_replace", "running", out["call_id"])
    assert "media_replace" in [c["tool"] for c in callwatch.unfinished_calls()]  # rollback_check waits for it
    go.set()
    await callwatch.finish(10)
    assert callwatch.calls_of(shop.jid) == []
    assert shop.jobs.get(shop.jid)["replace"]["status"] == "done" and len(library(shop)) == 3


async def test_nothing_for_a_caller_that_left(shop):
    before, plan = everything(shop), await show(shop)

    async def gone():
        return True

    with pytest.raises(CallerGoneError):
        await in_time(shop, plan, gone)
    await callwatch.finish(5)
    assert everything(shop) == before


async def test_an_exchange_that_breaks_off_is_settled_without_a_restart(shop, monkeypatch):
    plan, real, broken = await show(shop, files=NEW[:1]), shop.r._settle, []

    def settle(*a):
        if not broken:
            broken.append(1)
            raise RuntimeError("unexpected")
        return real(*a)

    monkeypatch.setattr(shop.r, "_settle", settle)
    with pytest.raises(BackendError, match="broke off"):
        await yes(shop, plan)
    await shop.r.wait_idle()
    job = shop.jobs.get(shop.jid)
    assert job["status"] == "organized" and [s["state"] for s in job["replace"]["swaps"]] == ["done"]


async def test_records_that_cannot_be_read_at_startup(shop, monkeypatch):
    """The server keeps tools from changing anything until this went through (M-1035)."""
    monkeypatch.setattr(shop.jobs, "all", lambda *a: (_ for _ in ()).throw(OSError(5, "NAS busy")))
    with pytest.raises(OSError):
        await shop.r.resume()
    monkeypatch.undo()
    assert await shop.r.resume() == {"exchanges": 0}


# ---- putting back ----


async def test_put_back_only_what_is_named(shop):
    await exchange(shop)
    with pytest.raises(MediaMCPError, match="not exchanged by this job"):
        await show(shop, undo=True, files=["S1/other.mp4"])
    out = await exchange(shop, undo=True, files=[NEW[1]])
    assert [e["episode"] for e in out["put_back"]] == ["S01E06"]
    assert library(shop) == [f"{FOLDER}/06.mkv", f"{FOLDER}/Season 01/Show S01E05.mp4", f"{FOLDER}/Season 01/Show S01E07.mp4"]
    assert shop.jobs.get(shop.jid)["partial"]["left"] == [NEW[1]]
    assert "kept in _replaced" in rollback_check.check(str(shop.state))[1][0]
    assert (await exchange(shop, files=[NEW[1]]))["result"] == "done"  # and once more


async def test_nothing_to_put_back(shop):
    with pytest.raises(ConflictError, match="no exchanged episode"):
        await show(shop, undo=True)
    await exchange(shop)
    os.remove(shop.staging / "_replaced" / "Anime" / FOLDER / "05.mkv.old")
    why = await refused(shop, undo=True)
    assert "cleaned up" in why[NEW[0]] and not why[NEW[1]]
    put(shop, f"{FOLDER}/06.mkv", b"somebody's")
    assert "nothing is overwritten" in (await refused(shop, undo=True, files=[NEW[1]]))[NEW[1]]


async def test_a_download_with_a_folder_of_that_name(shop):
    (shop.staging / "_replaced").mkdir()
    (shop.staging / "_replaced" / "第08集.mp4").write_bytes(b"x")
    await exchange(shop, files=NEW[:1])
    assert (shop.staging / "_replaced-2" / "Anime" / FOLDER / "05.mkv.old").exists()
    assert "_replaced/第08集.mp4" in shop.jobs.get(shop.jid)["partial"]["left"]


# ---- the copy in the Quark drive, and the end of the job folder ----


@pytest.fixture
async def transfer(quark_env):  # noqa: F811
    """A finished transfer of a.mkv and Show/b.mkv whose drive copy is still there; both episodes are in the library, worse."""
    e = quark_env
    t = e.transfer = e.make()
    e.jid = (await _failed_cleanup(e, t))["id"]
    e.jobs.update(e.jid, type="tv")
    e.old = e.vs / "TV" / "Show (2019)"
    e.old.mkdir(parents=True)
    for n in (1, 2):
        (e.old / f"Show S01E0{n}.mp4").write_bytes(b"old" * n)
    (e.vs / "Movie").mkdir()
    (e.vs / "Anime").mkdir()
    e.storage = t._storage
    fake = FakeJellyfin(str(e.vs))
    fake.refreshed = [LIB_IDS["TV"]]
    jellyfin = JellyfinClient("http://jf", "key", transport=httpx.MockTransport(fake.handler))
    e.pipeline = Pipeline(e.settings, aria2=None, jellyfin=jellyfin, storage=e.storage, jobs=e.jobs, guard=None, audit=e.audit)
    e.r = replacer(e, claims=t._claims)
    e.numbers = {"episode_overrides": {"a.mkv": "S01E01", "Show/b.mkv": "S01E02"}}
    return e


@pytest.mark.parametrize("by", ["retry", "agent"])
async def test_exchange_then_the_drive_then_the_job_folder(transfer, by):
    e = transfer
    await exchange(e, **e.numbers)
    staging = e.vs / "downloading" / e.jid
    assert (e.old / "Season 01" / "Show S01E01.mkv").stat().st_size == 100
    await (e.transfer.retry_cleanup(e.jid) if by == "retry" else e.transfer.agent_cleanup(e.jid))
    assert e.jobs.get(e.jid)["quark_cleanup"]["status"] == "done" and e.quark.trash == [f"/media-mcp/{e.jid}"]
    # whatever deletes the job folder deletes the replaced files with it, and nothing in the library
    assert [str(p.relative_to(staging)) for p in sorted(staging.rglob("*")) if p.is_file()] == [
        f"_replaced/TV/Show (2019)/Show S01E0{n}.mp4.old" for n in (1, 2)]
    e.storage.remove_job_dir("VideoStation", f"downloading/{e.jid}")
    assert sorted(p.name for p in e.old.rglob("*") if p.is_file()) == ["Show S01E01.mkv", "Show S01E02.mkv"]
    assert "cleaned up" in (await show(e, undo=True))["episodes"][0]["refused"]


async def test_the_drive_copy_stays_when_an_exchanged_file_is_not_the_one_of_the_share(transfer):
    e = transfer
    await exchange(e, **e.numbers)
    (e.old / "Season 01" / "Show S01E01.mkv").write_bytes(b"x")
    await e.transfer.agent_cleanup(e.jid)
    assert e.jobs.get(e.jid)["quark_cleanup"]["status"] == "skipped" and e.quark.trash == []


async def test_the_drive_copy_after_everything_was_put_back(transfer):
    e = transfer
    await exchange(e, **e.numbers)
    await exchange(e, undo=True)
    assert e.jobs.get(e.jid)["status"] == "downloaded"
    assert (await e.transfer.retry_cleanup(e.jid))["quark_cleanup"]["status"] == "done"


def test_the_record_is_plain_json(tmp_path):
    from media_mcp.jobs import replace_view, unfinished_swaps
    move = {"from": "TV/a", "to": "downloading/j/_replaced/TV/a.old", "kind": "video", "size": 1, "mtime": 1_790_000_000_123_456_789}
    rep = {"status": "running", "running": ["n"], "swaps": [{"file": "n", "episode": "S01E01", "out": [move], "in": [move]}]}
    assert json.loads(json.dumps(rep)) == rep
    assert "running" not in replace_view(rep) and len(unfinished_swaps({"replace": rep})) == 1
