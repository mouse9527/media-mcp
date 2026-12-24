"""M-1050: worse episodes in the library are exchanged for the ones of a finished download, when the user asked for it; those with a
doubt only once the user approved them (M-1071)."""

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
from media_mcp.naming import names_several_episodes, without_episode
from media_mcp.pipeline import Pipeline
from media_mcp.replace import Replacer, belongs_to, older_version_takes

SHOW = {"title": "Show", "year": 2019}
FOLDER = "Show (2019) [tmdbid-7]"
NEW = ["S1/第05集 4K.mp4", "S1/第06集 4K.mp4", "S1/第07集 4K.mp4"]


class Crash(BaseException):
    """media-mcp is killed right here."""


def replacer(env, **kw):  # noqa: F811
    return Replacer(env.settings, storage=env.storage, jobs=env.jobs, audit=env.audit, pipeline=env.pipeline,
                    jellyfin=env.pipeline._jellyfin, claims=kw.get("claims") or JobClaims())


def better(i=0):
    """In place of the i-th library episode there is no doubt about this one."""
    return mp4(seconds=1290, data=1000 + i)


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
        (env.staging / name).write_bytes(better(i))
    env.r = replacer(env)
    return env


async def show(env, r=None, **kw):  # noqa: F811
    return await (r or env.r).replace(env.jid, caller=MOUSE, dry_run=True, **{**SHOW, **kw})


async def yes(env, plan, r=None, caller=MOUSE, **kw):  # noqa: F811
    """The user wants all of this list, also what there is a doubt about."""
    said = {"user_confirmed": True} if plan["undo"] else {"user_asked": True, "user_approved_episodes": plan["held_back"]}
    return await (r or env.r).replace(env.jid, caller=caller, plan_id=plan["plan_id"], **said, **kw)


async def asked(env, plan, **kw):  # noqa: F811
    """The user asked for the exchange and has not seen the list."""
    return await env.r.replace(env.jid, caller=MOUSE, plan_id=plan["plan_id"], user_asked=True, **kw)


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
    assert plan["possible"] == 2 and "refused" not in plan and plan["held_back"] == [] and "without another question" in plan["next"]
    one = plan["episodes"][0]
    assert one["episode"] == "S01E05" and "warnings" not in one and "doubts" not in one
    assert one["old"] == [{"file": f"VideoStation/Anime/{FOLDER}/05.mkv", "size": len(mkv(data=5)), "resolution": "1920x1080",
                           "resolution_from": "file", "duration": "0:21:40",
                           "moves_to": f"VideoStation/downloading/{shop.jid}/_replaced/Anime/{FOLDER}/05.mkv.old"}]
    assert one["new"] == {"size": len(better()), "resolution": "3840x2160", "resolution_from": "file", "duration": "0:21:30",
                          "moves_to": f"VideoStation/Anime/{FOLDER}/Season 01/Show S01E05.mp4", "subtitles": 0}

    out = await asked(shop, plan)
    assert out["result"] == "done" and [e["episode"] for e in out["exchanged"]] == ["S01E05", "S01E06"] and "media_ingest" in out["next"]
    assert not {"held_back", "refused", "not_asked_for"} & set(out) and "old files are kept" in out["next"]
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
    assert (line["event"], line["outcome"], line["caller"]) == ("media_replace", "done", "sub-mouse")
    assert (line["user_asked"], line["user_confirmed"], line["user_approved_episodes"]) == (True, False, [])
    assert [e["allowed_by"] for e in line["episodes"]] == ["asked", "asked"]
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
    assert old.read_bytes() == better()
    shop.jf_fake.stale["Show S01E05.mp4"] = len(mp4(1280, 720, data=3))
    job = await ingested(shop)
    assert job["status"] == "organized" and "still has the data of the replaced file" in job["ingest"]["error"]
    shop.jf_fake.stale.clear()
    assert (await ingested(shop))["status"] == "done"
    await exchange(shop, undo=True)
    assert old.read_bytes() == mp4(1280, 720, data=3) and (shop.staging / NEW[0]).read_bytes() == better()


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


# ---- only when the user asked for it ----


async def test_nothing_moves_unless_the_user_asked(shop):
    before, plan = everything(shop), await show(shop)
    for kw in ({}, {"user_confirmed": True}, {"user_asked": True}, {"files": NEW}, {"undo": True, "user_confirmed": True},
               {"user_approved_episodes": ["S01E05"]}):
        with pytest.raises(MediaMCPError, match="only moved by the plan_id of a list"):
            await shop.r.replace(shop.jid, caller=MOUSE, **kw)
    for kw in ({}, {"user_confirmed": True}, {"user_asked": False}, {"user_approved_episodes": []}):  # the second = the call of before M-1071
        with pytest.raises(MediaMCPError, match="only exchanged when the user asked for it"):
            await shop.r.replace(shop.jid, caller=MOUSE, plan_id=plan["plan_id"], **kw)
    with pytest.raises(NotFoundError, match="not known for this job"):
        await shop.r.replace(shop.jid, caller=MOUSE, plan_id="r-0123456789ab", user_asked=True)
    with pytest.raises(NotFoundError):  # somebody else's list
        await yes(shop, plan, caller=Caller(sub="sub-other", label="other"))
    with pytest.raises(NotFoundError):  # after a restart
        await yes(shop, plan, r=replacer(shop))
    assert everything(shop) == before and shop.jobs.get(shop.jid)["status"] == "downloaded"
    refused = [e for e in shop.audit_events() if e["event"] == "media_replace"]
    assert len(refused) == 13 and {e["outcome"] for e in refused} == {"refused"}
    assert [e["user_asked"] for e in refused[:3]] == [False, False, True]
    assert (await asked(shop, plan))["result"] == "done"
    with pytest.raises(NotFoundError):  # one list, one exchange
        await asked(shop, plan)


async def test_putting_back_still_takes_a_yes_to_its_list(shop):
    await exchange(shop)
    after, plan = everything(shop), await show(shop, undo=True)
    for kw in ({}, {"user_asked": True}, {"user_asked": True, "user_approved_episodes": ["S01E05"]}):
        with pytest.raises(MediaMCPError, match="only put back after the user agreed to this list"):
            await shop.r.replace(shop.jid, caller=MOUSE, plan_id=plan["plan_id"], **kw)
    assert everything(shop) == after
    out = await shop.r.replace(shop.jid, caller=MOUSE, plan_id=plan["plan_id"], user_confirmed=True)
    line = shop.audit_events()[-1]
    assert out["result"] == "done" and line["undo"] is True and (line["user_asked"], line["user_confirmed"]) == (False, True)


# ---- a doubt needs the user's own word (M-1071) ----


@pytest.mark.parametrize("new, why", [
    (mp4(seconds=1200), "0:01:40 shorter"),
    (mp4(1920, 1080, 1290), "no higher resolution"),
    (mp4(1280, 720, 1290), "a lower resolution"),
    (mp4(0, 0, 1290), "2160p is only what a name says"),
    (mp4(seconds=0), "the duration of the new file"),
    (mp4(seconds=1290, moov_last=False)[:-10], "cut off"),
    (b"not a video", "没查到"),
])
async def test_an_episode_with_a_doubt_waits_for_the_users_word(shop, new, why):
    (shop.staging / NEW[0]).write_bytes(new)
    before, plan = everything(shop), await show(shop, files=NEW[:1])
    [one] = plan["episodes"]
    assert plan["held_back"] == ["S01E05"] and any(why in d for d in one["doubts"]) and "right away" not in plan["next"]
    with pytest.raises(MediaMCPError, match="S01E05: .*user_approved_episodes") as exc:
        await asked(shop, plan)
    assert one["doubts"][0] in str(exc.value)
    for kw in ({"user_confirmed": True}, {"user_confirmed": True, "user_asked": True}):  # the call of before M-1071 is no way round
        with pytest.raises(MediaMCPError, match="nothing was moved"):
            await shop.r.replace(shop.jid, caller=MOUSE, plan_id=plan["plan_id"], **kw)
    assert everything(shop) == before and shop.jobs.get(shop.jid)["status"] == "downloaded"
    out = await shop.r.replace(shop.jid, caller=MOUSE, plan_id=plan["plan_id"], user_approved_episodes=["s01e05 "])
    assert out["result"] == "done" and [e["episode"] for e in out["exchanged"]] == ["S01E05"]
    line = shop.audit_events()[-1]
    assert (line["user_asked"], line["user_approved_episodes"]) == (False, ["S01E05"])
    assert line["episodes"][0]["allowed_by"] == "approved" and line["episodes"][0]["doubts"] == one["doubts"]


async def test_nothing_known_about_the_old_file_is_a_doubt(shop):
    put(shop, f"{FOLDER}/05.mkv", b"no header")
    [one] = (await show(shop, files=NEW[:1]))["episodes"]
    assert "the duration of the old file" in one["doubts"][0] and "that of the old file could not be measured" in one["doubts"][1]
    shop.jf_fake.seconds["05.mkv"], shop.jf_fake.measured["05.mkv"] = 1300, (1920, 1080)  # Jellyfin has measured it
    assert "doubts" not in (await show(shop, files=NEW[:1]))["episodes"][0]


@pytest.mark.parametrize("old, new, doubt", [
    ("1920x1080", "3840x1600", ""), ("1920x800", "3840x2160", ""), ("1280x720", "1920x800", ""), ("720x480", "720x576", ""),
    ("3840x1600", "3840x2160", "no higher"), ("1440x1080", "1920x1080", "no higher"), ("1920x800", "1920x1080", "no higher"),
    ("1920x1080", "1916x1076", "no higher"), ("2880x2160", "1920x1080", "a lower"), ("没查到", "3840x2160", "没查到"), ("720p", "3840x2160", "没查到"),
])
def test_which_resolution_is_higher(old, new, doubt):
    found = Replacer._doubts(*({"resolution": r, "duration": "0:20:00", "_seconds": 1200} for r in (old, new)))
    assert (doubt in found[0] and len(found) == 1) if doubt else found == []


@pytest.mark.parametrize("old, new, shorter", [(1200, 1141, False), (1200, 1139, True), (300, 275, False), (300, 269, True), (1200, 2400, False)])
def test_what_is_clearly_shorter(old, new, shorter):
    found = Replacer._doubts({"resolution": "1920x1080", "duration": "", "_seconds": old}, {"resolution": "3840x2160", "duration": "", "_seconds": new})
    assert bool(found) is shorter


async def test_what_can_be_exchanged_is_and_the_rest_comes_back_with_the_reason(shop):
    """05 and 07 are better, 06 is shorter, 09 is not in the library."""
    more = "S1/第09集 4K.mp4"
    (shop.staging / more).write_bytes(better(9))
    (shop.staging / NEW[1]).write_bytes(mp4(seconds=300, data=1001))
    before, plan = everything(shop), await show(shop)
    assert (plan["possible"], plan["held_back"], plan["refused_count"]) == (3, ["S01E06"], 1)
    for part in ("2 episode(s) can be exchanged right away", "1 episode(s) in held_back", "1 file(s) cannot be exchanged"):
        assert part in plan["next"]
    out = await asked(shop, plan)
    assert out["result"] == "done" and [e["episode"] for e in out["exchanged"]] == ["S01E05", "S01E07"]
    [held], [cannot] = out["held_back"], out["refused"]
    assert held["episode"] == "S01E06" and "0:16:40 shorter" in held["doubts"][0]
    assert held["old"][0]["duration"] == "0:21:40" and held["new"]["duration"] == "0:05:00"
    assert (cannot["episode"], cannot["file"]) == ("S01E09", more) and "does not hold S01E09" in cannot["refused"]
    assert "all at once and at the end" in out["next"] and "Do not clean up" in out["next"] and "could not be exchanged" in out["next"]
    after = everything(shop)
    for rel in (f"Anime/{FOLDER}/06.mkv", f"downloading/{shop.jid}/{NEW[1]}", f"downloading/{shop.jid}/{more}"):
        assert after[rel] == before[rel]
    assert [h["episode"] for h in job_view(shop.jobs.get(shop.jid))["replace"]["held_back"]] == ["S01E06"]
    line = shop.audit_events()[-1]
    assert line["held_back"] == ["S01E06"] and [e["episode"] for e in line["episodes"]] == ["S01E05", "S01E07"]
    assert (await ingested(shop))["status"] == "done"

    # the user saw 06 and wants it all the same
    plan = await show(shop, files=[NEW[1]])
    out = await shop.r.replace(shop.jid, caller=MOUSE, plan_id=plan["plan_id"], user_approved_episodes=["S01E06"])
    assert out["result"] == "done" and "held_back" not in out
    assert (await ingested(shop))["status"] == "done"
    assert (await exchange(shop, undo=True))["result"] == "done" and everything(shop) == before


async def test_only_an_episode_of_the_list_can_be_approved(shop):
    (shop.staging / "S1" / "第09集.mp4").write_bytes(better(9))
    before, plan = everything(shop), await show(shop)
    for code, why in (("S01E08", "S01E08: not in it. It has: S01E05, S01E06, S01E07"), ("all", "ALL: not in it"), ("S01E09", "does not hold S01E09")):
        with pytest.raises(MediaMCPError, match=why):
            await shop.r.replace(shop.jid, caller=MOUSE, plan_id=plan["plan_id"], user_approved_episodes=[code])
    assert everything(shop) == before
    # without user_asked only the ones that are named
    out = await shop.r.replace(shop.jid, caller=MOUSE, plan_id=plan["plan_id"], user_approved_episodes=["S01E05", "S01E08", "S01E09"])
    assert [e["episode"] for e in out["exchanged"]] == ["S01E05"] and out["not_asked_for"] == ["S01E06", "S01E07"]
    # they cannot be exchanged, which is no reason to leave 05 out
    assert [r["episode"] for r in out["refused"]] == ["S01E09"] and out["approved_not_in_list"] == ["S01E08"]


@pytest.mark.parametrize("gone", ["deleted", "wrong number", "exchanged"])
async def test_an_approved_episode_that_is_gone_keeps_no_other_one_back(shop, gone):
    """Review R2 #2: the user approved 05 and 06, and when the list is made again 06 is not there any more."""
    for i in (0, 1):
        (shop.staging / NEW[i]).write_bytes(mp4(seconds=300, data=i))
    assert (await show(shop, files=NEW[:2]))["held_back"] == ["S01E05", "S01E06"]
    kw = {}
    if gone == "deleted":
        os.remove(shop.staging / NEW[1])
    elif gone == "exchanged":
        await exchange(shop, files=NEW[1:2])
    else:
        kw = {"episode_overrides": {NEW[1]: "six"}}
    plan = await show(shop, files=NEW[:2], **kw)
    out = await shop.r.replace(shop.jid, caller=MOUSE, plan_id=plan["plan_id"], user_approved_episodes=["S01E05", "S01E06"])
    assert [e["episode"] for e in out["exchanged"]] == ["S01E05"] and "approved_not_in_list" not in out
    [other] = out["already_exchanged" if gone == "exchanged" else "refused"]
    assert (other["episode"], other["file"]) == ("S01E06", NEW[1])


async def test_a_change_only_stops_the_episodes_it_is_about(shop):
    (shop.staging / NEW[1]).write_bytes(mp4(seconds=300))
    plan = await show(shop)
    (shop.staging / NEW[1]).write_bytes(b"another file")  # held back anyway
    assert [e["episode"] for e in (await asked(shop, plan))["exchanged"]] == ["S01E05", "S01E07"]
    plan = await show(shop, files=[NEW[1]])
    (shop.staging / NEW[1]).write_bytes(b"and another one")
    with pytest.raises(ConflictError, match="not the ones of that list any more .S01E06"):
        await yes(shop, plan)


async def test_a_file_there_was_no_time_to_measure_is_no_question_for_the_user(shop, monkeypatch):
    monkeypatch.setattr(replace_module, "MEASURE_TIMEOUT", 0.0)
    out = await show(shop)
    assert "plan_id" not in out and out["held_back"] == [] and out["refused_count"] == 3
    assert all("no time left" in e["refused"] and "Nothing to ask the user" in e["refused"] for e in out["episodes"])
    monkeypatch.setattr(replace_module, "MEASURE_TIMEOUT", 20.0)
    assert (await show(shop))["possible"] == 3


async def test_after_a_failure_the_new_list_goes_on_without_another_question(shop, monkeypatch):
    (shop.staging / NEW[2]).write_bytes(mp4(seconds=300))
    real = shop.storage.move_no_replace

    def fails(root, src, dst):
        if src.endswith(NEW[1]):
            raise PathError("NAS said no")
        real(root, src, dst)

    with monkeypatch.context() as m:
        m.setattr(shop.storage, "move_no_replace", fails)
        out = await asked(shop, await show(shop))
    assert out["result"] == "incomplete" and out["not_changed"] == ["S01E06"] and [h["episode"] for h in out["held_back"]] == ["S01E07"]
    plan = await show(shop, files=NEW[1:])
    assert plan["held_back"] == ["S01E07"]  # still
    assert [e["episode"] for e in (await asked(shop, plan))["exchanged"]] == ["S01E06"]
    assert (await ingested(shop))["status"] == "done"


async def test_one_that_stopped_half_way_keeps_what_allowed_it(shop, monkeypatch):
    (shop.staging / NEW[0]).write_bytes(mp4(seconds=300))
    await stop_half_way(shop, monkeypatch, NEW[0])
    out = await asked(shop, await show(shop, files=NEW[:1]))  # the user said yes to it before, and the library is without it now
    [one] = shop.audit_events()[-1]["episodes"]
    assert out["result"] == "done" and one["allowed_by"] == "approved" and "shorter" in one["doubts"][0]


async def test_a_run_an_older_version_began(shop):
    """Its record does not say what the user said; that version took nothing but a yes to the list."""
    await exchange(shop, files=NEW[:1])
    rep = {k: v for k, v in shop.jobs.get(shop.jid)["replace"].items() if not k.startswith("user_") and k not in ("held_back", "refused", "not_asked_for")}
    swaps = [{k: v for k, v in s.items() if k not in ("allowed_by", "doubts", "state")} for s in rep["swaps"]]
    shop.jobs.update(shop.jid, status="organizing", replace={**rep, "status": "running", "running": NEW[:1], "swaps": swaps})
    await shop.r.resume()
    await shop.r.wait_idle()
    line = shop.audit_events()[-1]
    assert line["trigger"] == "restart" and line["outcome"] == "done" and line["user_confirmed"] is True and "user_asked" not in line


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
    assert out["refused"] and everything(env) == before
    assert ("plan_id" in out) is (not out["undo"] and out["possible"] > 0)  # only what is put back has to be complete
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
    ("Season 2/第05集.mp4", {}, "does not hold S02E05"),  # M-1084: the folder says which one to look for
    ("Season 2/第05集.mp4", {"season": 1}, "says season 2, not S01E05"),
    ("Season 2/finale.mp4", {"episode_overrides": {"Season 2/finale.mp4": "S01E05"}}, "says season 2"),
    # review R2 #1: one source being right does not make up for another one that says something else
    ("Season 2/Show S01E05.mp4", {}, "says season 2, not S01E05"),
    ("Season 1/Show S02E05.mp4", {"episode_overrides": {"Season 1/Show S02E05.mp4": "S01E05"}}, "says season 2"),
    ("Season 2/Season 1/第05集.mp4", {}, "says season 2"),
    ("第二季 第05集.mp4", {}, "does not hold S02E05"),
    ("第二季 第05集.mp4", {"season": 1}, "says season 2"),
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
    for name in ("S1/finale.mp4", "S1/05 final 4K.mp4"):  # nobody but the caller says so: the user has to
        (shop.staging / name).write_bytes(better())
        plan = await show(shop, files=[name], episode_overrides={name: "S01E05"})
        [doubt] = plan["episodes"][0]["doubts"]
        assert plan["held_back"] == ["S01E05"] and "nothing in its name says which episode" in doubt


@pytest.mark.parametrize("name", ["第06集.mp4", "06.mp4", "第1-3季/第06集.mp4", "全集/第06集.mp4", "extras/Show EP06.mp4"])
async def test_a_season_nobody_states_waits_for_the_users_word(shop, name):
    """Review R1 #1: it may be episode 6 of season 2, which the library holds as well."""
    put(shop, f"{FOLDER}/Season 02/Show S02E06.mkv", mkv(data=26))
    (shop.staging / name).parent.mkdir(exist_ok=True)
    (shop.staging / name).write_bytes(better(6))
    before = everything(shop)
    for kw in ({}, {"season": 1}, {"episode_overrides": {name: "S01E06"}}):  # what the caller says is no evidence either
        plan = await show(shop, files=[name], **kw)
        doubt = plan["episodes"][0]["doubts"][0]
        assert plan["held_back"] == ["S01E06"] and "which season it is" in doubt
        with pytest.raises(MediaMCPError, match="user's own word"):
            await asked(shop, plan)
    assert everything(shop) == before
    plan = await show(shop, files=[name], season=2)  # the user said which one it is
    assert plan["held_back"] == ["S02E06"] and (await yes(shop, plan))["result"] == "done"
    assert f"{FOLDER}/06.mkv" in library(shop) and f"{FOLDER}/Season 02/Show S02E06.mkv" not in library(shop)


@pytest.mark.parametrize("fields, doubt", [
    ({"target": {"season": 1}}, ""), ({"candidate": {"title": "[Group] Show 第一季 4K"}}, ""), ({"candidate": {"title": "Show S01 2160p"}}, ""),
    ({"candidate": {"title": "Show 4K"}}, "which season it is"), ({"candidate": {"title": "Show S01 S02 4K"}}, "which season it is"),
    ({"candidate": {"title": "Show S01-03 4K"}}, "which season it is"), ({"candidate": {"title": "Show Season 1-3 4K"}}, "which season it is"),
    ({"candidate": {"title": "Show S01-1080p"}}, ""),
    ({"target": {"season": 1}, "candidate": {"title": "Show S02 4K"}}, "says season 2, not S01E06"),
    # review R3 #2: several seasons prove nothing about one file, and still they say that it is not season 1
    ({"target": {"season": 1}, "candidate": {"title": "Show S02 - S03"}}, "says season 2, 3, not S01E06"),
    ({"target": {"season": 1}, "candidate": {"title": "Show 第2-3季"}}, "says season 2, 3, not S01E06"),
    ({"target": {"season": 1}, "candidate": {"title": "Show Seasons 2 & 3"}}, "says several seasons, not S01E06"),
    ({"target": {"season": 1}, "candidate": {"title": "Show S01-S03"}}, ""),
])
async def test_the_job_may_say_which_season_it_is(shop, fields, doubt):
    (shop.staging / "第06集.mp4").write_bytes(better(6))
    shop.jobs.update(shop.jid, **fields)
    [one] = (await show(shop, files=["第06集.mp4"]))["episodes"]
    assert (doubt in one["doubts"][-1]) if doubt else "doubts" not in one


@pytest.mark.parametrize("name", ["第2-3季/第06集.mp4", "S02-S03/第06集.mp4", "第2-3季 第06集.mp4"])
async def test_a_name_or_folder_of_other_seasons_cannot_be_approved(shop, name):
    """Review R4 #1: the user's word is for a doubt about the quality, not for another season."""
    (shop.staging / name).parent.mkdir(exist_ok=True)
    (shop.staging / name).write_bytes(better(6))
    shop.jobs.update(shop.jid, target={"season": 1})
    before, plan = everything(shop), await show(shop, files=[name, NEW[0]])
    assert plan["held_back"] == [] and "says season 2, not S01E06" in {e["file"]: e for e in plan["episodes"]}[name]["refused"]
    with pytest.raises(MediaMCPError, match="S01E06: its name or folder says season 2"):
        await shop.r.replace(shop.jid, caller=MOUSE, plan_id=plan["plan_id"], user_approved_episodes=["S01E06"])
    assert everything(shop) == before
    out = await shop.r.replace(shop.jid, caller=MOUSE, plan_id=plan["plan_id"], user_asked=True, user_approved_episodes=["S01E06"])
    assert [e["episode"] for e in out["exchanged"]] == ["S01E05"] and [r["episode"] for r in out["refused"]] == ["S01E06"]
    assert f"{FOLDER}/06.mkv" in library(shop)


@pytest.mark.parametrize("name, several", [
    ("EP03-05", True), ("EP03-05v2", True), ("Show S01E03 - 05", True), ("S01E03 - 05 [1080p]", True), ("S01E03~05", True), ("1x03-05", True),
    ("EP03+04", True), ("EP03 to 05", True), ("EP03－０５", True), ("[Group][Show][03-05][1080p]", True), ("03-05", True), ("第03-05集", True),
    ("第03集至05集", True), ("第1至第3集", True), ("第三至第五集", True), ("第03集-五集", True), ("第03集至大结局", True), ("Show 合集", True),
    ("Show 合集 1-24", True), ("EP05", False), ("EP05v2", False), ("Show - 05", False), ("Show 01 - 03", False), ("Show Season 1 - 3", False),
    ("Show S01E05 - 12 Monkeys", False), ("第05集 4K", False), ("S01E05-10bit", False), ("S01E05-1080p", False), ("S01E05-2019", False),
    ("S01E05 (1-2)", False), ("第1-3季 第05集", False), ("Show全集 第05集", False), ("[05][12]", False), ("EP05-03", False), ("11-22-63", False),
])
def test_what_says_that_it_holds_several_episodes(name, several):
    assert names_several_episodes(f"S1/{name}.mkv") is several


@pytest.mark.parametrize("name", ["Season 1/EP03-05.mp4", "Season 1/EP03-05v2.mp4", "Season 1/Show S01E03 - 05.mp4", "Season 1/第03-05集.mp4"])
async def test_a_file_of_several_episodes_cannot_be_approved(shop, name):
    """Review R5: the user's word does not make a compilation one episode; the others are exchanged."""
    put(shop, f"{FOLDER}/Season 01/Show S01E03.mkv", mkv(data=3))
    (shop.staging / "Season 1").mkdir()
    (shop.staging / name).write_bytes(mp4(seconds=4000))
    before = everything(shop)
    plan = await show(shop, files=[name, NEW[0]], episode_overrides={name: "S01E03"})
    assert plan["held_back"] == [] and "several episodes" in {e["file"]: e for e in plan["episodes"]}[name]["refused"]
    with pytest.raises(MediaMCPError, match="S01E03: its name says that it holds several episodes"):
        await shop.r.replace(shop.jid, caller=MOUSE, plan_id=plan["plan_id"], user_approved_episodes=["S01E03"])
    assert everything(shop) == before
    out = await shop.r.replace(shop.jid, caller=MOUSE, plan_id=plan["plan_id"], user_asked=True, user_approved_episodes=["S01E03"])
    assert [e["episode"] for e in out["exchanged"]] == ["S01E05"] and [r["episode"] for r in out["refused"]] == ["S01E03"]
    assert f"{FOLDER}/Season 01/Show S01E03.mkv" in library(shop)


async def test_a_library_file_of_several_episodes_stays(shop):
    """The other episodes in it would be missing afterwards."""
    put(shop, f"{FOLDER}/Season 01/EP08-10.mkv", mkv(data=8))
    (shop.staging / "S1" / "第08集.mp4").write_bytes(better(8))
    assert "several episodes" in (await refused(shop, files=["S1/第08集.mp4"]))["S1/第08集.mp4"]


async def test_the_specials_of_a_pack_are_no_other_season(shop):
    put(shop, f"{FOLDER}/Season 00/Show S00E01.mkv", mkv())
    (shop.staging / "第1-3季" / "Specials").mkdir(parents=True)
    (shop.staging / "第1-3季" / "Specials" / "EP01.mp4").write_bytes(better())
    plan = await show(shop, files=["第1-3季"], season=0)
    assert plan["held_back"] == [] and plan["refused_count"] == 0 and (await asked(shop, plan))["exchanged"][0]["episode"] == "S00E01"


@pytest.mark.parametrize("text, season", [
    ("Season 1", 1), ("season_01", 1), ("S1", 1), ("第一季", 1), ("第 2 季 4K", 2), ("Show S01 2160p HDR10 DDP5.1 10-bit x265", 1), ("2nd Season", 2),
    ("[Group] Show 第二季 [01-12][1080p]", 2), ("Show (2019) Season 1", 1), ("第一季 全12集", 1), ("第一季 1-12集", 1), ("S02 EP01-12", 2),
    ("第一序列 第二季", 2), ("Specials", 0), ("Season 1 S01", 1),
    ("Season 1 - 3", None), ("Season 1 – 3", None), ("Season 1—3", None), ("Season 1 ~ 3", None), ("Season １－３", None), ("Season 1 to 3", None),
    ("Season 1 bis 3", None), ("Season 1, 2, 3", None), ("Season 1 & 2", None), ("S01.02.03", None), ("S01 02", None), ("S1+2", None),
    ("Season 1 (2-3)", None), ("Season 1 [01-03]", None), ("第1季至3季", None), ("第一季到三季", None), ("第一至第三季", None), ("第1-第3季", None), ("第1、第2季", None),
    ("Season 1 - 3v2", None), ("S01-3rd", None), ("Season 1 to Three", None), ("第一季 至 三", None), ("三体 第一季 60帧", 1),
    ("1st-3rd Season", None), ("Season 1 - Season 3", None), ("第1-3季", None), ("Show 2 S01", None), ("Show", None),
])
def test_what_states_one_season_beyond_doubt(text, season):
    """Review R2 #1: whatever could be a range is no evidence."""
    assert in_library.only_season(text) == season


@pytest.mark.parametrize("name, sure", [
    ("Show S01E05", True), ("Show 2 1x05", True), ("第05集 4K", True), ("第二季 第05集", True), ("Show S2 EP05", True), ("[Group][Show S2][05][1080p]", True),
    ("05", True), ("Show.S01E05.2160p.WEB-DL.DDP5.1.H.265.10-bit-GRP", True), ("Show S01E05 60 fps", True), ("12 Monkeys S01E05", True),
    ("Show Season 1 - 3", False), ("Show S2 - 05", False), ("Show 01 - 03", False), ("Show", False),
    # M-1084
    ("Show - 05", True), ("[Group] Show NF - 166 [4K]", True), ("Show (2019) - 05 [1080p]", True), ("三体 - 05", True), ("Show - 05 - Title", True),
    ("Show 2001 - 05", False), ("Show 2 - 05", False), ("第一季 - 03", False), ("Show Season One - 3", False), ("Show II - 05", False), ("Show 三 - 05", False),
    ("Show One - 05", False), ("Show - 05 [08]", False), ("Show - 05 to 08", False), ("Show - 05.5", False), ("Show 合集 - 05", False), (" - 05", False),
    ("01 4K", True), ("001.2160p", True), ("05[1080p][HEVC]", True), ("05_4K HDR 60帧", True), ("05v2 4K", True), ("05 4K 高码率", True),
    ("05 final 4K", False), ("05 06 4K", False), ("05-06 4K", False), ("05.5 4K", False), ("05 4K 合集", False), ("05 2019", False), ("4K", False), ("05 + 4K", False),
    ("EP01-03", False), ("EP01 to 03", False), ("S01E01 - 03", False), ("S01E01~03", False), ("第01集至03集", False), ("第1至第3集", False),
    ("Season 1 - 3 第05集", False), ("[01][03]", False),
    # review R4 #2: what is left has to be known to be something else, however it is written
    ("EP03-05v2", False), ("EP03v2", False), ("S01E03-5th", False), ("S01E03_05end", False), ("第03集-五集", False), ("第03集至大结局", False),
    ("第三至第05集", False), ("EP03 to Five", False), ("EP03-END", False), ("EP03－０５", False), ("EP03-Ⅴ", False), ("EP2001-2003", False),
    ("第05集 合集", False), ("Show S01E05 Complete", False),
    ("第12集 END", True), ("三体 第05集", True), ("Show (2019) 第05集 2160p HDR10+ 60帧", True), ("Show S01E05 - Title", True),
    ("[Group] Show [05v2][AV1][ABCD1234]", True), ("Show S01E05 2019 1920x1080 E-AC-3", True),
])
def test_what_states_one_episode_beyond_doubt(name, sure):
    """Review R3 #1: a bare " - 3" may as well end a range."""
    assert (without_episode(f"{name}.mkv") is not None) is sure


@pytest.mark.parametrize("text, seasons", [
    ("Show S02 - S03", {2, 3}), ("Show S01-S03", {1, 2, 3}), ("第1-3季", {1, 2, 3}), ("第1季至第3季", {1, 2, 3}), ("Show S02", {2}), ("第二季", {2}),
    ("Specials", {0}), ("Show 全三季", set()), ("Seasons 2-3", set()), ("Show 4K", None), ("全集", None), ("第05集", None), ("", None),
])
def test_the_seasons_a_text_names(text, seasons):
    assert in_library.named_seasons(text) == seasons


@pytest.mark.parametrize("name", ["Show Season 1 - 3.mp4", "Season 1/Show Season 1 - 3.mp4", "Season 1/Show - 03.mp4", "Season 1/EP03v2.mp4",
                                  "Season 1/Show S01E03 - 12 Monkeys.mp4"])
@pytest.mark.parametrize("fields", [{}, {"target": {"season": 1}, "candidate": {"title": "Show S01"}}])
async def test_a_name_that_may_mean_several_waits_for_the_users_word(shop, name, fields):
    """Review R3 #1: better and longer, as a compilation is, and episode 3 is in the library."""
    put(shop, f"{FOLDER}/Season 01/Show S01E03.mkv", mkv(data=3))
    (shop.staging / name).parent.mkdir(exist_ok=True)
    (shop.staging / name).write_bytes(mp4(seconds=4000))
    shop.jobs.update(shop.jid, **fields)
    before, plan = everything(shop), await show(shop, files=[name])
    assert plan["held_back"] == ["S01E03"] and "more than one way" in plan["episodes"][0]["doubts"][0]
    with pytest.raises(MediaMCPError, match="user's own word"):
        await asked(shop, plan)
    assert everything(shop) == before


# ---- M-1084: what a Quark transfer brings along ----


def saved(shop, name, *, size=6, **fields):
    """The job of the shop as a transfer that brought this file."""
    (shop.staging / name).parent.mkdir(parents=True, exist_ok=True)
    (shop.staging / name).write_bytes(better(size))
    shop.jobs.update(shop.jid, **fields)


@pytest.mark.parametrize("name", ["Show (2019)/001-100/006.mkv", "06 4K.mp4", "Show NF - 06 [4K].mkv", "[Group] Show - 06 [2160p].mkv"])
async def test_a_file_without_a_season_is_exchanged_when_the_transfer_was_saved_for_it(shop, name):
    saved(shop, name)
    plan = await show(shop, files=[name])
    assert plan["held_back"] == ["S01E06"] and [d for d in plan["episodes"][0]["doubts"] if "which season it is" not in d] == []
    shop.jobs.update(shop.jid, target={"season": 1})
    plan = await show(shop, files=[name])
    assert plan["held_back"] == [] and "doubts" not in plan["episodes"][0]
    out = await asked(shop, plan)
    assert out["result"] == "done" and [e["episode"] for e in out["exchanged"]] == ["S01E06"]
    assert (await ingested(shop))["status"] == "done"
    assert (await exchange(shop, undo=True))["result"] == "done" and f"{FOLDER}/06.mkv" in library(shop)


async def test_the_folder_with_a_copy_number(shop):
    """`S02(3)/01 4K.mp4`: the folder may mean something else by its 3, so it needs the season from elsewhere."""
    name = "S02(3)/01 4K.mp4"
    put(shop, f"{FOLDER}/Season 02/Show S02E01.mkv", mkv(data=21))
    saved(shop, name)
    assert "says season 2, not S01E01" in (await refused(shop, files=[name]))[name]
    plan = await show(shop, files=[name], season=2)
    assert plan["held_back"] == ["S02E01"] and "which season it is" in plan["episodes"][0]["doubts"][0]
    for fields in ({"target": {"season": 2}, "candidate": None}, {"target": None, "candidate": {"title": "Show 第二季 4K"}}):
        shop.jobs.update(shop.jid, **fields)
        assert (await show(shop, files=[name], season=2))["held_back"] == []


@pytest.mark.parametrize("above, held, why", [
    (["Show 第一季"], [], ""), (["Show", "Season 1"], [], ""), (["Show 第1-3季"], ["S01E06"], "which season it is"), (["Show"], ["S01E06"], "which season it is"),
    (["Show 第二季"], [], "does not hold S02E06"), (["Season 2", "4K"], [], "does not hold S02E06"),
])
async def test_the_folders_of_the_share_above_the_files_count_like_their_own(shop, above, held, why):
    saved(shop, "06.mp4", quark={"share_path": above})
    plan = await show(shop, files=["06.mp4"])
    [one] = plan["episodes"]
    assert plan["held_back"] == held and why in "; ".join([one.get("refused", ""), *one.get("doubts", [])])
    assert ("plan_id" in plan) is not ("S02E06" in why) and ("doubts" in one) is bool(held)


@pytest.mark.parametrize("name, fields, doubt", [
    # only one source, and it is the caller's: nothing may hint at another season
    ("Show 2/06.mp4", {}, "'Show 2' may mean season 2"), ("Show II (2019)/06.mp4", {}, "may mean season 2"),
    ("06.mp4", {"candidate": {"title": "剧名3 4K 全集"}}, "may mean season 3"), ("06.mp4", {"candidate": {"title": "剧名 更新至6集 4K"}}, ""),
    ("06.mp4", {"candidate": {"title": "剧名 第二部 4K"}}, "may mean season 2"),
    ("06.mp4", {"candidate": {"title": "Show S02 4K"}}, "says season 2, not S01E06"),
    ("Show 2/06.mp4", {"candidate": {"title": "Show S01"}}, ""),
    # numbers that begin again
    ("Show Part 2/06.mp4", {}, "'Part', where numbers may begin again"), ("Show 第二部/001-100/06.mp4", {}, "'第二部'"), ("番外/4K/06.mp4", {}, "'番外'"),
    ("Show OVA - 06.mp4", {}, "'OVA'"), ("Show Part 2/S01E06.mp4", {}, ""),
    # review R1 #2: a folder in between does not hide it
    ("Season 1/OVA/Group A/06 4K.mp4", {}, "'OVA'"), ("OVA/Season 1/06.mp4", {}, "'OVA'"), ("番外/Show/Group/4K/06.mp4", {}, "'番外'"),
    ("Season 1+OVA/Group A/06.mp4", {}, "'OVA'"), ("Show 全集+番外/Show/06.mp4", {}, "'番外'"), ("Show 全集+番外/第一季/06.mp4", {}, ""),
    ("06.mp4", {"quark": {"share_path": ["Show OVA", "Group A"]}}, "'OVA'"),
    ("06.mp4", {"candidate": {"title": "Show OVA 4K"}}, "'OVA'"), ("第一季/06.mp4", {"candidate": {"title": "剧名 全集+番外 4K"}}, ""),
    # review R2 #2: what is in a pack does not say which part of it this file is
    ("06 4K.mp4", {"candidate": {"title": "Show S01 + OVA"}}, "'OVA'"), ("06.mp4", {"candidate": {"title": "剧名 全集+番外 4K"}}, "'番外'"),
    ("Group/06.mp4", {"candidate": {"title": "Show S01+Movies"}}, "'Movies'"), ("剧场版/06.mp4", {}, "'剧场版'"),
    ("06.mp4", {"candidate": {"title": "Show 第一季 第一部"}}, "'第一部'"), ("06.mp4", {"candidate": {"title": "剧名 第一部"}}, ""),
    # review R2 #1: several titles are no range
    ("06.mp4", {"quark": {"titles": ["Show S02", "Show S01"]}, "candidate": {"title": "Show S01 / Show S02"}}, "says season 2, not S01E06"),
    ("06.mp4", {"quark": {"titles": ["Show OVA", "Show S01"]}, "candidate": {"title": "Show S01"}}, "'OVA'"),
])
async def test_what_speaks_against_the_season_the_job_was_started_for(shop, name, fields, doubt):
    saved(shop, name, target={"season": 1}, **fields)
    [one] = (await show(shop, files=[name]))["episodes"]
    assert (doubt in "; ".join(one["doubts"])) if doubt else "doubts" not in one


async def test_the_same_number_of_another_season_is_not_taken(shop):
    """The library has only season 1, the numbers are the same and the duration nearly: what came is season 2."""
    before = None
    for fields, call in (({}, {}), ({}, {"season": 1}), ({"candidate": {"title": "Show 4K", "query": "Show S01"}}, {}),
                         ({"target": {"season": 2}, "candidate": {"title": "Show 4K"}}, {"season": 1})):
        saved(shop, "06 4K.mp4", **fields)
        before = before or everything(shop)
        plan = await show(shop, files=["06 4K.mp4"], **call)
        assert plan["held_back"] == ["S01E06"], fields
        with pytest.raises(MediaMCPError, match="user's own word"):
            await asked(shop, plan)
    assert "the library does not hold S02E06" in (await refused(shop, files=["06 4K.mp4"]))["06 4K.mp4"]  # the job says 2
    assert everything(shop) == before


async def test_the_title_and_the_season_of_the_job_disagree(shop):
    put(shop, f"{FOLDER}/Season 02/Show S02E06.mkv", mkv(data=26))
    saved(shop, "06.mp4", target={"season": 1}, candidate={"title": "Show S02 4K"})
    for season, doubt in ((None, "says season 2, not S01E06"), (2, "the job was started for season 1, not S02E06")):
        plan = await show(shop, files=["06.mp4"], season=season)
        assert len(plan["held_back"]) == 1 and [doubt in d for d in plan["episodes"][0]["doubts"]] == [True]
    # a file that says it itself needs no default
    saved(shop, "Season 2/06.mp4")
    assert (await show(shop, files=["Season 2/06.mp4"], season=2))["held_back"] == []


@pytest.mark.parametrize("name, fields", [
    ("06.mp4", {"quark": {"share_path": ["Show", "Season 2"]}}), ("Season 2/06.mp4", {}), ("第二季 第06集.mp4", {}), ("06.mp4", {"candidate": {"title": "Show 第二季 4K"}}),
    ("06.mp4", {"quark": {"share_path": ["Show"], "season": 2}}), ("Season 2/06.mp4", {"candidate": {"title": "Show S02"}}),
])
async def test_the_season_that_is_stated_is_the_one_looked_for(shop, name, fields):
    """Review R1 #1: nobody passes a season, and the library holds episode 6 of both."""
    put(shop, f"{FOLDER}/Season 02/Show S02E06.mkv", mkv(data=26))
    saved(shop, name, **fields)
    plan = await show(shop, files=[name])
    assert plan["held_back"] == [] and [e["episode"] for e in plan["episodes"]] == ["S02E06"]
    assert [e["episode"] for e in (await asked(shop, plan))["exchanged"]] == ["S02E06"]
    assert f"{FOLDER}/06.mkv" in library(shop) and f"{FOLDER}/Season 02/Show S02E06.mkv" not in library(shop)


@pytest.mark.parametrize("name, fields, code", [
    ("06.mp4", {"candidate": {"title": "Show S01"}, "quark": {"share_path": ["OVA"]}}, "S01E06"),
    ("06.mp4", {"candidate": {"title": "Show S01 OVA"}}, "S01E06"), ("Season 1/OVA/06.mp4", {}, "S01E06"), ("Season 1/Part 2/EP06.mp4", {}, "S01E06"),
    ("Show 2/06.mp4", {"target": {"season": 1}}, "S01E06"), ("06.mp4", {"candidate": {"title": "Show S02"}, "quark": {"season": 1}}, "S02E06"),
    ("06.mp4", {"candidate": {"title": "Show S01"}, "quark": {"titles": ["Show S01", "Show OVA"]}}, "S01E06"),
    # it asks as well
    ("06.mp4", {"quark": {"share_path": ["OVA"], "season": 1}}, ""), ("06.mp4", {"candidate": {"title": "Show S01 + OVA"}}, ""),
    ("06 4K.mp4", {"candidate": {"title": "Show S01 OVA"}}, ""), ("Show OVA - 06.mp4", {"candidate": {"title": "Show S01"}}, ""), ("06.mp4", {"candidate": {"title": "Show S01 / Show S02"}, "quark": {"season": 1}}, ""),
    ("film.mp4", {"candidate": {"title": "Show S01 + OVA"}}, ""),
    # or nothing speaks against it
    ("06.mp4", {"candidate": {"title": "Show S01"}, "quark": {"share_path": ["Show"], "season": 1}}, ""), ("Season 1/06.mp4", {}, ""), ("S01E06.mp4", {}, ""),
])
def test_what_an_older_version_would_exchange_without_asking(name, fields, code):
    """Review R2 #3, by the rules of a419aa5."""
    why = older_version_takes(fields, name)
    assert (f"{name} for {code}, but " in why) if code else why == ""


@pytest.mark.parametrize("name, fields, why", [
    ("Season 2/06.mp4", {"candidate": {"title": "Show S03"}}, "says season 2, not S01E06"),
    ("06.mp4", {"quark": {"share_path": ["Season 2"], "season": 1}}, "says season 2, not S01E06"),
    ("Season 2/06.mp4", {"quark": {"season": 1}}, "says season 2, not S01E06"),
])
async def test_seasons_that_disagree_choose_none(shop, name, fields, why):
    put(shop, f"{FOLDER}/Season 02/Show S02E06.mkv", mkv(data=26))
    saved(shop, name, **fields)
    assert why in (await refused(shop, files=[name]))[name]


async def test_a_folder_of_the_share_and_the_season_it_was_saved_for_disagree(shop):
    put(shop, f"{FOLDER}/Season 02/Show S02E06.mkv", mkv(data=26))
    for name, above, held in (("06.mp4", ["Season 2"], ["S02E06"]), ("Season 2/06.mp4", ["Show"], [])):  # the second one only has another default
        saved(shop, name, quark={"share_path": above, "season": 1})
        assert (await show(shop, files=[name], season=2))["held_back"] == held


@pytest.mark.parametrize("seconds, held", [(1900, False), (2000, True)])
@pytest.mark.parametrize("name, sure", [("Show - 06.mp4", False), ("06 4K.mp4", False), ("06.mp4", True), ("Show EP06.mp4", True)])
async def test_a_much_longer_file_with_a_loose_number(shop, name, sure, seconds, held):
    saved(shop, name, target={"season": 1})
    (shop.staging / name).write_bytes(mp4(seconds=seconds))
    assert (await show(shop, files=[name]))["held_back"] == (["S01E06"] if held and not sure else [])


@pytest.mark.parametrize("text, n", [
    ("Show 2", 2), ("剧名3 (2023) [4K]", 3), ("Show III", 3), ("Show.2.2160p", 2), ("剧名 第二部 4K", 2), ("第3部", 3), ("Show", None), ("Show 4K", None), ("Show 12", None), ("001-100", None),
    ("Show 全8集", None), ("Show 1-8", None), ("Show DDP5.1 H.265 10bit", None), ("Show S02", None), ("VIP Show", None),
])
def test_what_looks_like_a_sequel(text, n):
    assert in_library.sequel_number(text) == n


async def test_a_folder_of_several_seasons_says_nothing_about_a_file(shop):
    for folder in ("Season 1-3", "S01-03", "Season 1 - 3", "Show S01 to 03", "第1季至3季"):  # read as season 1 everywhere else
        (shop.staging / folder).mkdir()
        (shop.staging / folder / "第06集.mp4").write_bytes(better(6))
        [one] = (await show(shop, files=[f"{folder}/第06集.mp4"]))["episodes"]
        assert "which season it is" in one["doubts"][0]


# ---- one name in `files` does not stop the others (review R1 #2) ----


async def test_a_file_that_is_not_there_keeps_no_other_one_back(shop):
    (shop.staging / "S1" / "note.txt").write_bytes(b"x")
    (shop.staging / "S1" / "第05集 4K.ass").write_bytes(b"x")
    names = [NEW[0], "S1/第05集 4K.ass", "S1/第66集.mp4", "S1/note.txt", NEW[2]]
    plan = await show(shop, files=names)
    why = {e["file"]: e.get("refused", "") for e in plan["episodes"]}
    assert set(why) == {NEW[0], NEW[2], "S1/第66集.mp4", "S1/note.txt"}  # the subtitle goes with its video
    assert "not in the job's folder" in why["S1/第66集.mp4"] and "no video" in why["S1/note.txt"] and NEW[0] in plan["in_the_folder"]
    out = await asked(shop, plan)
    assert [e["episode"] for e in out["exchanged"]] == ["S01E05", "S01E07"]
    assert [r["file"] for r in out["refused"]] == ["S1/第66集.mp4", "S1/note.txt"]
    out = await show(shop, files=["S1/第66集.mp4"])
    assert "plan_id" not in out and out["refused_count"] == 1


async def test_the_list_of_before_a_failure_can_be_used_again(shop, monkeypatch):
    real = shop.storage.move_no_replace

    def fails(root, src, dst):
        if src.endswith(NEW[1]):
            raise PathError("NAS said no")
        real(root, src, dst)

    with monkeypatch.context() as m:
        m.setattr(shop.storage, "move_no_replace", fails)
        out = await asked(shop, await show(shop, files=NEW))
    assert out["result"] == "incomplete" and out["retry_files"] == NEW[1:] and "files=<retry_files>" in out["next"]
    plan = await show(shop, files=NEW)
    assert plan["already_exchanged"] == [{"episode": "S01E05", "file": NEW[0]}]
    assert [e["file"] for e in plan["episodes"]] == NEW[1:] and plan["refused_count"] == 0
    assert [e["episode"] for e in (await asked(shop, plan))["exchanged"]] == ["S01E06", "S01E07"]
    plan = await show(shop, files=NEW)  # nothing is left at all
    assert "plan_id" not in plan and len(plan["already_exchanged"]) == 3 and "already_exchanged" in plan["next"]


async def test_a_file_that_was_organized_says_so(shop):
    os.remove(shop.vs / "Anime" / FOLDER / "07.mkv")
    await shop.pipeline.organize(shop.jid, caller=MOUSE, files=[NEW[2]], **SHOW)
    plan = await show(shop, files=NEW)
    assert plan["possible"] == 2 and "media_organize placed it as" in plan["episodes"][-1]["refused"]


async def test_putting_back_goes_on_with_what_is_left(shop, monkeypatch):
    before = everything(shop)
    await exchange(shop)
    real = shop.storage.move_no_replace

    def fails(root, src, dst):
        if dst.endswith(NEW[1]):
            raise PathError("NAS said no")
        real(root, src, dst)

    with monkeypatch.context() as m:
        m.setattr(shop.storage, "move_no_replace", fails)
        out = await exchange(shop, undo=True)
    assert out["result"] == "incomplete" and out["retry_files"] == NEW[1:] and "undo=true and files=<retry_files>" in out["next"]
    assert (await exchange(shop, undo=True, files=out["retry_files"]))["result"] == "done" and everything(shop) == before


@pytest.mark.parametrize("fields, value, why", [
    ({}, "season one", "must look like S01E02"),
    ({"target": {"title": "Show", "year": 2019, "episodes": {NEW[1]: "S01E06"}}}, "S01E07", "cannot renumber it"),
])
async def test_a_wrong_number_for_one_file_keeps_no_other_one_back(shop, fields, value, why):
    shop.jobs.update(shop.jid, **fields)
    plan = await show(shop, episode_overrides={NEW[1]: value})
    assert [e["file"] for e in plan["episodes"] if why in e.get("refused", "")] == [NEW[1]]
    assert [e["episode"] for e in (await asked(shop, plan))["exchanged"]] == ["S01E05", "S01E07"]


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
    first, second, third = (e["doubts"] for e in plan["episodes"])
    assert any("0:16:40 shorter" in w and "0:05:00 instead of 0:21:40" in w for w in first) and any("lower resolution" in w for w in first)
    assert any("cut off" in w for w in second)
    assert any("没查到" in w for w in third)
    assert plan["episodes"][2]["new"]["resolution"] == "2160p" and plan["episodes"][2]["new"]["resolution_from"] == "name"
    assert plan["episodes"][2]["new"]["duration"] == "没查到" and plan["episodes"][2]["old"][0]["duration"] == "0:25:00"  # from Jellyfin
    assert plan["episodes"][2]["old"][0]["resolution"] == "没查到" and plan["held_back"] == ["S01E05", "S01E06", "S01E07"]


async def test_no_warning_without_a_reason(shop):
    (shop.staging / NEW[0]).write_bytes(mp4(seconds=1290))
    assert not {"warnings", "doubts"} & set((await show(shop, files=NEW[:1]))["episodes"][0])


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
