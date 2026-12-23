"""M-1029: before organizing the agent sees what the library already holds of each episode, and it can organize only the files
it names. No rule about duplicates: what is there already is reported, never a reason to refuse, skip or replace."""

import os

import pytest
from s4_fakes import JF_VS, LIB_IDS
from test_multi_season_and_versions import library, quark_job
from test_pipeline import MAGNET, MOUSE, Env, env  # noqa: F401 (env: fixture)
from test_quark_transfer import _failed_cleanup, cleanup_events, env as quark_env  # noqa: F401 (fixture)

from media_mcp import in_library, rollback_check
from media_mcp.errors import BackendError, ConflictError, MediaMCPError, PathError
from media_mcp.guards import live_duplicate, duplicate_refusal
from media_mcp.in_library import library_numbers
from media_mcp.jobs import JobStore
from media_mcp.naming import episode_numbers, subtitles_of
from media_mcp.pipeline import Pipeline
from media_mcp.storage import Storage

SHOW = {"title": "Show", "year": 2019}
SEASON = "Show (2019)/Season 02"
PACK = ["S2/第07集 4K.mp4", "S2/第08集 4K.mp4", "S2/第09集 4K.mp4"]


def in_lib(env, *names, season=SEASON, size=7):  # noqa: F811
    for name in names:
        path = env.vs / "Anime" / season / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"o" * size)


async def organize(env, jid, **kw):  # noqa: F811
    return await env.pipeline.organize(jid, caller=MOUSE, **{**SHOW, "season": 2, **kw})


async def dry(env, jid, **kw):  # noqa: F811
    out = await organize(env, jid, dry_run=True, **kw)
    return out, {f["file"]: f for f in out["files"]}


async def ingested(env, jid):  # noqa: F811
    await env.pipeline.ingest(jid, caller=MOUSE)
    await env.pipeline.wait_idle()
    return env.jobs.get(jid)


# ---- what is certain goes into the library, the rest waits (M-1049) ----


async def test_only_what_is_certain_is_placed(env):  # noqa: F811
    unclear = "S2/花絮.mp4"
    jid, staging = quark_job(env, [*PACK[:2], unclear])
    out, files = await dry(env, jid)
    assert unclear in out["refused"] and files[unclear]["episode"] is None  # which one, and why
    assert [files[p]["episode"] for p in PACK[:2]] == ["S02E07", "S02E08"]
    out = await organize(env, jid, files=PACK[:2])
    assert out["plan"]["left_in_staging"] == [unclear] and (staging / unclear).is_file()
    assert library(env) == [f"{SEASON}/Show S02E07.mp4", f"{SEASON}/Show S02E08.mp4"]
    job = await ingested(env, jid)
    assert job["status"] == "done" and job["partial"]["left"] == [unclear]


async def test_a_film_in_a_download_whose_number_is_fixed_stays_and_the_episodes_are_placed(env):  # noqa: F811
    """Review R1: the film was numbered by its name before the download; renumbering it would refuse the episodes too."""
    film, special = "Show Movie - 03.mkv", "Show NCOP.mkv"
    env.aria2_fake.files = [("Show - 01.mkv", 10), ("Show - 02.mkv", 10), (film, 10), (special, 10)]
    out = await env.pipeline.download(source=MAGNET, type="anime", name="Show (2019)", dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    jid = out["job_id"]
    assert env.jobs.get(jid)["target"]["episodes"] == {
        "Show - 01.mkv": "S01E01", "Show - 02.mkv": "S01E02", film: "S01E03", special: None}
    certain = ["Show - 01.mkv", "Show - 02.mkv"]
    for chosen in (None, certain):
        with pytest.raises(ConflictError, match="cannot renumber"):
            await env.pipeline.organize(jid, caller=MOUSE, files=chosen, episode_overrides={film: "S00E01"})
    assert library(env) == []
    # as the text says: no override for the fixed one; one without a number can get season 0
    out = await env.pipeline.organize(jid, caller=MOUSE, files=[*certain, special], episode_overrides={special: "S00E01"})
    assert out["plan"]["left_in_staging"] == [film]
    assert library(env) == ["Show (2019)/Season 00/Show S00E01.mkv", "Show (2019)/Season 01/Show S01E01.mkv",
                            "Show (2019)/Season 01/Show S01E02.mkv"]


async def test_a_film_in_a_quark_transfer_can_get_season_0(env):  # noqa: F811
    film = "S2/剧场版 - 03.mp4"
    jid, _ = quark_job(env, [PACK[0], film])
    await organize(env, jid, episode_overrides={film: "S00E01"})
    assert library(env) == ["Show (2019)/Season 00/Show S00E01.mp4", f"{SEASON}/Show S02E07.mp4"]


async def test_a_resolution_only_the_search_result_states(env):  # noqa: F811
    """The files of a share are often just numbered; its title is then all there is to compare with the library."""
    in_lib(env, "Show S02E07.mkv")
    names = ["S2/第07集.mp4", "S2/第08集 1080P.mp4"]
    jid, _ = quark_job(env, names)
    env.jf_fake.refreshed, env.jf_fake.measured = [LIB_IDS["Anime"]], {"Show S02E07.mkv": (1920, 1080)}
    _, files = await dry(env, jid)
    assert "resolution" not in files[names[0]]  # a link the user gave: nothing states it
    env.jobs.update(jid, candidate={"title": "Show 全集 4K/60帧"})
    _, files = await dry(env, jid)
    assert (files[names[0]]["resolution"], files[names[0]]["resolution_from"]) == ("2160p", "search result")
    assert files[names[0]]["in_library"][0]["resolution"] == "1920x1080"
    assert (files[names[1]]["resolution"], files[names[1]]["resolution_from"]) == ("1080p", "name")


# ---- seeing what is there ----


async def test_the_same_episode_is_listed_whatever_its_extension(env):  # noqa: F811
    in_lib(env, "Show S02E07.mkv", "Show S02E09.mkv", "Show S02E09.srt")
    in_lib(env, "Show S01E08.mkv", season="Show (2019)/Season 01")  # another season
    jid, staging = quark_job(env, PACK)
    env.jf_fake.refreshed, env.jf_fake.measured = [LIB_IDS["Anime"]], {"Show S02E07.mkv": (3840, 1600)}
    out, files = await dry(env, jid)
    assert "refused" not in out and len(out["plan"]["moves"]) == 3
    assert [f["episode"] for f in out["files"]] == ["S02E07", "S02E08", "S02E09"]
    assert files[PACK[0]]["in_library"] == [{"file": f"VideoStation/Anime/{SEASON}/Show S02E07.mkv", "size": 7,
                                             "by_name": ["S02E07"], "by_jellyfin": ["S02E07"],
                                             "resolution": "3840x1600", "resolution_from": "jellyfin"}]
    assert files[PACK[0]]["resolution"] == "2160p" and files[PACK[0]]["resolution_from"] == "name"
    assert files[PACK[1]]["in_library"] == [] and "chosen" not in files[PACK[1]]
    assert [f["file"] for f in files[PACK[2]]["in_library"]] == [f"VideoStation/Anime/{SEASON}/Show S02E09.mkv"]
    assert "resolution" not in files[PACK[2]]["in_library"][0]  # neither Jellyfin nor the name says it
    assert out["library"]["checked"] is True and "jellyfin_note" not in out["library"] and "note" not in files[PACK[1]]
    assert out["library"]["folders"] == ["VideoStation/Anime/Show (2019)"]
    assert env.jobs.get(jid)["status"] == "downloaded" and (staging / PACK[0]).exists()


async def test_nothing_in_the_library(env):  # noqa: F811
    in_lib(env, "Show S02E08.mkv", season="Show (1999)/Season 02")
    jid, _ = quark_job(env, PACK)
    out, files = await dry(env, jid)
    assert all(f["in_library"] == [] for f in files.values())
    assert out["library"] == {"checked": True, "looked_for": "VideoStation/Anime/Show (2019)", "folders": [],
                              "other_year": ["VideoStation/Anime/Show (1999)"]}


@pytest.mark.parametrize("what", ["library", "folder", "slow"])
async def test_a_library_that_cannot_be_read_is_not_an_empty_one(env, monkeypatch, what):  # noqa: F811
    in_lib(env, "Show S02E08.mkv")
    jid, _ = quark_job(env, PACK)

    def fails(*a, **k):
        raise PermissionError(13, "denied")

    if what == "library":
        monkeypatch.setattr(env.storage, "folder_names", fails)
    elif what == "folder":
        monkeypatch.setattr(env.storage, "find_files", lambda root, path, *a: ([], f"{root}/{path} could not be read (EACCES)"))
    else:
        monkeypatch.setattr(in_library, "LOOK_TIMEOUT", 0)
    out, files = await dry(env, jid)
    assert out["library"]["checked"] is False and "没查到" in out["library"]["reason"]
    assert all(f["in_library"] is None for f in files.values()) and out["plan"]["moves"]
    monkeypatch.undo()
    assert (await organize(env, jid))["status"] == "organized"  # only a fact: the agent may organize all the same


async def test_what_was_found_before_the_library_became_unreadable_is_shown(env, monkeypatch):  # noqa: F811
    in_lib(env, "Show S02E08.mkv")
    jid, _ = quark_job(env, PACK)
    real = env.storage.find_files
    monkeypatch.setattr(env.storage, "find_files", lambda *a: (real(*a)[0], "stopped half way"))
    out, files = await dry(env, jid)
    assert out["library"]["checked"] is False and len(files[PACK[1]]["in_library"]) == 1
    assert files[PACK[0]]["in_library"] is None


async def test_jellyfin_not_answering_only_costs_the_resolution(env, monkeypatch):  # noqa: F811
    in_lib(env, "Show S02E08 1080p.mkv")
    jid, _ = quark_job(env, PACK)

    async def unavailable():
        raise BackendError("Jellyfin: HTTP 503")

    monkeypatch.setattr(env.pipeline._jellyfin, "libraries", unavailable)
    out, files = await dry(env, jid)
    assert files[PACK[1]]["in_library"][0]["resolution"] == "1080p"
    assert files[PACK[1]]["in_library"][0]["resolution_from"] == "name"
    assert "HTTP 503" in out["library"]["jellyfin_note"] and out["library"]["checked"] is True


async def test_the_dry_run_shows_the_facts_also_when_it_would_be_refused(env):  # noqa: F811
    in_lib(env, "Show S02E08.mp4", "Trailer.mkv")
    jid, _ = quark_job(env, [*PACK, "S2/extra.mp4"])
    out, files = await dry(env, jid)
    assert out["plan"] is None and "cannot tell the episode number of: S2/extra.mp4" in out["refused"]
    assert files["S2/extra.mp4"]["episode"] is None and files["S2/extra.mp4"]["in_library"] is None
    assert len(files[PACK[1]]["in_library"]) == 1
    assert out["library"]["unnumbered"] == [f"VideoStation/Anime/{SEASON}/Trailer.mkv"]
    assert files[PACK[0]]["in_library"] is None  # the one nobody can number may be it
    with pytest.raises(MediaMCPError, match="cannot tell the episode number"):
        await organize(env, jid)
    # the same file name: refused, with all of the targets that exist
    out, _ = await dry(env, jid, files=PACK)
    assert out["refused"].endswith(f"VideoStation/Anime/{SEASON}/Show S02E08.mp4") and len(out["plan"]["moves"]) == 3
    with pytest.raises(ConflictError, match="nothing was moved"):
        await organize(env, jid, files=PACK)
    assert env.jobs.get(jid)["status"] == "downloaded" and (env.vs / "Anime" / SEASON / "Show S02E08.mp4").read_bytes() == b"o" * 7


@pytest.mark.parametrize("merged", [False, True])
async def test_a_library_file_named_by_its_title_only(env, merged):  # noqa: F811
    """Review R1 #1: "not known" until Jellyfin says which episode it is, never "none"."""
    in_lib(env, "AA.mkv", "Show S02E07.mkv")
    jid, _ = quark_job(env, PACK)
    out, files = await dry(env, jid)  # Jellyfin does not know the show yet
    assert files[PACK[1]]["in_library"] is None and "library.unnumbered" in files[PACK[1]]["note"]
    assert out["library"]["unnumbered"] == [f"VideoStation/Anime/{SEASON}/AA.mkv"] and out["library"]["checked"] is True
    assert len(files[PACK[0]]["in_library"]) == 1 and "there may be more" in files[PACK[0]]["note"]

    env.jf_fake.refreshed, env.jf_fake.merge_versions = [LIB_IDS["Anime"]], merged
    # merged: Jellyfin shows it only as another version of 07
    number = env.jf_fake.numbered["AA.mkv"] = (2, 7) if merged else (2, 8)
    out, files = await dry(env, jid)
    assert "unnumbered" not in out["library"]
    held = {f["episode"]: [os.path.basename(x["file"]) for x in f["in_library"]] for f in out["files"]}
    assert "AA.mkv" in held[f"S02E{number[1]:02d}"] and held["S02E09"] == []


@pytest.mark.parametrize("merged", [False, True])
async def test_a_name_and_jellyfin_that_disagree_confirm_nothing(env, merged):  # noqa: F811
    """Review R2: the library has 07, which Jellyfin took for 08. That is no 08 the agent could rely on (and no sure 07)."""
    in_lib(env, "Show S02E07.mkv")
    if merged:  # Jellyfin shows it only as another version of 10, an episode that is not in the download
        in_lib(env, "Show S02E10.mkv")
    wrong = (2, 10) if merged else (2, 8)
    env.jf_fake.refreshed, env.jf_fake.merge_versions = [LIB_IDS["Anime"]], merged
    env.jf_fake.numbered["Show S02E07.mkv"], env.jf_fake.measured["Show S02E07.mkv"] = wrong, (1920, 1080)
    jid, _ = quark_job(env, PACK)
    out, files = await dry(env, jid)
    file = {"file": f"VideoStation/Anime/{SEASON}/Show S02E07.mkv", "size": 7, "by_name": ["S02E07"],
            "by_jellyfin": [f"S02E{wrong[1]:02d}"], "resolution": "1920x1080", "resolution_from": "jellyfin"}
    for name in PACK[:1] if merged else PACK[:2]:
        assert files[name]["in_library"] is None and files[name]["maybe_in_library"] == [file]
        assert "different episodes" in files[name]["note"]
    for name in PACK[1:] if merged else PACK[2:]:
        assert files[name]["in_library"] == [] and "maybe_in_library" not in files[name] and "note" not in files[name]
    assert len(out["plan"]["moves"]) == 3 and "refused" not in out  # only a fact

    # a file both agree on is confirmed, the disputed one stays apart
    in_lib(env, "Show S02E07.mp4")
    out, files = await dry(env, jid)
    assert [os.path.basename(f["file"]) for f in files[PACK[0]]["in_library"]] == ["Show S02E07.mp4"]
    assert files[PACK[0]]["maybe_in_library"] == [file] and "there may be more" in files[PACK[0]]["note"]


BOTH = "S2/Show S02E07E08.mp4"


async def by_episode(env, jid):  # noqa: F811
    out = await organize(env, jid, dry_run=True, files=[BOTH])
    assert all(f["file"] == BOTH and f["filed_as"] == "S02E07" and f["chosen"] for f in out["files"])
    assert len(out["plan"]["moves"]) == 1 and out["plan"]["moves"][0]["to"].endswith("Show S02E07.mp4")  # as before
    return {f["episode"]: f for f in out["files"]}


async def test_each_episode_of_a_file_with_several_is_answered_by_itself(env):  # noqa: F811
    """Review R3: the same library file is a sure 07 and a disputed 08; the 08 must not get lost behind the 07."""
    in_lib(env, "Show S02E07E08.mkv")
    env.jf_fake.refreshed = [LIB_IDS["Anime"]]  # it takes the file for 07 only
    jid, _ = quark_job(env, [BOTH])
    files = await by_episode(env, jid)
    assert list(files) == ["S02E07", "S02E08"]
    [sure], [maybe] = files["S02E07"]["in_library"], files["S02E08"]["maybe_in_library"]
    assert sure == maybe and (sure["by_name"], sure["by_jellyfin"]) == (["S02E07", "S02E08"], ["S02E07"])
    assert "maybe_in_library" not in files["S02E07"] and "note" not in files["S02E07"]
    assert files["S02E08"]["in_library"] is None and "different episodes" in files["S02E08"]["note"]


async def test_half_of_a_file_with_two_episodes_is_there(env):  # noqa: F811
    in_lib(env, "Show S02E07.mkv")
    jid, _ = quark_job(env, [BOTH])
    files = await by_episode(env, jid)
    assert len(files["S02E07"]["in_library"]) == 1 and files["S02E08"]["in_library"] == []


async def test_a_file_only_one_source_numbers_says_which(env):  # noqa: F811
    in_lib(env, "AA.mkv", "Show S02E09.mkv")
    env.jf_fake.refreshed, env.jf_fake.numbered = [LIB_IDS["Anime"]], {"AA.mkv": (2, 8)}
    env.jf_fake.not_scanned = {"Show S02E09.mkv"}
    jid, _ = quark_job(env, PACK)
    _, files = await dry(env, jid)
    [by_jellyfin], [by_name] = files[PACK[1]]["in_library"], files[PACK[2]]["in_library"]
    assert (by_jellyfin["by_name"], by_jellyfin["by_jellyfin"]) == ([], ["S02E08"])
    assert (by_name["by_name"], by_name["by_jellyfin"]) == (["S02E09"], [])


async def test_what_the_look_does_not_follow_is_not_none(env):  # noqa: F811
    in_lib(env, "Show S02E07.iso")
    os.symlink(env.vs / "nowhere", env.vs / "Anime" / SEASON / "Show S02E08.mkv")
    jid, _ = quark_job(env, PACK)
    out, files = await dry(env, jid)
    assert out["library"]["not_followed"] == [f"VideoStation/Anime/{SEASON}/Show S02E08.mkv"]
    assert files[PACK[1]]["in_library"] is None and "library.not_followed" in files[PACK[1]]["note"]
    assert files[PACK[0]]["in_library"][0]["file"].endswith("Show S02E07.iso")


async def test_a_movie_shows_what_its_folder_holds(env):  # noqa: F811
    folder = env.vs / "Movie" / "Film (2001) [tmdbid-5]"
    folder.mkdir()
    (folder / "Film (2001).mkv").write_bytes(b"old")
    jid, _ = quark_job(env, ["film.mp4"])
    env.jobs.update(jid, type="movie")
    out = await env.pipeline.organize(jid, caller=MOUSE, title="Film", year=2001, dry_run=True)
    assert out["files"][0]["in_library"] == [{"file": "VideoStation/Movie/Film (2001) [tmdbid-5]/Film (2001).mkv", "size": 3}]
    assert "already exists" in out["refused"] and "episode" not in out["files"][0]


@pytest.mark.parametrize("rel, held", [
    ("Season 02/Show S02E08.mkv", [(2, 8)]),
    ("Season 1/Show S02E08.mkv", [(2, 8)]),  # the name itself comes first
    ("Season 02/08.mkv", [(2, 8)]),
    ("第二季/第08集.mp4", [(2, 8)]),
    ("Specials/03.mkv", [(0, 3)]),
    ("08.mkv", []),  # no season anywhere: not guessed
    ("Season 02/Trailer.mkv", []),
    ("Season 02/Show S02E08E09.mkv", [(2, 8), (2, 9)]),
    ("Season 02/Show S02E08-E10.mkv", [(2, 8), (2, 9), (2, 10)]),
    ("Season 02/Show S02E08-10.mkv", [(2, 8), (2, 9), (2, 10)]),
    ("Season 02/Show S02E08-1080p.mkv", [(2, 8)]),
])
def test_which_episode_a_library_file_is(rel, held):
    assert library_numbers(rel) == held


def test_episode_numbers_start_with_the_one_the_file_is_named_after():
    assert episode_numbers("a/08.mkv", 2) == [(2, 8)] and episode_numbers("a/extra.mkv", 2) == []


def test_folder_names_raises_instead_of_leaving_out(tmp_path):
    storage = Storage({"VideoStation": str(tmp_path)})
    (tmp_path / "TV" / "A").mkdir(parents=True)
    (tmp_path / "TV" / "@eaDir").mkdir()
    (tmp_path / "TV" / "file").write_bytes(b"")
    assert storage.folder_names("VideoStation", "TV") == ["A"]
    with pytest.raises(OSError):
        storage.folder_names("VideoStation", "Anime")
    with pytest.raises(PathError):
        storage.folder_names("VideoStation", "../x")


# ---- organizing only what the agent names ----


async def test_only_the_named_episode_and_later_the_rest(env):  # noqa: F811
    """The case behind M-1029: 11 of 12 episodes are in the library as .mkv, the share brings .mp4 files."""
    in_lib(env, "Show S02E07.mkv", "Show S02E09.mkv")
    jid, staging = quark_job(env, [*PACK, "S2/第08集 4K.chs.ass", "S2/extra.mp4", "readme.txt"])
    out, files = await dry(env, jid, files=[PACK[1]])
    assert "refused" not in out  # extra.mp4 has no number, but it was not chosen
    assert [f for f, e in files.items() if e["chosen"]] == [PACK[1]] and len(files) == 4

    out = await organize(env, jid, files=[PACK[1]])
    left = ["S2/extra.mp4", PACK[0], PACK[2], "readme.txt"]
    assert out["status"] == "organized" and out["plan"]["left_in_staging"] == left and "partial.left" in out["next"]
    assert library(env) == [f"{SEASON}/Show S02E07.mkv", f"{SEASON}/Show S02E08.chs.ass", f"{SEASON}/Show S02E08.mp4",
                            f"{SEASON}/Show S02E09.mkv"]
    assert all((staging / f).exists() for f in left)
    job = env.jobs.get(jid)
    assert job["partial"]["left"] == left
    assert {o["file"]: o["to"] for o in job["partial"]["organized"]} == {
        PACK[1]: f"VideoStation/Anime/{SEASON}/Show S02E08.mp4", "S2/第08集 4K.chs.ass": f"VideoStation/Anime/{SEASON}/Show S02E08.chs.ass"}
    assert JobStore.summary(job)["partial"] == {"organized": 2, "left": 4}

    # Jellyfin is only asked for that episode
    job = await ingested(env, jid)
    assert job["status"] == "done", job["events"]
    assert [e["path"] for e in job["ingest"]["expected"]] == [f"{JF_VS}/Anime/{SEASON}/Show S02E08.mp4"]
    assert all(o["in_jellyfin"] for o in job["partial"]["organized"] if o["file"] == PACK[1])

    # a later dry run shows the rest, and does not touch the record of where the files are
    before = env.jobs.get(jid)["organize_plan"]
    out, files = await dry(env, jid, files=[PACK[0]])
    assert set(files) == {PACK[0], PACK[2], "S2/extra.mp4"} and len(files[PACK[0]]["in_library"]) == 1
    assert env.jobs.get(jid)["organize_plan"] == before and env.jobs.get(jid)["status"] == "done"

    # the agent decides to keep both versions of 07: carried out like anything else
    await organize(env, jid, files=[PACK[0]])
    job = env.jobs.get(jid)
    assert job["status"] == "organized" and job["ingest"] is None and job["partial"]["left"] == ["S2/extra.mp4", PACK[2], "readme.txt"]
    assert (env.vs / "Anime" / SEASON / "Show S02E07.mkv").read_bytes() == b"o" * 7
    job = await ingested(env, jid)
    assert job["status"] == "done"
    assert [e["path"] for e in job["ingest"]["expected"]] == [f"{JF_VS}/Anime/{SEASON}/Show S02E07.mp4"]

    # everything that is left, without `files`
    out = await organize(env, jid, episode_overrides={"S2/extra.mp4": "S00E01"})
    assert out["plan"]["left_in_staging"] == ["readme.txt"] and len(out["plan"]["moves"]) == 2
    assert len(env.jobs.get(jid)["organize_plan"]["moves"]) == 5
    assert not [e for e in env.audit_events() if e["event"] == "media_organize" and e["outcome"] != "moved"]


async def test_parts_organized_one_after_the_other_are_all_confirmed(env):  # noqa: F811
    """`done` must not hide a part Jellyfin never showed: the check covers whatever is not confirmed yet. Each part may be
    another show."""
    jid, _ = quark_job(env, ["A/01.mkv", "B/01.mkv", "C/01.mkv"])
    await env.pipeline.organize(jid, caller=MOUSE, title="A", year=2001, tmdb_id=1, files=["A"])
    await env.pipeline.organize(jid, caller=MOUSE, title="B", year=2002, tmdb_id=1, files=["B/01.mkv"])
    env.jf_fake.old = {"A S01E01.mkv", "B S01E01.mkv"}  # each has to be looked up in its own series folder
    looked = []
    real = env.pipeline._jellyfin.series_at

    async def series_at(library_id, path):
        looked.append(path)
        return await real(library_id, path)

    env.pipeline._jellyfin.series_at = series_at
    job = await ingested(env, jid)
    assert len(job["ingest"]["expected"]) == 2 and job["status"] == "done", job["events"]
    assert set(looked) == {f"{JF_VS}/Anime/A (2001) [tmdbid-1]", f"{JF_VS}/Anime/B (2002) [tmdbid-1]"}
    assert job["ingest"]["result"]["tmdb_matched"] is True and job["partial"]["left"] == ["C/01.mkv"]


async def test_two_movies_of_one_job(env):  # noqa: F811
    jid, _ = quark_job(env, ["a.mkv", "b.mkv"])
    env.jobs.update(jid, type="movie")
    await env.pipeline.organize(jid, caller=MOUSE, title="A", year=2001, tmdb_id=1, files=["a.mkv"])
    with pytest.raises(ConflictError, match="already exists"):  # the rule for movies is as before
        await env.pipeline.organize(jid, caller=MOUSE, title="A", year=2001, files=["b.mkv"])
    assert env.jobs.get(jid)["status"] == "organized"
    await env.pipeline.organize(jid, caller=MOUSE, title="B", year=2002, tmdb_id=2, files=["b.mkv"])
    job = await ingested(env, jid)
    result = job["ingest"]["result"]
    assert job["status"] == "done" and len(result["movies"]) == 2 and result["tmdb_matched"] is True


@pytest.mark.parametrize("chosen", [True, False])
@pytest.mark.parametrize("names, placed", [
    # review R1 #2: the subtitle belongs to the longer name, the shorter one is a prefix of it
    (["Show S02E08.mkv", "Show S02E08.1080p.mp4", "Show S02E08.1080p.ass"], ["Show S02E08.ass", "Show S02E08.mkv", "Show S02E08.mp4"]),
    # two versions with one name: one of them takes it
    (["Show S02E08.mkv", "Show S02E08.mp4", "Show S02E08.chs.ass"], ["Show S02E08.chs.ass", "Show S02E08.mkv", "Show S02E08.mp4"]),
])
async def test_a_subtitle_is_planned_once(env, names, placed, chosen):  # noqa: F811
    jid, staging = quark_job(env, names)
    out = await organize(env, jid, **({"files": names[:2]} if chosen else {}))
    assert out["plan"]["left_in_staging"] == [] and not staging.exists()
    assert library(env) == [f"{SEASON}/{n}" for n in placed]


async def test_each_show_is_compared_with_its_own_tmdb_id(env):  # noqa: F811
    """Review R1 #4: Jellyfin took A for B and B for A; the ids it found are the expected ones all the same."""
    ids = {"s-a": "1", "s-b": "2"}

    async def item(sid):
        return {"id": sid, "name": sid, "provider_ids": {"Tmdb": ids[sid]}}

    env.pipeline._jellyfin.item = item
    found = [({"path": "a", "season": 1, "episode": 1, "tmdb_id": 1}, {"SeriesId": "s-a", "ParentIndexNumber": 1, "IndexNumber": 1}),
             ({"path": "b", "season": 1, "episode": 1}, {"SeriesId": "s-b", "ParentIndexNumber": 1, "IndexNumber": 1})]
    job = {"type": "anime", "organize_plan": {"naming": {"tmdb_id": 2}}}
    assert (await env.pipeline._recognition(job, found))["tmdb_matched"] is True
    ids.update({"s-a": "2", "s-b": "1"})
    assert (await env.pipeline._recognition(job, found))["tmdb_matched"] is False


async def test_a_rollback_is_warned_about_parts_in_several_shows(env):  # noqa: F811
    """Review R1 #5: nothing is left, but the older media_ingest only looks into the folder of the last part."""
    jid, _ = quark_job(env, ["A/01.mkv", "B/01.mkv"])
    await env.pipeline.organize(jid, caller=MOUSE, title="A", year=2001, tmdb_id=1, files=["A"])
    assert "1 file(s) are left" in rollback_check.check(str(env.state))[1][0]
    await env.pipeline.organize(jid, caller=MOUSE, title="B", year=2002, tmdb_id=1)
    assert env.jobs.get(jid)["partial"]["left"] == []
    for status in ("organized", "ingesting"):
        env.jobs.update(jid, status=status)
        stop, [line] = rollback_check.check(str(env.state))
        assert stop == [] and "several series folders" in line and "Run media_ingest and let it finish" in line
    env.jobs.update(jid, status="organized")
    assert (await ingested(env, jid))["status"] == "done"
    assert rollback_check.check(str(env.state)) == ([], [])


@pytest.mark.parametrize("files, why", [
    ([], "names no file"),
    (["/"], "names no file"),
    (["S2/8.mp4"], "not in the job's folder: S2/8.mp4"),
    (["S2/第08"], "not in the job's folder"),  # a path, not the start of a name
    (["../other/x.mkv"], "not in the job's folder"),
    (["readme.txt"], "names no video file"),
])
async def test_a_choice_that_cannot_be_carried_out_moves_nothing(env, files, why):  # noqa: F811
    jid, _ = quark_job(env, [*PACK, "readme.txt"])
    for dry_run in (True, False):
        with pytest.raises(MediaMCPError, match=why):
            await organize(env, jid, files=files, dry_run=dry_run)
    assert library(env) == [] and env.jobs.get(jid)["status"] == "downloaded" and "partial" not in env.jobs.get(jid)


async def test_paths_as_the_plan_shows_them_are_understood(env):  # noqa: F811
    jid, _ = quark_job(env, PACK)
    out = await organize(env, jid, files=[f"VideoStation/downloading/{jid}/{PACK[1]}"])
    assert len(out["plan"]["moves"]) == 1 and out["plan"]["moves"][0]["to"].endswith("Show S02E08.mp4")


async def test_without_files_everything_is_organized_as_before(env):  # noqa: F811
    in_lib(env, "Show S02E08.mkv")
    jid, staging = quark_job(env, [*PACK, "readme.txt"])
    out = await organize(env, jid)
    assert out["next"] == "call media_ingest(job_id)" and len(out["plan"]["moves"]) == 3  # 08 is there twice now
    job = env.jobs.get(jid)
    assert "partial" not in job and "tmdb_id" not in job["organize_plan"]["moves"][0] and (staging / "readme.txt").exists()
    assert "left" not in env.audit_events()[-1]
    with pytest.raises(ConflictError, match="only a finished download"):
        await organize(env, jid)
    assert (await ingested(env, jid))["status"] == "done"
    with pytest.raises(ConflictError, match="is done; only a finished download"):
        await organize(env, jid, files=["readme.txt"])


async def test_everything_named_leaves_nothing_to_go_on_with(env):  # noqa: F811
    jid, staging = quark_job(env, PACK)
    out = await organize(env, jid, files=["S2/"])
    assert env.jobs.get(jid)["partial"]["left"] == [] and out["next"] == "call media_ingest(job_id)" and not staging.exists()
    with pytest.raises(ConflictError, match="all of it is organized already"):
        await organize(env, jid)


async def test_not_while_jellyfin_is_still_looking(env):  # noqa: F811
    jid, _ = quark_job(env, PACK)
    await organize(env, jid, files=[PACK[0]])
    env.jobs.update(jid, status="ingesting")
    with pytest.raises(ConflictError, match="Jellyfin is still looking"):
        await organize(env, jid, files=[PACK[1]])


async def test_a_failed_later_part_leaves_the_job_as_it_was(env, monkeypatch):  # noqa: F811
    jid, staging = quark_job(env, PACK)
    await organize(env, jid, files=[PACK[0]])
    before = await ingested(env, jid)
    real = env.storage.move_no_replace

    def fails_on_the_second(root, src, dst):
        if src.endswith(PACK[2]):
            raise PathError("NAS said no")
        real(root, src, dst)

    monkeypatch.setattr(env.storage, "move_no_replace", fails_on_the_second)
    with pytest.raises(MediaMCPError, match="rolled back"):
        await organize(env, jid)
    job = env.jobs.get(jid)
    assert [job[k] for k in ("status", "organize_plan", "partial", "ingest")] == [
        before[k] for k in ("status", "organize_plan", "partial", "ingest")]
    assert (staging / PACK[1]).exists() and library(env) == [f"{SEASON}/Show S02E07.mp4"]
    monkeypatch.undo()
    await organize(env, jid)
    assert len(library(env)) == 3


async def test_a_later_part_never_overwrites(env):  # noqa: F811
    jid, _ = quark_job(env, PACK)
    await organize(env, jid, files=[PACK[0]])
    in_lib(env, "Show S02E08.mp4")
    plan = env.jobs.get(jid)["organize_plan"]
    with pytest.raises(ConflictError, match="nothing was moved"):
        await organize(env, jid)
    job = env.jobs.get(jid)
    assert job["organize_plan"] == plan and job["status"] == "organized" and len(job["partial"]["left"]) == 2
    assert (env.vs / "Anime" / SEASON / "Show S02E08.mp4").read_bytes() == b"o" * 7


async def test_a_torrent_is_organized_in_parts_with_its_checked_numbers(env):  # noqa: F811
    env.aria2_fake.files = [("Show - 01.mkv", 10), ("Show - 02.mkv", 10)]
    out = await env.pipeline.download(source=MAGNET, type="anime", name="Show (2019)", dest_hint="", caller=MOUSE, season=2)
    await env.pipeline.wait_idle()
    for name in ("Show - 02.mkv", "Show - 01.mkv"):
        await env.pipeline.organize(out["job_id"], caller=MOUSE, files=[name])
    assert library(env) == [f"{SEASON}/Show S02E01.mkv", f"{SEASON}/Show S02E02.mkv"]


async def test_other_files_can_be_placed_in_parts_too(env):  # noqa: F811
    job = env.jobs.create(type="other", source="x", caller="sub-mouse")
    folder = env.share / ".media-mcp" / "downloading" / job["id"] / "App"
    folder.mkdir(parents=True)
    for name in ("a.zip", "b.zip"):
        (folder / name).write_bytes(b"x")
    env.jobs.update(job["id"], status="downloaded", target={"category": "software/windows"},
                    staging={"root": "share", "path": f".media-mcp/downloading/{job['id']}", "aria2_dir": "/x"})
    out = await env.pipeline.organize(job["id"], caller=MOUSE, files=["App/a.zip"])
    assert out["status"] == "done" and out["plan"]["left_in_staging"] == ["App/b.zip"]
    await env.pipeline.organize(job["id"], caller=MOUSE)  # into the folder this job made itself
    assert sorted(os.listdir(env.share / "software" / "windows" / "App")) == ["a.zip", "b.zip"]


def test_a_subtitle_belongs_to_one_video():
    files = [{"path": p, "size": 1} for p in ("Show 1.mkv", "Show 1.5.mkv", "Show 1.ass", "Show 1.5.ass", "x/Show 1.srt")]
    assert [f["path"] for f in subtitles_of(files[0], files)] == ["Show 1.ass"]
    assert [f["path"] for f in subtitles_of(files[1], files)] == ["Show 1.5.ass"]


# ---- a job organized in part, seen by the others ----


@pytest.mark.parametrize("by", ["retry", "agent"])
@pytest.mark.parametrize("tamper, outcome", [
    (None, "done"),
    ("library", "skipped"),
    ("left", "skipped"),
])
async def test_the_drive_cleanup_checks_every_file_where_it_is(quark_env, by, tamper, outcome):  # noqa: F811
    """a.mkv (100 bytes) and Show/b.mkv (50 bytes): one in the library, one left; after the second call both in it."""
    t = quark_env.make()
    jid = (await _failed_cleanup(quark_env, t))["id"]
    quark_env.jobs.update(jid, type="tv")
    pipeline = Pipeline(quark_env.settings, aria2=None, jellyfin=None, storage=t._storage, jobs=quark_env.jobs, guard=None,
                        audit=quark_env.audit)
    numbers = {"a.mkv": "S01E01", "Show/b.mkv": "S01E02"}
    call = dict(caller=MOUSE, title="Show", year=2019, episode_overrides=numbers)
    await pipeline.organize(jid, files=["a.mkv"], **call)
    placed, left = quark_env.vs / "TV/Show (2019)/Season 01/Show S01E01.mkv", quark_env.vs / "downloading" / jid / "Show" / "b.mkv"
    assert placed.exists() and left.exists()
    await pipeline.organize(jid, files=["Show"], dry_run=True, **call)  # a plan nobody carried out changes nothing
    if tamper:
        (placed if tamper == "library" else left).write_bytes(b"x")
    else:  # also once the rest followed: the first file is still found
        await pipeline.organize(jid, **call)
        assert not left.exists()
    await (t.retry_cleanup(jid) if by == "retry" else t.agent_cleanup(jid))
    assert cleanup_events(quark_env)[-1]["outcome"] == outcome
    assert (quark_env.quark.trash == [f"/media-mcp/{jid}"]) is (outcome == "done")


async def test_the_drive_cleanup_while_a_part_is_left(quark_env):  # noqa: F811
    t = quark_env.make()
    jid = (await _failed_cleanup(quark_env, t))["id"]
    quark_env.jobs.update(jid, type="tv")
    pipeline = Pipeline(quark_env.settings, aria2=None, jellyfin=None, storage=t._storage, jobs=quark_env.jobs, guard=None,
                        audit=quark_env.audit)
    await pipeline.organize(jid, caller=MOUSE, title="Show", files=["a.mkv"], episode_overrides={"a.mkv": "S01E01"})
    assert (await t.agent_cleanup(jid))["result"] == "deleted"
    assert (quark_env.vs / "downloading" / jid / "Show" / "b.mkv").exists()


async def test_the_rest_is_pointed_out_before_a_second_download_and_a_rollback(env):  # noqa: F811
    jid, _ = quark_job(env, PACK)
    env.jobs.update(jid, quark={"pwd_id": "abc", "pdir_fid": "0"}, copy_started=True)
    await organize(env, jid, files=[PACK[0]])
    dup = live_duplicate(env.jobs, share=("abc", "0"))
    assert dup["id"] == jid and "还有 2 个文件" in duplicate_refusal(dup, "分享")
    stop, notes = rollback_check.check(str(env.state))
    assert stop == [] and "2 file(s) are left" in notes[0]
    await organize(env, jid)
    assert rollback_check.check(str(env.state)) == ([], [])


async def test_archives_are_decided_once(tmp_path):
    e = Env(tmp_path)
    jid, _ = quark_job(e, [*PACK, "more.zip"])
    with pytest.raises(MediaMCPError, match="not unpacked"):
        await organize(e, jid, files=[PACK[0]])
    await organize(e, jid, files=[PACK[0]], leave_archives=True)
    await organize(e, jid)  # it cannot be unpacked any more, so it is not asked again
    assert e.jobs.get(jid)["partial"]["left"] == ["more.zip"]
