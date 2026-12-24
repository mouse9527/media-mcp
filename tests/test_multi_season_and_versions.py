"""M-1024: multi-season packs get their seasons from the caller, and an episode Jellyfin shows with several versions
counts as in the library for each of its files."""

import asyncio
from datetime import timedelta

import pytest
from s4_fakes import JF_VS
from test_pipeline import MAGNET, MOUSE, Env, env, unpaused, wait_for  # noqa: F401 (env: fixture)

from media_mcp import rollback_check
from media_mcp.errors import BackendError, ConflictError, MediaMCPError
from media_mcp.localtime import job_view, utc_now

HINT = "多季合集请给每个文件指定季和集"
PACK = ["Show/Season 1/01.mkv", "Show/Season 1/02.mkv", "Show/Season 2/01.mkv"]
NUMBERS = dict(zip(PACK, ["S01E01", "S01E02", "S02E01"]))


def quark_job(env, files):  # noqa: F811
    job = env.jobs.create(type="anime", source="https://pan.quark.cn/s/abc", caller="sub-mouse")
    staging = env.vs / "downloading" / job["id"]
    for rel in files:
        (staging / rel).parent.mkdir(parents=True, exist_ok=True)
        (staging / rel).write_bytes(b"x" * 10)
    env.jobs.update(job["id"], status="downloaded", backend="quark",
                    staging={"root": "VideoStation", "local_path": f"downloading/{job['id']}", "openlist_dir": "/local/x"})
    return job["id"], staging


def library(env, kind="Anime"):  # noqa: F811
    return sorted(str(p.relative_to(env.vs / kind)) for p in (env.vs / kind).rglob("*") if p.is_file())


# ---- multi-season packs ----


async def test_quark_pack_says_how_to_number_the_files_and_is_organized_with_the_numbers(env):  # noqa: F811
    jid, staging = quark_job(env, PACK)
    with pytest.raises(ConflictError) as exc:
        await env.pipeline.organize(jid, caller=MOUSE, title="Show", year=2020)
    # the dry run returns the same reason, together with what it found (M-1029)
    dry = await env.pipeline.organize(jid, caller=MOUSE, title="Show", year=2020, dry_run=True)
    assert dry["plan"] is None and [f["episode"] for f in dry["files"]] == ["S01E01", "S01E02", "S01E01"]
    for text in (str(exc.value), dry["refused"]):
        assert HINT in text and "call media_organize again with episode_overrides={" in text
        assert f"Show S01E01.mkv <- {PACK[0]}, {PACK[2]}" in text and "nothing was moved" in text
    assert env.jobs.get(jid)["status"] == "downloaded" and library(env) == []

    wrong = {**NUMBERS, "Season 2/01.mkv": NUMBERS[PACK[2]]}
    del wrong[PACK[2]]
    with pytest.raises(ConflictError, match="names no video file of the download with: Season 2/01.mkv"):
        await env.pipeline.organize(jid, caller=MOUSE, title="Show", year=2020, episode_overrides=wrong)

    res = await env.pipeline.organize(jid, caller=MOUSE, title="Show", year=2020, episode_overrides=NUMBERS)
    assert res["status"] == "organized" and not staging.exists()
    assert library(env) == ["Show (2020)/Season 01/Show S01E01.mkv", "Show (2020)/Season 01/Show S01E02.mkv",
                            "Show (2020)/Season 02/Show S02E01.mkv"]


async def test_torrent_pack_is_started_again_with_the_numbers(env):  # noqa: F811
    env.aria2_fake.files = [(p, 10) for p in PACK]
    out = await env.pipeline.download(source=MAGNET, type="anime", name="Show (2020)", dest_hint="", caller=MOUSE)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "would both become S01E01" in job["error"], job["events"]
    assert HINT in job["error"] and "call media_download again with episode_overrides={" in job["error"]
    assert job["video_files"] == PACK and not unpaused(env, "0000000000000002")  # refused before any data

    out = await env.pipeline.download(source=MAGNET, type="anime", name="Show (2020)", dest_hint="", caller=MOUSE,
                                      episode_overrides=NUMBERS)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "downloaded" and job["target"]["episodes"] == NUMBERS, job["events"]
    with pytest.raises(ConflictError, match="cannot renumber"):  # fixed at download, as ever
        await env.pipeline.organize(out["job_id"], caller=MOUSE, episode_overrides={PACK[2]: "S03E01"})
    await env.pipeline.organize(out["job_id"], caller=MOUSE)  # the numbers need not be given again
    assert library(env)[-1] == "Show (2020)/Season 02/Show S02E01.mkv" and len(library(env)) == 3


async def test_given_numbers_are_checked_against_the_library_before_any_data(env):  # noqa: F811
    season = env.vs / "Anime" / "Show (2020)" / "Season 02"
    season.mkdir(parents=True)
    (season / "Show S02E01.mkv").write_bytes(b"old")
    env.aria2_fake.files = [(p, 10) for p in PACK]
    out = await env.pipeline.download(source=MAGNET, type="anime", name="Show (2020)", dest_hint="", caller=MOUSE,
                                      episode_overrides=NUMBERS)
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "Show S02E01.mkv already exists" in job["error"]
    assert not unpaused(env, "0000000000000002")


async def test_bad_episode_overrides_for_a_download(env):  # noqa: F811
    async def start(type="anime", **overrides):
        return await env.pipeline.download(source=MAGNET, type=type, name="Show (2020)", dest_hint="", caller=MOUSE,
                                           episode_overrides=overrides["o"])

    with pytest.raises(MediaMCPError, match="must look like S01E02"):
        await start(o={"a.mkv": "2x01"})
    with pytest.raises(MediaMCPError, match="only applies to tv / anime"):
        await start(type="movie", o={"a.mkv": "S01E01"})
    env.aria2_fake.files = [("Show - 01.mkv", 10)]
    out = await start(o={"nope.mkv": "S01E01"})
    await env.pipeline.wait_idle()
    job = env.jobs.get(out["job_id"])
    assert job["status"] == "failed" and "names no video file of the download with: nope.mkv" in job["error"]


# ---- review R1 #3: going back to an older image ----


async def _unchecked_torrent(env):  # noqa: F811
    """A magnet with episode_overrides, stopped before its metadata was looked at."""
    env.aria2_fake.files = [("Season 2/01.mkv", 10)]
    env.pipeline._spawn = lambda *a: None
    out = await env.pipeline.download(source=MAGNET, type="anime", name="Show (2020)", dest_hint="", caller=MOUSE,
                                      episode_overrides={"Season 2/01.mkv": "S02E01"})
    del env.pipeline._spawn
    return out["job_id"]


async def test_unchecked_overrides_block_a_rollback_until_they_are_checked(env):  # noqa: F811
    jid = await _unchecked_torrent(env)
    stop, notes = rollback_check.check(str(env.state))
    assert len(stop) == 1 and jid in stop[0] and "not checked yet" in stop[0] and notes == []
    await env.pipeline.resume()
    await env.pipeline.wait_idle()
    job = env.jobs.get(jid)
    assert job["status"] == "downloaded" and job["target"]["episodes"] == {"Season 2/01.mkv": "S02E01"}
    stop, notes = rollback_check.check(str(env.state))
    assert stop == [] and jid in notes[0] and "pass its target.overrides to media_organize" in notes[0]


async def test_why_they_block_it(env):  # noqa: F811
    """What an older version does with such a job: it does not read target.overrides (here: removed), records the numbers
    the file names give, and organize then refuses the right ones."""
    jid = await _unchecked_torrent(env)
    target = env.jobs.get(jid)["target"]
    env.jobs.update(jid, target={k: v for k, v in target.items() if k != "overrides"})
    await env.pipeline.resume()
    await env.pipeline.wait_idle()
    assert env.jobs.get(jid)["target"]["episodes"] == {"Season 2/01.mkv": "S01E01"}
    with pytest.raises(ConflictError, match="cannot renumber"):
        await env.pipeline.organize(jid, caller=MOUSE, episode_overrides={"Season 2/01.mkv": "S02E01"})


def test_rollback_check_command(env, monkeypatch, capsys):  # noqa: F811
    monkeypatch.setenv("MEDIA_MCP_STATE_DIR", str(env.state))
    monkeypatch.setattr(rollback_check, "running_calls", lambda settings: [])
    assert rollback_check.main() == 2  # no job folder: not "nothing found"
    env.jobs.create(type="tv", source="x", job_id="saving", extra={"backend": "quark"})
    assert rollback_check.main() == 1 and "WAIT saving (queued): Quark transfer" in capsys.readouterr().out
    env.jobs.update("saving", status="downloading", copy_started=True)
    env.jobs.create(type="tv", source="x", job_id="plain", extra={"backend": "aria2", "target": {"title": "Show"}})
    before = {j["id"]: j for j in env.jobs.all()}
    assert rollback_check.main() == 0
    text = capsys.readouterr().out
    assert "ok: nothing is unfinished at this moment" in text
    assert "does not allow going back" in text and "scheduled calls" in text  # M-1035 review R3: only a look at one moment
    assert {j["id"]: j for j in env.jobs.all()} == before  # read only
    (env.state / "jobs" / "broken.json").write_text("{")
    assert rollback_check.main() == 2 and "cannot read the job records" in capsys.readouterr().out


async def test_a_quark_transfer_is_organized_as_the_season_it_was_saved_for(env):  # noqa: F811
    """M-1084. Going back: the older version has to be told."""
    jid, _ = quark_job(env, ["01 4K.mkv", "Show S01E02.mkv"])
    assert rollback_check.note(env.jobs.get(jid)) == ""
    for quark, said in (({"season": 1}, "for season 1"), ({"share_path": ["Show", "Season 2"]}, "from the folder 'Show/Season 2' of the share"),
                        ({"season": 2, "share_path": ["Show"]}, "for season 2 and from the folder 'Show' of the share")):
        env.jobs.update(jid, quark=quark)
        note = rollback_check.note(env.jobs.get(jid))
        assert f"it was saved {said}, which" in note and "pass the right season to media_organize" in note

    async def episodes(**kw):
        out = await env.pipeline.organize(jid, caller=MOUSE, title="Show", year=2020, dry_run=True, **kw)
        return [f["episode"] for f in out["files"]]

    assert await episodes() == ["S02E01", "S01E02"]
    assert await episodes(season=3) == ["S03E01", "S01E02"]  # nothing was fixed by it
    await env.pipeline.organize(jid, caller=MOUSE, title="Show", year=2020)
    assert library(env) == ["Show (2020)/Season 01/Show S01E02.mkv", "Show (2020)/Season 02/Show S02E01.mkv"]
    assert rollback_check.note(env.jobs.get(jid)) == ""


async def test_going_back_takes_empty_staging_folders(env, monkeypatch, capsys):  # noqa: F811
    """M-1084 review R3 #2, #3: an archive does not say what it holds, and none of this is a reason against a newer image."""
    monkeypatch.setenv("MEDIA_MCP_STATE_DIR", str(env.state))
    monkeypatch.setattr(rollback_check, "Storage", lambda roots: env.storage)
    monkeypatch.setattr(rollback_check, "running_calls", lambda settings: [])

    def run(*args):
        return rollback_check.main(list(args)), capsys.readouterr().out

    jid, staging = quark_job(env, ["pack.zip"])
    env.jobs.update(jid, candidate={"title": "Show S01"}, quark={"share_path": ["OVA"]})
    code, text = run()
    assert code == 0 and "WAIT" not in text and "also takes exit 0 of `python -m media_mcp.rollback_check --going-back`" in text
    code, text = run("--going-back")
    assert code == 1 and f"WAIT {jid} (downloaded): 1 file(s) in VideoStation/downloading/{jid}: pack.zip" in text
    assert "do not go back and tell whoever decides" in text and text.rstrip().splitlines()[-1].startswith("not yet: ")
    for status, backend, waits in (("organized", "quark", 1), ("done", "quark", 1), ("failed", "quark", 1), ("failed", "aria2", 0), ("cancelled", "quark", 0)):
        env.jobs.update(jid, status=status, backend=backend)
        assert len(rollback_check.unsettled(str(env.state), env.storage)) == waits, (status, backend)
    env.jobs.update(jid, status="downloading", backend="quark", copy_started=True)
    assert "still to come" in rollback_check.unsettled(str(env.state), env.storage)[0]
    # the library files an exchange keeps are no files of the download, and end in .old for an older version
    (staging / "pack.zip").unlink()
    (staging / "_replaced").mkdir()
    (staging / "_replaced" / "Show S01E06.mkv.old").write_bytes(b"x")
    env.jobs.update(jid, status="done", replace={"status": "done", "dir": "_replaced", "swaps": []})
    assert run("--going-back")[0] == 0
    (staging / "_replaced" / "Show S01E06.mkv.old").unlink()
    (staging / "_replaced").rmdir()
    staging.rmdir()
    assert run("--going-back")[0] == 0
    assert run("--back")[0] == 2  # a typing error does not allow it


# ---- several versions of one episode ----


async def _second_version(tmp_path, **settings):
    """The library has Show S01E24.mp4; a job adds Show S01E24.mkv and Show S01E25.mkv."""
    e = Env(tmp_path, settings={"ingest_timeout": 0.3, **settings})
    season = e.vs / "Anime" / "Show (2020) [tmdbid-7]" / "Season 01"
    season.mkdir(parents=True)
    (season / "Show S01E24.mp4").write_bytes(b"old")
    jid, _ = quark_job(e, ["Show - 24.mkv", "Show - 25.mkv"])
    await e.pipeline.organize(jid, caller=MOUSE, title="Show", year=2020)
    e.jf_fake.merge_versions = True
    return e, jid


async def _ingested(e, jid):
    await e.pipeline.ingest(jid, caller=MOUSE)
    await e.pipeline.wait_idle()
    return e.jobs.get(jid)


@pytest.mark.parametrize("old", [False, True])
async def test_an_episode_with_two_versions_finishes(tmp_path, old):
    e, jid = await _second_version(tmp_path)
    if old:  # the merged item keeps the age of the first file: not among the newest items
        e.jf_fake.old = {"Show S01E24.mp4"}
    job = await _ingested(e, jid)
    assert job["status"] == "done", job["events"]
    [e24, e25] = job["ingest"]["result"]["episodes"]
    assert e24["path"].endswith("Show S01E24.mkv") and e24["versions"] == 2 and e24["numbers_match"] is True
    assert e25["path"].endswith("Show S01E25.mkv") and "versions" not in e25


async def test_a_file_that_is_really_missing_does_not_count_through_the_other_version(tmp_path):
    e, jid = await _second_version(tmp_path)
    e.jf_fake.not_scanned = {"Show S01E24.mkv"}  # Jellyfin shows S01E24, but only with the old file
    job = await _ingested(e, jid)
    assert job["status"] == "organized" and "result" not in job["ingest"]
    assert job["ingest"]["missing"] == [f"{JF_VS}/Anime/Show (2020) [tmdbid-7]/Season 01/Show S01E24.mkv"]
    assert "error" not in job["ingest"]
    # once Jellyfin has it, media_ingest again finishes the job
    e.jf_fake.not_scanned = set()
    assert (await _ingested(e, jid))["status"] == "done"


async def test_versions_that_cannot_be_looked_up_are_missing_with_the_reason(tmp_path):
    e, jid = await _second_version(tmp_path)

    async def unavailable(*a, **k):
        raise BackendError("Jellyfin: HTTP 503")

    e.pipeline._jellyfin.with_versions = unavailable
    job = await _ingested(e, jid)
    assert job["status"] == "organized" and len(job["ingest"]["missing"]) == 1
    assert job["ingest"]["error"] == "Jellyfin: HTTP 503"


# ---- files Jellyfin lists before it has read their season and episode (M-1049) ----


async def _two_episodes(tmp_path, **settings):
    e = Env(tmp_path, settings=settings)
    jid, _ = quark_job(e, ["Show - 01.mkv", "Show - 02.mkv"])
    await e.pipeline.organize(jid, caller=MOUSE, title="Show", year=2020, tmdb_id=7)
    return e, jid


async def test_ingest_goes_on_until_jellyfin_has_read_the_numbers(tmp_path):
    e, jid = await _two_episodes(tmp_path, ingest_timeout=30.0)
    e.jf_fake.unread = {"Show S01E01.mkv", "Show S01E02.mkv"}
    await e.pipeline.ingest(jid, caller=MOUSE)
    await asyncio.sleep(0.2)
    job = e.jobs.get(jid)  # both are listed and the series is identified: still no result that could be taken for final
    assert job["status"] == "ingesting" and "result" not in job["ingest"]
    e.jf_fake.unread = set()
    await e.pipeline.wait_idle()
    job = e.jobs.get(jid)
    assert job["status"] == "done", job["events"]
    assert [x["numbers_match"] for x in job["ingest"]["result"]["episodes"]] == [True, True]
    assert "not_numbered_yet" not in job["ingest"]["result"]


async def test_numbers_jellyfin_did_not_read_in_time_are_not_called_wrong(tmp_path):
    e, jid = await _two_episodes(tmp_path, ingest_timeout=0.2)
    e.jf_fake.unread = {"Show S01E02.mkv"}
    job = await _ingested(e, jid)
    result = job["ingest"]["result"]
    assert job["status"] == "done" and result["identified"] is True and result["not_numbered_yet"] == 1
    assert [x["numbers_match"] for x in result["episodes"]] == [True, None] and result["episodes"][1]["item_id"]
    assert "has not read the season / episode of 1 file(s) yet" in job["events"][-1]["note"]


async def test_a_wrong_number_is_reported_at_once(tmp_path):
    e, jid = await _two_episodes(tmp_path, ingest_timeout=30.0)
    e.jf_fake.numbered = {"Show S01E02.mkv": (1, 3)}
    result = (await _ingested(e, jid))["ingest"]["result"]
    assert [x["numbers_match"] for x in result["episodes"]] == [True, False] and "not_numbered_yet" not in result


# ---- a download that does not get anywhere ----


async def test_a_download_without_speed_is_reported_and_left_alone(env):  # noqa: F811
    env.aria2_fake.complete_after = 10**6  # never gets a byte
    out = await env.pipeline.download(source=MAGNET, type="movie", name="Big Buck Bunny (2008)", dest_hint="", caller=MOUSE)
    job = await wait_for(lambda: next((j for j in [env.jobs.get(out["job_id"])] if j.get("pace")), None))
    assert "slow" not in job_view(job) and job_view(job)["download_started"] is False
    later = job_view(job, utc_now() + timedelta(hours=2))
    assert "almost no speed" in later["slow"]["problem"] and later["status"] == "downloading"
    assert env.jobs.get(out["job_id"])["status"] == "downloading"
    assert "aria2.forceRemove" not in env.aria2_fake.methods() and "aria2.pause" not in env.aria2_fake.methods()
    await env.pipeline.shutdown()
