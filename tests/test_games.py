"""M-1026: games go to share/games, are named only by what their file names state, are compared with both games folders,
and can be transferred from a Quark share."""

import asyncio
import dataclasses
import errno
import json
import os
import threading
import time

import pytest
from quark_fakes import SHARE_STAGING, err
from test_quark_share_parts import d, f, openlist_shows_the_drive, saved, share
from test_quark_transfer import SHARE, env  # noqa: F401 (env: fixture)

from media_mcp import callwatch, quark_transfer, rollback_check
from media_mcp.auth import Caller
from media_mcp.errors import CapacityError, ConflictError, DisabledError, MediaMCPError
from media_mcp.games import game_identity, game_library, plan_game
from media_mcp.pipeline import Pipeline
from media_mcp.storage import Storage

MOUSE = Caller(sub="sub-mouse", label="mouse")
A, A_UPD, A_DLC = "0100AAAA00000000", "0100AAAA00000800", "0100AAAA00001001"
B = "0100BBBB00000000"


def x(path, size=10):
    return {"path": path, "size": size}


def lib(*files):
    return list(files)


def targets(plan):
    return sorted(m["to"] for m in plan["moves"])


# ---- names ----


@pytest.mark.parametrize("name, identity", [
    (f"Game [{A}][v65536].nsp", (A, "65536")),
    (f"Game [{A.lower()}][V0][US].nsp", (A, "0")),
    (f"游戏_{A}_[v0].xci", (A, "0")),
    (f"[UPD][v2.0.6] Game [{A_UPD}][v1835008].nsp", (A_UPD, "1835008")),
    (f"Game [{A}].nsp", (A, "")),  # no version is not version 0
    (f"Game [{A}][v0][v65536].nsp", (A, "")),
    (f"Two games [{A}][{B}][v0].nsp", None),
    ("Game [v0].nsp", None),
    ("Game [0100AAAA0000000].nsp", None),  # 15 digits
])
def test_identity_is_only_what_the_name_states(name, identity):
    assert game_identity(name) == identity


def test_base_update_and_dlc_names():
    files = [x(f"Game [{A}][v0].nsp"), x(f"Game Update [{A_UPD}][v65536].nsp"), x(f"Game DLC [{A_DLC}][v0].NSZ")]
    plan = plan_game(files, lib())
    assert targets(plan) == [f"games/Game [{A}][v0].nsp", f"games/[DLC] Game DLC [{A_DLC}][v0].nsz",
                             f"games/[UPD] Game Update [{A_UPD}][v65536].nsp"]
    assert plan["games"]["kept_names"] == [] and plan["games"]["dest"] == "share/games"
    # one name for one game with its update and DLC
    assert targets(plan_game(files, lib(), name="Good: Game"))[0] == f"games/Good Game [{A}][v0].nsp"


def test_what_cannot_be_named_keeps_its_name_and_says_why():
    files = [x(f"Pack/Zelda/Zelda [{A}][v0].nsp"), x("Pack/Mario/本体.xci"), x(f"Pack/Kirby/Kirby [{B}].nsp"),
             x(f"Pack/Kirby/[DLC][{B[:-3]}001][v0].nsp"), x("Pack/Pikmin/Pikmin.part1.rar"), x("Pack/readme.txt", 1)]
    plan = plan_game(files, lib())
    assert targets(plan) == sorted([
        f"games/Zelda [{A}][v0].nsp", "games/Pack/Mario/本体.xci", f"games/Pack/Kirby/Kirby [{B}].nsp",
        f"games/Pack/Kirby/[DLC][{B[:-3]}001][v0].nsp", "games/Pack/Pikmin/Pikmin.part1.rar"])
    reasons = {k["file"].rsplit("/", 1)[1]: k["reason"] for k in plan["games"]["kept_names"]}
    assert "TitleID" in reasons["本体.xci"] and "version" in reasons[f"Kirby [{B}].nsp"]
    assert "game name" in reasons[f"[DLC][{B[:-3]}001][v0].nsp"] and "archive" in reasons["Pikmin.part1.rar"]
    assert plan["games"]["not_placed"] == ["Pack/readme.txt"]


def test_kept_files_keep_their_place_in_the_share_whatever_was_chosen():
    whole = targets(plan_game([x("a/Zelda/本体.nsp"), x("a/Zelda/DLC/1.nsp"), x("a/Mario/本体.nsp")], lib()))
    assert whole == ["games/a/Mario/本体.nsp", "games/a/Zelda/DLC/1.nsp", "games/a/Zelda/本体.nsp"]
    assert targets(plan_game([x("a/Zelda/本体.nsp")], lib())) == ["games/a/Zelda/本体.nsp"]
    assert targets(plan_game([x("本体.nsp")], lib(), base="a/Zelda")) == ["games/a/Zelda/本体.nsp"]
    assert targets(plan_game([x("nameless.xci")], lib())) == ["games/nameless.xci"]


def test_stated_by_the_caller():
    plan = plan_game([x("nameless.xci")], lib(), name="Good Game", title_id=B.lower(), version="v3")
    assert targets(plan) == [f"games/Good Game [{B}][v3].xci"] and plan["games"]["kept_names"] == []
    two = [x(f"One [{A}][v0].nsp"), x(f"Two [{B}][v0].nsp")]
    with pytest.raises(MediaMCPError, match="holds several"):
        plan_game(two, lib(), name="One")
    with pytest.raises(MediaMCPError, match="one game file"):
        plan_game(two, lib(), title_id=A)
    for bad in ({"title_id": "0100"}, {"version": "2.0.6"}):
        with pytest.raises(MediaMCPError, match="title_id must|version must"):
            plan_game([x("nameless.xci")], lib(), **bad)
    with pytest.raises(MediaMCPError, match="nothing for the games folder"):
        plan_game([x("film.mkv")], lib())


# ---- there already ----


@pytest.mark.parametrize("there", [
    x(f"games/Other name [{A}][v0].xci", 7),
    x(f"switch/games/Other name [{A}][v0].nsp", 7),
    x(f"switch/games/Zelda [{A}][v0]/game.nsp", 7),  # the folder states it
    x("games/ZELDA.nsp"),  # the very place
])
def test_a_game_in_either_folder_is_refused(there):
    name = "Zelda.nsp" if there["path"].endswith("ZELDA.nsp") else f"Zelda [{A}][v0].nsp"
    with pytest.raises(ConflictError) as e:
        plan_game([x(name), x(f"Mario [{B}][v0].nsp")], lib(there))
    assert there["path"] in str(e.value) and "1 of 2" in str(e.value) and "Mario" not in str(e.value)


def test_another_version_is_not_there_yet_and_doubts_are_told():
    plan = plan_game([x(f"Zelda [{A}][v65536].nsp")], lib(x(f"games/Zelda [{A}][v0].nsp")))
    assert plan["games"]["maybe_there"] == []
    # a file name and a size do not make it the same game (cartridge images come in a few sizes)
    plan = plan_game([x(f"Zelda [{A}].nsp"), x("Mario/base.xci", 5)],
                     lib(x(f"switch/games/Zelda [{A}][v0].nsp"), x("games/Kirby/base.xci", 5), x("games/Peach/base.xci", 6)))
    assert {m["there"]: m["why"] for m in plan["games"]["maybe_there"]} == {
        f"share/switch/games/Zelda [{A}][v0].nsp": "same TitleID, a version is not known",
        "share/games/Kirby/base.xci": "same file name and size"}
    # the very place is never overwritten, and it is said that it may be another game
    with pytest.raises(ConflictError, match="another size, maybe another game"):
        plan_game([x("base.xci", 5)], lib(x("games/base.xci", 6)))


def test_library_reads_both_folders_with_their_sub_folders(tmp_path):
    for path in ("games/a.nsp", "switch/games/b/c/d.xci", "switch/games/b/note.txt", "games/@eaDir/a.nsp/x.nsp", "Games/old.nsp"):
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / path).write_bytes(b"xyz")
    os.symlink(tmp_path / "switch", tmp_path / "games" / "link")
    storage = Storage({"share": str(tmp_path)})
    found = game_library(storage, 30)
    assert {"path": "switch/games/b/c/d.xci", "size": 3} in found
    assert not any(p["path"].startswith("Games/") for p in found)  # only the folder that is really used
    assert not any("eaDir" in p["path"] or "note" in p["path"] or "link" in p["path"] for p in found)
    assert "within 0s" in storage.find_files("share", "switch", lambda n: True, 0)[1]
    assert storage.find_files("share", "missing", lambda n: True, 0) == ([], "")
    with pytest.raises(MediaMCPError, match="cannot tell whether .* could not be read completely"):
        game_library(storage, 0)


def test_only_a_folder_that_does_not_exist_holds_no_games(tmp_path):
    storage = Storage({"share": str(tmp_path)})
    assert game_library(storage, 30) == []
    (tmp_path / "switch").write_bytes(b"a file")  # not "there is no such folder"
    with pytest.raises(MediaMCPError, match="share/switch/games could not be read"):
        game_library(storage, 30)
    (tmp_path / "switch").unlink()
    for link in ("games", "switch"):
        os.symlink(tmp_path / "not mounted", tmp_path / link)
        with pytest.raises(MediaMCPError, match="could not be read"):
            game_library(storage, 30)
        (tmp_path / link).unlink()


# ---- from a Quark share ----

PICK = ["Switch/Zelda", "Switch/Mario"]
ZELDA, UPDATE = f"Switch/Zelda/Zelda [{A}][v0].nsp", f"Switch/Zelda/Zelda Update [{A_UPD}][v65536].nsp"
FILES = {ZELDA: 100, UPDATE: 20, "Switch/Mario/本体.xci": 50, "Switch/Mario/说明.txt": 3}


@pytest.fixture
def quark(env, monkeypatch):  # noqa: F811
    """A collection of four games; OpenList also serves the staging folder on `share`."""
    staging = env.tmp / "share" / ".media-mcp" / "downloading"
    staging.mkdir(parents=True)
    env.openlist.share_dir = str(staging)
    share(monkeypatch, [d(1, "Switch")], {
        1: [d(11, "Zelda"), d(12, "Mario"), d(13, "Kirby"), d(14, "Peach")],
        11: [f(111, os.path.basename(ZELDA), 100), f(112, os.path.basename(UPDATE), 20)],
        12: [f(121, "本体.xci", 50), f(122, "说明.txt", 3)],
        13: [f(131, f"Kirby [{B}][v0].nsp", 70)],
        14: [f(141, "本体.xci", 50)],  # another game, with the file name and size of Mario's
    })
    openlist_shows_the_drive(env, dict(FILES))
    env.share = env.tmp / "share"
    env.transfer = env.make(openlist_share_downloading_dir=SHARE_STAGING)
    env.pipeline = Pipeline(env.settings, aria2=None, jellyfin=None, storage=Storage(env.settings.storage_roots),
                            jobs=env.jobs, guard=None, audit=env.audit)
    return env


def in_games(e):
    root = e.share / "games"
    return {str(p.relative_to(root)): p.stat().st_size for p in root.rglob("*") if p.is_file()}


async def test_only_the_chosen_games_arrive_in_the_games_folder(quark):
    job = await quark.transfer.start(SHARE, "game", select=PICK, caller="ci")
    job_id = job["id"]
    assert job["staging"] == {"root": "share", "local_path": f".media-mcp/downloading/{job_id}",
                              "openlist_dir": f"{SHARE_STAGING}/{job_id}"}
    assert job["total_bytes"] == 173 and [k["file"] for k in job["games"]["kept_names"]] == ["Switch/Mario/本体.xci"]

    done = await quark.transfer.run(job_id)
    assert done["status"] == "downloaded", done["error"]
    assert saved(quark) == sorted(f"{n:032x}" for n in (111, 112, 121, 122))  # not Kirby
    assert done["quark_cleanup"]["status"] == "done" and quark.quark.trash == [f"/media-mcp/{job_id}"]
    assert not (quark.vs / "downloading" / job_id).exists() and not (quark.share / "games").exists()

    dry = await quark.pipeline.organize(job_id, caller=MOUSE, dry_run=True)
    assert dry["plan"]["games"]["kept_names"][0]["to"] == "share/games/Switch/Mario/本体.xci"
    out = await quark.pipeline.organize(job_id, caller=MOUSE)
    assert out["status"] == "done" and out["plan"]["left_in_staging"] == ["Switch/Mario/说明.txt"]
    assert in_games(quark) == {f"Zelda [{A}][v0].nsp": 100, f"[UPD] Zelda Update [{A_UPD}][v65536].nsp": 20,
                               "Switch/Mario/本体.xci": 50}
    with pytest.raises(MediaMCPError, match="only movie / tv / anime"):
        await quark.pipeline.ingest(job_id, caller=MOUSE)


async def test_games_can_be_placed_in_parts(quark):
    """M-1029: the check file by file against the share counts what an earlier call placed, and still refuses a change."""
    job = await quark.transfer.start(SHARE, "game", select=PICK, caller="ci")
    await quark.transfer.run(job["id"])
    out = await quark.pipeline.organize(job["id"], caller=MOUSE, files=["Switch/Zelda"])
    assert out["status"] == "done" and len(in_games(quark)) == 2
    left = ["Switch/Mario/本体.xci", "Switch/Mario/说明.txt"]
    assert out["plan"]["left_in_staging"] == out["plan"]["games"]["not_placed"] == left
    assert quark.jobs.get(job["id"])["partial"]["left"] == left
    note = quark.share / ".media-mcp" / "downloading" / job["id"] / left[1]
    content = note.read_bytes()
    note.write_bytes(content + b"more")
    with pytest.raises(MediaMCPError, match="do not match the share"):
        await quark.pipeline.organize(job["id"], caller=MOUSE)
    assert len(in_games(quark)) == 2 and quark.jobs.get(job["id"])["status"] == "done"
    note.write_bytes(content)
    # review R1 #3: what was placed before counts as it is on the NAS now
    placed = quark.share / "games" / f"Zelda [{A}][v0].nsp"
    game = placed.read_bytes()
    for change, why in ((lambda: placed.write_bytes(b"x"), "with another size"), (placed.unlink, "1 missing")):
        change()
        with pytest.raises(MediaMCPError, match=why):
            await quark.pipeline.organize(job["id"], caller=MOUSE)
        assert not (quark.share / "games" / "Switch").exists()
    placed.write_bytes(game)
    await quark.pipeline.organize(job["id"], caller=MOUSE)
    assert len(in_games(quark)) == 3 and quark.jobs.get(job["id"])["partial"]["left"] == left[1:]


async def test_a_share_link_alone_does_not_save_the_whole_collection(quark):
    for select in (None, []):
        with pytest.raises(MediaMCPError, match="say which games to save"):
            await quark.transfer.start(SHARE, "game", select=select)
    assert quark.quark.requests == [] and quark.jobs.all() == []
    # a video share still needs no choice
    quark.openlist.write_files = {}
    assert (await quark.transfer.start(SHARE, "movie"))["status"] == "queued"


async def test_two_games_with_the_same_file_name_and_size_both_arrive(quark):
    """Review R1 #2: chosen one by one with folder_id, where the file list starts below the folder that names the game."""
    for folder, files in ((12, {"本体.xci": 50, "说明.txt": 3}), (14, {"本体.xci": 50})):
        quark.openlist.write_files = files
        job = await quark.transfer.start(SHARE, "game", folder_id=f"{folder:032x}")
        out = await quark.transfer.run(job["id"])
        assert out["status"] == "downloaded", out["error"]
        await quark.pipeline.organize(job["id"], caller=MOUSE)
    assert in_games(quark) == {"Switch/Mario/本体.xci": 50, "Switch/Peach/本体.xci": 50}
    assert job["games"]["maybe_there"] == [{"file": "本体.xci", "there": "share/games/Switch/Mario/本体.xci",
                                            "why": "same file name and size"}]


@pytest.mark.parametrize("how", ["too slow", "unreadable", errno.EACCES, errno.ESTALE, errno.EIO])
@pytest.mark.parametrize("folder", ["games", "switch/games"])
async def test_nothing_is_saved_or_moved_when_the_games_cannot_be_compared(quark, monkeypatch, how, folder):
    """Review R1 #3: the same game under another name is in the part that cannot be read. R2: an error on the way to a games
    folder itself (the numbers) is not the answer that the folder does not exist."""
    job = await quark.transfer.start(SHARE, "game", select=["Switch/Mario"])
    quark.openlist.write_files = {k: v for k, v in FILES.items() if k.startswith("Switch/Mario/")}
    assert (await quark.transfer.run(job["id"]))["status"] == "downloaded"
    hidden = quark.share / folder / "old" / f"塞尔达 [{A}][v0].xci"
    hidden.parent.mkdir(parents=True)
    hidden.write_bytes(b"old")
    if how == "too slow":
        for part in (quark.transfer, quark.pipeline):
            monkeypatch.setattr(part, "_s", dataclasses.replace(part._s, games_check_timeout=1e-9))
    elif isinstance(how, int):
        plain = os.lstat

        def lstat(path, **kw):
            if str(path).endswith(f"/share/{folder}"):
                raise OSError(how, os.strerror(how), str(path))
            return plain(path, **kw)

        monkeypatch.setattr(os, "lstat", lstat)
    else:
        real = os.scandir

        def scandir(path="."):
            if str(path).endswith("/old"):
                raise PermissionError(13, "denied", str(path))
            return real(path)

        monkeypatch.setattr(os, "scandir", scandir)
    saves = len(quark.quark.saves)
    with pytest.raises(MediaMCPError, match="cannot tell whether the games are on the NAS already"):
        await quark.transfer.start(SHARE, "game", select=["Switch/Zelda"])
    with pytest.raises(MediaMCPError, match="cannot tell whether the games are on the NAS already"):
        await quark.pipeline.organize(job["id"], caller=MOUSE)
    assert len(quark.jobs.all()) == 1 and len(quark.quark.saves) == saves
    assert quark.jobs.get(job["id"])["status"] == "downloaded"  # can be organized once the folders are readable
    assert not (quark.share / "games" / "Switch").exists()


async def test_what_is_in_the_games_folder_already_stays_as_it_is(quark):
    """The Owner's folder with emulators and firmware: new games are added to it, and no second folder
    whose name differs only in upper / lower case is made next to it."""
    old = {"模拟器/yuzu.zip": b"emulator", "ns/firmware/18.0.0.zip": b"firmware", "Switch/Mario/存档.txt": b"mine"}
    for path, content in old.items():
        (quark.share / "games" / path).parent.mkdir(parents=True, exist_ok=True)
        (quark.share / "games" / path).write_bytes(content)
    job = await quark.transfer.start(SHARE, "game", select=PICK)
    await quark.transfer.run(job["id"])
    await quark.pipeline.organize(job["id"], caller=MOUSE)
    assert {p: (quark.share / "games" / p).read_bytes() for p in old} == old
    assert set(in_games(quark)) == {*old, f"Zelda [{A}][v0].nsp", f"[UPD] Zelda Update [{A_UPD}][v65536].nsp",
                                    "Switch/Mario/本体.xci"}
    assert [n for n in os.listdir(quark.share) if n.casefold() == "games"] == ["games"]


async def test_the_drive_copy_can_be_cleaned_up_after_organizing(quark):
    quark.quark.delete_error = err(41001, "refused")
    job = await quark.transfer.start(SHARE, "game", select=PICK)
    done = await quark.transfer.run(job["id"])
    assert done["status"] == "downloaded" and done["quark_cleanup"]["status"] == "failed", done
    await quark.pipeline.organize(job["id"], caller=MOUSE)
    quark.quark.delete_error = None
    # a game missing on the NAS keeps the drive copy
    game = quark.share / "games" / f"Zelda [{A}][v0].nsp"
    game.rename(quark.share / "away.nsp")
    kept = await quark.transfer.agent_cleanup(job["id"])
    assert kept["result"] == "refused" and quark.quark.trash == []
    (quark.share / "away.nsp").rename(game)
    assert (await quark.transfer.agent_cleanup(job["id"]))["result"] == "deleted"
    assert quark.quark.trash == [f"/media-mcp/{job['id']}"]


async def test_games_are_refused_until_openlist_can_write_to_share(quark):
    with pytest.raises(DisabledError, match="未启用.*OPENLIST_SHARE_DOWNLOADING_DIR"):
        await quark.make().start(SHARE, "game", select=PICK)
    assert quark.quark.requests == [] and quark.jobs.all() == []


@pytest.mark.parametrize("wrong", ["other folder", "no storage"])
async def test_a_wrong_openlist_folder_is_noticed_before_anything_is_saved(quark, wrong):
    quark.openlist.share_dir = str(quark.tmp / "elsewhere") if wrong == "other folder" else ""
    job = await quark.transfer.start(SHARE, "game", select=PICK)
    out = await quark.transfer.run(job["id"])
    assert out["status"] == "failed", out
    assert ("did not appear on the NAS" if wrong == "other folder" else "storage not found") in out["error"]
    assert quark.quark.dirs == {} and quark.quark.saves == []
    assert not any(p == "/api/fs/copy" for p, _ in quark.openlist.requests)


@pytest.mark.parametrize("folder", ["games", "switch/games"])
async def test_a_game_that_is_there_is_not_transferred_again(quark, folder):
    there = quark.share / folder / f"塞尔达 [{A}][v0].xci"
    there.parent.mkdir(parents=True)
    there.write_bytes(b"old")
    with pytest.raises(ConflictError, match="already holds"):
        await quark.transfer.start(SHARE, "game", select=PICK)
    assert quark.jobs.all() == [] and quark.quark.saves == [] and there.read_bytes() == b"old"
    # the other game alone is fine
    assert (await quark.transfer.start(SHARE, "game", select=["Switch/Mario"]))["status"] == "queued"


async def test_a_game_that_appeared_meanwhile_is_not_overwritten(quark):
    job = await quark.transfer.start(SHARE, "game", select=PICK)
    await quark.transfer.run(job["id"])
    there = quark.share / "games" / "Switch" / "Mario" / "本体.xci"
    there.parent.mkdir(parents=True)
    there.write_bytes(b"old")
    with pytest.raises(ConflictError, match="already exists"):
        await quark.pipeline.organize(job["id"], caller=MOUSE)
    assert in_games(quark) == {"Switch/Mario/本体.xci": 3}  # nothing else was moved either
    assert quark.jobs.get(job["id"])["status"] == "downloaded"


async def test_space_is_checked_on_the_share_export(quark):
    t = quark.make_fixed(10**6, 200, openlist_share_downloading_dir=SHARE_STAGING)  # needs 173 x 1.2
    with pytest.raises(CapacityError, match="not enough NAS space on share"):
        await t.start(SHARE, "game", select=PICK)
    assert quark.jobs.all() == [] and quark.quark.saves == []


async def test_files_that_are_not_the_shares_never_reach_the_games_folder(quark):
    quark.openlist.write_files = {**FILES, ZELDA: 20, UPDATE: 100}  # same count and total, wrong files
    job = await quark.transfer.start(SHARE, "game", select=PICK)
    out = await quark.transfer.run(job["id"])
    # M-1024: matching totals do not make it downloaded
    assert out["status"] == "failed" and out["copy_rejected"] is True and "with another size" in out["error"]
    assert quark.quark.trash == []  # the drive copy is kept
    with pytest.raises(ConflictError, match="is failed"):
        await quark.pipeline.organize(job["id"], caller=MOUSE)
    quark.jobs.update(job["id"], status="downloaded")  # as an older version left it: organize looks for itself
    with pytest.raises(MediaMCPError, match="do not match the share"):
        await quark.pipeline.organize(job["id"], caller=MOUSE)
    assert not (quark.share / "games").exists()


# ---- together with M-1024: a share that is saved but was never copied ----


async def _saved_but_never_shown(quark, type):
    job = await quark.transfer.start(SHARE, type, select=PICK)
    shown = quark.openlist.listing
    quark.openlist.listing = lambda path: [] if path.endswith(job["id"]) else shown(path)
    out = await quark.transfer.run(job["id"])
    quark.openlist.listing = shown
    assert out["status"] == "failed" and "does not show all the saved files" in out["error"], out["error"]
    return out


@pytest.mark.parametrize("first", ["game", "movie"])
async def test_a_saved_share_goes_on_as_games_in_the_right_staging_folder(quark, first):
    """Also when it was started as another type: nothing was copied yet, so its files go where games arrive."""
    failed = await _saved_but_never_shown(quark, first)
    saves = len(quark.quark.saves)
    again = await quark.transfer.start(SHARE, "game", select=PICK)
    assert again["id"] == failed["id"] and again["continued"] == 1 and again["type"] == "game"
    assert again["staging"]["root"] == "share" and again["staging"]["openlist_dir"] == f"{SHARE_STAGING}/{failed['id']}"
    assert again["games"]["kept_names"] and again["target"]["games"][ZELDA] == {"title_id": A, "version": "0"}
    out = await quark.transfer.run(failed["id"])
    assert out["status"] == "downloaded" and len(quark.quark.saves) == saves, out["error"]
    assert not (quark.vs / "downloading" / failed["id"]).exists()
    assert (await quark.pipeline.organize(failed["id"], caller=MOUSE))["status"] == "done"
    assert f"Zelda [{A}][v0].nsp" in in_games(quark)


async def test_a_saved_share_of_games_can_go_on_as_a_video(quark):
    failed = await _saved_but_never_shown(quark, "game")
    again = await quark.transfer.start(SHARE, "tv", select=PICK)
    assert again["id"] == failed["id"] and again["staging"] == {
        "root": "VideoStation", "local_path": f"downloading/{failed['id']}", "openlist_dir": f"/local/downloading/{failed['id']}"}
    assert again["games"] is None and again["target"] is None
    assert (await quark.transfer.run(failed["id"]))["status"] == "downloaded"
    assert (quark.vs / "downloading" / failed["id"] / ZELDA).stat().st_size == 100


async def test_a_saved_share_goes_on_for_the_season_it_was_saved_for(quark):
    """M-1084, review R1 #3: what was said about the same files is not lost, whatever the job is in between."""
    failed = await _saved_but_never_shown(quark, "tv")
    for type, season in (("tv", None), ("tv", 2), ("anime", None), ("movie", None), ("tv", 2)):
        again = await quark.transfer.start(SHARE, type, select=PICK, season=season)
        assert again["id"] == failed["id"] and again["target"] is None
        quark.jobs.update(failed["id"], status="failed")
    before = quark.jobs.get(failed["id"])
    assert before["quark"]["season"] == 2 and before["quark"]["drive_dir"] == failed["quark"]["drive_dir"]
    with pytest.raises(ConflictError, match="for season 2; to go on with it does not make them season 1.*without season"):
        await quark.transfer.start(SHARE, "tv", select=PICK, season=1)
    assert quark.jobs.get(failed["id"]) == before


async def test_a_saved_share_goes_on_with_the_titles_of_both_search_results(quark):
    failed = await _saved_but_never_shown(quark, "tv")
    for title, kept, titles in (
            ("Show S02", "Show S02", ["Show S02"]), ("Show S01", "Show S01 / Show S02", ["Show S02", "Show S01"]),
            ("Show 4K", "Show 4K / Show S02 / Show S01", ["Show S02", "Show S01", "Show 4K"]),
            (None, "Show 4K / Show S02 / Show S01", ["Show S02", "Show S01", "Show 4K"])):
        again = await quark.transfer.start(SHARE, "tv", select=PICK, candidate={"id": "c", "title": title} if title else None)
        assert again["id"] == failed["id"] and again["candidate"]["title"] == kept and again["quark"]["titles"] == titles
        quark.jobs.update(failed["id"], status="failed")


@pytest.mark.parametrize("how", ["transferred again", "after a restart"])
async def test_an_old_staging_folder_does_not_show_where_openlist_writes_now(quark, how):
    """M-1024 review R9: the job folder is on the NAS from the first try, but OpenList points somewhere else by now."""
    failed = await _saved_but_never_shown(quark, "game")
    right, elsewhere = quark.openlist.share_dir, quark.tmp / "elsewhere"
    staging = quark.share / ".media-mcp" / "downloading" / failed["id"]
    assert staging.is_dir() and list(staging.iterdir()) == []  # what showed the place is removed again
    quark.openlist.share_dir = str(elsewhere)
    if how == "transferred again":
        assert (await quark.transfer.start(SHARE, "game", select=PICK))["id"] == failed["id"]
        out = await quark.transfer.run(failed["id"])
    else:
        quark.jobs.update(failed["id"], status="downloading")
        assert await quark.transfer.resume() == {"copies": 1, "failed": 0}
        await quark.transfer.wait_idle()
        out = quark.jobs.get(failed["id"])
    assert out["status"] == "failed" and "did not appear on the NAS" in out["error"] and not out.get("copy_started")
    assert not any(p == "/api/fs/copy" for p, _ in quark.openlist.requests)
    assert not any(p.is_file() for p in elsewhere.rglob("*"))

    quark.openlist.share_dir = right  # put right: goes on, nothing is saved again
    saves = len(quark.quark.saves)
    assert (await quark.transfer.start(SHARE, "game", select=PICK))["id"] == failed["id"]
    out = await quark.transfer.run(failed["id"])
    assert out["status"] == "downloaded" and len(quark.quark.saves) == saves, out["error"]


async def test_a_rollback_waits_until_the_games_are_in_their_folder(quark):
    """An image from before M-1026 would look for them in the wrong place, or file them into share/switch/games."""
    state = quark.settings.state_dir
    job = await quark.transfer.start(SHARE, "game", select=PICK)
    assert len(rollback_check.check(state)[0]) == 1
    await quark.transfer.run(job["id"])
    [line] = rollback_check.check(state)[0]
    assert f"{job['id']} (downloaded)" in line and "organize it" in line
    await quark.pipeline.organize(job["id"], caller=MOUSE)
    assert rollback_check.check(state) == ([], [])


async def test_reading_the_games_and_looking_at_earlier_jobs_take_what_the_call_has_left(quark, monkeypatch):
    """The share, the games folders and the earlier jobs are read one after the other in the same call (M-1035)."""
    given = []
    real = quark.transfer._earlier_save

    async def noted(ref, walk, share_fids, give_up, seconds):
        given.append(seconds)
        return await real(ref, walk, share_fids, give_up, seconds)

    def slow_library(storage, seconds):
        given.append(seconds)
        time.sleep(0.5)
        return []

    monkeypatch.setattr(quark_transfer, "game_library", slow_library)
    quark.transfer._earlier_save = noted
    await quark.transfer.start(SHARE, "game", select=["Switch/Mario"])
    assert given == [25.0, 30.0]  # as long as they may take, when there is time
    monkeypatch.setattr(callwatch, "CALL_LIMIT", 10.0)
    await quark.transfer.start(SHARE, "game", select=["Switch/Zelda"])
    assert 8.0 < given[2] <= 11.0 and 4.0 < given[3] <= 10.0 - 0.5 - quark_transfer.LAST_STEPS


async def test_a_failed_transfer_of_games_can_be_taken_back(quark):
    quark.openlist.write_files = {k: v for k, v in FILES.items() if k != ZELDA}
    job = await quark.transfer.start(SHARE, "game", select=PICK)
    out = await quark.transfer.run(job["id"])
    assert out["status"] == "failed" and f"share/.media-mcp/downloading/{job['id']} holds 3/4" in out["error"]
    late = quark.share / ".media-mcp" / "downloading" / job["id"] / ZELDA
    late.parent.mkdir(parents=True, exist_ok=True)
    late.write_bytes(b"x" * 100)
    back = await quark.transfer.recheck(job["id"])
    assert back["status"] == "downloaded" and back["staging"].startswith("share/.media-mcp/")


async def test_the_tool_says_where_the_games_are_and_what_keeps_its_name(quark, monkeypatch):
    import media_mcp.server as server_module

    monkeypatch.setattr(server_module, "caller_from_context", lambda ctx: MOUSE)
    t = quark.transfer
    mcp = server_module.build_server(t._s, quark=t._quark, openlist=t._openlist, storage=t._storage, jobs=quark.jobs)
    result = await mcp.call_tool("quark_share_save", {"share_url": SHARE, "type": "game", "select": PICK})
    blocks = result[0] if isinstance(result, tuple) else result
    out = json.loads(next(b.text for b in blocks if getattr(b, "type", "") == "text"))
    assert out["staging"] == f"share/.media-mcp/downloading/{out['job_id']}"
    assert out["games"]["kept_names"][0]["to"] == "share/games/Switch/Mario/本体.xci" and "archives" not in out
    for _ in range(500):
        job = quark.jobs.get(out["job_id"])
        if (job.get("quark_cleanup") or {}).get("status") == "done":
            break
        await asyncio.sleep(0.01)
    assert job["status"] == "downloaded", job["error"]


async def test_a_restart_says_where_the_files_of_an_interrupted_transfer_are(quark, monkeypatch):
    """M-1026 review R7 #2: games of a Quark transfer, stopped between two files. Nothing is moved again or tidied up."""
    job = await quark.transfer.start(SHARE, "game", select=PICK, caller="ci")
    job_id = job["id"]
    assert (await quark.transfer.run(job_id))["status"] == "downloaded"
    storage = quark.pipeline._storage
    real, moved = storage.move_no_replace, []
    stopped = threading.Event()

    def move(root, src, dst):
        if moved:
            stopped.wait(20)
            raise OSError("the process is gone")
        real(root, src, dst)
        moved.append(dst)

    monkeypatch.setattr(storage, "move_no_replace", move)
    old = asyncio.create_task(quark.pipeline.organize(job_id, caller=MOUSE))
    for _ in range(500):
        if moved and quark.jobs.get(job_id)["status"] == "organizing":
            break
        await asyncio.sleep(0.01)
    before = in_games(quark)
    assert len(before) == 1
    try:
        new = Pipeline(quark.settings, aria2=None, jellyfin=None, storage=Storage(quark.settings.storage_roots), jobs=quark.jobs,
                       guard=None, audit=quark.audit)
        assert (await new.resume())["failed"] == 1
        await new.wait_idle()
        now = quark.jobs.get(job_id)
        assert now["status"] == "failed" and "organize was interrupted" in now["error"]
        assert "1 in the library: share/games/" in now["error"] and "2 still in the job's folder: share/.media-mcp/" in now["error"]
        result = now["organize_result"]
        assert result["at_target"] == [f"share/{moved[0]}"] and len(result["in_staging"]) == 2 and result["missing"] == []
        assert in_games(quark) == before
    finally:
        old.cancel()
        stopped.set()
        await asyncio.gather(old, return_exceptions=True)
