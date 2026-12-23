"""Games: where they go, how they are named, and whether one is there already (M-864, M-1026).

- New games go to `share/games` (Owner 2026-12-22), the folder that is on the NAS already and also holds emulators and
  whole collections. Its name is lower case (looked up on the NAS 2026-12-22): written any other way it would be a second
  folder next to it. `share/switch/games`, where games went before, is only looked at. What is in either folder is not moved, renamed, overwritten or deleted.
- A file whose own name states a TitleID and a version is named `<Name> [<TitleID>][v<N>].<ext>` ("[UPD] " / "[DLC] " in
  front for updates / DLC). Nothing is guessed: when the name lacks one of them, states several, or holds no game name,
  the file keeps its name and the plan says why (`kept_names`). It then also keeps its whole path from the top of the share
  or torrent, whatever part of it was chosen: names such as `base.nsp` only say in their folder which game they are, and
  two games of one share never get the same place.
- Archives are not unpacked; they keep their names too (the parts of a split one need them).
- "There already" is decided against both folders, sub-folders included: the same TitleID and version, or a file in the very
  place the new one would get. A file name and a size prove nothing (`base.xci`; cartridge images come in a few sizes), so
  that, and the same TitleID with a version unknown, is only reported (`maybe_there`).
- When the folders cannot be read completely, nothing is known to be missing there: refused, not taken as "not there".

One function (`plan_game`) decides all of it, for the check before a download or transfer and again for media_organize.
"""

from __future__ import annotations

import posixpath
import re
import time
from typing import Any

from .archives import is_archive
from .errors import ConflictError, MediaMCPError
from .naming import _plan, clean_name
from .storage import Storage

GAME_EXT = {".nsp", ".xci", ".nsz", ".xcz"}
GAMES_DIR = "games"
OLD_GAMES_DIR = "switch/games"

_TITLE_ID = re.compile(r"(?<![0-9A-Za-z])(01[0-9A-Fa-f]{14})(?![0-9A-Za-z])")
_VERSION = re.compile(r"\[v(\d+)\]", re.IGNORECASE)
_BRACKETS = re.compile(r"\[[^\]]*\]|\([^)]*\)|【[^】]*】")
_MAX_NAME_BYTES = 255  # of one file name on the NAS


def is_game_file(path: str) -> bool:
    """What is put into the games folder: game files, and archives as they are."""
    return posixpath.splitext(path)[1].lower() in GAME_EXT or is_archive(path)


def game_identity(filename: str) -> tuple[str, str] | None:
    """(TitleID, version) as the file name states them, e.g. "Name [0100ABCD12340000][v65536].nsp". The version is ""
    when the name states none (or several). None without exactly one TitleID."""
    ids = {t.upper() for t in _TITLE_ID.findall(filename)}
    if len(ids) != 1:
        return None
    versions = {str(int(v)) for v in _VERSION.findall(filename)}
    return ids.pop(), versions.pop() if len(versions) == 1 else ""


def _game_kind(title_id: str) -> str:
    return {"000": "", "800": "[UPD] "}.get(title_id[-3:], "[DLC] ")


def _base_game(title_id: str) -> int:
    """The same number for a game, its updates (…800) and its DLC (…1001 and up)."""
    return int(title_id, 16) & ~0x1FFF


def game_library(storage: Storage, timeout: float) -> list[dict[str, Any]]:
    """Every game on the NAS now ({"path" below share, "size"}). MediaMCPError when the two folders cannot be read completely
    (within `timeout` seconds together): then it cannot be told what is there already."""
    files: list[dict[str, Any]] = []
    deadline = time.monotonic() + timeout
    for folder in (GAMES_DIR, OLD_GAMES_DIR):
        found, why = storage.find_files("share", folder, is_game_file, max(0.0, deadline - time.monotonic()))
        if why:
            raise MediaMCPError(f"cannot tell whether the games are on the NAS already: {why}. Nothing was started or moved; "
                                "try again later, and tell the user if it happens again")
        files += found
    return files


def _library_identity(path: str) -> tuple[str, str] | None:
    """Of a game on the NAS: from its file name, else from the closest folder that states one."""
    return next((i for i in map(game_identity, reversed(path.split("/"))) if i), None)


class _Library:
    def __init__(self, files: list[dict[str, Any]]) -> None:
        self._files = [(f["path"], int(f["size"]), _library_identity(f["path"])) for f in files]

    def holds(self, file: dict[str, Any], target: str, title_id: str, version: str) -> str:
        """Why the file cannot be added, or ""."""
        for path, size, identity in self._files:
            if title_id and version and identity == (title_id, version):
                return f"share/{path} already holds [{title_id}][v{version}]"
            if path.casefold() == target.casefold():  # without regard to case: over SMB both would be one file
                other = file.get("size") not in (None, size)
                return f"share/{path} already exists" + (" with another size, maybe another game; it is not overwritten" if other else "")
        return ""

    def maybe(self, file: dict[str, Any], title_id: str, version: str) -> list[dict[str, str]]:
        """What may be the same game although it cannot be told."""
        name, new_size = posixpath.basename(file["path"]).casefold(), file.get("size")
        out = []
        for path, size, identity in self._files:
            if title_id and identity and identity[0] == title_id and not (version and identity[1]):
                out.append({"there": f"share/{path}", "why": "same TitleID, a version is not known"})
            elif posixpath.basename(path).casefold() == name and new_size in (None, size):
                out.append({"there": f"share/{path}", "why": "same file name" + ("" if new_size is None else " and size")})
        return out


def _new_name(filename: str, name: str, title_id: str, version: str) -> tuple[str, str]:
    """(new file name, "") or ("", why the file keeps its own)."""
    if is_archive(filename):
        return "", "an archive: it is not unpacked and keeps its name"
    if not title_id:
        return "", "its name does not state one TitleID (16 hex digits)"
    if not version:
        return "", "its name does not state one version ([vN])"
    stem, ext = posixpath.splitext(filename)
    try:
        game = name or clean_name(_BRACKETS.sub(" ", stem), "name")
    except MediaMCPError as exc:
        return "", f"no usable game name in it ({exc})"
    new = f"{_game_kind(title_id)}{game} [{title_id}][v{version}]{ext.lower()}"
    if len(new.encode("utf-8")) > _MAX_NAME_BYTES:
        return "", "the new name would be too long for the NAS"
    return new, ""


def plan_game(files: list[dict[str, Any]], library: list[dict[str, Any]], *, base: str = "", name: str = "",
              title_id: str = "", version: str = "") -> dict[str, Any]:
    """Where the files of a download ({"path", "size"}; size None = not known yet) go. `library` = game_library().
    `base` = where `files` start in the share (the path of the chosen folder), "" at its top.
    `title_id` / `version` are what the user or the source states for a single file whose name does not; `name` = the name
    of the one game in the download. ConflictError when any of the games is there already."""
    games = [f for f in files if is_game_file(f["path"])]
    if not games:
        raise MediaMCPError("no .nsp / .xci / .nsz / .xcz file and no archive in the download; nothing for the games folder")
    title_id, version = (title_id or "").strip().upper(), str(version or "").strip().lstrip("vV")
    if (title_id or version) and len(games) > 1:
        raise MediaMCPError("title_id / version can only be given when the download holds one game file")
    if title_id and not _TITLE_ID.fullmatch(title_id):
        raise MediaMCPError("title_id must be the TitleID: 16 hex digits starting with 01")
    if version and not re.fullmatch(r"[0-9]+", version):
        raise MediaMCPError("version must be a number (e.g. 0, 65536)")
    version = str(int(version)) if version else ""
    name = clean_name(name, "title") if name else ""

    stated = {f["path"]: game_identity(posixpath.basename(f["path"])) or ("", "") for f in games}
    if name and len({_base_game(i[0]) for i in stated.values() if i[0]}) > 1:
        raise MediaMCPError("title is the name of one game, but this download holds several; leave title empty, then each "
                            "file is named after its own name")
    there = _Library(library)
    moves, kept, taken, maybe = [], [], [], []
    for f in games:
        filename = posixpath.basename(f["path"])
        tid, ver = title_id or stated[f["path"]][0], version or stated[f["path"]][1]
        new, why = _new_name(filename, name, tid, ver)
        target = f"{GAMES_DIR}/{new or posixpath.join(base, f['path'])}"
        found = there.holds(f, target, tid, ver)
        if found:
            taken.append(f"{filename}: {found}")
            continue
        maybe += [{"file": f["path"], **m} for m in there.maybe(f, tid, ver)]
        if why:
            kept.append({"file": f["path"], "to": f"share/{target}", "reason": why})
        moves.append({"from": f["path"], "to": target, "size": f.get("size"), "kind": "game", "title_id": tid, "version": ver})
    if taken:
        raise ConflictError(
            f"{len(taken)} of {len(games)} game file(s) are on the NAS already, nothing was started or moved: "
            + "; ".join(taken[:5]) + (f"; and {len(taken) - 5} more" if len(taken) > 5 else "")
            + ". Tell the user; the others can still be taken without them")
    plan = _plan("share", None, GAMES_DIR, moves, files, [], {"name": name or None})
    summary: dict[str, Any] = {"dest": f"share/{GAMES_DIR}", "kept_names": kept[:50], "maybe_there": maybe[:20],
                               "not_placed": plan["left"][:50]}
    return {**plan, "games": summary}


def check_games(files: list[dict[str, Any]], library: list[dict[str, Any]],
                base: str = "") -> tuple[dict[str, dict[str, str]], dict[str, Any]]:
    """The check before anything is downloaded or saved: ({path: {"title_id", "version"} as checked}, the plan's summary
    for the caller). Raises like plan_game."""
    plan = plan_game(files, library, base=base)
    checked = {m["from"]: {"title_id": m["title_id"], "version": m["version"]} for m in plan["moves"] if m["title_id"]}
    return checked, plan["games"]
