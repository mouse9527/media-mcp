"""What the library already holds of the episodes (or the movie) in a finished download (M-1029).

Owner 2026-12-22: the tool lets the agent see the facts and carry out its own decision; it has no rule for an episode that
is there already. So this only looks and reports, for the dry run of media_organize. Nothing here refuses, skips or
replaces anything, and the real organize does not ask it.

- An episode is found by its season and number, whatever the extension or the rest of the file name: in every folder of
  the library with the title (and year), sub-folders included. A library file counts by its own name (SxxEyy, 1x02) or its
  number plus the season its folder states, and by the numbers Jellyfin gave it.
- **Not known is not "not there"**: `in_library` is an empty list only when every video in these folders is known to be
  another episode. It is null when the library could not be read completely (`library.checked` false, with the reason), or when it holds
  videos nobody can number (`unnumbered`) or links that are not followed (`not_followed`): any of them may be the episode.
- Resolution: of a library file the one Jellyfin measured, else what its name says; of a downloaded file only what its name
  says. `resolution_from` tells which, since names are often wrong. Without either there is none.
"""

from __future__ import annotations

import logging
import posixpath
import re
import time
from typing import Any

import anyio

from .errors import MediaMCPError
from .jellyfin import JellyfinClient
from .naming import VIDEO_EXT, episode_code, episode_numbers, find_same_title, media_folder, parse_episode
from .release import parse_resolution, parse_seasons, resolution_label
from .storage import Storage

log = logging.getLogger("media_mcp.in_library")

ROOT = "VideoStation"
LOOK_TIMEOUT = 25.0  # seconds for reading the library folders; callers give a call up after 120
JELLYFIN_TIMEOUT = 25.0  # ... and for asking Jellyfin about the resolution
MAX_LISTED = 50
# what may hold an episode in the library, besides the files media-mcp places itself
LIBRARY_EXT = VIDEO_EXT | {".iso", ".img", ".strm", ".vob", ".ogm", ".divx", ".asf", ".3gp"}
_SEASON_FOLDER = re.compile(r"^(?:season|s)[ ._-]*(\d{1,2})$", re.IGNORECASE)
_SPECIALS = ("specials", "special", "特别篇")

Number = tuple[int, int]


def is_video(name: str) -> bool:
    return posixpath.splitext(name)[1].lower() in LIBRARY_EXT


def folder_season(rel: str) -> int | None:
    """The season stated by the closest folder of `rel` that states exactly one, None without such a folder."""
    for folder in reversed(rel.split("/")[:-1]):
        if folder.strip().casefold() in _SPECIALS:
            return 0
        m = _SEASON_FOLDER.match(folder.strip())
        seasons = {int(m.group(1))} if m else parse_seasons(folder)
        if len(seasons) == 1:
            return seasons.pop()
    return None


def library_numbers(rel: str) -> list[Number]:
    """The episodes a library file (path below its series folder) holds; [] when its name and folders do not tell."""
    parsed = parse_episode(rel)
    if parsed is None:
        return []
    season = parsed[0] if parsed[0] is not None else folder_season(rel)
    return [] if season is None else episode_numbers(rel, season)


def _stated_resolution(path: str) -> dict[str, str]:
    """From the file name, else the closest folder that states one."""
    height = next((h for part in reversed(path.split("/")) if (h := parse_resolution(part))), None)
    return {"resolution": resolution_label(height), "resolution_from": "name"} if height else {}


def _reason(exc: BaseException) -> str:
    return str(exc) if isinstance(exc, MediaMCPError) else f"the NAS reported an error ({type(exc).__name__})"


def read_library(storage: Storage, library: str, title: str, year: int | None) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """(the `library` part of the answer, every video file in the folders of this title: {"path", "size", "rel"})."""
    report: dict[str, Any] = {"checked": True, "looked_for": f"{ROOT}/{library}/{media_folder(title, year, None)}", "folders": []}
    files: list[dict[str, Any]] = []
    problems: list[str] = []
    links: list[str] = []
    deadline = time.monotonic() + LOOK_TIMEOUT
    try:
        names = storage.folder_names(ROOT, library)
    except (MediaMCPError, OSError) as exc:
        names = []
        problems.append(f"{ROOT}/{library}: {_reason(exc)}")
    same = find_same_title(names, title, year)
    other_year = [f"{ROOT}/{library}/{n}" for n in find_same_title(names, title, None) if n not in same]
    if other_year:
        report["other_year"] = other_year  # the same title with another year: not looked into
    for name in same:
        report["folders"].append(f"{ROOT}/{library}/{name}")
        try:
            found, why = storage.find_files(ROOT, f"{library}/{name}", is_video, max(0.0, deadline - time.monotonic()), links)
        except (MediaMCPError, OSError) as exc:
            found, why = [], f"{ROOT}/{library}/{name}: {_reason(exc)}"
        files += [{**f, "rel": f["path"].split("/", 2)[-1]} for f in found]
        if why:
            problems.append(why)
    if links:
        report["not_followed"] = [f"{ROOT}/{p}" for p in links[:MAX_LISTED]]
    if problems:
        report["checked"] = False
        report["reason"] = ("没查到（not known what the library holds, which is not the same as nothing being there）: "
                            + "; ".join(problems[:3]))
    return report, files


async def ask_jellyfin(jellyfin: JellyfinClient, base: str, library: str, files: list[dict[str, Any]], asked: set[Number],
                       unnumbered: set[str]) -> tuple[dict[str, set[Number]], dict[str, str], str]:
    """What Jellyfin says about the library `files`: ({path: the episodes it is}, {path: "3840x2160"} as measured, "" or why
    it could not be asked completely). Measured are the `asked` episodes; for the `unnumbered` paths every episode is
    looked through, if need be."""
    held: dict[str, set[Number]] = {}
    measured: dict[str, str] = {}
    paths = {f"{base}/{f['path']}": f["path"] for f in files}

    def numbers(item: dict[str, Any]) -> set[Number]:
        season, first = item.get("ParentIndexNumber"), item.get("IndexNumber")
        if not isinstance(season, int) or not isinstance(first, int):
            return set()
        last = item.get("IndexNumberEnd")
        return {(season, e) for e in range(first, max(first, last if isinstance(last, int) else first) + 1)}

    why = f"Jellyfin did not answer within {JELLYFIN_TIMEOUT:g}s"
    try:
        with anyio.move_on_after(JELLYFIN_TIMEOUT):
            lib = next((lib for lib in await jellyfin.libraries() if f"{base}/{library}" in lib["locations"]), None)
            if lib is None:
                return held, measured, f"no Jellyfin library has the folder {base}/{library}"
            for folder in sorted({"/".join(f["path"].split("/", 2)[:2]) for f in files}):
                series = await jellyfin.series_at(lib["item_id"], f"{base}/{folder}")
                if not series:
                    continue
                episodes = [i for i in await jellyfin.episodes(series) if i.get("Id")]
                for i in episodes:
                    path = paths.get(str(i.get("Path") or ""))
                    if path and numbers(i):
                        held.setdefault(path, set()).update(numbers(i))
                # files of one episode are one item, under the path of one of them: the others show only in its versions
                every = any(p.startswith(f"{folder}/") and p not in held for p in unnumbered)
                wanted = [i for i in episodes if every or numbers(i) & asked or asked & held.get(paths.get(str(i.get("Path") or ""), ""), set())]
                for item in await jellyfin.with_versions([str(i["Id"]) for i in wanted]):
                    for source in item.get("MediaSources") or []:
                        path = paths.get(str(source.get("Path") or ""))
                        if not path:
                            continue
                        if numbers(item):
                            held.setdefault(path, set()).update(numbers(item))
                        video = next((s for s in source.get("MediaStreams") or [] if s.get("Type") == "Video"), {})
                        if video.get("Width") and video.get("Height"):
                            measured[path] = f"{video['Width']}x{video['Height']}"
            why = ""
    except MediaMCPError as exc:
        why = str(exc)
    except Exception as exc:  # an answer of another shape: what the NAS shows stands without it
        log.exception("cannot read what Jellyfin says about the library files")
        why = f"Jellyfin's answer could not be read ({type(exc).__name__})"
    return held, measured, why


async def look(storage: Storage, jellyfin: JellyfinClient, base: str, *, library: str, title: str, year: int | None,
               videos: list[dict[str, Any]], numbers: dict[str, list[Number]] | None) -> dict[str, Any]:
    """{"files": one entry per video of the download, "library": where was looked and whether that worked}.
    `numbers` = the episodes of each video ([] = its name does not tell), None for a movie. `base` = VideoStation as
    Jellyfin sees it."""
    report, there = await anyio.to_thread.run_sync(read_library, storage, library, title, year)
    by_number: dict[Number, list[dict[str, Any]]] = {}
    measured: dict[str, str] = {}
    unsure = "; ".join(["the library could not be read completely (library.reason)"] * (not report["checked"])
                       + ["a link that was not followed (library.not_followed) may be it"] * ("not_followed" in report))
    if numbers is not None and there:
        asked = {n for own in numbers.values() for n in own}
        held = {f["path"]: set(library_numbers(f["rel"])) for f in there}
        known, measured, why = await ask_jellyfin(jellyfin, base, library, there, asked, {p for p, n in held.items() if not n})
        if why:
            report["jellyfin_note"] = f"numbers and resolutions from Jellyfin are missing: {why}"
        for f in there:
            for number in held[f["path"]] | known.get(f["path"], set()):
                by_number.setdefault(number, []).append(f)
        unnumbered = [f"{ROOT}/{p}" for p, n in held.items() if not n and not known.get(p)]
        if unnumbered:
            report["unnumbered"] = unnumbered[:MAX_LISTED]
            report["unnumbered_count"] = len(unnumbered)
            unsure = "; ".join(filter(None, [unsure, "a library video whose episode cannot be told (library.unnumbered) may be it"]))

    def shown(f: dict[str, Any]) -> dict[str, Any]:
        size = {"resolution": measured[f["path"]], "resolution_from": "jellyfin"} if f["path"] in measured else (
            _stated_resolution(f["rel"]))
        return {"file": f"{ROOT}/{f['path']}", "size": f["size"], **size}

    out = []
    for v in videos:
        entry: dict[str, Any] = {"file": v["path"], "size": v["size"], **_stated_resolution(v["path"])}
        found = there
        if numbers is not None:
            own = numbers.get(v["path"]) or []
            entry["episode"] = episode_code(own[0]) if own else None
            if len(own) > 1:
                entry["also_holds"] = [episode_code(n) for n in own[1:]]
            found = list({f["path"]: f for n in own for f in by_number.get(n, [])}.values())
            if not own:
                entry["in_library"] = None
                entry["note"] = "its name gives no episode number, so it was not compared; episode_overrides can give one"
                out.append(entry)
                continue
        entry["in_library"] = [shown(f) for f in found] if found or not unsure else None
        if unsure:
            entry["note"] = ("not known whether the library holds it" if not found else "there may be more") + f": {unsure}"
        out.append(entry)
    return {"files": out, "library": report}
