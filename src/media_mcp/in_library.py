"""What the library already holds of the episodes (or the movie) in a finished download (M-1029).

Owner 2026-12-22: the tool lets the agent see the facts and carry out its own decision; it has no rule for an episode that
is there already. So this only looks and reports, for the dry run of media_organize. Nothing here refuses, skips or
replaces anything, and the real organize does not ask it.

- An episode is found by its season and number, whatever the extension or the rest of the file name: in every folder of
  the library with the title (and year), sub-folders included. A library file counts by its own name (SxxEyy, 1x02) or its
  number plus the season its folder states, and by the numbers Jellyfin gave it; both are shown (`by_name`, `by_jellyfin`).
  Where they disagree, nothing is confirmed: the file is in `maybe_in_library` of each episode one of them states.
- Every episode is answered by itself: a downloaded file that holds several (S02E07E08) has one entry for each, with the one
  it would be filed as in `filed_as`. That the library holds 07 says nothing about 08.
- **Not known is not "not there"**: `in_library` is an empty list only when every video in these folders is known to be
  another episode. It is null when only such a disputed file was found, when the library could not be read completely (`library.checked` false, with the reason), or when it holds
  videos nobody can number (`unnumbered`) or links that are not followed (`not_followed`): any of them may be the episode.
- Resolution: of a library file the one Jellyfin measured, else what its name says; of a downloaded file what its name (or
  folder) says, else what the title of the search result says it was chosen by (M-1049). `resolution_from` tells which, since
  names and titles are often wrong. Without any there is none.
"""

from __future__ import annotations

import logging
import posixpath
import re
import time
import unicodedata
from typing import Any

import anyio

from .errors import BackendError, MediaMCPError
from .jellyfin import JellyfinClient
from .jobs import unfinished_swaps
from .naming import VIDEO_EXT, episode_code, episode_numbers, find_same_title, media_folder, parse_episode
from .release import CN_NUMERAL, cn_number, goes_on, parse_resolution, parse_seasons, resolution_label, strip_seasons, strip_technical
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


def folder_seasons(folder: str) -> set[int]:
    """The seasons the name of one folder states."""
    if folder.strip().casefold() in _SPECIALS:
        return {0}
    m = _SEASON_FOLDER.match(folder.strip())
    return {int(m.group(1))} if m else parse_seasons(folder)


def folder_season(rel: str) -> int | None:
    """The season stated by the closest folder of `rel` that states exactly one, None without such a folder."""
    return next((s.pop() for folder in reversed(rel.split("/")[:-1]) if len(s := folder_seasons(folder)) == 1), None)


def stated_seasons(rel: str) -> list[set[int]]:
    """What each folder of `rel` and the file name say about the season, those that say nothing left out (M-1050)."""
    *folders, name = rel.split("/")
    return [s for s in [*map(folder_seasons, folders), parse_seasons(posixpath.splitext(name)[0])] if s]


# episodes next to a season: "[01-12]", "1-12集", "全12集", "EP01-12"
_EPISODES = re.compile(r"[\[(【]\s*01\s*[-~]\s*[1-9]\d{1,2}\s*(?:END|FIN)?\s*[\])】]|(?:\d{1,3}\s*[-~]\s*)?\d{1,3}\s*[集话話]"
                       r"|(?<![A-Za-z0-9])EP?\d{1,3}\s*[-~]\s*(?:EP?)?\d{1,3}", re.IGNORECASE)
_MAYBE_SEASON = re.compile(rf"\d|{CN_NUMERAL}\s*季|第\s*{CN_NUMERAL}(?=[\W_至到和与及]|$)")
_NAMES_SEASONS = re.compile(rf"(?:\d|{CN_NUMERAL})\s*季|seasons?[\s._-]*\d|\d(?:st|nd|rd|th)\s+season|(?<![a-z0-9])s\d{{1,2}}(?![0-9])", re.IGNORECASE)
_SEASON_RANGE = re.compile(r"(?<![a-z0-9])s(\d{1,2})\s*[-~]\s*s(\d{1,2})(?!\d)|第\s*(\d{1,2})\s*季?\s*[-~至到]\s*第?\s*(\d{1,2})\s*季", re.IGNORECASE)


def only_season(text: str) -> int | None:
    """The season a folder name, a title or a file name (`naming.without_episode`) states beyond doubt (M-1071). `parse_seasons` reads season 1
    from "Season 1 - 3", "S01 to 03" or "第1季至3季", too. There are too many ways to write that, so it is the other way round: None as soon as
    any other number is left that is not known to be something else."""
    text = unicodedata.normalize("NFKC", text).strip()
    seasons = folder_seasons(text)
    if len(seasons) != 1:
        return None
    [season] = seasons
    if season == 0 or _SEASON_FOLDER.match(text):
        return season
    rest = _EPISODES.sub(" ", strip_technical(strip_seasons(text, "\0")))
    return None if _MAYBE_SEASON.search(rest) or goes_on(rest.partition("\0")[2]) else season


def named_seasons(text: str) -> set[int] | None:
    """The seasons such a text certainly names, None when it is not about seasons at all (M-1071). It proves nothing about a single file, but a
    season that is not in it contradicts it; also the empty set does: it names some, in a way that is not understood."""
    text = unicodedata.normalize("NFKC", text)
    out = folder_seasons(text)
    for m in _SEASON_RANGE.finditer(text):
        first, last = (int(n) for n in m.groups() if n)
        out |= set(range(first, last + 1))
    return out if out or _NAMES_SEASONS.search(text) else None


# where numbers begin again, so that a bare "01" need not be episode 1 of the season (M-1084)
_APART = re.compile(
    rf"(?<![A-Za-z])(?:SPs?|OVAs?|OADs?|NC(?:OP|ED)|PV|Specials?|Extras?|Bonus|Movies?|Trailers?|Part|Pt|Cour|Vol|Volume|Dis[ck])(?![A-Za-z])|番外|特别篇|特典|预告|花絮|剧场版"
    rf"|[上中下](?:半季|半|部|篇)|第\s*(?:\d{{1,2}}|{CN_NUMERAL})\s*(?:部|辑|卷|篇)", re.IGNORECASE)
_LISTED = re.compile(r"(?:[+&、含附及和与]|(?<![A-Za-z])(?:with|and))\s*$", re.IGNORECASE)
# "Show 2", "Show II", "第二部": often the second season
_NTH = re.compile(rf"第\s*(\d{{1,2}}|{CN_NUMERAL})\s*部")
_SEQUEL = re.compile(r"[^\W\d_][\s._-]*(?:(?P<n>[2-9])(?!\d|[.~-]\d|\s*[集话話季])|(?<![A-Za-z])(?P<roman>II|III|IV|VI|VII|VIII|IX)(?![A-Za-z]))")
_ROMAN = {"II": 2, "III": 3, "IV": 4, "VI": 6, "VII": 7, "VIII": 8, "IX": 9}


def _parts_named(text: str) -> list[tuple[str, bool]]:
    """(each word that says so, whether it is only listed with something else: "全集+番外", "TV + SP")."""
    text = unicodedata.normalize("NFKC", text)
    return [(m.group(0), bool(_LISTED.search(text[:m.start()]))) for m in _APART.finditer(text)]


def counts_apart(folders: list[str], name: str, titles: list[str], season: int) -> str:
    """The word that says that this file is a special or in a part with numbers of its own, "" without one: in the file name (without its episode
    number), in any folder above it, however far up, or in a title of the search result. A folder or a title that lists it with something else says
    what is in a pack; the file is certainly not of that only when a folder below states the season."""
    for word, _ in _parts_named(name):
        return word
    for i, folder in enumerate(folders):
        for word, listed in _parts_named(folder):
            if not listed or season not in map(only_season, folders[i + 1:]):
                return word
    in_season = season in map(only_season, folders)
    for title in titles:
        for word, listed in _parts_named(title):
            # "第二部" by itself may be how the title says season 2
            if not (listed and in_season) and not (_nth(word) == season and named_seasons(title) is None):
                return word
    return ""


def _nth(text: str) -> int | None:
    m = _NTH.search(text)
    return (int(m[1]) if m[1].isdigit() else cn_number(m[1])) if m else None


def sequel_number(text: str) -> int | None:
    """N of "Show N" or "第N部": it states no season, but may well mean one."""
    text = unicodedata.normalize("NFKC", text)
    if (n := _nth(text)) is not None:
        return n
    m = _SEQUEL.search(strip_technical(text))
    return (int(m["n"]) if m["n"] else _ROMAN[m["roman"]]) if m else None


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


def item_numbers(item: dict[str, Any]) -> set[Number]:
    """The episodes Jellyfin says an item is."""
    season, first = item.get("ParentIndexNumber"), item.get("IndexNumber")
    if not isinstance(season, int) or not isinstance(first, int):
        return set()
    last = item.get("IndexNumberEnd")
    return {(season, e) for e in range(first, max(first, last if isinstance(last, int) else first) + 1)}


async def ask_jellyfin(jellyfin: JellyfinClient, base: str, library: str, files: list[dict[str, Any]], asked: set[Number],
                       named: dict[str, set[Number]]) -> tuple[dict[str, set[Number]], dict[str, str], str]:
    """What Jellyfin says about the library `files`: ({path: the episodes it is}, {path: "3840x2160"} as measured, "" or why
    it could not be asked completely). `named` = the episodes their names state. What matters are the files that are, by either
    of the two, one of the `asked` episodes, or that no name numbers."""
    held: dict[str, set[Number]] = {}
    measured: dict[str, str] = {}
    paths = {f"{base}/{f['path']}": f["path"] for f in files}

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
                    if path and item_numbers(i):
                        held.setdefault(path, set()).update(item_numbers(i))
                # files of one episode are one item, under the path of one of them: the others show only in its versions
                first = [i for i in episodes if item_numbers(i) & asked
                         or named.get(paths.get(str(i.get("Path") or ""), ""), set()) & asked]
                rest = [i for i in episodes if i not in first]
                for some in (first, rest):
                    for item in await jellyfin.with_versions([str(i["Id"]) for i in some]):
                        for source in item.get("MediaSources") or []:
                            path = paths.get(str(source.get("Path") or ""))
                            if not path:
                                continue
                            if item_numbers(item):
                                held.setdefault(path, set()).update(item_numbers(item))
                            video = next((s for s in source.get("MediaStreams") or [] if s.get("Type") == "Video"), {})
                            if video.get("Width") and video.get("Height"):
                                measured[path] = f"{video['Width']}x{video['Height']}"
                    # a file that matters and was not seen may be a version of any other episode
                    if all(p in held or (own and not own & asked) for p, own in named.items() if p.startswith(f"{folder}/")):
                        break
            why = ""
    except MediaMCPError as exc:
        why = str(exc)
    except Exception as exc:  # an answer of another shape: what the NAS shows stands without it
        log.exception("cannot read what Jellyfin says about the library files")
        why = f"Jellyfin's answer could not be read ({type(exc).__name__})"
    return held, measured, why


async def look(storage: Storage, jellyfin: JellyfinClient, base: str, *, library: str, title: str, year: int | None,
               videos: list[dict[str, Any]], numbers: dict[str, list[Number]] | None, source_title: str = "") -> dict[str, Any]:
    """{"files": one entry per video of the download and episode it holds, "library": where was looked and whether that worked}.
    `numbers` = the episodes of each video ([] = its name does not tell), None for a movie. `base` = VideoStation as
    Jellyfin sees it. `source_title` = the title of the search result the download came from, "" without one."""
    promised = _stated_resolution(source_title.replace("/", " "))
    if promised:
        promised["resolution_from"] = "search result"
    report, there = await anyio.to_thread.run_sync(read_library, storage, library, title, year)
    sure: dict[Number, list[dict[str, Any]]] = {}
    disputed: dict[Number, list[dict[str, Any]]] = {}
    named: dict[str, set[Number]] = {}
    known: dict[str, set[Number]] = {}
    measured: dict[str, str] = {}
    unsure = "; ".join(["the library could not be read completely (library.reason)"] * (not report["checked"])
                       + ["a link that was not followed (library.not_followed) may be it"] * ("not_followed" in report))
    if numbers is not None and there:
        asked = {n for own in numbers.values() for n in own}
        named = {f["path"]: set(library_numbers(f["rel"])) for f in there}
        known, measured, why = await ask_jellyfin(jellyfin, base, library, there, asked, named)
        if why:
            report["jellyfin_note"] = f"numbers and resolutions from Jellyfin are missing: {why}"
        for f in there:
            name, jf = named[f["path"]], known.get(f["path"], set())
            agreed = name & jf if name and jf else name | jf
            for number in name | jf:
                (sure if number in agreed else disputed).setdefault(number, []).append(f)
        unnumbered = [f"{ROOT}/{p}" for p, n in named.items() if not n and not known.get(p)]
        if unnumbered:
            report["unnumbered"] = unnumbered[:MAX_LISTED]
            report["unnumbered_count"] = len(unnumbered)
            unsure = "; ".join(filter(None, [unsure, "a library video whose episode cannot be told (library.unnumbered) may be it"]))

    def shown(f: dict[str, Any]) -> dict[str, Any]:
        size = {"resolution": measured[f["path"]], "resolution_from": "jellyfin"} if f["path"] in measured else (
            _stated_resolution(f["rel"]))
        said = {} if numbers is None else {"by_name": [episode_code(n) for n in sorted(named[f["path"]])],
                                           "by_jellyfin": [episode_code(n) for n in sorted(known.get(f["path"], set()))]}
        return {"file": f"{ROOT}/{f['path']}", "size": f["size"], **said, **size}

    def entry(v: dict[str, Any], own: list[Number], number: Number | None) -> dict[str, Any]:
        out: dict[str, Any] = {"file": v["path"], "size": v["size"], **(_stated_resolution(v["path"]) or promised)}
        found, maybe = there, []
        if numbers is not None:
            out["episode"] = episode_code(number) if number else None
            if number is None:
                return {**out, "in_library": None,
                        "note": "its name gives no episode number, so it was not compared; episode_overrides can give one"}
            if len(own) > 1:
                out["filed_as"] = episode_code(own[0])
            found, maybe = sure.get(number, []), disputed.get(number, [])
        doubts = [unsure] if unsure else []
        if maybe:
            out["maybe_in_library"] = [shown(f) for f in maybe]
            doubts.append("the file name and Jellyfin state different episodes for the files in maybe_in_library (by_name, "
                          "by_jellyfin)")
        out["in_library"] = [shown(f) for f in found] if found or not doubts else None
        if doubts:
            out["note"] = ("not known whether the library holds it" if not found else "there may be more") + f": {'; '.join(doubts)}"
        return out

    # one entry per episode, also for a file that holds several: each of them is there, or not, by itself (review R3)
    out = []
    for v in videos:
        own = (numbers or {}).get(v["path"]) or []
        out += [entry(v, own, number) for number in own or [None]]
    return {"files": out, "library": report}


# ---- library files exchanged for better ones (M-1050, replace.py) ----


async def series_files(jellyfin: JellyfinClient, base: str, library: str, folder: str) -> dict[str, dict[str, Any]]:
    """Every file Jellyfin lists for the series in `<library>/<folder>`: {path below VideoStation: {"numbers", "size", "seconds"}},
    size and seconds None when it does not say. MediaMCPError when it cannot be asked or does not know the series."""
    lib = next((lib for lib in await jellyfin.libraries() if f"{base}/{library}" in lib["locations"]), None)
    series = await jellyfin.series_at(lib["item_id"], f"{base}/{library}/{folder}") if lib else ""
    if not series:
        raise BackendError(f"Jellyfin does not list the series folder {library}/{folder}")
    inside = f"{base}/{library}/{folder}/"
    out: dict[str, dict[str, Any]] = {}
    ids = [str(i["Id"]) for i in await jellyfin.episodes(series) if i.get("Id")]
    for item in await jellyfin.with_versions(ids):
        for source in item.get("MediaSources") or [item]:
            path = str(source.get("Path") or "")
            if path.startswith(inside):
                ticks = source.get("RunTimeTicks") or item.get("RunTimeTicks")
                out[path.removeprefix(f"{base}/")] = {
                    "numbers": item_numbers(item), "size": source.get("Size"),
                    "seconds": ticks / 10_000_000 if isinstance(ticks, (int, float)) and ticks > 0 else None}
    return out


def listed_codes(files: dict[str, dict[str, Any]]) -> set[str]:
    """The episodes Jellyfin has, of what `series_files` found."""
    return {episode_code(n) for f in files.values() for n in f["numbers"]}


def on_nas(listed: dict[str, dict[str, Any]], there: set[str]) -> dict[str, dict[str, Any]]:
    """What `series_files` found, without what Jellyfin still lists although the NAS (`there`: all files of the series) does not have
    it. An item can be a folder, too (a disc)."""
    return {p: f for p, f in listed.items() if p in there or any(t.startswith(f"{p}/") for t in there)}


async def check_replaced(storage: Storage, jellyfin: JellyfinClient, base: str, job: dict[str, Any]) -> dict[str, Any] | None:
    """After a scan: does the library, on the NAS and in Jellyfin, hold each exchanged episode once, as the new file, and does
    Jellyfin still have every episode it had before (`replace.listed_before`)? None for a job without any exchange, else
    {"episodes_exchanged", "episodes_before", "episodes_now", "episodes_added", "problems"}; only no problems = all is well. What
    cannot be told is a problem as well."""
    rep = job.get("replace") or {}
    swaps, unfinished = [s for s in rep.get("swaps") or [] if s.get("state") == "done"], unfinished_swaps(job)
    if not swaps and not unfinished:
        return None
    # the library may be without these, whatever else is fine
    problems = [f"{s['episode']}: its exchange is not finished ({s.get('state')})" for s in unfinished]
    out: dict[str, Any] = {"episodes_exchanged": len(swaps), "episodes_before": 0, "episodes_now": 0, "episodes_added": [],
                           "problems": problems}
    of_series: dict[str, list[dict[str, Any]]] = {}
    for s in swaps:
        of_series.setdefault("/".join(s["in"][0]["to"].split("/")[:2]), []).append(s)
    for series, own in sorted(of_series.items()):
        before = set((rep.get("listed_before") or {}).get(series) or [])
        out["episodes_before"] += len(before)
        links: list[str] = []
        try:
            listed = await series_files(jellyfin, base, *series.split("/", 1))
            there, why = await anyio.to_thread.run_sync(storage.find_files, ROOT, series, lambda name: True, LOOK_TIMEOUT, links)
        except (MediaMCPError, OSError) as exc:
            there, why, listed = [], _reason(exc), {}
        if why or links:
            problems.append(f"未验证 (not verified): {ROOT}/{series}: " + (why or f"links are not followed ({', '.join(links[:3])})"))
            if not listed:
                continue
        sizes = {f["path"]: f["size"] for f in there}
        now = listed_codes(on_nas(listed, set(sizes)))  # what only Jellyfin still has is not there
        out["episodes_now"] += len(now)
        out["episodes_added"] += sorted(now - before) if before else []
        # every file of the series and the episodes its name or Jellyfin gives it
        holds = {p: {episode_code(n) for n in f["numbers"]} for p, f in listed.items()}
        for f in [f for f in there if is_video(f["path"])]:
            holds.setdefault(f["path"], set()).update(episode_code(n) for n in library_numbers(f["path"].split("/", 2)[-1]))
        replaced = {m["from"] for s in own for m in s["out"]}
        for s in own:
            code, new = s["episode"], s["in"][0]
            shown = listed.get(new["to"])
            if new["to"] not in sizes:
                problems.append(f"{code}: the new file is not on the NAS")
            elif sizes[new["to"]] != new["size"]:
                problems.append(f"{code}: the file on the NAS is not the new one any more ({sizes[new['to']]} instead of {new['size']} bytes)")
            elif shown is None:
                problems.append(f"{code}: the new file is not listed")
            elif isinstance(shown["size"], int) and shown["size"] != new["size"]:
                problems.append(f"{code}: Jellyfin still has the data of the replaced file")
            elif not shown["numbers"]:  # minutes after many files were added this is normal (M-1049)
                problems.append(f"{code}: Jellyfin has the new file but has not read its season / episode yet")
            elif code not in {episode_code(n) for n in shown["numbers"]}:
                problems.append(f"{code}: Jellyfin does not list the new file as this episode")
            still = [m["from"] for m in s["out"] if m["kind"] == "video" and m["from"] != new["to"] and m["from"] in holds]
            if still:
                problems.append(f"{code}: the replaced file is still listed ({', '.join(still)})")
            twice = [p for p, codes in holds.items() if p != new["to"] and p not in still and code in codes]
            if twice:
                problems.append(f"{code}: there is another file of this episode ({', '.join(twice)})")
        unknown = [p for p, codes in holds.items() if not codes and p not in replaced]
        if unknown:
            problems.append(f"未验证 (not verified): the episode of {', '.join(unknown[:3])} cannot be told, it may be one of the exchanged ones")
        if not before:
            problems.append(f"未验证 (not verified): which episodes of {series} Jellyfin had before is not known, so whether one is missing now "
                            "cannot be told")
        gone = sorted(before - now - {s["episode"] for s in own})
        if gone:
            problems.append(f"{', '.join(gone[:20])}: in Jellyfin before the exchange, now missing there or on the NAS")
    return out
