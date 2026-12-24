"""Organize plans: where the files of a finished download go and how they are named (pure functions).

Conventions (S0, M-860, and the M-864 decisions):
- movie  -> VideoStation/Movie/<Title> (<Year>) [tmdbid-N]/<Title> (<Year>).<ext>
- tv     -> VideoStation/TV/<Title> (<Year>) [tmdbid-N]/Season 01/<Title> S01E01.<ext>
- anime  -> VideoStation/Anime/... same structure as tv
- game   -> share/games/..., see games.py (M-1026)
- other  -> share/software/<kind>/... or share/os-images/<kind>/... (M-872 layout), structure kept

A plan never overwrites: every target is checked by the caller before anything moves, and the move
itself refuses existing targets. Existing series folders are reused (new episodes of a known show);
an existing movie folder for the same title and year is a conflict.
"""

from __future__ import annotations

import posixpath
import re
import unicodedata
from typing import Any, Iterator

from .errors import ConflictError, MediaMCPError
from .release import CN_NUMERAL, goes_on, only_technical, strip_seasons, strip_technical

VIDEO_EXT = {".mkv", ".mp4", ".m4v", ".avi", ".mov", ".ts", ".m2ts", ".wmv", ".webm", ".flv", ".rmvb", ".mpg", ".mpeg"}
SUBTITLE_EXT = {".srt", ".ass", ".ssa", ".vtt", ".sub", ".idx", ".sup"}
OTHER_CATEGORIES = {
    "software": ("windows", "mac", "android", "车机", "ios", "xiaomi", "drivers", "src"),
    "os-images": ("windows", "macos", "linux", "vmware", "dsm", "phone-rom"),
}
LIBRARIES = {"movie": "Movie", "tv": "TV", "anime": "Anime"}

_FORBIDDEN = re.compile(r'[\\/:*?"<>|\x00-\x1f\x7f]')
_TMDB_SUFFIX = re.compile(r"\s*\[tmdbid-\d+\]\s*$", re.IGNORECASE)
_YEAR_SUFFIX = re.compile(r"\s*\((\d{4})\)\s*$")
_SAMPLE = re.compile(r"(^|[^a-z])sample([^a-z]|$)", re.IGNORECASE)
_EPISODE_PATTERNS = [
    re.compile(r"(?<![A-Za-z0-9])S(\d{1,2})[ ._-]*E[Pp]?(\d{1,4})(?!\d)", re.IGNORECASE),
    re.compile(r"(?<![0-9])(\d{1,2})x(\d{2,3})(?![0-9])"),
    re.compile(r"第\s*(\d{1,4})\s*[集话話]"),
    re.compile(r"(?<![A-Za-z0-9])EP?\s?(\d{1,4})(?![0-9])", re.IGNORECASE),
    re.compile(r"\[(\d{1,3})(?:v\d)?\]"),
    re.compile(r"\s-\s(\d{1,3})(?:v\d)?(?=$|[\s\[(.])"),
    re.compile(r"^(\d{1,3})(?:v\d)?$"),
]
# "05 4K", "05[1080p]": the number first and behind it nothing but what `only_technical` knows (M-1084); the last pattern that is tried
_NUMBER_FIRST = re.compile(r"^(\d{1,3})(?:v\d)?(?=[\s._\-\[(【（])")
_DASH, _FIRST = 5, len(_EPISODE_PATTERNS)  # which one `_readings` says it was
# in front of " - 05": what could make it the end of a range ("Show 01 - 03", "Season 1 - 3", "第一季 - 3") or the number of something else
_MAY_BEGIN = re.compile(
    rf"\d|第|季|season|(?:{CN_NUMERAL}|[至到]|(?<![A-Za-z])(?:[IVX]+|one|two|three|four|five|six|seven|eight|nine|ten))\s*$", re.IGNORECASE)
# after SxxEyy: "S01E01E02" / "S01E01-E03" / "S01E01-03" (not "S01E01-1080p")
_MORE_EPISODES = re.compile(r"(-?)EP?(\d{1,4})(?!\d)|(-)(\d{1,4})(?![0-9A-Za-z])", re.IGNORECASE)
# in front of an episode: what may be the beginning of a range; and a name that says it holds many
_BEGINS = re.compile(rf"\d|第\s*{CN_NUMERAL}(?=[\W_至到和与及]|$)|[至到]\s*$")
_MANY = re.compile(r"合集|合辑|全集|(?<![A-Za-z])(?:complete|batch|collection)(?![A-Za-z])", re.IGNORECASE)
# "EP03-05", "S01E03 - 05", "第03集至05集", "[03-05]"; and with numerals, or up to the end
_TO = r"(?:[-–—~〜&+、,至到和与及]|(?<![A-Za-z])(?:to|and)(?![A-Za-z]))"
_EPISODE_RANGE = re.compile(
    r"(?:(?:(?<![A-Za-z0-9])S\d{1,2}[ ._-]*EP?|(?<![0-9])\d{1,2}x|(?<![A-Za-z0-9])EP?\s?|第\s*)(?P<first>\d{1,4})(?:v\d)?\s*[集话話]?"
    r"|(?:^|[\[(【])\s*(?P<bare>\d{1,3}))"
    rf"(?P<to>\s*{_TO}\s*)(?:S\d{{1,2}}[ ._-]*)?(?:第\s*|EP?\s?)?(?P<last>\d{{1,4}})(?:v\d|end|fin)?(?P<unit>\s*[集话話])?(?![A-Za-z0-9])(?!\s*季)",
    re.IGNORECASE)
_CN_RANGE = re.compile(rf"第\s*(?:\d{{1,4}}|{CN_NUMERAL})\s*[集话話]?\s*{_TO}\s*(?:第?\s*(?:\d{{1,4}}|{CN_NUMERAL})\s*[集话話]|大结局)")
_MAX_RANGE = 50  # episodes one file may state as a range
_OVERRIDE = re.compile(r"^S(\d{1,2})E(\d{1,4})$", re.IGNORECASE)


def clean_name(value: str, what: str = "title") -> str:
    value = _FORBIDDEN.sub(" ", str(value or ""))
    value = re.sub(r"\s+", " ", value).strip().strip(".").strip()
    if not value or value in (".", ".."):
        raise MediaMCPError(f"{what} must not be empty")
    if len(value) > 150:
        raise MediaMCPError(f"{what} is too long (max 150 characters)")
    return value


def check_year(year: int | None) -> int | None:
    if not year:
        return None
    year = int(year)
    if not 1880 <= year <= 2100:
        raise MediaMCPError("year must be between 1880 and 2100")
    return year


def check_tmdb(tmdb_id: int | None) -> int | None:
    if not tmdb_id:
        return None
    tmdb_id = int(tmdb_id)
    if tmdb_id <= 0:
        raise MediaMCPError("tmdb_id must be a positive number")
    return tmdb_id


def media_folder(title: str, year: int | None, tmdb_id: int | None) -> str:
    name = f"{title} ({year})" if year else title
    return f"{name} [tmdbid-{tmdb_id}]" if tmdb_id else name


def _norm(name: str) -> str:
    return re.sub(r"\s+", " ", name).strip().casefold()


def strip_folder(name: str) -> tuple[str, int | None]:
    """'Title (2020) [tmdbid-1]' -> ('title', 2020); used to find an existing folder for the same title."""
    base = _TMDB_SUFFIX.sub("", name)
    m = _YEAR_SUFFIX.search(base)
    year = int(m.group(1)) if m else None
    if m:
        base = base[: m.start()]
    return _norm(base), year


def same_name(a: str, b: str) -> bool:
    return _norm(a) == _norm(b)


def find_same_title(entries: list[str], title: str, year: int | None) -> list[str]:
    want = _norm(title)
    out = []
    for entry in entries:
        name, entry_year = strip_folder(entry)
        if name == want and (year is None or entry_year is None or entry_year == year):
            out.append(entry)
    return sorted(out)


def check_category(category: str) -> str:
    category = (category or "").strip().strip("/")
    group, _, kind = category.partition("/")
    if group not in OTHER_CATEGORIES or kind not in OTHER_CATEGORIES[group]:
        choices = ", ".join(f"{g}/{k}" for g, kinds in OTHER_CATEGORIES.items() for k in kinds)
        raise MediaMCPError(f"category must be one of: {choices}")
    return f"{group}/{kind}"


def _ext(path: str) -> str:
    return posixpath.splitext(path)[1].lower()


def _stem(path: str) -> str:
    return posixpath.splitext(posixpath.basename(path))[0]


def _videos(files: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    videos = [f for f in files if _ext(f["path"]) in VIDEO_EXT]
    real = [f for f in videos if not _SAMPLE.search(_stem(f["path"]))]
    return (real or videos), [f for f in videos if f not in (real or videos)]


def main_videos(files: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The video files that count (samples dropped unless there is nothing else)."""
    return _videos(files)[0]


def subtitles_of(video: dict[str, Any], files: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The subtitle files that belong to this video and to no other one of the download ("Show 1.5.ass" is not of
    "Show 1.mkv" when there is a "Show 1.5.mkv")."""
    longer = [_stem(v["path"]) + "." for v in files
              if _ext(v["path"]) in VIDEO_EXT and posixpath.dirname(v["path"]) == posixpath.dirname(video["path"])
              and len(_stem(v["path"])) > len(_stem(video["path"]))]
    return [f for f, _ in _sidecars(video, files) if not posixpath.basename(f["path"]).startswith(tuple(longer))]


def _subtitles(videos: list[dict[str, Any]], files: list[dict[str, Any]]) -> dict[str, list[tuple[dict[str, Any], str]]]:
    """{video path: its subtitle files, each with the suffix after the video's stem}. A subtitle has one owner, so it is never
    planned twice (M-1029): the video with the longest matching name, the first one when two differ only in extension."""
    out: dict[str, list[tuple[dict[str, Any], str]]] = {v["path"]: [] for v in videos}
    best: dict[str, tuple[int, str, dict[str, Any], str]] = {}
    for v in videos:
        for f, suffix in _sidecars(v, files):
            length = len(_stem(v["path"]))
            if f["path"] not in best or length > best[f["path"]][0]:
                best[f["path"]] = (length, v["path"], f, suffix)
    for f in files:
        if f["path"] in best:
            _, owner, _, suffix = best[f["path"]]
            out[owner].append((f, suffix))
    return out


def _sidecars(video: dict[str, Any], files: list[dict[str, Any]]) -> list[tuple[dict[str, Any], str]]:
    """Subtitle files next to a video whose name starts with the video's stem -> (file, suffix)."""
    vdir, vstem = posixpath.dirname(video["path"]), _stem(video["path"])
    out = []
    for f in files:
        if _ext(f["path"]) not in SUBTITLE_EXT or posixpath.dirname(f["path"]) != vdir:
            continue
        name = posixpath.basename(f["path"])
        if name.startswith(vstem + "."):
            out.append((f, name[len(vstem) :]))
    return out


def _readings(stem: str) -> Iterator[tuple[int, re.Match[str]]]:
    """(which pattern, its match) for every way to read an episode number in the name; the first one counts."""
    for i, pattern in enumerate(_EPISODE_PATTERNS):
        if m := pattern.search(stem):
            yield i, m
    m = _NUMBER_FIRST.match(stem)
    if m and only_technical(stem[m.end():]):
        yield _FIRST, m


def parse_episode(path: str) -> tuple[int | None, int] | None:
    for i, m in _readings(_stem(path)):
        return (int(m.group(1)), int(m.group(2))) if i < 2 else (None, int(m.group(1)))
    return None


def loosely_numbered(path: str) -> bool:
    """Whether the episode is only read from "Show - 05" or "05 4K" (M-1084). `without_episode` accepts these when nothing speaks against
    it; still they are no word for an episode, so media_replace looks at the duration, too."""
    return next((i in (_DASH, _FIRST) for i, _ in _readings(_stem(path))), False)


def stated_episodes(path: str) -> set[tuple[int | None, int]]:
    """Every (season or None, episode) the file name states outright (SxxEyy, 1x02, 第N集, EPnn), not only the first one, which is
    what a file is named after; without any of these what `parse_episode` reads (M-1050)."""
    stem, out = _stem(path), set()
    for i, pattern in enumerate(_EPISODE_PATTERNS[:4]):
        out |= {(int(m.group(1)), int(m.group(2))) if i < 2 else (None, int(m.group(1))) for m in pattern.finditer(stem)}
    parsed = parse_episode(path)
    return out or ({parsed} if parsed else set())


def names_several_episodes(path: str) -> bool:
    """Whether the file name says outright that it holds several episodes (M-1071). Not every way to write that is known: `without_episode` leaves
    the others, and what can be read in two ways ("Show 01 - 03", "S01E05 - 12 Monkeys"), to the user."""
    stem = strip_technical(unicodedata.normalize("NFKC", _stem(path)), years=False).strip()
    marked = any(p.search(stem) for p in _EPISODE_PATTERNS[:4])
    if _CN_RANGE.search(stem):
        return True
    for m in _EPISODE_RANGE.finditer(stem):
        first, last, tail = int(m["first"] or m["bare"]), int(m["last"]), stem[m.end():]
        if last <= first or (first < 1000 and 1900 <= last < 2100):  # a year
            continue
        if m["bare"] and (marked or re.match(r"-\d", tail)):  # "S01E05 (1-2)", "11-22-63"
            continue
        # a spaced dash may as well begin the title
        words = re.search(r"[^\W\d_]", re.sub(r"[\[(【][^\])】]*[\])】]", " ", tail))
        if not re.search(r"\s", m["to"]) or re.search(r"[~〜至到]", m["to"]) or m["unit"] or not words:
            return True
    if marked or not _MANY.search(stem):  # "XX全集 第05集" is one file of a pack
        return False
    rest = strip_seasons(stem)
    return not re.search(r"\d", rest) or bool(re.search(r"\d\s*[-~〜至到]\s*\d", rest))


def without_episode(path: str) -> str | None:
    """The file name without its episode number, when it certainly holds this one episode (M-1071): SxxEyy or 1x02, else 第N集, EPnn, [NN], a
    name that is only the number, also with the resolution and the like behind it ("05 4K", M-1084), or " - 05"; and nothing else in it can be
    a second episode. Only what is known to be something else (`release.strip_technical`) may be left: with any other number ("EP03-05v2",
    "S01E01 to 03") it is None. In front of a bare " - 03" there may be no number and no season at all: "Show Season 1 - 3" and "Show 01 - 03"
    may be ranges."""
    stem = _stem(path)
    for i, m in _readings(stem):
        before, after = stem[:m.start()], stem[m.end():]
        if i == _DASH:
            name = strip_technical(unicodedata.normalize("NFKC", before))
            if not any(c.isalnum() for c in name) or _MAY_BEGIN.search(name) or re.search(r"\d\s*$", before):  # "Show 2001 - 05"
                return None
            return None if _MANY.search(stem) or goes_on(strip_technical(after)) else f"{before} {after}"
        years = int(m.group(2 if i < 2 else 1)) < 1000  # "EP2001-2003"
        if i >= 2:  # what is in front of SxxEyy is the title; the others may be the end of a range
            if _BEGINS.search(strip_technical(strip_seasons(before), years=years)):
                return None
            after = strip_seasons(after)
        return None if _MANY.search(stem) or goes_on(strip_technical(after, years=years)) else f"{before} {stem[m.end():]}"
    return None


def check_season(season: int | None) -> int | None:
    if season is None:
        return None
    season = int(season)
    if not 0 <= season <= 99:
        raise MediaMCPError("season must be between 0 and 99")
    return season


def parse_override(value: str) -> tuple[int, int] | None:
    """(season, episode) from an override such as "S01E02"; None if it does not look like that."""
    m = _OVERRIDE.match(str(value).strip())
    return (int(m.group(1)), int(m.group(2))) if m else None


def episode_number(path: str, season: int | None) -> tuple[int, int] | None:
    """The episode rule shared by the pre-download duplicate check and plan_series: SxxEyy (or 1x02)
    in the file name, otherwise `season` (default 1) with the episode number found in the name. None
    when the name carries no episode number."""
    parsed = parse_episode(path)
    if parsed is None:
        return None
    return (parsed[0] if parsed[0] is not None else (season if season is not None else 1)), parsed[1]


def episode_numbers(path: str, season: int | None) -> list[tuple[int, int]]:
    """Every episode the file name states, the one of `episode_number` first ("S01E01-E03" holds three); [] without a number.
    Only for looking up what is there (M-1029): a file is still named after its first episode."""
    first = episode_number(path, season)
    if first is None:
        return []
    out, stem = [first], _stem(path)
    m = _EPISODE_PATTERNS[0].search(stem)
    while m and (m := _MORE_EPISODES.match(stem, m.end())):
        last, n = out[-1][1], int(m.group(2) or m.group(4))
        if not last < n <= last + _MAX_RANGE:
            break
        out += [(first[0], e) for e in (range(last + 1, n + 1) if m.group(1) or m.group(3) else [n])]
    return out


def episode_code(number: tuple[int, int]) -> str:
    return f"S{number[0]:02d}E{number[1]:02d}"


def episode_target(library: str, folder: str, title: str, number: tuple[int, int], path: str) -> str:
    """Library path (under VideoStation) of an episode file, as plan_series names it."""
    return f"{library}/{folder}/Season {number[0]:02d}/{title} {episode_code(number)}{_ext(path)}"


MULTI_SEASON_HINT = (
    "多季合集请给每个文件指定季和集 (a multi-season pack: give every file its season and episode): {how} "
    'episode_overrides={{"<file path>": "S01E01", "<other file path>": "S02E01", ...}}, with the paths as in this message, '
    "relative to {base}. Work the numbers out from the folder and file names; tell the user about files where these "
    "leave a real doubt. Two versions of one episode cannot both be filed from one job: tell the user"
)


def unknown_overrides(overrides: dict[str, Any], paths: list[str]) -> str:
    """A sentence naming the `episode_overrides` paths that are no video file of the download, or ""."""
    unknown = sorted(set(overrides) - set(paths))
    return f"; episode_overrides names no video file of the download with: {', '.join(unknown[:5])}" if unknown else ""


def _plan(root: str, library: str | None, dest: str, moves: list[dict[str, Any]], files: list[dict[str, Any]],
          must_not_exist: list[str], naming: dict[str, Any]) -> dict[str, Any]:
    targets = [m["to"] for m in moves]
    dupes = sorted({t for t in targets if targets.count(t) > 1})
    if dupes:
        raise ConflictError(f"two files would get the same name: {', '.join(dupes[:5])}")
    moved = {m["from"] for m in moves}
    return {
        "root": root,
        "library": library,
        "dest": dest,
        "moves": moves,
        "left": [f["path"] for f in files if f["path"] not in moved],
        "must_not_exist": must_not_exist,
        "naming": naming,
    }


def plan_movie(files: list[dict[str, Any]], *, title: str, year: int | None, tmdb_id: int | None,
               library_entries: list[str]) -> dict[str, Any]:
    title, year, tmdb_id = clean_name(title), check_year(year), check_tmdb(tmdb_id)
    videos, _samples = _videos(files)
    if not videos:
        raise MediaMCPError("no video file in the download")
    main = max(videos, key=lambda f: f["size"])
    # any folder for the same title (+ year), with or without [tmdbid-N], counts as "already in the library"
    existing = [f"Movie/{e}" for e in find_same_title(library_entries, title, year)]
    folder = media_folder(title, year, tmdb_id)
    dest = f"Movie/{folder}"
    base = f"{title} ({year})" if year else title
    moves = [{"from": main["path"], "to": f"{dest}/{base}{_ext(main['path'])}", "size": main["size"], "kind": "video"}]
    for sub, suffix in _sidecars(main, files):
        moves.append({"from": sub["path"], "to": f"{dest}/{base}{suffix}", "size": sub["size"], "kind": "subtitle"})
    naming = {"title": title, "year": year, "tmdb_id": tmdb_id}
    return _plan("VideoStation", "Movie", dest, moves, files, [dest, *existing], naming)


def plan_series(files: list[dict[str, Any]], *, library: str, title: str, year: int | None, tmdb_id: int | None,
                season: int | None, episode_overrides: dict[str, str] | None,
                library_entries: list[str]) -> dict[str, Any]:
    title, year, tmdb_id = clean_name(title), check_year(year), check_tmdb(tmdb_id)
    season = check_season(season)
    overrides = {}
    for path, value in (episode_overrides or {}).items():
        number = parse_override(value)
        if number is None:
            raise MediaMCPError(f"episode_overrides[{path!r}] must look like S01E02")
        overrides[path] = number
    videos, _samples = _videos(files)
    if not videos:
        raise MediaMCPError("no video file in the download")
    paths = [v["path"] for v in videos]
    existing = find_same_title(library_entries, title, year)
    if len(existing) > 1:
        raise ConflictError(f"several {library}/ folders match this title: {', '.join(existing)}; pass year / tmdb_id")
    folder = existing[0] if existing else media_folder(title, year, tmdb_id)
    dest = f"{library}/{folder}"
    moves, unparsed = [], []
    same: dict[str, list[str]] = {}  # target -> the video files that would get it
    subtitles = _subtitles(videos, files)
    for video in videos:
        if video["path"] in overrides:
            s, e = overrides[video["path"]]
        else:
            # `season` is only the default for files without a season marker
            number = episode_number(video["path"], season)
            if number is None:
                unparsed.append(video["path"])
                continue
            s, e = number
        base = f"{title} {episode_code((s, e))}"
        season_dir = f"{dest}/Season {s:02d}"
        same.setdefault(f"{base}{_ext(video['path'])}", []).append(video["path"])
        moves.append({"from": video["path"], "to": f"{season_dir}/{base}{_ext(video['path'])}", "size": video["size"],
                      "kind": "video", "season": s, "episode": e})
        for sub, suffix in subtitles[video["path"]]:
            moves.append({"from": sub["path"], "to": f"{season_dir}/{base}{suffix}", "size": sub["size"], "kind": "subtitle"})
    if unparsed:
        raise MediaMCPError(
            "cannot tell the episode number of: " + ", ".join(unparsed[:10])
            + "; pass episode_overrides like {\"<path>\": \"S01E02\"}" + unknown_overrides(overrides, paths)
        )
    clashes = {name: files_ for name, files_ in same.items() if len(files_) > 1}
    if clashes:
        shown = "; ".join(f"{name} <- {', '.join(files_[:5])}" for name, files_ in list(clashes.items())[:10])
        raise ConflictError(
            f"several files would get the same name, nothing was moved ({len(clashes)} name(s)): {shown}"
            + unknown_overrides(overrides, paths) + ". "
            + MULTI_SEASON_HINT.format(how="call media_organize again with", base="the job's staging folder")
        )
    naming = {"title": title, "year": year, "tmdb_id": tmdb_id, "season": season, "series_folder_reused": bool(existing)}
    return _plan("VideoStation", library, dest, moves, files, [], naming)


def plan_other(files: list[dict[str, Any]], *, category: str) -> dict[str, Any]:
    category = check_category(category)
    if not files:
        raise MediaMCPError("the download holds no files")
    moves = [{"from": f["path"], "to": f"{category}/{f['path']}", "size": f["size"], "kind": "file"} for f in files]
    tops = sorted({f["path"].split("/", 1)[0] for f in files})
    return _plan("share", None, category, moves, files, [f"{category}/{t}" for t in tops], {"category": category})
