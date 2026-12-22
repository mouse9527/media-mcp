"""Organize plans: where the files of a finished download go and how they are named (pure functions).

Conventions (S0, M-860, and the M-864 decisions):
- movie  -> VideoStation/Movie/<Title> (<Year>) [tmdbid-N]/<Title> (<Year>).<ext>
- tv     -> VideoStation/TV/<Title> (<Year>) [tmdbid-N]/Season 01/<Title> S01E01.<ext>
- anime  -> VideoStation/Anime/... same structure as tv
- game   -> share/switch/games/<Name> [<TitleID>][v<N>].<nsp|xci>   ("[UPD] " / "[DLC] " prefix for
            updates / DLC, as in the existing samples)
- other  -> share/software/<kind>/... or share/os-images/<kind>/... (M-872 layout), structure kept

A plan never overwrites: every target is checked by the caller before anything moves, and the move
itself refuses existing targets. Existing series folders are reused (new episodes of a known show);
an existing movie folder for the same title and year is a conflict.
"""

from __future__ import annotations

import posixpath
import re
from typing import Any

from .errors import ConflictError, MediaMCPError

VIDEO_EXT = {".mkv", ".mp4", ".m4v", ".avi", ".mov", ".ts", ".m2ts", ".wmv", ".webm", ".flv", ".rmvb", ".mpg", ".mpeg"}
SUBTITLE_EXT = {".srt", ".ass", ".ssa", ".vtt", ".sub", ".idx", ".sup"}
GAME_EXT = {".nsp", ".xci", ".nsz", ".xcz"}
OTHER_CATEGORIES = {
    "software": ("windows", "mac", "android", "车机", "ios", "xiaomi", "drivers", "src"),
    "os-images": ("windows", "macos", "linux", "vmware", "dsm", "phone-rom"),
}
LIBRARIES = {"movie": "Movie", "tv": "TV", "anime": "Anime"}
GAMES_DIR = "switch/games"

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
_TITLE_ID = re.compile(r"\b(01[0-9A-Fa-f]{14})\b")
_VERSION = re.compile(r"\[v(\d+)\]", re.IGNORECASE)
_BRACKETS = re.compile(r"\[[^\]]*\]|\([^)]*\)|【[^】]*】")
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


def game_identity(filename: str) -> tuple[str, str] | None:
    """(TitleID, version) from a game file name such as "Name [0100ABCD12340000][v65536].nsp"; version
    defaults to "0". None when the name holds no TitleID. Used by the pre-download duplicate check and by
    plan_game, so both see the same identity."""
    m = _TITLE_ID.search(filename)
    if not m:
        return None
    v = _VERSION.search(filename)
    return m.group(1).upper(), (v.group(1) if v else "0")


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


def parse_episode(path: str) -> tuple[int | None, int] | None:
    stem = _stem(path)
    for i, pattern in enumerate(_EPISODE_PATTERNS):
        m = pattern.search(stem)
        if not m:
            continue
        if i < 2:
            return int(m.group(1)), int(m.group(2))
        return None, int(m.group(1))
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


def episode_code(number: tuple[int, int]) -> str:
    return f"S{number[0]:02d}E{number[1]:02d}"


def episode_target(library: str, folder: str, title: str, number: tuple[int, int], path: str) -> str:
    """Library path (under VideoStation) of an episode file, as plan_series names it."""
    return f"{library}/{folder}/Season {number[0]:02d}/{title} {episode_code(number)}{_ext(path)}"


MULTI_SEASON_HINT = (
    "多季合集请给每个文件指定季和集 (a multi-season pack: give every file its season and episode): {how} "
    'episode_overrides={{"<file path>": "S01E01", "<other file path>": "S02E01", ...}}, with the paths as in this message, '
    "relative to {base}. Work the numbers out from the folder and file names; ask the user only about files where these "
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
        for sub, suffix in _sidecars(video, files):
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


def _game_kind(title_id: str) -> str:
    tail = title_id[-3:].upper()
    if tail == "000":
        return ""
    if tail == "800":
        return "[UPD] "
    return "[DLC] "


def plan_game(files: list[dict[str, Any]], *, name: str, title_id: str, version: str,
              library_entries: list[str]) -> dict[str, Any]:
    games = [f for f in files if _ext(f["path"]) in GAME_EXT]
    if not games:
        raise MediaMCPError("no .nsp / .xci file in the download")
    if (title_id or version) and len(games) > 1:
        raise MediaMCPError("title_id / version can only be given when the download holds one game file")
    moves, missing = [], []
    for g in games:
        filename = posixpath.basename(g["path"])
        ident = game_identity(filename)
        tid = (title_id or "").strip().upper() or (ident[0] if ident else "")
        if not re.fullmatch(r"01[0-9A-F]{14}", tid):
            missing.append(g["path"])
            continue
        ver = str(version or "").strip().lstrip("vV") or (ident[1] if ident else "0")
        if not ver.isdigit():
            raise MediaMCPError("version must be a number (e.g. 0, 65536)")
        game_name = clean_name(name, "name") if name else clean_name(_BRACKETS.sub(" ", _stem(filename)), "name")
        tag = f"[{tid}][v{ver}]"
        for entry in library_entries:
            if tag.casefold() in entry.casefold():
                raise ConflictError(f"share/{GAMES_DIR}/{entry} already holds {tag}")
        target = f"{GAMES_DIR}/{_game_kind(tid)}{game_name} {tag}{_ext(filename)}"
        moves.append({"from": g["path"], "to": target, "size": g["size"], "kind": "game", "title_id": tid, "version": ver})
    if missing:
        raise MediaMCPError("no TitleID found in: " + ", ".join(missing[:10]) + "; pass title_id (16 hex digits)")
    return _plan("share", None, GAMES_DIR, moves, files, [], {"name": name or None})


def plan_other(files: list[dict[str, Any]], *, category: str) -> dict[str, Any]:
    category = check_category(category)
    if not files:
        raise MediaMCPError("the download holds no files")
    moves = [{"from": f["path"], "to": f"{category}/{f['path']}", "size": f["size"], "kind": "file"} for f in files]
    tops = sorted({f["path"].split("/", 1)[0] for f in files})
    return _plan("share", None, category, moves, files, [f"{category}/{t}" for t in tops], {"category": category})
