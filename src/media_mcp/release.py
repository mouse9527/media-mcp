"""Release-title parsing for search candidates (M-916, S11).

Everything here is a heuristic over free text (BT release titles, Quark share notes): it extracts
resolution, codec, audio, subtitle hints, release groups, years and seasons, and spots suspicious
wording. Nothing here talks to a backend.
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass, field

# Height in pixels -> label. Ordered from high to low.
RESOLUTIONS = {2160: "2160p", 1080: "1080p", 720: "720p", 480: "480p"}

_RES_PATTERNS: list[tuple[re.Pattern[str], int]] = [
    (re.compile(r"(?<![0-9a-z])(?:2160[pi]|4k|uhd|3840\s*[x×]\s*2160)(?![0-9a-z])", re.I), 2160),
    (re.compile(r"(?<![0-9a-z])(?:1080[pi]|fhd|1920\s*[x×]\s*1080|1440\s*[x×]\s*1080)(?![0-9a-z])", re.I), 1080),
    (re.compile(r"(?<![0-9a-z])(?:720p|1280\s*[x×]\s*720)(?![0-9a-z])", re.I), 720),
    (re.compile(r"(?<![0-9a-z])(?:480p|576p|540p|360p|dvdrip|848\s*[x×]\s*480)(?![0-9a-z])", re.I), 480),
]
# Chinese labels: 4K / 蓝光 are common in share notes
_RES_CJK = [("超清4k", 2160), ("4k", 2160), ("2160", 2160), ("1080", 1080), ("720", 720)]

_CODECS = [
    (re.compile(r"(?<![0-9a-z])(?:x\.?265|h\.?265|hevc)(?![0-9a-z])", re.I), "HEVC"),
    (re.compile(r"(?<![0-9a-z])(?:x\.?264|h\.?264|avc)(?![0-9a-z])", re.I), "AVC"),
    (re.compile(r"(?<![0-9a-z])av1(?![0-9a-z])", re.I), "AV1"),
    (re.compile(r"(?<![0-9a-z])vp9(?![0-9a-z])", re.I), "VP9"),
]
_AUDIO = [
    (re.compile(r"(?<![0-9a-z])truehd(?![a-z])", re.I), "TrueHD"),
    (re.compile(r"(?<![0-9a-z])atmos(?![a-z])", re.I), "Atmos"),
    (re.compile(r"(?<![0-9a-z])dts(?:-?hd(?:\s*ma)?|-?x)?(?![a-z])", re.I), "DTS"),
    (re.compile(r"(?<![0-9a-z])(?:ddp|dd\+|e-?ac-?3)(?:\s*[0-9.]+)?(?![a-z])", re.I), "EAC3"),
    (re.compile(r"(?<![0-9a-z])(?:ac-?3|dd(?=\s*[0-9]))(?![a-z])", re.I), "AC3"),
    (re.compile(r"(?<![0-9a-z])flac(?![a-z])", re.I), "FLAC"),
    (re.compile(r"(?<![0-9a-z])aac(?![a-z])", re.I), "AAC"),
    (re.compile(r"(?<![0-9a-z])opus(?![a-z])", re.I), "Opus"),
]
# (pattern, hint). Hints are what an agent can repeat to the user as-is.
_SUBS = [
    (re.compile(r"简繁日|简繁|chs\s*[&+_]\s*cht|gb\s*[&+_]\s*big5", re.I), "简繁"),
    (re.compile(r"简日|简体|简中|(?<![a-z])chs(?![a-z])|(?<![a-z0-9])gb(?![a-z0-9])", re.I), "简体"),
    (re.compile(r"繁日|繁體|繁体|繁中|(?<![a-z])cht(?![a-z])|big5", re.I), "繁体"),
    (re.compile(r"中英|双语|雙語|bilingual", re.I), "双语"),
    (re.compile(r"中字|中文字幕|中文|國語中字|国语中字", re.I), "中字"),
    (re.compile(r"内封|內封|softsub|多字幕|multi-?subs?", re.I), "内封"),
    (re.compile(r"内嵌|內嵌|hardsub", re.I), "内嵌"),
    (re.compile(r"外挂|外掛", re.I), "外挂"),
]
SUSPICIOUS_WORDS = (
    "需安装播放器", "安装播放器", "专用播放器", "播放器观看", "下载器观看", "解压密码", "解压码", "压缩包密码",
    "加群", "加微信", "扫码", "关注公众号", "公众号", "代找", "付费", "充值", "password",
)
EXECUTABLE_EXTENSIONS = ("exe", "bat", "cmd", "scr", "lnk", "msi", "apk", "js", "vbs", "ps1", "sh")
_EXEC_RE = re.compile(r"\.(?:" + "|".join(EXECUTABLE_EXTENSIONS) + r")\s*$", re.I)

_YEAR_RE = re.compile(r"(?<![0-9])(19[3-9][0-9]|20[0-4][0-9])(?![0-9])")
_CN_NUM = {"一": 1, "二": 2, "两": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9, "十": 10}
_SEASON_RES = [
    re.compile(r"(?<![a-z0-9])s(\d{1,2})(?:e\d{1,4})?(?![0-9])", re.I),
    re.compile(r"season\s*(\d{1,2})(?![0-9])", re.I),
    re.compile(r"第\s*(\d{1,2})\s*季"),
    re.compile(r"(\d{1,2})(?:st|nd|rd|th)\s+season", re.I),
]
_SEASON_CN_RE = re.compile(r"第\s*([一二两三四五六七八九十]{1,3})\s*季")

_BRACKET_RE = re.compile(r"^\s*[\[【]([^\]】]{1,80})[\]】]")
_SUFFIX_GROUP_RE = re.compile(r"-([A-Za-z0-9]{2,30})(?:\.(?:mkv|mp4|avi|torrent))?\s*$")
_GROUP_SPLIT_RE = re.compile(r"\s*[&＆+×、,，/]\s*")


def normalize(text: str) -> str:
    """Lower-case, NFKC (full-width -> half-width), punctuation and spaces removed."""
    text = unicodedata.normalize("NFKC", text or "").casefold()
    return "".join(ch for ch in text if ch.isalnum())


def words(text: str) -> list[str]:
    """Lower-case word tokens of a (Latin) query, punctuation as separators."""
    text = unicodedata.normalize("NFKC", text or "").casefold()
    return [w for w in re.split(r"[^0-9a-zÀ-ɏ]+", text) if w]


def _cn_number(s: str) -> int | None:
    if s == "十":
        return 10
    if len(s) == 1:
        return _CN_NUM.get(s)
    if s.startswith("十"):
        return 10 + (_CN_NUM.get(s[1:], 0) if len(s) == 2 else 0)
    if len(s) >= 2 and s[1] == "十":
        tens = _CN_NUM.get(s[0], 0) * 10
        return tens + (_CN_NUM.get(s[2], 0) if len(s) == 3 else 0)
    return None


def parse_resolution(text: str) -> int | None:
    """Height (2160 / 1080 / 720 / 480) from a title or a user value such as "4K" or "1080p"."""
    for pattern, height in _RES_PATTERNS:
        if pattern.search(text or ""):
            return height
    return None


def parse_resolution_cjk(text: str) -> int | None:
    """Looser variant for Chinese share notes ("4K", "1080P高码", "蓝光原盘")."""
    height = parse_resolution(text)
    if height:
        return height
    n = normalize(text)
    for token, h in _RES_CJK:
        if token in n:
            return h
    if "蓝光原盘" in n or "原盘" in n:
        return 1080
    return None


def resolution_label(height: int | None) -> str:
    return RESOLUTIONS.get(height or 0, "")


def parse_years(text: str) -> set[int]:
    return {int(y) for y in _YEAR_RE.findall(text or "")}


def parse_seasons(text: str) -> set[int]:
    out: set[int] = set()
    for pattern in _SEASON_RES:
        out.update(int(x) for x in pattern.findall(text or "") if 0 < int(x) < 100)
    for x in _SEASON_CN_RE.findall(text or ""):
        n = _cn_number(x)
        if n:
            out.add(n)
    return out


# The numbers of a release name that are known to be no season or episode. Whatever is not in here may be one (M-1071): a missing entry
# only means that the user is asked.
_TECHNICAL = re.compile(
    r"(?<![A-Za-z0-9])(?:\d{3,4}[pi]|[248]K|\d{3,4}x\d{3,4}|HDR10\+?|HDR10Plus|[hx][ ._]?26[3-6]|AV1|MP[34]|E?-?AC-?3|VC-?1|Main10"
    r"|\d{1,2}[ -]?bits?|\d{2,3} ?(?:fps|帧)|\dch)(?![A-Za-z0-9])|(?<!\d)[257]\.[01](?!\d)|\[[0-9A-F]{8}\]", re.I)
_YEAR_ALONE = re.compile(r"(?<![A-Za-z0-9])(?:19|20)\d{2}(?![A-Za-z0-9])")
CN_NUMERAL = "[一二两三四五六七八九十]{1,3}"
_GOES_ON = re.compile(
    r"^[\s._]*(?:(?:to|thru|through|until|and)(?![A-Za-z])|[&+~～、至到和与及])|^[\s._]*[-–—]\s*(?:end|fin|final|last|完|末|终|大结局)"
    r"|(?<![A-Za-z])(?:one|two|three|four|five|six|seven|eight|nine|ten)(?![A-Za-z])", re.I)


def strip_technical(text: str, *, years: bool = True) -> str:
    text = _TECHNICAL.sub(" ", text)
    return _YEAR_ALONE.sub(" ", text) if years else text


# words about the quality that hold no number (M-1084); a missing one only means that the user is asked
_QUALITY = re.compile(
    r"(?<![A-Za-z])(?:HDR|SDR|DV|DoVi|HEVC|AVC|WEB(?:-?DL|-?Rip)?|Blu-?Ray|BDRip|Remux|UHD|FHD|AAC|FLAC|DTS|Atmos|TrueHD)(?![A-Za-z])"
    r"|高码率?|高清|超清|蓝光|杜比视界|杜比", re.I)


def only_technical(text: str) -> bool:
    """Whether the text (" 4K", "[1080p][HEVC]") says something about the technical quality and nothing else at all."""
    text = unicodedata.normalize("NFKC", text)
    rest = _QUALITY.sub(" ", strip_technical(text, years=False))
    return rest != text and not any(c.isalnum() for c in rest)


def goes_on(after: str) -> bool:
    """Whether the text behind a season or an episode (without what is known to be something else) may name another one, as the end of a
    range does: any digit or numeral at all, whatever it is written with or attached to."""
    return any(c.isnumeric() for c in after) or bool(_GOES_ON.search(after))


def strip_seasons(text: str, mark: str = " ") -> str:
    """The text with `mark` in place of what `parse_seasons` reads as a season."""
    for pattern in (*_SEASON_RES, _SEASON_CN_RE):
        text = pattern.sub(mark, text)
    return text


def strip_query_markers(query: str) -> str:
    """The name part of a query: years, season markers and resolution words removed."""
    q = _YEAR_RE.sub(" ", query or "")
    for pattern in _SEASON_RES:
        q = pattern.sub(" ", q)
    q = _SEASON_CN_RE.sub(" ", q)
    for pattern, _ in _RES_PATTERNS:
        q = pattern.sub(" ", q)
    q = re.sub(r"[()（）\[\]【】]", " ", q)
    return re.sub(r"\s+", " ", q).strip()


def release_groups(title: str) -> list[str]:
    """Release / fansub groups: the leading [Group] / 【Group】 (joint releases split on & + 、 ...),
    or a trailing -Group of a scene-style name."""
    m = _BRACKET_RE.match(title or "")
    if m:
        return [g for g in (p.strip() for p in _GROUP_SPLIT_RE.split(m.group(1))) if g]
    m = _SUFFIX_GROUP_RE.search(title or "")
    if m and not re.fullmatch(r"\d+p|x26[45]|hevc|avc|\d+", m.group(1), re.I):
        return [m.group(1)]
    return []


def suspicious_words(text: str) -> list[str]:
    low = unicodedata.normalize("NFKC", text or "").casefold()
    found = [w for w in SUSPICIOUS_WORDS if w in low]
    # drop entries that are contained in a longer hit ("安装播放器" inside "需安装播放器")
    return [w for w in found if not any(w != o and w in o for o in found)]


def looks_executable(title: str) -> bool:
    return bool(_EXEC_RE.search(title or ""))


@dataclass
class ParsedTitle:
    resolution: int | None = None
    codec: str = ""
    audio: list[str] = field(default_factory=list)
    subtitle_hint: list[str] = field(default_factory=list)
    groups: list[str] = field(default_factory=list)
    years: set[int] = field(default_factory=set)
    seasons: set[int] = field(default_factory=set)
    suspicious: list[str] = field(default_factory=list)
    executable: bool = False


def parse_title(title: str, *, cjk_note: bool = False) -> ParsedTitle:
    title = title or ""
    out = ParsedTitle()
    out.resolution = parse_resolution_cjk(title) if cjk_note else parse_resolution(title)
    for pattern, name in _CODECS:
        if pattern.search(title):
            out.codec = name
            break
    out.audio = [name for pattern, name in _AUDIO if pattern.search(title)]
    hints: list[str] = []
    for pattern, hint in _SUBS:
        if pattern.search(title) and hint not in hints:
            hints.append(hint)
    if "简繁" in hints:
        hints = [h for h in hints if h not in ("简体", "繁体")]
    out.subtitle_hint = hints
    out.groups = release_groups(title)
    out.years = parse_years(title)
    out.seasons = parse_seasons(title)
    out.suspicious = suspicious_words(title)
    out.executable = looks_executable(title)
    return out


@dataclass
class QueryInfo:
    raw: str
    name: str
    name_norm: str
    name_words: list[str]
    year: int | None
    season: int | None


def parse_query(query: str, year: int | None = None) -> QueryInfo:
    name = strip_query_markers(query) or query.strip()
    years = parse_years(query)
    seasons = parse_seasons(query)
    return QueryInfo(
        raw=query,
        name=name,
        name_norm=normalize(name),
        name_words=[w for w in words(name) if len(w) > 1 or w.isdigit()],
        year=year if year else (min(years) if len(years) == 1 else None),
        season=min(seasons) if len(seasons) == 1 else None,
    )


def match_problems(q: QueryInfo, text: str, parsed: ParsedTitle) -> list[str]:
    """Why `text` does not look like the queried title (name / year / season). Empty = matches."""
    problems: list[str] = []
    norm = normalize(text)
    if q.name_norm:
        latin = bool(q.name_words) and all(re.fullmatch(r"[0-9a-zÀ-ɏ]+", w) for w in q.name_words)
        if latin:
            title_words = set(words(text))
            missing = [w for w in q.name_words if w not in title_words]
            if missing:
                problems.append(f"标题里没有查询的名称（缺 {' '.join(missing)}）")
        elif q.name_norm not in norm:
            problems.append("标题里没有查询的名称")
    if q.year and parsed.years and q.year not in parsed.years:
        problems.append(f"年份对不上（查询 {q.year}，标题 {'/'.join(str(y) for y in sorted(parsed.years))}）")
    if q.season:
        if parsed.seasons and q.season not in parsed.seasons:
            problems.append(f"季数对不上（查询第 {q.season} 季，标题第 {'/'.join(str(s) for s in sorted(parsed.seasons))} 季）")
        elif not parsed.seasons and q.season != 1:
            problems.append(f"标题里没有季数（查询第 {q.season} 季）")
    return problems


@dataclass
class MatchDetail:
    """How one title relates to the query. year / season: None (not asked), "match", "missing" (the title
    says nothing, so it is no evidence) or "conflict" (the title names another year / season)."""

    name_ok: bool
    name_problem: str
    year: str | None
    season: str | None
    years: set[int]
    seasons: set[int]

    @property
    def score(self) -> tuple[int, int, int]:
        """Sort key for picking the listing to show: matching name, then confirmed year / season, no conflict."""
        conflicts = (self.year == "conflict") + (self.season == "conflict")
        confirmed = (self.year == "match") + (self.season == "match")
        return (int(self.name_ok), -conflicts, confirmed)


def match_detail(q: QueryInfo, text: str, parsed: ParsedTitle) -> MatchDetail:
    problems = match_problems(q, text, parsed)
    name_problem = next((p for p in problems if "名称" in p), "")
    year = None
    if q.year:
        year = "missing" if not parsed.years else ("match" if q.year in parsed.years else "conflict")
    season = None
    if q.season:
        season = "missing" if not parsed.seasons else ("match" if q.season in parsed.seasons else "conflict")
    return MatchDetail(not name_problem, name_problem, year, season, parsed.years, parsed.seasons)


def judge_match(q: QueryInfo, details: list[MatchDetail], *, what: str = "标题") -> list[str]:
    """Problems of a merged candidate (several listings of the same torrent / share). Each one caps trust
    at medium. A listing that names another year / season is a conflict even if another listing matches.
    The name and the asked year / season must all be stated by ONE listing (a note "沙丘 4K" plus another
    note "银翼杀手 2021" prove nothing about 沙丘 2021); a listing that says nothing is no evidence.
    Titles in other languages are no conflict, they just are no evidence."""
    problems: list[str] = []
    named = [d for d in details if d.name_ok]
    if details and not named:
        problems.append(details[0].name_problem.replace("标题", what, 1))
    year_conflict = sorted({y for d in details if d.year == "conflict" for y in d.years}) if q.year else []
    season_conflict = sorted({s for d in details if d.season == "conflict" for s in d.seasons}) if q.season else []
    if year_conflict:
        problems.append(f"年份对不上（查询 {q.year}，{what} {'/'.join(map(str, year_conflict))}）")
    if season_conflict:
        problems.append(f"季数对不上（查询第 {q.season} 季，{what}第 {'/'.join(map(str, season_conflict))} 季）")
    if not named or year_conflict or season_conflict:
        return problems
    year_ok = not q.year or any(d.year == "match" for d in named)
    season_ok = not q.season or any(d.season == "match" for d in named)
    if not year_ok:
        problems.append(f"写了名称的{what}里没有年份，确认不了是 {q.year} 年的版本")
    if not season_ok:
        problems.append(f"写了名称的{what}里没有季数，确认不了是第 {q.season} 季")
    if year_ok and season_ok and not any(
        (not q.year or d.year == "match") and (not q.season or d.season == "match") for d in named
    ):
        problems.append(f"没有一条{what}同时写明名称、年份和季数")
    return problems
