"""Resource search (M-916, S11): BT via Prowlarr + Quark shares via PanSou, rated and ranked.

`media_search` queries both sources at once (a source that is not configured or fails is reported, the
other one still answers), merges duplicates (same info_hash / same share link = one candidate), rates
each candidate (`trust` high / medium / low with `trust_reasons` and `warnings`), recommends one and
keeps every candidate server side for `search_candidate_ttl` seconds under a random `candidate_id`
(the download / transfer step, S12 / acquire.py, looks it up there). Nothing here downloads or saves anything.

Trust rules (M-904 research section 2, Owner decisions 2026-12-15) -- a heuristic, never a guarantee:
- Matching is judged over every listing merged into a candidate, and the listing shown is the best match:
  a listing naming another year / season is a conflict; an asked year / season needs a listing that states
  it (silence is no evidence); listings that name different resolutions are a problem. Each caps at medium.
- BT, general: title does not match the query (name, year, season), size clearly wrong for the kind /
  resolution, suspicious words in the title, or the site files it under another kind than the one asked
  for (such candidates are never recommended) -> at most medium. Titles that end in an executable
  extension are not shown at all.
- BT sites with seeder counts (nyaa, thepiratebay): >= 10 and the general checks pass -> high; 1-9 ->
  medium; 0 -> low.
- BT sites without seeder counts (dmhy, mikan, acgrip; configurable): at most medium ("该站不提供做种数").
  High only if the release group is whitelisted, the resolution parses, the size is plausible and the
  same info_hash is listed on a site with seeders with >= 10 (after merging, that listing is part of the
  same candidate; both rules then have to agree).
- Quark: link check `bad` -> not shown; `locked` / `uncertain` / unsupported / unchecked -> at most low;
  `ok` + the notes match the name (and the asked year / season, stated in a note) + the source is not a
  known ad source -> high.
  quark_share_info still has to preview the files before anything is saved (S12).

Ranking (Owner 2026-12-15): among the qualified candidates (high, or medium when there is no high),
no resolution asked -> highest resolution first, then trust, then seeders; resolution asked -> only
that resolution, then trust and seeders. The reason is returned with the recommendation. With a
resolution asked, the list itself puts that resolution first, before `limit` cuts it.

Never returned: Prowlarr's API key or its download URLs (they point into the cluster and carry the key).
"""

from __future__ import annotations

import base64
import binascii
import ipaddress
import logging
import re
import secrets
import threading
import time
from collections import OrderedDict
from datetime import datetime, timezone
from typing import Any, Callable
from urllib.parse import parse_qs, urlparse

import anyio

from .config import GiB, Settings
from .errors import MediaMCPError, NotFoundError
from .pansou import PanSouClient
from .prowlarr import ProwlarrClient
from .release import (
    ParsedTitle,
    QueryInfo,
    judge_match,
    match_detail,
    normalize,
    parse_query,
    parse_resolution_cjk,
    parse_title,
    resolution_label,
)

log = logging.getLogger("media_mcp.search")

MiB = 1024**2
TRUST_RANK = {"high": 2, "medium": 1, "low": 0}
HIGH_MIN_SEEDERS = 10
KINDS = ("any", "movie", "tv", "anime", "game")
SOURCES = ("bt", "quark")
MAX_LIMIT = 20
MAX_STORED = 5000
DISCLAIMER = (
    "trust 是启发式判断（做种数、标题和查询是否对得上、大小、发布组、链接检查），不是安全保证；"
    "下载或转存前仍要检查文件列表。trust 和推荐都不看内容：同名的小说、有声书、漫画、原声、剧场版也可能是 high，"
    "推荐只比清晰度；是不是用户要的、集数全不全，看 title，夸克分享再用 quark_share_info 看里面的文件。"
    "candidate_id 只在服务端保存一段时间，过期后要重新搜索。"
)

# Smallest plausible size of one release by kind and resolution; anything below is "clearly wrong".
# Series cover single episodes too, so their floor is low; there is no upper bound for packs below 3 TiB.
_MIN_SIZE = {
    "movie": {2160: 2 * GiB, 1080: 700 * MiB, 720: 300 * MiB, 480: 150 * MiB, 0: 150 * MiB},
    "series": {2160: 300 * MiB, 1080: 100 * MiB, 720: 50 * MiB, 480: 30 * MiB, 0: 30 * MiB},
}
_MAX_SIZE = {"movie": 200 * GiB, "series": 3 * 1024 * GiB}
_KIND_LABEL = {"movie": "电影", "tv": "剧集", "anime": "动漫", "game": "游戏", "any": "资源"}


# ---------------------------------------------------------------- helpers


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _ts(value: Any) -> float:
    if not value or not isinstance(value, str):
        return 0.0
    # .NET / Go send up to 7 / 9 fractional digits; Python takes at most 6
    value = re.sub(r"(\.\d{6})\d+", r"\1", value.strip().replace("Z", "+00:00"))
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        return 0.0
    if dt.year < 1971:
        return 0.0
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def _published(value: Any) -> str | None:
    """The release time as UTC ISO (`+00:00`), read the way ranking reads it (`_ts`: no offset = UTC), so the
    caller is shown the instant that was ranked (M-995 review R7 #2: a time without an offset was returned
    as received and could be told as Beijing time)."""
    ts = _ts(value)
    return datetime.fromtimestamp(ts, timezone.utc).isoformat() if ts else None  # full precision: ranking reads it


def _gib(size: int | None) -> float | None:
    return round(size / GiB, 2) if size else None


def normalize_info_hash(value: str) -> str:
    """40-hex info hash (lower case) from hex or base32 input; '' when it is neither."""
    value = (value or "").strip()
    if len(value) == 40 and all(c in "0123456789abcdefABCDEF" for c in value):
        return value.lower()
    if len(value) == 32:
        try:
            return base64.b32decode(value.upper()).hex()
        except (binascii.Error, ValueError):
            return ""
    return ""


def info_hash_from_magnet(magnet: str) -> str:
    if not (magnet or "").lower().startswith("magnet:?"):
        return ""
    for xt in parse_qs(magnet[len("magnet:?"):]).get("xt", []):
        if xt.lower().startswith("urn:btih:"):
            return normalize_info_hash(xt[len("urn:btih:"):])
    return ""


def public_url(value: str) -> str:
    """`value` if it is an http(s) URL on a public-looking host (display only), else ''."""
    try:
        u = urlparse(value or "")
    except ValueError:
        return ""
    host = (u.hostname or "").lower()
    if u.scheme not in ("http", "https") or not host or "." not in host:
        return ""
    if host.endswith((".svc", ".local", ".cluster.local", ".internal", ".lan", ".home")) or host == "localhost":
        return ""
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return value
    return value if ip.is_global else ""


def normalize_quark_url(url: str) -> tuple[str, str]:
    """(canonical share URL https://pan.quark.cn/s/<id>, passcode from ?pwd=) or ('', '') if not Quark."""
    try:
        u = urlparse((url or "").strip())
    except ValueError:
        return "", ""
    if (u.hostname or "").lower() != "pan.quark.cn" or not u.path.startswith("/s/"):
        return "", ""
    share_id = u.path[len("/s/"):].split("/")[0].split("#")[0]
    if not share_id or not share_id.isalnum():
        return "", ""
    pwd = (parse_qs(u.query).get("pwd") or [""])[0]
    return f"https://pan.quark.cn/s/{share_id}", pwd


def _size_family(kind: str) -> str:
    return "movie" if kind == "movie" else "series"


def size_problem(kind: str, height: int | None, size: int | None) -> str:
    """Why `size` is clearly wrong for `kind` / `height` ('' if plausible). Games are not checked."""
    if not size or size <= 0:
        return "大小未知"
    if kind == "game":
        return ""
    fam = _size_family(kind)
    floor = _MIN_SIZE[fam].get(height or 0, _MIN_SIZE[fam][0])
    label = resolution_label(height) or "未知清晰度"
    if size < floor:
        return f"大小与清晰度不符（{label} 的{_KIND_LABEL.get(kind, '资源')}只有 {size / MiB:.0f} MiB）"
    if size > _MAX_SIZE[fam]:
        return f"大小异常（{size / GiB:.0f} GiB）"
    return ""


def kind_from_categories(categories: Any) -> str:
    """Newznab category ids (Prowlarr) -> movie / tv / anime / game / '' (unknown)."""
    ids = []
    for c in categories or []:
        if isinstance(c, dict) and isinstance(c.get("id"), int):
            ids.append(c["id"])
            ids += [s["id"] for s in c.get("subCategories") or [] if isinstance(s, dict) and isinstance(s.get("id"), int)]
    if any(i == 5070 for i in ids):
        return "anime"
    if any(5000 <= i < 6000 for i in ids):
        return "tv"
    if any(2000 <= i < 3000 for i in ids):
        return "movie"
    if any(1000 <= i < 2000 or 4000 <= i < 5000 for i in ids):
        return "game"
    return ""


def _min_trust(*levels: str) -> str:
    return min(levels, key=lambda t: TRUST_RANK[t])


# ---------------------------------------------------------------- candidate store


class CandidateStore:
    """In-memory candidates for `ttl` seconds (single replica). Holds the private fields (magnet,
    Prowlarr download URL, share URL) that S12 needs and the agent never sees."""

    def __init__(self, ttl: float, *, max_entries: int = MAX_STORED, clock: Callable[[], float] = time.monotonic) -> None:
        self._ttl = ttl
        self._max = max_entries
        self._clock = clock
        self._items: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._lock = threading.Lock()

    @property
    def ttl(self) -> float:
        return self._ttl

    def _purge(self, now: float) -> None:
        for cid in [k for k, v in self._items.items() if v["expires"] <= now]:
            del self._items[cid]
        while len(self._items) > self._max:
            self._items.popitem(last=False)

    def put(self, public: dict[str, Any], private: dict[str, Any], *, caller: str = "", query: str = "",
            search_high: int | None = None) -> str:
        """`search_high` = how many high candidates the whole search found after merging (recorded on the job and in the
        audit log)."""
        now = self._clock()
        cid = "c-" + secrets.token_hex(8)
        with self._lock:
            self._items[cid] = {
                "public": public,
                "private": private,
                "caller": caller,
                "query": query,
                "search_high": search_high,
                "created_at": _now_iso(),
                "expires": now + self._ttl,
            }
            self._purge(now)
        return cid

    def annotate(self, candidate_id: str, **fields: Any) -> None:
        """Record facts learnt later about a stored candidate (e.g. its Quark preview); no-op when expired."""
        now = self._clock()
        with self._lock:
            self._purge(now)
            item = self._items.get((candidate_id or "").strip())
            if item is not None:
                item.update(fields)

    def get(self, candidate_id: str) -> dict[str, Any]:
        now = self._clock()
        with self._lock:
            self._purge(now)
            item = self._items.get((candidate_id or "").strip())
        if item is None:
            raise NotFoundError(f"candidate {candidate_id!r} not found or expired; run media_search again")
        return {k: v for k, v in item.items() if k != "expires"}

    def __len__(self) -> int:
        with self._lock:
            self._purge(self._clock())
            return len(self._items)


# ---------------------------------------------------------------- rating


class _Rated:
    """One merged candidate while it is being rated (public fields + private + sort keys)."""

    def __init__(self, public: dict[str, Any], private: dict[str, Any], height: int | None, seeders: int | None,
                 published_ts: float, *, excluded: bool = False) -> None:
        self.public = public
        self.private = private
        # never recommended (e.g. the site files it under another kind than the one asked for)
        self.excluded = excluded
        self.height = height or 0
        self.seeders = seeders if seeders is not None else -1
        self.published_ts = published_ts

    @property
    def trust(self) -> str:
        return self.public["trust"]


def _merge_parsed(primary: ParsedTitle, others: list[ParsedTitle]) -> ParsedTitle:
    """Fill descriptive fields of the shown listing from the others (resolution: see _resolution_of)."""
    for p in others:
        primary.codec = primary.codec or p.codec
        primary.audio = primary.audio or p.audio
        primary.subtitle_hint = primary.subtitle_hint or p.subtitle_hint
        primary.groups = primary.groups or p.groups
    return primary


def _resolution_of(parsed_all: list[ParsedTitle]) -> tuple[int | None, str]:
    """Resolution of a merged candidate: the shown listing's, else the one the others agree on. Listings of
    the same torrent / share that name different resolutions are a problem (caps trust at medium)."""
    found = list(dict.fromkeys(p.resolution for p in parsed_all if p.resolution))
    height = parsed_all[0].resolution or (found[0] if len(found) == 1 else None)
    if len(found) > 1:
        return height, f"同一资源在不同来源标的清晰度不一样（{'/'.join(resolution_label(h) for h in found)}）"
    return height, ""


def _kind_compatible(asked: str, category: str) -> bool:
    """False when the site files the release under another kind than the one asked for (tv and anime are
    interchangeable: many sites file anime under TV)."""
    if asked in ("any", "") or not category or asked == category:
        return True
    return {asked, category} == {"tv", "anime"}


class SearchService:
    def __init__(
        self,
        settings: Settings,
        *,
        prowlarr: ProwlarrClient | None = None,
        pansou: PanSouClient | None = None,
        store: CandidateStore | None = None,
    ) -> None:
        self._s = settings
        self.prowlarr = prowlarr or ProwlarrClient(settings.prowlarr_url, settings.prowlarr_api_key,
                                                   timeout=settings.search_timeout)
        self.pansou = pansou or PanSouClient(settings.pansou_url, settings.pansou_token, timeout=settings.search_timeout)
        # `is not None`: an empty store is falsy (it has __len__), and a given one must be kept
        self.store = store if store is not None else CandidateStore(settings.search_candidate_ttl)
        self._bt_sites = tuple(s.lower() for s in settings.search_bt_sites)
        self._no_seeder_sites = frozenset(s.lower() for s in settings.search_no_seeder_sites)
        self._trusted = {normalize(g): g for g in settings.search_trusted_groups if normalize(g)}
        self._ad_sources = tuple(a.lower() for a in settings.search_quark_ad_sources)
        self._last: dict[str, dict[str, Any]] = {"bt": {}, "quark": {}}

    # ---- bookkeeping

    def _ok(self, source: str) -> None:
        self._last[source]["last_ok_at"] = _now_iso()

    def _fail(self, source: str, message: str) -> None:
        self._last[source]["last_error"] = {"at": _now_iso(), "message": message}

    @property
    def seeder_sites(self) -> list[str]:
        return [s for s in self._bt_sites if s not in self._no_seeder_sites]

    # ---- BT

    async def _bt_listings(self, q: QueryInfo) -> list[dict[str, Any]]:
        indexers = await self.prowlarr.indexers()
        usable = {ix["id"]: ix["site"] for ix in indexers
                  if ix["enabled"] and ix["site"] in self._bt_sites and ix["protocol"] in ("torrent", "")}
        if not usable:
            raise MediaMCPError(
                f"Prowlarr: none of the allowed sites is enabled ({', '.join(self._bt_sites)})"
            )
        raw = await self.prowlarr.search(q.name or q.raw, sorted(usable), limit=100)
        out = []
        for r in raw:
            site = usable.get(r.get("indexerId"))
            if not site or str(r.get("protocol") or "torrent") not in ("torrent", "1"):
                continue
            raw_magnet = str(r.get("magnetUrl") or "").strip()
            magnet = raw_magnet if raw_magnet.lower().startswith("magnet:?") else ""
            # Prowlarr v3 wraps magnets into its download proxy (http://<prowlarr>/<id>/download?...&link=...),
            # which answers with a redirect to the magnet: kept server side, preferred over downloadUrl (S12)
            magnet_proxy = raw_magnet if raw_magnet.lower().startswith(("http://", "https://")) else ""
            info_hash = normalize_info_hash(str(r.get("infoHash") or "")) or info_hash_from_magnet(magnet)
            seeders = r.get("seeders")
            has_seeders = site not in self._no_seeder_sites and isinstance(seeders, int) and seeders >= 0
            out.append(
                {
                    "site": site,
                    "title": str(r.get("title") or "").strip(),
                    "size": r.get("size") if isinstance(r.get("size"), int) and r["size"] > 0 else None,
                    "seeders": seeders if has_seeders else None,
                    "leechers": r.get("leechers") if has_seeders and isinstance(r.get("leechers"), int) else None,
                    "no_seeder_site": site in self._no_seeder_sites,
                    "published": _published(r.get("publishDate")),
                    "info_hash": info_hash,
                    "magnet": magnet,
                    "magnet_url": magnet_proxy,
                    "download_url": str(r.get("downloadUrl") or ""),
                    "guid": str(r.get("guid") or ""),
                    "indexer_id": r.get("indexerId"),
                    "info_url": public_url(str(r.get("infoUrl") or r.get("commentUrl") or "")),
                    "category_kind": kind_from_categories(r.get("categories")),
                }
            )
        return [x for x in out if x["title"]]

    def _rate_bt(self, q: QueryInfo, kind: str, group: list[dict[str, Any]]) -> _Rated:
        # The listing shown (and used first by the download step) is the best match for the query, then the
        # one with the most seeders, then the newest. Every check below is about the whole merged group, so
        # the rating never rests on another listing's title than the one shown.
        details = {id(x): match_detail(q, x["title"], parse_title(x["title"])) for x in group}
        group = sorted(group, key=lambda x: (details[id(x)].score, x["seeders"] if x["seeders"] is not None else -1,
                                             _ts(x["published"])), reverse=True)
        primary = group[0]
        parsed_all = [parse_title(x["title"]) for x in group]
        height, res_problem = _resolution_of(parsed_all)
        parsed = _merge_parsed(parsed_all[0], parsed_all[1:])
        conflicting = next((x["category_kind"] for x in group if not _kind_compatible(kind, x["category_kind"])), "")
        cand_kind = conflicting or (kind if kind != "any" else (primary["category_kind"] or "any"))
        size = primary["size"] or next((x["size"] for x in group if x["size"]), None)
        seeded = [x for x in group if x["seeders"] is not None]
        best = max(seeded, key=lambda x: x["seeders"]) if seeded else None
        seeders = best["seeders"] if best else None

        reasons: list[str] = []
        warnings: list[str] = []
        # general checks (each caps at medium)
        problems = judge_match(q, [details[id(x)] for x in group])
        size_issue = size_problem(cand_kind, height, size)
        suspicious = sorted({w for p in parsed_all for w in p.suspicious})
        for p in problems:
            reasons.append(f"标题和查询对不上：{p}")
        if res_problem:
            reasons.append(res_problem)
        if conflicting:
            reasons.append(f"站点分类是{_KIND_LABEL[conflicting]}，不是{_KIND_LABEL[kind]}")
            warnings.append(f"站点分类是{_KIND_LABEL[conflicting]}，不是{_KIND_LABEL[kind]}，不会被推荐")
        if size_issue:
            reasons.append(size_issue)
            warnings.append(size_issue)
        if suspicious:
            reasons.append(f"标题含可疑词：{'、'.join(suspicious)}")
            warnings.append(f"标题含可疑词（{'、'.join(suspicious)}），可能是广告或带病毒的假资源")
        general_ok = not problems and not res_problem and not conflicting and not size_issue and not suspicious

        # rule A: sites with seeder counts
        trust_a = None
        if seeders is not None:
            if seeders >= HIGH_MIN_SEEDERS:
                trust_a = "high" if general_ok else "medium"
                reasons.append(f"做种 {seeders}（{best['site']}，≥{HIGH_MIN_SEEDERS}）")
            elif seeders >= 1:
                trust_a = "medium"
                reasons.append(f"做种只有 {seeders}（{best['site']}）")
            else:
                trust_a = "low"
                reasons.append(f"做种为 0（{best['site']}）")
                warnings.append("做种数为 0，可能下不动")

        # rule B: listed on a site without seeder counts (or no count came back at all)
        no_seed = [(x, p) for x, p in zip(group, parsed_all) if x["no_seeder_site"]]
        no_seed_sites = sorted({x["site"] for x, _ in no_seed})
        trust_b = None
        if no_seed_sites or seeders is None:
            if no_seed_sites:
                reasons.append(f"该站不提供做种数（{'、'.join(no_seed_sites)}）")
            else:
                reasons.append("站点没有返回做种数")
            # the whitelist is about who published on the site without counts: its own listing has to name
            # the group (no borrowing from another site's title of the same torrent)
            groups_b = [g for _, p in no_seed for g in p.groups] if no_seed else parsed.groups
            group_ok = next((g for g in groups_b if normalize(g) in self._trusted), "")
            checks = {
                "group": bool(group_ok),
                "resolution": bool(height),
                "size": not size_issue,
                "cross": seeders is not None and seeders >= HIGH_MIN_SEEDERS,
            }
            if group_ok:
                reasons.append(f"发布组在白名单（{self._trusted[normalize(group_ok)]}）")
            else:
                reasons.append(f"发布组不在白名单（{'、'.join(dict.fromkeys(groups_b)) or '没有解析出发布组'}）")
            if not checks["resolution"]:
                reasons.append("解析不出清晰度")
            if not checks["cross"]:
                if seeders is None:
                    reasons.append(f"在有做种数的站（{'、'.join(self.seeder_sites) or '无'}）没有找到同一个种子")
                else:
                    reasons.append(f"同一个种子在 {best['site']} 的做种不到 {HIGH_MIN_SEEDERS}")
            trust_b = "high" if general_ok and all(checks.values()) else "medium"

        levels = [t for t in (trust_a, trust_b) if t]
        trust = _min_trust(*levels)

        sources = list(dict.fromkeys(f"prowlarr:{x['site']}" for x in group))
        if len(sources) > 1:
            reasons.append(f"同一个种子出现在 {len(sources)} 个站，已合并")

        public = {
            "type": "bt",
            "title": primary["title"],
            "source": sources[0],
            "sources": sources,
            "kind": cand_kind,
            "size_bytes": size,
            "size_gib": _gib(size),
            "resolution": resolution_label(height) or None,
            "codec": parsed.codec or None,
            "audio": parsed.audio,
            "subtitle_hint": parsed.subtitle_hint,
            "release_group": parsed.groups[0] if parsed.groups else None,
            "seeders": seeders,
            "leechers": best["leechers"] if best else None,
            "published": primary["published"],
            "info_hash": primary["info_hash"] or None,
            "info_url": primary["info_url"] or None,
            "trust": trust,
            "trust_reasons": reasons,
            "warnings": warnings,
        }
        private = {
            "type": "bt",
            "info_hash": primary["info_hash"],
            "listings": [
                {k: x[k] for k in ("site", "title", "magnet", "magnet_url", "download_url", "guid", "indexer_id",
                                   "info_hash", "size")}
                for x in group
            ],
        }
        return _Rated(public, private, height, seeders, _ts(primary["published"]), excluded=bool(conflicting))

    async def _search_bt(self, q: QueryInfo, kind: str, hidden: dict[str, int]) -> list[_Rated]:
        listings = await self._bt_listings(q)
        groups: OrderedDict[str, list[dict[str, Any]]] = OrderedDict()
        for x in listings:
            if parse_title(x["title"]).executable:
                hidden["executable"] += 1
                continue
            key = f"hash:{x['info_hash']}" if x["info_hash"] else f"guid:{x['site']}:{x['guid'] or x['title']}"
            groups.setdefault(key, []).append(x)
        return [self._rate_bt(q, kind, g) for g in groups.values()]

    # ---- Quark

    def _is_ad_source(self, source: str) -> bool:
        s = source.lower()
        return any(a and a in s for a in self._ad_sources)

    async def _search_quark(self, q: QueryInfo, kind: str, hidden: dict[str, int], notes: list[str]) -> list[_Rated]:
        links = await self.pansou.search_quark(q.name or q.raw)
        groups: OrderedDict[str, dict[str, Any]] = OrderedDict()
        for x in links:
            url, pwd = normalize_quark_url(str(x.get("url") or ""))
            if not url:
                continue
            g = groups.setdefault(url, {"url": url, "passcode": "", "items": []})
            g["passcode"] = g["passcode"] or str(x.get("password") or "").strip() or pwd
            g["items"].append(
                {
                    "note": str(x.get("note") or "").strip(),
                    "published": _published(x.get("datetime")),
                    "source": str(x.get("source") or "").strip() or "unknown",
                }
            )
        for g in groups.values():
            for i in g["items"]:
                i["parsed"] = parse_title(i["note"], cjk_note=True)
                i["match"] = match_detail(q, i["note"], i["parsed"])
            # the note shown is the best match for the query, then the newest
            g["items"].sort(key=lambda i: (i["match"].score, _ts(i["published"])), reverse=True)
            g["executable"] = any(i["parsed"].executable for i in g["items"])
            g["matches"] = not judge_match(q, [i["match"] for i in g["items"]], what="备注")
        for url in [u for u, g in groups.items() if g["executable"]]:
            hidden["executable"] += 1
            del groups[url]

        # link check: matching notes first, newest first, up to the configured limit
        order = sorted(groups.values(), key=lambda g: (g["matches"], _ts(g["items"][0]["published"])), reverse=True)
        to_check = order[: max(0, self._s.search_quark_check_limit)]
        states: dict[str, dict[str, Any]] = {}
        if to_check:
            try:
                states = await self.pansou.check_links([(g["url"], g["passcode"]) for g in to_check])
            except MediaMCPError as exc:
                notes.append(f"夸克链接检查失败：{exc}")
                self._fail("quark", f"check/links: {exc}")
        out: list[_Rated] = []
        for g in groups.values():
            st = states.get(g["url"]) or next(
                (v for v in states.values() if v.get("normalized_url") and normalize_quark_url(v["normalized_url"])[0] == g["url"]),
                None,
            )
            state = st["state"] if st else "unchecked"
            if state == "bad":
                hidden["bad_link"] += 1
                continue
            out.append(self._rate_quark(q, kind, g, state, (st or {}).get("summary", "")))
        return out

    def _rate_quark(self, q: QueryInfo, kind: str, g: dict[str, Any], state: str, summary: str) -> _Rated:
        primary = g["items"][0]
        parsed_all = [i["parsed"] for i in g["items"]]
        height, res_problem = _resolution_of(parsed_all)
        parsed = _merge_parsed(parsed_all[0], parsed_all[1:])
        reasons: list[str] = []
        warnings: list[str] = []
        # every note of the merged share counts: one naming another year / season is a conflict, and an
        # asked year / season needs a note that states it
        problems = judge_match(q, [i["match"] for i in g["items"]], what="备注")
        suspicious = sorted({w for p in parsed_all for w in p.suspicious})
        sources = list(dict.fromkeys(f"pansou:{i['source']}" for i in g["items"]))
        ads = [s for s in sources if self._is_ad_source(s)]

        if state == "ok":
            reasons.append("夸克链接检查有效")
        else:
            reasons.append({
                "locked": "链接需要提取码或提取码不对",
                "uncertain": "链接检查结果不确定",
                "unsupported": "PanSou 不支持检查这个链接",
                "unchecked": "链接没有检查（超出检查数量或检查失败）",
            }.get(state, f"链接检查结果：{state}") + (f"（{summary}）" if summary else ""))
        for p in problems:
            reasons.append(f"备注和查询对不上：{p}")
        if res_problem:
            reasons.append(res_problem)
        if not problems:
            confirmed = "名称" + ("、年份" if q.year else "") + ("、季数" if q.season else "")
            reasons.append(f"备注里{confirmed}对得上")
        if suspicious:
            reasons.append(f"备注含可疑词：{'、'.join(suspicious)}")
            warnings.append(f"备注含可疑词（{'、'.join(suspicious)}），可能是广告")
        if ads:
            reasons.append(f"来源在广告名单里（{'、'.join(ads)}）")
        if state != "ok":
            trust = "low"
        elif problems or res_problem or suspicious or ads:
            trust = "medium"
        else:
            trust = "high"
        if len(sources) > 1 or len(g["items"]) > 1:
            reasons.append(f"同一个分享链接出现 {len(g['items'])} 次，已合并")
        warnings.append("夸克分享看不到大小和文件列表；转存前必须先用 quark_share_info 预览")

        public = {
            "type": "quark",
            "title": primary["note"][:300],
            "source": sources[0],
            "sources": sources,
            "kind": kind,
            "size_bytes": None,
            "size_gib": None,
            "resolution": resolution_label(height) or None,
            "codec": parsed.codec or None,
            "audio": parsed.audio,
            "subtitle_hint": parsed.subtitle_hint,
            "release_group": None,
            "link_status": state,
            "share_url": g["url"],
            "passcode": g["passcode"] or None,
            "published": primary["published"],
            "trust": trust,
            "trust_reasons": reasons,
            "warnings": warnings,
        }
        # what else is said about the same share: one note may contradict another about the season (M-1084)
        titles = list(dict.fromkeys(i["note"][:200] for i in g["items"] if i["match"].name_ok and i["note"]))
        private = {"type": "quark", "share_url": g["url"], "passcode": g["passcode"], "link_status": state, "titles": titles[:20]}
        return _Rated(public, private, height, None, _ts(primary["published"]))

    # ---- ranking

    @staticmethod
    def _recommend(rated: list[_Rated], want_height: int | None) -> tuple[_Rated | None, str]:
        def pool_of(cands: list[_Rated]) -> tuple[list[_Rated], str]:
            cands = [c for c in cands if not c.excluded]
            high = [c for c in cands if c.trust == "high"]
            if high:
                return high, "high"
            return [c for c in cands if c.trust == "medium"], "medium"

        if want_height:
            label = resolution_label(want_height)
            pool, level = pool_of([c for c in rated if c.height == want_height])
            if not pool:
                return None, f"没有可信度合格（high / medium）的 {label} 候选，请从列表里挑或换个说法再搜"
            pool.sort(key=lambda c: (c.seeders, c.published_ts), reverse=True)
            best = pool[0]
            why = f"按你要的 {label}：在{'高' if level == 'high' else '中'}可信的 {label} 候选里做种 / 链接最好"
        else:
            pool, level = pool_of(rated)
            if not pool:
                return None, "没有可信度合格（high / medium）的候选，请从列表里挑或换个说法再搜"
            pool.sort(key=lambda c: (c.height, TRUST_RANK[c.trust], c.seeders, c.published_ts), reverse=True)
            best = pool[0]
            res = resolution_label(best.height)
            why = (f"在{'高' if level == 'high' else '中'}可信候选里清晰度最高（{res}）" if res
                   else f"{'高' if level == 'high' else '中'}可信候选都解析不出清晰度，按做种 / 时间挑")
            if level == "medium":
                why += "；没有高可信候选，要先让用户确认"
        detail = []
        if best.public.get("seeders") is not None:
            detail.append(f"做种 {best.public['seeders']}")
        if best.public.get("link_status"):
            detail.append(f"链接检查 {best.public['link_status']}")
        if best.public.get("size_gib"):
            detail.append(f"约 {best.public['size_gib']} GiB")
        detail.append(f"来源 {'、'.join(best.public['sources'])}")
        return best, why + "；" + "，".join(detail)

    # ---- public API

    async def search(
        self,
        query: str,
        *,
        kind: str = "any",
        sources: list[str] | None = None,
        year: int | None = None,
        resolution: str | None = None,
        limit: int = 8,
        caller: str = "",
    ) -> dict[str, Any]:
        query = (query or "").strip()
        if not query:
            raise MediaMCPError("query must not be empty")
        if len(query) > 200:
            raise MediaMCPError("query is too long (max 200 characters)")
        if kind not in KINDS:
            raise MediaMCPError(f"kind must be one of {', '.join(KINDS)}")
        wanted = list(dict.fromkeys(sources or SOURCES))
        bad = [s for s in wanted if s not in SOURCES]
        if bad or not wanted:
            raise MediaMCPError(f"sources must be a non-empty subset of {', '.join(SOURCES)}")
        if year is not None and not 1900 <= year <= 2100:
            raise MediaMCPError("year must be between 1900 and 2100")
        want_height = None
        if resolution and resolution.strip():
            want_height = parse_resolution_cjk(resolution)
            if not want_height:
                raise MediaMCPError("resolution must be one of 2160p (4K), 1080p, 720p, 480p")
        limit = max(1, min(int(limit), MAX_LIMIT))
        q = parse_query(query, year)

        hidden = {"bad_link": 0, "executable": 0}
        notes: list[str] = []
        status: dict[str, dict[str, Any]] = {}
        rated: list[_Rated] = []

        async def run(name: str, fn: Callable[[], Any], client: Any) -> None:
            if not client.configured:
                status[name] = {"status": "unavailable", "error": f"{'Prowlarr' if name == 'bt' else 'PanSou'} not configured"}
                return
            try:
                found = await fn()
            except MediaMCPError as exc:
                status[name] = {"status": "error", "error": str(exc)}
                self._fail(name, str(exc))
                return
            except Exception as exc:  # a broken source must not take the other one down
                log.exception("search source %s failed", name)
                status[name] = {"status": "error", "error": f"{type(exc).__name__}"}
                self._fail(name, type(exc).__name__)
                return
            rated.extend(found)
            status[name] = {"status": "ok", "results": len(found)}
            self._ok(name)

        async with anyio.create_task_group() as tg:
            if "bt" in wanted:
                tg.start_soon(run, "bt", lambda: self._search_bt(q, kind, hidden), self.prowlarr)
            if "quark" in wanted:
                tg.start_soon(run, "quark", lambda: self._search_quark(q, kind, hidden, notes), self.pansou)

        best, why = self._recommend(rated, want_height)

        def order_key(c: _Rated) -> tuple:
            # an asked resolution first (so `limit` never cuts a matching candidate for another one), then trust
            return (c is best, (c.height == want_height) if want_height else 0, TRUST_RANK[c.trust], not c.excluded,
                    c.height, c.seeders, c.published_ts)

        rated.sort(key=order_key, reverse=True)
        counts = {t: sum(1 for c in rated if c.trust == t) for t in TRUST_RANK}
        shown = rated[:limit]
        candidates = []
        rec_id = None
        for c in shown:
            pub = dict(c.public)
            pub["recommended"] = c is best
            if c is best:
                pub["recommend_reason"] = why
            cid = self.store.put(pub, c.private, caller=caller, query=query, search_high=counts["high"])
            if c is best:
                rec_id = cid
            candidates.append({"candidate_id": cid, **pub})

        return {
            "query": query,
            "kind": kind,
            "year": q.year,
            "resolution": resolution_label(want_height) or None,
            "sources": status,
            "candidates": candidates,
            "recommendation": {"candidate_id": rec_id, "reason": why},
            "summary": {
                "shown": len(candidates),
                "total": len(rated),
                "high": counts["high"],
                "medium": counts["medium"],
                "low": counts["low"],
                "hidden_bad_links": hidden["bad_link"],
                "hidden_executables": hidden["executable"],
            },
            "notes": notes,
            "disclaimer": DISCLAIMER,
            "candidate_ttl_seconds": int(self.store.ttl),
        }

    async def sources_status(self) -> dict[str, Any]:
        bt: dict[str, Any] = {"backend": "prowlarr", "configured": self.prowlarr.configured,
                              "allowed_sites": list(self._bt_sites),
                              "sites_without_seeders": sorted(self._no_seeder_sites & set(self._bt_sites)),
                              "trusted_groups": list(self._trusted.values()), **self._last["bt"]}
        if not self.prowlarr.configured:
            bt.update(available=False, error=self.prowlarr.missing_config())
        else:
            try:
                indexers = await self.prowlarr.indexers()
                try:
                    holds = await self.prowlarr.indexer_status()
                except MediaMCPError:
                    holds = {}
                sites = []
                for ix in indexers:
                    if ix["site"] not in self._bt_sites:
                        continue
                    hold = holds.get(ix["id"]) or {}
                    on_hold = _ts(hold.get("disabled_till")) > time.time()
                    sites.append({"site": ix["site"], "indexer": ix["name"], "enabled": ix["enabled"],
                                  "on_hold_until": hold.get("disabled_till") if on_hold else None,
                                  "last_failure": hold.get("most_recent_failure")})
                enabled = {s["site"] for s in sites if s["enabled"] and not s["on_hold_until"]}
                ignored = sorted({ix["site"] for ix in indexers if ix["enabled"] and ix["site"] not in self._bt_sites})
                bt.update(available=bool(enabled), sites=sites,
                          missing_sites=[s for s in self._bt_sites if s not in enabled],
                          ignored_indexers=ignored)
                if not enabled:
                    bt["error"] = "none of the allowed sites is enabled in Prowlarr"
            except MediaMCPError as exc:
                bt.update(available=False, error=str(exc))
        quark: dict[str, Any] = {"backend": "pansou", "configured": self.pansou.configured,
                                 "ad_sources": list(self._ad_sources),
                                 "link_check_limit": self._s.search_quark_check_limit, **self._last["quark"]}
        if not self.pansou.configured:
            quark.update(available=False, error="PanSou not configured (PANSOU_URL)")
        else:
            try:
                health = await self.pansou.health()
                quark.update(available=health.get("status") == "ok", health=health)
                if health.get("status") != "ok":
                    quark["error"] = f"PanSou health status {health.get('status')!r}"
            except MediaMCPError as exc:
                quark.update(available=False, error=str(exc))
        return {"bt": bt, "quark": quark, "candidate_ttl_seconds": int(self.store.ttl), "candidates_stored": len(self.store)}
