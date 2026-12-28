"""TheIntroDB public API (GET /media, v4), read only and without a key: does it have skip times for an episode or movie?

Jellyfin's TheIntroDB plugin fetches the times itself, but Jellyfin's refresh endpoint does not say how that went. So
skip_times.py asks here first, with the very query the plugin would send (plugin 1.3.1.0: TheIntroDbClient.BuildMediaQuery and
TheIntroDbSegmentProvider), to tell "it has none" from "it could not be asked".

Limits: 30 requests per 10 s and a daily budget, both per public IP, so they are shared with the plugin. We send far fewer, wait
when the current window is nearly used up, leave part of the daily budget to the plugin, and after a 429 send nothing until the
time the API gives. Nothing is ever retried here.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

URL = "https://api.theintrodb.org/v4"
MIN_GAP = 1.25  # seconds between two requests: 8 per 10 s, and as many again by the plugin for the ones that are found
WINDOW_RESERVE = 12  # requests of the 10 s window left to the plugin
WINDOW_WAIT_MAX = 15.0
DAILY_RESERVE = 200  # requests of the daily budget left to the plugin
LIMITED_MIN, LIMITED_DEFAULT, LIMITED_MAX = 60, 300, 24 * 3600  # seconds without a request after a 429

# field of the answer -> (Jellyfin segment type, whether the end has to be there; else the start), as SegmentTimestamp.HasValidRange
KINDS = {"intro": ("Intro", True), "recap": ("Recap", True), "credits": ("Outro", False), "preview": ("Preview", False)}
# Series.DisplayOrder without spaces, "-" and "_", as TheIntroDbSegmentProvider.GetDisplayOrder; "" = the default order
ORDERS = {
    **dict.fromkeys(("official", "officialorder", "aired", "airedorder", "airdate", "airdateorder", "default", "defaultorder"), ""),
    **dict.fromkeys(("dvd", "altdvd", "dvdorder"), "dvd"),
    **dict.fromkeys(("absolute", "absoluteorder", "abso"), "absolute"),
    **dict.fromkeys(("alternate", "alternateorder", "alttwo"), "alternate"),
    **dict.fromkeys(("regional", "regionalorder"), "regional"),
}


class CannotAsk(Exception):
    """TheIntroDB cannot be asked about this item; the plugin does not ask either."""


@dataclass
class Answer:
    """`result`: found (`types` = the Jellyfin segment types, one for each segment) / none / failed (`reason`; `silent` = no answer
    at all) / limited (`reason`, `retry_at`)."""

    result: str
    types: list[str] = field(default_factory=list)
    reason: str = ""
    silent: bool = False
    retry_at: str = ""


def _number(ids: dict[str, Any], name: str) -> int:
    try:
        return max(0, int(str(ids.get(name) or "0")))
    except ValueError:
        return 0


def media_query(item: dict[str, Any], series: dict[str, Any] | None) -> dict[str, str]:
    """The query the plugin sends for this Jellyfin item (`series` = the series of an episode)."""
    own = item.get("ProviderIds") or {}
    ids = own if series is None else series.get("ProviderIds") or {}
    tvdb, tmdb, imdb = _number(ids, "Tvdb"), _number(ids, "Tmdb"), str(own.get("Imdb") or ids.get("Imdb") or "").strip()
    if tvdb:
        query = {"tvdb_id": str(tvdb)}
    elif tmdb:
        query = {"tmdb_id": str(tmdb)}
    elif imdb:
        query = {"imdb_id": imdb}
    else:
        raise CannotAsk("Jellyfin knows no TVDB, TMDB or IMDb id of it")
    if series is not None:
        season, episode = item.get("ParentIndexNumber"), item.get("IndexNumber")
        if season is None or episode is None:
            raise CannotAsk("Jellyfin knows no season or episode number of it")
        key = str(series.get("DisplayOrder") or "").strip().lower()
        order = ORDERS.get(key.replace(" ", "").replace("-", "").replace("_", "")) if key else ""
        if order is None or (order and not tvdb):
            raise CannotAsk("the series uses an episode order in Jellyfin that TheIntroDB cannot be asked in")
        query.update(season=str(season), episode=str(episode))
        if order:
            query["mapping"] = order
        if tvdb and _number(own, "Tvdb"):
            query["tvdb_episode_id"] = str(_number(own, "Tvdb"))
    duration = int(item.get("RunTimeTicks") or 0) // 10_000
    if duration > 0:
        query["duration_ms"] = str(duration)
    return query


def segment_types(data: dict[str, Any], duration_ms: int) -> list[str]:
    """The segments of an answer the plugin would store, as Jellyfin types."""
    out = []
    for name, (kind, end_required) in KINDS.items():
        for stamp in data.get(name) or []:
            start, end = stamp.get("start_ms"), stamp.get("end_ms")
            if end is None:
                if end_required or start is None:
                    continue
                end = duration_ms
            if end > (start or 0):
                out.append(kind)
    return out


def _header(resp: httpx.Response, name: str) -> int | None:
    try:
        return int(resp.headers.get(name, ""))
    except ValueError:
        return None


class IntroDBClient:
    def __init__(self, url: str = URL, *, timeout: float = 15.0, min_gap: float = MIN_GAP,
                 transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._url = url
        self._timeout = timeout
        self._min_gap = min_gap
        self._transport = transport
        self._turn = asyncio.Lock()
        self._next = 0.0  # monotonic: no request before
        self._limited: tuple[float, Answer] | None = None  # monotonic: until when, and what to say

    def _limit(self, seconds: int, reason: str) -> Answer:
        seconds = max(LIMITED_MIN, min(seconds, LIMITED_MAX))
        at = datetime.now(timezone.utc) + timedelta(seconds=seconds)
        answer = Answer("limited", reason=reason, retry_at=at.isoformat(timespec="seconds"))
        self._limited = (time.monotonic() + seconds, answer)
        return answer

    async def ask(self, query: dict[str, str]) -> Answer:
        async with self._turn:
            if self._limited:
                until, answer = self._limited
                if time.monotonic() < until:
                    return answer
                self._limited = None
            await asyncio.sleep(max(0.0, self._next - time.monotonic()))
            try:
                async with httpx.AsyncClient(timeout=self._timeout, transport=self._transport) as client:
                    resp = await client.get(f"{self._url}/media", params=query, headers={"Accept": "application/json"})
            except httpx.HTTPError as exc:
                return Answer("failed", reason=f"TheIntroDB did not answer ({type(exc).__name__})", silent=True)
            finally:
                self._next = time.monotonic() + self._min_gap
            return self._read(resp, int(query.get("duration_ms") or 0))

    def _read(self, resp: httpx.Response, duration_ms: int) -> Answer:
        if resp.status_code == 429:
            waits = [_header(resp, h) for h in ("x-usagelimit-reset", "x-ratelimit-reset", "retry-after")]
            return self._limit(next((w for w in waits if w and w > 0), LIMITED_DEFAULT), "TheIntroDB refuses more requests for now")
        self._keep_reserve(resp)
        if resp.status_code == 404:
            return Answer("none")
        if resp.status_code != 200:
            return Answer("failed", reason=f"TheIntroDB answered with an error (HTTP {resp.status_code})")
        try:
            types = segment_types(resp.json(), duration_ms)
        except (ValueError, TypeError, AttributeError):
            return Answer("failed", reason="TheIntroDB gave an answer that cannot be read")
        return Answer("found", types) if types else Answer("none")

    def _keep_reserve(self, resp: httpx.Response) -> None:
        """Holds the next requests back; the answer at hand counts."""
        for name in ("x-usagelimit-remaining", "x-usagelimit-specificmedia-remaining"):
            left = _header(resp, name)
            if left is not None and left < DAILY_RESERVE:
                now = datetime.now(timezone.utc)
                midnight = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
                self._limit(int((midnight - now).total_seconds()) + 1,
                            "the daily budget of requests to TheIntroDB is nearly used up; the rest is left to Jellyfin's plugin")
                return
        left, reset = _header(resp, "x-ratelimit-remaining"), _header(resp, "x-ratelimit-reset")
        if left is not None and left < WINDOW_RESERVE and reset and reset > 0:
            self._next = max(self._next, time.monotonic() + min(reset, WINDOW_WAIT_MAX))
