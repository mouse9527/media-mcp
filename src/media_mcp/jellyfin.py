"""Jellyfin REST client: read-only item lookup.

Auth (S0): API key in `Authorization: MediaBrowser Token="<key>"` (the legacy X-Emby-Token header
is not used because newer Jellyfin versions disable legacy auth by default).
"""

from __future__ import annotations

import re
from typing import Any

import httpx

from .errors import BackendError, ConfigError, NotFoundError

ITEM_TYPES = "Movie,Series,Season,Episode,Video"
_ID_RE = re.compile(r"^[0-9a-fA-F]{32}$|^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
_FIND_FIELDS = "Path,ProviderIds,ProductionYear,ParentId"
_ITEM_FIELDS = "Path,ProviderIds,ProductionYear,Overview,Genres,MediaSources,ParentId,DateCreated,OriginalTitle"


def is_item_id(value: str) -> bool:
    return bool(_ID_RE.match(value or ""))


def _ticks_to_seconds(ticks: Any) -> int | None:
    try:
        return int(ticks) // 10_000_000
    except (TypeError, ValueError):
        return None


def summarize_item(item: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": item.get("Id", ""),
        "name": item.get("Name", ""),
        "type": item.get("Type", ""),
        "year": item.get("ProductionYear"),
        "path": item.get("Path", ""),
        "provider_ids": item.get("ProviderIds") or {},
    }
    for src, dst in (
        ("SeriesName", "series_name"),
        ("SeasonName", "season_name"),
        ("ParentIndexNumber", "season_number"),
        ("IndexNumber", "episode_number"),
    ):
        if item.get(src) is not None:
            out[dst] = item[src]
    return out


def detail_item(item: dict[str, Any]) -> dict[str, Any]:
    out = summarize_item(item)
    out.update(
        {
            "original_title": item.get("OriginalTitle", ""),
            "overview": item.get("Overview", ""),
            "genres": item.get("Genres") or [],
            "date_created": item.get("DateCreated", ""),
            "runtime_seconds": _ticks_to_seconds(item.get("RunTimeTicks")),
            "parent_id": item.get("ParentId", ""),
            "media_sources": [
                {
                    "path": src.get("Path", ""),
                    "container": src.get("Container", ""),
                    "size": src.get("Size"),
                    "bitrate": src.get("Bitrate"),
                    "streams": [
                        {
                            "type": s.get("Type", ""),
                            "codec": s.get("Codec", ""),
                            "language": s.get("Language", ""),
                            "title": s.get("DisplayTitle", ""),
                            "is_external": bool(s.get("IsExternal")),
                        }
                        for s in (src.get("MediaStreams") or [])
                    ],
                }
                for src in (item.get("MediaSources") or [])
            ],
        }
    )
    return out


class JellyfinClient:
    def __init__(
        self,
        url: str,
        api_key: str = "",
        *,
        timeout: float = 15.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._url = url.rstrip("/")
        self._api_key = api_key
        self._timeout = timeout
        self._transport = transport

    async def _get(self, endpoint: str, params: dict[str, Any]) -> Any:
        if not self._api_key:
            raise ConfigError("Jellyfin API key not configured (JELLYFIN_API_KEY)")
        headers = {"Authorization": f'MediaBrowser Client="media-mcp", Token="{self._api_key}"'}
        try:
            async with httpx.AsyncClient(
                base_url=self._url, timeout=self._timeout, transport=self._transport
            ) as client:
                resp = await client.get(endpoint, params=params, headers=headers)
        except httpx.HTTPError as exc:
            raise BackendError(f"Jellyfin: request failed ({type(exc).__name__})") from exc
        if resp.status_code in (401, 403):
            raise BackendError(f"Jellyfin: HTTP {resp.status_code} (API key rejected)")
        if resp.status_code >= 400:
            raise BackendError(f"Jellyfin: HTTP {resp.status_code}")
        try:
            return resp.json()
        except ValueError as exc:
            raise BackendError("Jellyfin: non-JSON response") from exc

    async def find(self, query: str, limit: int = 20) -> dict[str, Any]:
        query = (query or "").strip()
        if not query:
            raise BackendError("title or id must not be empty")
        limit = max(1, min(int(limit), 100))
        if is_item_id(query):
            params: dict[str, Any] = {"ids": query, "Fields": _FIND_FIELDS}
        else:
            params = {
                "searchTerm": query,
                "Recursive": "true",
                "IncludeItemTypes": ITEM_TYPES,
                "Fields": _FIND_FIELDS,
                "Limit": limit,
            }
        data = await self._get("/Items", params) or {}
        items = data.get("Items") or []
        return {
            "query": query,
            "by_id": is_item_id(query),
            "total": data.get("TotalRecordCount", len(items)),
            "items": [summarize_item(i) for i in items[:limit]],
        }

    async def item(self, item_id: str) -> dict[str, Any]:
        item_id = (item_id or "").strip()
        if not is_item_id(item_id):
            raise BackendError("id must be a Jellyfin item id (32 hex chars or a GUID)")
        data = await self._get("/Items", {"ids": item_id, "Fields": _ITEM_FIELDS}) or {}
        items = data.get("Items") or []
        if not items:
            raise NotFoundError(f"Jellyfin item {item_id} not found")
        return detail_item(items[0])
