"""Jellyfin REST client: item lookup plus library scans (M-864).

Writes are limited to triggering a library scan (`/Library/Refresh`, `/Items/{id}/Refresh`), and for the skip times
(skip_times.py) a refresh of one item and clearing the TheIntroDB plugin's list of lookups that found nothing. Nothing
here changes library configuration, users or permissions, and nothing deletes skip times.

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
PAGE, MAX_PAGES = 500, 20
INTRODB_PLUGIN = "TheIntroDB"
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

    async def _request(self, method: str, endpoint: str, params: dict[str, Any], *, want_json: bool = True) -> Any:
        if not self._api_key:
            raise ConfigError("Jellyfin API key not configured (JELLYFIN_API_KEY)")
        headers = {"Authorization": f'MediaBrowser Client="media-mcp", Token="{self._api_key}"'}
        try:
            async with httpx.AsyncClient(
                base_url=self._url, timeout=self._timeout, transport=self._transport
            ) as client:
                resp = await client.request(method, endpoint, params=params, headers=headers)
        except httpx.HTTPError as exc:
            raise BackendError(f"Jellyfin: request failed ({type(exc).__name__})") from exc
        if resp.status_code in (401, 403):
            raise BackendError(f"Jellyfin: HTTP {resp.status_code} (API key rejected)")
        if resp.status_code >= 400:
            raise BackendError(f"Jellyfin: HTTP {resp.status_code}")
        if not want_json:
            return None
        try:
            return resp.json()
        except ValueError as exc:
            raise BackendError("Jellyfin: non-JSON response") from exc

    async def _get(self, endpoint: str, params: dict[str, Any]) -> Any:
        return await self._request("GET", endpoint, params)

    async def libraries(self) -> list[dict[str, Any]]:
        data = await self._get("/Library/VirtualFolders", {}) or []
        return [
            {
                "name": f.get("Name", ""),
                "item_id": f.get("ItemId", ""),
                "collection_type": f.get("CollectionType", ""),
                "locations": [str(p).rstrip("/") for p in (f.get("Locations") or [])],
            }
            for f in data
            if isinstance(f, dict)
        ]

    async def refresh(self, library_item_id: str = "") -> None:
        """Scan one library (by its ItemId) for new files, or every library when no id is given."""
        if library_item_id:
            if not is_item_id(library_item_id):
                raise BackendError("library id must be a Jellyfin item id")
            await self._request(
                "POST",
                f"/Items/{library_item_id}/Refresh",
                {
                    "Recursive": "true",
                    "MetadataRefreshMode": "Default",
                    "ImageRefreshMode": "Default",
                    "ReplaceAllMetadata": "false",
                    "ReplaceAllImages": "false",
                },
                want_json=False,
            )
        else:
            await self._request("POST", "/Library/Refresh", {}, want_json=False)

    async def recent_items(self, parent_id: str, item_types: str, limit: int = 500) -> list[dict[str, Any]]:
        """Newest items (by DateCreated) below a library, with Path and provider ids."""
        data = await self._get(
            "/Items",
            {
                "ParentId": parent_id,
                "Recursive": "true",
                "IncludeItemTypes": item_types,
                "SortBy": "DateCreated",
                "SortOrder": "Descending",
                "Limit": max(1, min(int(limit), 2000)),
                "Fields": "Path,ProviderIds,ProductionYear,SeriesId",
            },
        ) or {}
        return list(data.get("Items") or [])

    async def _all_items(self, params: dict[str, Any]) -> list[dict[str, Any]]:
        """Every item of an /Items query, page by page."""
        out: list[dict[str, Any]] = []
        for _ in range(MAX_PAGES):
            data = await self._get("/Items", {**params, "StartIndex": len(out), "Limit": PAGE}) or {}
            items = list(data.get("Items") or [])
            out.extend(items)
            if len(items) < PAGE:
                return out
        raise BackendError(f"Jellyfin: more than {MAX_PAGES * PAGE} items in one listing")

    async def series_at(self, library_id: str, path: str) -> str:
        """Item id of the series whose folder is exactly `path` (as Jellyfin sees it), or ""."""
        series = await self._all_items({"ParentId": library_id, "Recursive": "true", "IncludeItemTypes": "Series",
                                        "Fields": "Path"})
        return next((str(s.get("Id") or "") for s in series if str(s.get("Path") or "").rstrip("/") == path.rstrip("/")), "")

    async def episodes(self, series_id: str) -> list[dict[str, Any]]:
        """Every episode Jellyfin lists for a series (episodes merged from several files: once), without its files."""
        return await self._all_items({"ParentId": series_id, "Recursive": "true", "IncludeItemTypes": "Episode",
                                      "Fields": "Path,ProviderIds,ProductionYear,SeriesId"})

    async def with_versions(self, item_ids: list[str]) -> list[dict[str, Any]]:
        """These items with `MediaSources`: one entry, with its Path, for every file Jellyfin merged into the item."""
        out: list[dict[str, Any]] = []
        for i in range(0, len(item_ids), 50):
            data = await self._get("/Items", {"ids": ",".join(item_ids[i : i + 50]),
                                              "Fields": "Path,ProviderIds,ProductionYear,SeriesId,MediaSources"}) or {}
            out.extend(data.get("Items") or [])
        return out

    # ---- skip times (media segments) ----

    async def introdb_problem(self, path: str) -> str:
        """Why the TheIntroDB plugin cannot fetch skip times for the item with this path, or "" when it can. In a library where it
        is switched off Jellyfin does not show the times it stored before either, so nothing can be said about them there."""
        plugins = await self._get("/Plugins", {})
        if not isinstance(plugins, list):
            raise BackendError("Jellyfin: unexpected answer to the list of plugins")
        states = [str(p.get("Status") or "") for p in plugins if isinstance(p, dict) and p.get("Name") == INTRODB_PLUGIN]
        if not states:
            return f"the {INTRODB_PLUGIN} plugin is not installed in Jellyfin"
        if "Active" not in states:
            return f"the {INTRODB_PLUGIN} plugin in Jellyfin is not running (status {', '.join(states)})"
        folders = [f for f in await self._get("/Library/VirtualFolders", {}) or [] if isinstance(f, dict)]
        mine = [f for f in folders if any(path.startswith(str(at).rstrip("/") + "/") for at in f.get("Locations") or [])]
        for f in mine or folders:
            off = (f.get("LibraryOptions") or {}).get("DisabledMediaSegmentProviders") or []
            if INTRODB_PLUGIN.lower() in (str(name).lower() for name in off):
                return f"the {INTRODB_PLUGIN} plugin is switched off for the Jellyfin library {f.get('Name', '')}"
        return ""

    async def segments(self, item_id: str) -> list[dict[str, Any]]:
        """The skip times Jellyfin has for exactly this item (one version of an episode): `Type`, `StartTicks`, `EndTicks`."""
        data = await self._get(f"/MediaSegments/{item_id}", {})
        items = data.get("Items") if isinstance(data, dict) else None
        if not isinstance(items, list) or not all(
                isinstance(s, dict) and isinstance(s.get("StartTicks"), int) and isinstance(s.get("EndTicks"), int) for s in items):
            raise BackendError("Jellyfin: unexpected answer to the skip times of an item")
        return items

    async def forget_introdb_misses(self) -> int:
        """Clears the plugin's list of lookups that found nothing (kept 14 days), of the whole library: it knows no smaller step.
        Returns how many there were. Skip times are not touched."""
        try:
            data = await self._request("POST", f"/Plugins/{INTRODB_PLUGIN}/NotFoundCache/Clear", {})
            return int({str(k).lower(): v for k, v in data.items()}["clearedentries"])
        except (BackendError, AttributeError, KeyError, TypeError, ValueError) as exc:
            why = str(exc) if isinstance(exc, BackendError) else "unexpected answer"
            raise BackendError(f"the {INTRODB_PLUGIN} plugin did not clear its list of lookups that found nothing ({why}); its interface may "
                               "have changed") from exc

    async def refresh_missing(self, item_id: str) -> None:
        """Queue a refresh of one item that only adds metadata it lacks (Jellyfin 12.4: FullRefresh without the replace flags).
        It is saved as a metadata download then, which is what the TheIntroDB plugin waits for. Images are left alone."""
        if not is_item_id(item_id):
            raise BackendError("not a Jellyfin item id")
        await self._request("POST", f"/Items/{item_id}/Refresh", {
            "MetadataRefreshMode": "FullRefresh", "ImageRefreshMode": "None", "ReplaceAllMetadata": "false",
            "ReplaceAllImages": "false", "RegenerateTrickplay": "false"}, want_json=False)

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
