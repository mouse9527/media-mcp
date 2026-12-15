"""Prowlarr API v1 client for BT search (M-916, S11). Read-only: indexer list / status and search.

S12 (M-917) adds `grab`: fetch one release through Prowlarr's download endpoint (magnet or .torrent).

Auth: API key in the `X-Api-Key` header (never in a query string, so it cannot leak through a logged
URL). Prowlarr's own `downloadUrl` carries the key and points into the cluster; it is kept server side
in the candidate store and never returned to the agent.

Site names are normalized from the indexer's definition name (Prowlarr/Indexers: nyaasi,
thepiratebay, dmhy, mikan, acgrip) so configuration and sources read `nyaa`, `thepiratebay`, ...
"""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import unquote, urlsplit, urlunsplit

import httpx

from .errors import BackendError, ConfigError, MediaMCPError
from .storage import human_bytes

GRAB_MAX_BYTES = 16 * 1024 * 1024
# Query fields that carry credentials in Prowlarr's proxy links (v3 puts `apikey=` into downloadUrl and
# magnetUrl); dropped before the request, the key goes in the X-Api-Key header only.
AUTH_QUERY_KEYS = frozenset({"apikey", "api_key", "x-api-key", "token", "access_token"})


def strip_auth_query(query: str) -> str:
    """`query` without credential fields; every other field is kept byte for byte (no re-encoding, so
    Prowlarr's protected `link` value reaches it unchanged)."""
    kept = [p for p in (query or "").split("&") if p and unquote(p.split("=", 1)[0]).strip().lower() not in AUTH_QUERY_KEYS]
    return "&".join(kept)

SITE_ALIASES = {
    "nyaasi": "nyaa",
    "nyaa": "nyaa",
    "thepiratebay": "thepiratebay",
    "piratebay": "thepiratebay",
    "tpb": "thepiratebay",
    "dmhy": "dmhy",
    "mikan": "mikan",
    "mikanproject": "mikan",
    "acgrip": "acgrip",
}


def site_key(*names: str) -> str:
    """Canonical site key from an indexer's definitionName / name ("Nyaa.si" -> "nyaa")."""
    for name in names:
        key = re.sub(r"[^0-9a-z]", "", (name or "").lower())
        if key in SITE_ALIASES:
            return SITE_ALIASES[key]
    for name in names:
        key = re.sub(r"[^0-9a-z]", "", (name or "").lower())
        if key:
            return key
    return ""


class ProwlarrClient:
    def __init__(
        self,
        url: str,
        api_key: str = "",
        *,
        timeout: float = 45.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._url = (url or "").rstrip("/")
        self._api_key = api_key
        self._timeout = timeout
        self._transport = transport

    @property
    def configured(self) -> bool:
        return bool(self._url and self._api_key)

    def missing_config(self) -> str:
        missing = [n for n, v in (("PROWLARR_URL", self._url), ("PROWLARR_API_KEY", self._api_key)) if not v]
        return f"Prowlarr not configured ({', '.join(missing)})" if missing else ""

    async def _get(self, endpoint: str, params: Any = None) -> Any:
        if not self.configured:
            raise ConfigError(self.missing_config())
        try:
            async with httpx.AsyncClient(base_url=self._url, timeout=self._timeout, transport=self._transport) as client:
                resp = await client.get(endpoint, params=params, headers={"X-Api-Key": self._api_key})
        except httpx.TimeoutException as exc:
            raise BackendError(f"Prowlarr: request timed out ({endpoint})") from exc
        except httpx.HTTPError as exc:
            raise BackendError(f"Prowlarr: request failed ({type(exc).__name__})") from exc
        if resp.status_code in (401, 403):
            raise BackendError(f"Prowlarr: HTTP {resp.status_code} (API key rejected)")
        if resp.status_code >= 400:
            raise BackendError(f"Prowlarr: HTTP {resp.status_code} ({endpoint})")
        try:
            return resp.json()
        except ValueError as exc:
            raise BackendError("Prowlarr: non-JSON response") from exc

    async def indexers(self) -> list[dict[str, Any]]:
        """Configured indexers: id, name, site key, enabled, protocol."""
        data = await self._get("/api/v1/indexer")
        if not isinstance(data, list):
            raise BackendError("Prowlarr: unexpected indexer list")
        out = []
        for ix in data:
            if not isinstance(ix, dict) or not isinstance(ix.get("id"), int):
                continue
            out.append(
                {
                    "id": ix["id"],
                    "name": str(ix.get("name") or ""),
                    "site": site_key(str(ix.get("definitionName") or ""), str(ix.get("name") or "")),
                    "enabled": bool(ix.get("enable")),
                    "protocol": str(ix.get("protocol") or ""),
                }
            )
        return out

    async def indexer_status(self) -> dict[int, dict[str, Any]]:
        """Indexers Prowlarr has put on hold after failures: {indexer id: {disabled_till, most_recent_failure}}."""
        data = await self._get("/api/v1/indexerstatus")
        out: dict[int, dict[str, Any]] = {}
        for st in data if isinstance(data, list) else []:
            if isinstance(st, dict) and isinstance(st.get("indexerId"), int):
                out[st["indexerId"]] = {
                    "disabled_till": st.get("disabledTill"),
                    "most_recent_failure": st.get("mostRecentFailure"),
                }
        return out

    async def search(self, query: str, indexer_ids: list[int], limit: int = 100) -> list[dict[str, Any]]:
        """Raw ReleaseResource objects for `query` from the given indexers."""
        params: list[tuple[str, Any]] = [("query", query), ("type", "search"), ("limit", max(1, min(int(limit), 500)))]
        params += [("indexerIds", i) for i in indexer_ids]
        data = await self._get("/api/v1/search", params)
        if not isinstance(data, list):
            raise BackendError("Prowlarr: unexpected search response")
        return [r for r in data if isinstance(r, dict)]

    async def grab(self, download_url: str, max_bytes: int = GRAB_MAX_BYTES) -> tuple[str, Any]:
        """Fetch a release through Prowlarr's own download endpoint (S12): ("magnet", uri) when Prowlarr
        redirects to a magnet link, ("url", url) when it redirects to an http(s) link elsewhere (the caller
        fetches that through the public-only client), or ("torrent", bytes).

        Used for both of Prowlarr's proxy links: `magnetUrl` (v3 wraps magnets into
        `/<indexer>/download?apikey=...&link=...`, answered with a redirect to the magnet) and `downloadUrl`.
        Only the path and query of the link are used, joined to the configured Prowlarr URL, with credential
        fields removed from the query (the key goes in the X-Api-Key header only, so a logged request URL
        holds no secret); this internal address never passes media_download's public-host check (which would
        refuse it). The URL is never logged or returned."""
        if not self.configured:
            raise ConfigError(self.missing_config())
        parts = urlsplit(download_url or "")
        if not parts.path or parts.path == "/":
            raise MediaMCPError("Prowlarr: the candidate has no download link")
        base = urlsplit(self._url)
        url = urlunsplit((base.scheme, base.netloc, parts.path, strip_auth_query(parts.query), ""))
        data = bytearray()
        try:
            async with httpx.AsyncClient(timeout=self._timeout, transport=self._transport, follow_redirects=False) as client:
                async with client.stream("GET", url, headers={"X-Api-Key": self._api_key}) as resp:
                    if resp.status_code in (301, 302, 303, 307, 308):
                        location = resp.headers.get("location", "").strip()
                        if location.lower().startswith("magnet:?"):
                            return "magnet", location
                        if location.lower().startswith(("http://", "https://")):
                            return "url", location
                        raise BackendError("Prowlarr: the download redirected to something that is neither a magnet nor a link")
                    if resp.status_code in (401, 403):
                        raise BackendError(f"Prowlarr: HTTP {resp.status_code} (API key rejected)")
                    if resp.status_code >= 400:
                        raise BackendError(f"Prowlarr: the indexer download failed (HTTP {resp.status_code})")
                    async for chunk in resp.aiter_bytes():
                        data += chunk
                        if len(data) > max_bytes:
                            raise MediaMCPError(f"Prowlarr: the .torrent file is larger than {human_bytes(max_bytes)}; refusing")
        except httpx.TimeoutException as exc:
            raise BackendError("Prowlarr: download request timed out") from exc
        except httpx.HTTPError as exc:
            raise BackendError(f"Prowlarr: download request failed ({type(exc).__name__})") from exc
        body = bytes(data)
        if body.lstrip().lower().startswith(b"magnet:?"):
            return "magnet", body.strip().decode("ascii", "replace")
        if not body.startswith(b"d") or b"4:info" not in body:
            raise BackendError("Prowlarr: the download did not return a .torrent file")
        return "torrent", body
