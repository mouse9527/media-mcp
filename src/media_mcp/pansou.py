"""PanSou client for Quark share search (M-916, S11). Read-only.

- `GET /api/search?kw=...&cloud_types=quark&res=merge` -> `{code, message, data: {total, merged_by_type:
  {quark: [{url, password, note, datetime, source}]}}}` (source = `tg:<channel>` / `plugin:<name>`).
- `POST /api/check/links` `{items: [{disk_type, url, password}]}` -> `{results: [{url, normalized_url, state,
  summary, ...}]}` with state ok / bad / locked / unsupported / uncertain (max 256 items per call).
- `GET /api/health` -> status, auth / plugin / channel counts, Telegram reachability.

No Quark account is involved: PanSou only reads Telegram channels / plugin sites and Quark's public
share pages. Optional `PANSOU_TOKEN` is sent as a Bearer token when PanSou auth is turned on.
"""

from __future__ import annotations

from typing import Any

import httpx

from .errors import BackendError, ConfigError

CHECK_STATES = ("ok", "bad", "locked", "unsupported", "uncertain")
MAX_CHECK_ITEMS = 256


class PanSouClient:
    def __init__(
        self,
        url: str,
        token: str = "",
        *,
        timeout: float = 45.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._url = (url or "").rstrip("/")
        self._token = token
        self._timeout = timeout
        self._transport = transport

    @property
    def configured(self) -> bool:
        return bool(self._url)

    async def _request(self, method: str, endpoint: str, **kw: Any) -> Any:
        if not self.configured:
            raise ConfigError("PanSou not configured (PANSOU_URL)")
        headers = {"Authorization": f"Bearer {self._token}"} if self._token else {}
        try:
            async with httpx.AsyncClient(base_url=self._url, timeout=self._timeout, transport=self._transport) as client:
                resp = await client.request(method, endpoint, headers=headers, **kw)
        except httpx.TimeoutException as exc:
            raise BackendError(f"PanSou: request timed out ({endpoint})") from exc
        except httpx.HTTPError as exc:
            raise BackendError(f"PanSou: request failed ({type(exc).__name__})") from exc
        if resp.status_code in (401, 403):
            raise BackendError(f"PanSou: HTTP {resp.status_code} (auth required or token rejected)")
        if resp.status_code >= 400:
            raise BackendError(f"PanSou: HTTP {resp.status_code} ({endpoint})")
        try:
            return resp.json()
        except ValueError as exc:
            raise BackendError("PanSou: non-JSON response") from exc

    async def search_quark(self, keyword: str) -> list[dict[str, Any]]:
        """Merged Quark links for `keyword`: [{url, password, note, datetime, source}]."""
        data = await self._request(
            "GET", "/api/search", params={"kw": keyword, "cloud_types": "quark", "res": "merge", "src": "all"}
        )
        if not isinstance(data, dict):
            raise BackendError("PanSou: unexpected search response")
        if data.get("code", 0) != 0:
            raise BackendError(f"PanSou: search failed (code {data.get('code')}: {str(data.get('message') or '')[:120]})")
        body = data.get("data") if "data" in data else data
        merged = (body or {}).get("merged_by_type") or {}
        links = merged.get("quark") or []
        return [x for x in links if isinstance(x, dict) and x.get("url")]

    async def check_links(self, items: list[tuple[str, str]]) -> dict[str, dict[str, Any]]:
        """Check Quark share links: [(url, passcode)] -> {url: {state, summary, normalized_url}}."""
        out: dict[str, dict[str, Any]] = {}
        for start in range(0, len(items), MAX_CHECK_ITEMS):
            chunk = items[start : start + MAX_CHECK_ITEMS]
            payload = {"items": [{"disk_type": "quark", "url": u, "password": p} for u, p in chunk]}
            data = await self._request("POST", "/api/check/links", json=payload)
            if isinstance(data, dict) and "results" not in data and isinstance(data.get("data"), dict):
                data = data["data"]
            results = data.get("results") if isinstance(data, dict) else None
            if not isinstance(results, list):
                raise BackendError("PanSou: unexpected check/links response")
            for r in results:
                if not isinstance(r, dict) or not r.get("url"):
                    continue
                state = str(r.get("state") or "uncertain").lower()
                out[str(r["url"])] = {
                    "state": state if state in CHECK_STATES else "uncertain",
                    "summary": str(r.get("summary") or "")[:200],
                    "normalized_url": str(r.get("normalized_url") or ""),
                }
        return out

    async def health(self) -> dict[str, Any]:
        data = await self._request("GET", "/api/health")
        if not isinstance(data, dict):
            raise BackendError("PanSou: unexpected health response")
        tg = data.get("tg") if isinstance(data.get("tg"), dict) else None
        return {
            "status": data.get("status"),
            "auth_enabled": data.get("auth_enabled"),
            "plugins_enabled": data.get("plugins_enabled"),
            "plugin_count": data.get("plugin_count"),
            "channels_count": data.get("channels_count"),
            "telegram": {k: tg[k] for k in list(tg)[:6] if isinstance(tg[k], (str, int, float, bool))} if tg else None,
        }
