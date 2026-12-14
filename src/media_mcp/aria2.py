"""aria2 JSON-RPC client (read-only calls only in this release)."""

from __future__ import annotations

import itertools
import posixpath
from typing import Any

import httpx

from .errors import BackendError

STATUS_CHOICES = ("active", "waiting", "stopped", "all")

_KEYS = [
    "gid",
    "status",
    "totalLength",
    "completedLength",
    "downloadSpeed",
    "uploadSpeed",
    "dir",
    "files",
    "bittorrent",
    "errorCode",
    "errorMessage",
    "numSeeders",
    "connections",
]


def _int(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _task_name(task: dict[str, Any]) -> str:
    bt = task.get("bittorrent") or {}
    info = bt.get("info") or {}
    if info.get("name"):
        return str(info["name"])
    files = task.get("files") or []
    if files:
        path = files[0].get("path") or ""
        if path:
            return posixpath.basename(path)
        uris = files[0].get("uris") or []
        if uris:
            return str(uris[0].get("uri", ""))
    return ""


def summarize_task(task: dict[str, Any]) -> dict[str, Any]:
    total = _int(task.get("totalLength"))
    done = _int(task.get("completedLength"))
    summary: dict[str, Any] = {
        "gid": task.get("gid", ""),
        "name": _task_name(task),
        "status": task.get("status", ""),
        "total_bytes": total,
        "completed_bytes": done,
        "progress_percent": round(done * 100 / total, 1) if total > 0 else 0.0,
        "download_speed_bps": _int(task.get("downloadSpeed")),
        "upload_speed_bps": _int(task.get("uploadSpeed")),
        "dir": task.get("dir", ""),
        "file_count": len(task.get("files") or []),
        "is_bittorrent": bool(task.get("bittorrent")),
        "connections": _int(task.get("connections")),
    }
    if task.get("bittorrent"):
        summary["seeders"] = _int(task.get("numSeeders"))
    if task.get("errorCode") not in (None, "", "0"):
        summary["error_code"] = task.get("errorCode")
        summary["error_message"] = task.get("errorMessage", "")
    return summary


class Aria2Client:
    def __init__(
        self,
        url: str,
        secret: str = "",
        *,
        timeout: float = 15.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._url = url
        self._secret = secret
        self._timeout = timeout
        self._transport = transport
        self._ids = itertools.count(1)

    async def call(self, method: str, *params: Any) -> Any:
        # aria2 accepts the secret as the first positional param; omit it when unset (S0: no rpc-secret today).
        full_params: list[Any] = ([f"token:{self._secret}"] if self._secret else []) + list(params)
        payload = {"jsonrpc": "2.0", "id": f"media-mcp-{next(self._ids)}", "method": method, "params": full_params}
        try:
            async with httpx.AsyncClient(timeout=self._timeout, transport=self._transport) as client:
                resp = await client.post(self._url, json=payload)
        except httpx.HTTPError as exc:
            raise BackendError(f"aria2: request failed ({type(exc).__name__})") from exc
        try:
            body = resp.json()
        except ValueError as exc:
            raise BackendError(f"aria2: HTTP {resp.status_code}, non-JSON response") from exc
        if isinstance(body, dict) and body.get("error"):
            err = body["error"]
            raise BackendError(f"aria2: {err.get('message', 'error')} (code {err.get('code')})")
        if resp.status_code >= 400:
            raise BackendError(f"aria2: HTTP {resp.status_code}")
        return body.get("result") if isinstance(body, dict) else None

    async def version(self) -> dict[str, Any]:
        return await self.call("aria2.getVersion")

    async def list_tasks(self, status: str = "active", limit: int = 100) -> dict[str, Any]:
        if status not in STATUS_CHOICES:
            raise BackendError(f"status must be one of {', '.join(STATUS_CHOICES)}")
        limit = max(1, min(int(limit), 1000))
        tasks: list[dict[str, Any]] = []
        if status in ("active", "all"):
            tasks += await self.call("aria2.tellActive", _KEYS) or []
        if status in ("waiting", "all"):
            tasks += await self.call("aria2.tellWaiting", 0, limit, _KEYS) or []
        if status in ("stopped", "all"):
            tasks += await self.call("aria2.tellStopped", 0, limit, _KEYS) or []
        items = [summarize_task(t) for t in tasks][:limit]
        return {"status": status, "count": len(items), "tasks": items}
