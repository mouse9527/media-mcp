"""OpenList (alist) REST client: fs list / search, plus mkdir / copy / copy-task status used by the
Quark transfer (M-865). No delete / move / rename / overwrite: copies always send overwrite=false.

Auth (S0): POST /api/auth/login with username/password returns a JWT, sent back as the raw
`Authorization` header. A static OPENLIST_TOKEN is also accepted. On an auth error the client
logs in again once.
"""

from __future__ import annotations

import asyncio
import posixpath
from typing import Any

import httpx

from .errors import BackendError, ConfigError, NoAnswerError, PathError


def normalize_openlist_path(path: str) -> str:
    # OpenList (utils.FixAndCleanPath) turns every backslash into '/' before cleaning: do the same first,
    # so '..' hidden behind a backslash is caught and the path sent is the path OpenList uses (M-936 R2)
    path = "/" + (path or "").replace("\\", "/").strip().lstrip("/")
    if any(part == ".." for part in path.split("/")):
        raise PathError("path must not contain '..'")
    return posixpath.normpath(path)


def _entry(item: dict[str, Any], parent: str | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "name": item.get("name", ""),
        "is_dir": bool(item.get("is_dir")),
        "size": item.get("size", 0),
    }
    if parent is not None:
        out["parent"] = parent
        out["path"] = posixpath.join(parent, out["name"])
    if item.get("modified"):
        out["modified"] = item["modified"]
    return out


class OpenListClient:
    def __init__(
        self,
        url: str,
        *,
        token: str = "",
        username: str = "",
        password: str = "",
        timeout: float = 15.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._url = url.rstrip("/")
        self._static_token = token
        self._username = username
        self._password = password
        self._timeout = timeout
        self._transport = transport
        self._token = token
        self._lock = asyncio.Lock()

    def _client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(base_url=self._url, timeout=self._timeout, transport=self._transport)

    async def _login(self) -> str:
        if not (self._username and self._password):
            if self._static_token:
                return self._static_token
            raise ConfigError("OpenList credentials not configured (OPENLIST_TOKEN or OPENLIST_USERNAME/OPENLIST_PASSWORD)")
        try:
            async with self._client() as client:
                resp = await client.post(
                    "/api/auth/login", json={"username": self._username, "password": self._password}
                )
        except httpx.HTTPError as exc:
            raise BackendError(f"OpenList: login request failed ({type(exc).__name__})") from exc
        body = self._json(resp)
        if body.get("code") != 200 or not (body.get("data") or {}).get("token"):
            raise BackendError(f"OpenList: login failed (code {body.get('code')}: {body.get('message', '')})")
        return body["data"]["token"]

    async def _ensure_token(self, force: bool = False) -> str:
        async with self._lock:
            if force or not self._token:
                self._token = await self._login()
            return self._token

    @staticmethod
    def _json(resp: httpx.Response) -> dict[str, Any]:
        try:
            body = resp.json()
        except ValueError as exc:
            raise NoAnswerError(f"OpenList: HTTP {resp.status_code}, non-JSON response") from exc
        if not isinstance(body, dict):
            raise NoAnswerError("OpenList: unexpected response")
        return body

    @classmethod
    def _envelope(cls, resp: httpx.Response) -> dict[str, Any]:
        """OpenList answers every API call itself with HTTP 200 and a JSON envelope
        {code: int, message: str, data} (server/common/resp.go, errors included). Anything else, e.g. a
        reverse proxy's HTTP 504 with a JSON body, is not an answer from OpenList: the request may still
        be processed, so it raises NoAnswerError."""
        if resp.status_code != 200:
            raise NoAnswerError(f"OpenList: HTTP {resp.status_code}, not an OpenList answer")
        body = cls._json(resp)
        code = body.get("code")
        if isinstance(code, bool) or not isinstance(code, int) or not isinstance(body.get("message"), str):
            raise NoAnswerError("OpenList: response without the OpenList envelope")
        return body

    async def _post(self, endpoint: str, payload: dict[str, Any]) -> Any:
        return await self._call("POST", endpoint, payload)

    async def _call(self, method: str, endpoint: str, payload: dict[str, Any] | None = None) -> Any:
        token = await self._ensure_token()
        for attempt in (1, 2):
            try:
                async with self._client() as client:
                    resp = await client.request(method, endpoint, json=payload, headers={"Authorization": token})
            except httpx.HTTPError as exc:
                raise NoAnswerError(f"OpenList: request failed ({type(exc).__name__})") from exc
            body = self._envelope(resp)
            code = body.get("code")
            if code == 401 and attempt == 1 and self._username and self._password:
                token = await self._ensure_token(force=True)
                continue
            if code != 200:
                raise BackendError(f"OpenList: {endpoint} failed (code {code}: {body.get('message', '')})")
            return body.get("data")
        raise BackendError(f"OpenList: {endpoint} unauthorized")

    async def list(self, path: str = "/", page: int = 1, per_page: int = 200, refresh: bool = False) -> dict[str, Any]:
        path = normalize_openlist_path(path)
        page = max(1, int(page))
        per_page = max(1, min(int(per_page), 1000))
        data = await self._post(
            "/api/fs/list",
            {"path": path, "password": "", "page": page, "per_page": per_page, "refresh": bool(refresh)},
        ) or {}
        content = data.get("content") or []
        return {
            "path": path,
            "page": page,
            "per_page": per_page,
            "total": data.get("total", len(content)),
            "provider": data.get("provider", ""),
            "entries": [_entry(item) for item in content],
        }

    async def search(self, keyword: str, parent: str = "/", limit: int = 100) -> dict[str, Any]:
        keyword = (keyword or "").strip()
        if not keyword:
            raise BackendError("keyword must not be empty")
        parent = normalize_openlist_path(parent)
        limit = max(1, min(int(limit), 500))
        data = await self._post(
            "/api/fs/search",
            {"parent": parent, "keywords": keyword, "scope": 0, "page": 1, "per_page": limit, "password": ""},
        ) or {}
        content = data.get("content") or []
        return {
            "keyword": keyword,
            "parent": parent,
            "total": data.get("total", len(content)),
            "results": [_entry(item, item.get("parent", parent)) for item in content],
        }

    # ---- write side (M-865): only create directories and copy without overwrite ----

    async def mkdir(self, path: str) -> None:
        await self._post("/api/fs/mkdir", {"path": normalize_openlist_path(path)})

    async def copy(self, src_dir: str, dst_dir: str, names: list[str]) -> list[dict[str, Any]]:
        """Copy `names` from src_dir into dst_dir. overwrite=false: OpenList refuses if a name exists."""
        if not names or any(not n or "/" in n or "\\" in n or n in (".", "..") for n in names):
            raise PathError("copy: invalid file names")
        data = await self._post(
            "/api/fs/copy",
            {
                "src_dir": normalize_openlist_path(src_dir),
                "dst_dir": normalize_openlist_path(dst_dir),
                "names": list(names),
                "overwrite": False,
            },
        ) or {}
        return [_task(t) for t in data.get("tasks") or []]

    async def copy_tasks(self, which: str = "undone") -> list[dict[str, Any]]:
        """Copy tasks visible to this account: `undone` (pending/running/retrying) or `done`."""
        if which not in ("undone", "done"):
            raise BackendError("which must be undone or done")
        data = await self._call("GET", f"/api/task/copy/{which}")
        if data is not None and not (isinstance(data, list) and all(isinstance(t, dict) for t in data)):
            raise NoAnswerError("OpenList: the copy task list has an unexpected shape")
        return [_task(t) for t in data or []]


# tache task states (github.com/OpenListTeam/tache state.go)
TASK_SUCCEEDED = 2
TASK_CANCELED = 4
TASK_FAILED = 7


def _task(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(item.get("id", "")),
        "name": str(item.get("name", "")),
        "state": item.get("state"),
        "progress": item.get("progress", 0),
        "total_bytes": item.get("total_bytes", 0),
        "error": str(item.get("error") or ""),
    }
