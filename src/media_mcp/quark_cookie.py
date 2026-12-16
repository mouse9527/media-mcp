"""Quark web cookie, fetched from OpenList's Quark (cookie) storage on every use (M-936).

Owner 2026-12-16 (M-935 / M-936 「已定决定」): the Quark login is kept in one place only, OpenList. media-mcp
stores no Quark cookie; before every Quark API call it reads the cookie of the configured OpenList storage
with the OpenList admin token, uses it for that one request and drops it.

OpenList v4.2.10 (source, `server/router.go` admin group behind `middlewares.AuthAdmin`):

- `GET /api/admin/storage/get?id=<id>`               -> data: model.Storage
- `GET /api/admin/storage/list?page=<n>&per_page=<m>` -> data: {content: [model.Storage...], total}

`model.Storage.addition` is the driver's settings as a JSON string; for the cookie-based Quark driver
(`drivers/quark_uc`, driver name `Quark`) it holds `cookie`. The TV driver (`drivers/quark_uc_tv`, `QuarkTV`)
has no cookie (refresh token only) and cannot save shares, so it is refused with its own error.

Admin credential: OpenList's static admin token (admin settings → token; `Authorization: <token>`,
`middlewares.Auth` maps it to the admin user). It is read from a file mounted from a Kubernetes Secret on
every use (a reset token is picked up without a restart) and only sent in the `Authorization` header.

Which storage: configured explicitly by mount path (`QUARK_OPENLIST_STORAGE`) and / or id
(`QUARK_OPENLIST_STORAGE_ID`); never guessed. Its mount path must hold `QUARK_OPENLIST_SAVE_DIR`, so the
cookie belongs to the very drive OpenList copies the saved files from.

The cookie and the token are never put in return values, job files, errors or logs; upstream messages are
never copied into errors (only locally known codes). New `__puus` values Quark sends back to media-mcp are
not written to OpenList (see README "Quark cookie from OpenList").
"""

from __future__ import annotations

import asyncio
import json
import re
from typing import Any

import httpx

from .errors import BackendError, OpenListAdminError, QuarkLoginError, QuarkStorageError

COOKIE_DRIVER = "Quark"
TV_DRIVERS = ("QuarkTV", "UCTV")
LIST_PAGE = 100
LIST_MAX_PAGES = 50
_DRIVER_RE = re.compile(r"[A-Za-z0-9_.-]{1,40}")
KNOWN_OPENLIST_CODES = frozenset({200, 400, 401, 403, 404, 429, 500})

RELOGIN_HINT = (
    "请在 OpenList 里重新登录夸克: the Quark web cookie in the OpenList Quark storage is missing, invalid or "
    "expired; log in to pan.quark.cn again and update the cookie of that storage in OpenList "
    "(media-mcp keeps no Quark login of its own, no automatic re-login)"
)


def _code(value: Any) -> str:
    if isinstance(value, bool) or not isinstance(value, int) or value not in KNOWN_OPENLIST_CODES:
        return "other"
    return str(value)


def _read_token(path: str) -> str:
    try:
        with open(path, encoding="utf-8") as f:
            token = f.read().strip()
    except (FileNotFoundError, IsADirectoryError, PermissionError, UnicodeDecodeError):
        token = ""
    if not token:
        # an empty Authorization header would make OpenList treat the request as the guest user
        raise OpenListAdminError(
            "OpenList admin login failed: no admin token in the mounted Secret (OPENLIST_ADMIN_TOKEN_FILE); "
            "nothing was sent to OpenList"
        )
    if not token.isprintable() or any(c.isspace() for c in token):
        raise OpenListAdminError("OpenList admin login failed: the admin token in the Secret is malformed")
    return token


def check_cookie(cookie: Any, where: str) -> str:
    """A usable Cookie header value, else QuarkLoginError (never shows the value)."""
    if not isinstance(cookie, str) or not cookie.strip():
        raise QuarkLoginError(f"Quark: {RELOGIN_HINT} [{where}: no cookie]")
    cookie = cookie.strip()
    if any(c in cookie for c in "\r\n\x00") or not cookie.isprintable():
        raise QuarkLoginError(f"Quark: {RELOGIN_HINT} [{where}: malformed cookie]")
    return cookie


class OpenListQuarkCookie:
    """`await get()` -> the current cookie of the configured OpenList Quark storage."""

    def __init__(
        self,
        url: str,
        *,
        token_file: str,
        mount_path: str = "",
        storage_id: int = 0,
        save_dir: str = "",
        timeout: float = 15.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._url = url.rstrip("/")
        self._token_file = token_file
        self._mount = mount_path.rstrip("/") if mount_path.strip("/") else ""
        self._id = storage_id
        self._save_dir = save_dir
        self._timeout = timeout
        self._transport = transport
        self._resolved_id = storage_id  # mount path -> id, memory only (not a secret)
        self._lock = asyncio.Lock()

    def describe(self) -> str:
        """For the startup log and quark_status: which storage, no secrets."""
        parts = []
        if self._mount:
            parts.append(f"mount {self._mount}")
        if self._id:
            parts.append(f"id {self._id}")
        return ", ".join(parts) if parts else "not configured"

    def configured(self) -> bool:
        """Settings present and an admin token file with content (does not contact OpenList)."""
        if not (self._mount or self._id):
            return False
        try:
            _read_token(self._token_file)
        except OpenListAdminError:
            return False
        return True

    # ---- OpenList admin API ----

    async def _admin_get(self, endpoint: str, params: dict[str, Any], token: str) -> tuple[int | None, Any]:
        try:
            async with httpx.AsyncClient(
                base_url=self._url, timeout=self._timeout, transport=self._transport, follow_redirects=False
            ) as client:
                resp = await client.get(endpoint, params=params, headers={"Authorization": token})
        except httpx.HTTPError as exc:
            # `from None`: the chained httpx exception carries the request (and its headers)
            raise OpenListAdminError(
                f"OpenList unreachable while reading the Quark storage ({type(exc).__name__}); "
                "media-mcp has no Quark login of its own, try again when OpenList is up"
            ) from None
        if resp.status_code != 200:
            raise OpenListAdminError(
                f"OpenList unreachable while reading the Quark storage (HTTP {resp.status_code}, not an OpenList answer)"
            )
        try:
            body = resp.json()
        except ValueError:
            raise OpenListAdminError("OpenList unreachable while reading the Quark storage (non-JSON answer)") from None
        if not isinstance(body, dict) or isinstance(body.get("code"), bool) or not isinstance(body.get("code"), int):
            raise OpenListAdminError("OpenList unreachable while reading the Quark storage (no OpenList envelope)")
        code = body["code"]
        if code == 401:
            raise OpenListAdminError(
                "OpenList admin login failed: the admin token was rejected (reset or wrong); "
                "update the OpenList admin token Secret"
            )
        if code == 403:
            raise OpenListAdminError(
                "OpenList admin login failed: the token in the Secret is not the OpenList admin token"
            )
        if code == 429:
            raise OpenListAdminError("OpenList admin login failed: too many attempts, try again later")
        return code, body.get("data")

    async def _by_id(self, storage_id: int, token: str) -> dict[str, Any] | None:
        code, data = await self._admin_get("/api/admin/storage/get", {"id": storage_id}, token)
        if code == 200 and isinstance(data, dict):
            return data
        if code in (400, 404, 500):  # OpenList answers a missing id with code 500 ("record not found")
            return None
        raise OpenListAdminError(f"OpenList: reading Quark storage id {storage_id} failed (code {_code(code)})")

    async def _by_mount(self, token: str) -> dict[str, Any] | None:
        seen = 0
        for page in range(1, LIST_MAX_PAGES + 1):
            code, data = await self._admin_get(
                "/api/admin/storage/list", {"page": page, "per_page": LIST_PAGE}, token
            )
            if code != 200 or not isinstance(data, dict) or not isinstance(data.get("content"), list):
                raise OpenListAdminError(f"OpenList: listing storages failed (code {_code(code)})")
            content = data["content"]
            for item in content:
                if isinstance(item, dict) and str(item.get("mount_path", "")).rstrip("/") == self._mount:
                    return item
            seen += len(content)
            total = data.get("total")
            if not content or not isinstance(total, int) or seen >= total:
                return None
        raise OpenListAdminError("OpenList: too many storages to find the Quark storage; set QUARK_OPENLIST_STORAGE_ID")

    async def _storage(self, token: str) -> dict[str, Any]:
        if not (self._mount or self._id):
            raise QuarkStorageError(
                "Quark storage in OpenList not configured (set QUARK_OPENLIST_STORAGE to its mount path "
                "or QUARK_OPENLIST_STORAGE_ID); media-mcp does not guess it"
            )
        async with self._lock:
            storage = None
            if self._resolved_id:
                storage = await self._by_id(self._resolved_id, token)
                if storage is not None and self._mount and str(storage.get("mount_path", "")).rstrip("/") != self._mount:
                    if self._id:  # both configured and they disagree: refuse, do not pick one
                        raise QuarkStorageError(
                            f"OpenList storage id {self._id} is not mounted at {self._mount}; "
                            "QUARK_OPENLIST_STORAGE and QUARK_OPENLIST_STORAGE_ID disagree"
                        )
                    storage = None  # the cached id now belongs to another storage: look up the mount again
            if storage is None and self._mount and not self._id:
                storage = await self._by_mount(token)
            if storage is None:
                self._resolved_id = self._id
                raise QuarkStorageError(f"Quark storage not found in OpenList ({self.describe()})")
            sid = storage.get("id")
            self._resolved_id = sid if isinstance(sid, int) and not isinstance(sid, bool) else self._id
        return storage

    def _check_storage(self, storage: dict[str, Any]) -> None:
        mount = str(storage.get("mount_path", "")).rstrip("/")
        driver = storage.get("driver")
        if driver in TV_DRIVERS:
            raise QuarkStorageError(
                f"OpenList storage {mount} is the TV driver ({driver}): it holds no web cookie and cannot save "
                "shares; switch it to the cookie-based Quark storage"
            )
        if driver != COOKIE_DRIVER:
            shown = driver if isinstance(driver, str) and _DRIVER_RE.fullmatch(driver) else "other"
            raise QuarkStorageError(
                f"OpenList storage {mount} is not a Quark (cookie) storage (driver {shown}); expected {COOKIE_DRIVER}"
            )
        if storage.get("disabled") is True:
            raise QuarkStorageError(f"OpenList Quark storage {mount} is disabled; enable it in OpenList")
        if self._save_dir and not (self._save_dir == mount or self._save_dir.startswith(mount + "/")):
            raise QuarkStorageError(
                f"OpenList Quark storage {mount} does not hold QUARK_OPENLIST_SAVE_DIR {self._save_dir}; "
                "the cookie would belong to another drive than the one OpenList copies from"
            )

    async def get(self) -> str:
        token = _read_token(self._token_file)
        storage = await self._storage(token)
        self._check_storage(storage)
        addition = storage.get("addition")
        try:
            settings = json.loads(addition) if isinstance(addition, str) else addition
        except ValueError:
            settings = None
        if not isinstance(settings, dict):
            raise BackendError("OpenList: the Quark storage settings (addition) are unreadable; OpenList may have changed")
        return check_cookie(settings.get("cookie"), "OpenList Quark storage")
