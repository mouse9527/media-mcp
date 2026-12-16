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
(`QUARK_OPENLIST_STORAGE_ID`); never guessed. The cookie is always taken from `storage/get` (the current
database row): `storage/list` rows are a snapshot read before OpenList refreshes storage details, during
which the driver may save a renewed `__puus`, so the list is only used to find the id of a mount path.
A missing id (OpenList's own "record not found") is "storage not found"; any other OpenList failure is
reported as an OpenList error. Before anything is written to the drive, `verify_route` checks that OpenList
routes `QUARK_OPENLIST_SAVE_DIR` (longest enabled mount, `.balance` twins included) to exactly this storage,
so the cookie belongs to the very drive OpenList copies the saved files from.

The cookie and the token are never put in return values, job files, errors or logs; upstream messages are
never copied into errors (only locally known codes). New `__puus` values Quark sends back to media-mcp are
not written to OpenList (see README "Quark cookie from OpenList").
"""

from __future__ import annotations

import asyncio
import json
import posixpath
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


NOT_FOUND_MESSAGE = "record not found"


def _mount_of(item: dict[str, Any]) -> str:
    """A storage's mount path as OpenList routes it ('' for the root)."""
    mount = item.get("mount_path")
    return ol_clean(mount).rstrip("/") if isinstance(mount, str) and mount else ""


def ol_clean(path: str) -> str:
    """OpenList v4.2.10 `utils.FixAndCleanPath`: backslash -> '/', leading '/', path.Clean."""
    path = path.replace("\\", "/")
    if not path.startswith("/"):
        path = "/" + path
    path = re.sub("/+", "/", posixpath.normpath(path))  # Go's Clean also collapses a leading '//'
    return path


def _actual_mount(mount: str) -> str:
    """OpenList `utils.GetActualMountPath`: a balance mount (`/x.balance1`) serves the path `/x`."""
    i = mount.rfind(".balance")
    return mount[:i] if i != -1 else mount


def _shown(path: str) -> str:
    """A mount path for messages (admin-configured, not secret): printable and bounded."""
    clean = "".join(c if c.isprintable() else "?" for c in path)[:120]
    return clean or "/"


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

    async def _admin_get(self, endpoint: str, params: dict[str, Any], token: str) -> tuple[int, Any, Any]:
        """(code, data, message). `message` is OpenList's text: only ever compared, never shown."""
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
        return code, body.get("data"), body.get("message")

    async def _by_id(self, storage_id: int, token: str) -> dict[str, Any] | None:
        """The storage record, None only when OpenList says the record does not exist. Any other failure
        is OpenList's own problem (e.g. its database), reported as such and never as "storage not found"."""
        code, data, message = await self._admin_get("/api/admin/storage/get", {"id": storage_id}, token)
        if code == 200 and isinstance(data, dict):
            return data
        # v4.2.10 GetStorage: db.GetStorageById -> gorm ErrRecordNotFound -> ErrorResp(err, 500) "record not found".
        # The message is only compared, never shown.
        if code == 500 and isinstance(message, str) and message.strip().lower() == NOT_FOUND_MESSAGE:
            return None
        raise OpenListAdminError(
            f"OpenList failed while reading Quark storage id {storage_id} (code {_code(code)}); "
            "this is an OpenList server error (check OpenList and its database), not a storage setting"
        )

    async def _list_all(self, token: str) -> list[dict[str, Any]]:
        """Every storage record (paged). Used only for mount paths / ids / disabled flags: the records are a
        snapshot taken before OpenList refreshes storage details, so their `addition` may be stale."""
        items: list[dict[str, Any]] = []
        for page in range(1, LIST_MAX_PAGES + 1):
            code, data, _ = await self._admin_get(
                "/api/admin/storage/list", {"page": page, "per_page": LIST_PAGE}, token
            )
            if code != 200 or not isinstance(data, dict) or not isinstance(data.get("content"), list):
                raise OpenListAdminError(
                    f"OpenList failed while listing storages (code {_code(code)}); this is an OpenList server error"
                )
            content = [item for item in data["content"] if isinstance(item, dict)]
            items.extend(content)
            total = data.get("total")
            if not data["content"] or not isinstance(total, int) or len(items) >= total:
                return items
        raise OpenListAdminError("OpenList: too many storages to check; set QUARK_OPENLIST_STORAGE_ID")

    async def _find_id(self, token: str) -> int | None:
        """The id of the storage mounted at the configured mount path (the list is only used to find it)."""
        for item in await self._list_all(token):
            if _mount_of(item) == self._mount:
                sid = item.get("id")
                if isinstance(sid, int) and not isinstance(sid, bool) and sid > 0:
                    return sid
        return None

    async def _storage(self, token: str) -> dict[str, Any]:
        """The configured storage, always as read by `storage/get` (the current database row)."""
        if not (self._mount or self._id):
            raise QuarkStorageError(
                "Quark storage in OpenList not configured (set QUARK_OPENLIST_STORAGE to its mount path "
                "or QUARK_OPENLIST_STORAGE_ID); media-mcp does not guess it"
            )
        async with self._lock:
            storage = None
            if self._resolved_id:
                storage = await self._by_id(self._resolved_id, token)
                if storage is not None and self._mount and _mount_of(storage) != self._mount:
                    if self._id:  # both configured and they disagree: refuse, do not pick one
                        raise QuarkStorageError(
                            f"OpenList storage id {self._id} is not mounted at {self._mount}; "
                            "QUARK_OPENLIST_STORAGE and QUARK_OPENLIST_STORAGE_ID disagree"
                        )
                    storage = None  # the cached id now belongs to another storage: look up the mount again
            if storage is None and self._mount and not self._id:
                sid = await self._find_id(token)
                if sid is not None:
                    storage = await self._by_id(sid, token)  # the list row may hold a stale cookie
                    if storage is not None and _mount_of(storage) != self._mount:
                        storage = None  # changed between list and get: report it, do not guess
            if storage is None:
                self._resolved_id = self._id
                raise QuarkStorageError(f"Quark storage not found in OpenList ({self.describe()})")
            sid = storage.get("id")
            self._resolved_id = sid if isinstance(sid, int) and not isinstance(sid, bool) else self._id
        return storage

    async def verify_route(self) -> None:
        """OpenList must route QUARK_OPENLIST_SAVE_DIR to exactly the selected storage.

        OpenList resolves a path to the enabled storage(s) with the longest matching mount path
        (v4.2.10 `internal/op/storage.go` getStoragesByPath; `.balance` mounts count as their base path and
        are used round-robin). A deeper mount below the Quark storage (e.g. one at the save dir itself), or a
        balance twin, would make OpenList copy from another drive than the one media-mcp saved into. Checked
        before anything is written to the Quark drive."""
        if not self._save_dir:
            return
        if ol_clean(self._save_dir) != self._save_dir:
            # OpenList would use another path than the one checked here (e.g. a backslash is a separator)
            raise QuarkStorageError(
                f"QUARK_OPENLIST_SAVE_DIR {_shown(self._save_dir)} is not a plain OpenList path (OpenList reads it "
                f"as {_shown(ol_clean(self._save_dir))}); refusing before saving anything"
            )
        token = _read_token(self._token_file)
        storage = await self._storage(token)
        self._check_storage(storage)
        best: list[dict[str, Any]] = []
        level = 0
        for item in await self._list_all(token):
            if item.get("disabled") is True:  # disabled storages are not loaded, OpenList does not route to them
                continue
            actual = _actual_mount(_mount_of(item) or "/")
            base = actual if actual.endswith("/") else actual + "/"
            if self._save_dir == actual or self._save_dir.startswith(base):
                depth = base.count("/")
                if depth > level:
                    best, level = [], depth
                if depth == level:
                    best.append(item)
        if [item.get("id") for item in best] != [storage.get("id")]:
            others = sorted(_shown(_mount_of(item) or "/") for item in best if item.get("id") != storage.get("id"))
            raise QuarkStorageError(
                f"OpenList routes QUARK_OPENLIST_SAVE_DIR {self._save_dir} to "
                f"{', '.join(others) if others else 'no storage'} instead of only the Quark storage "
                f"{_shown(_mount_of(storage))}; refusing before saving anything (OpenList would copy from "
                "another drive than the one the share is saved into)"
            )

    def _check_storage(self, storage: dict[str, Any]) -> None:
        mount = _shown(_mount_of(storage))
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
        real = _mount_of(storage)
        if self._save_dir and not (self._save_dir == real or self._save_dir.startswith(real.rstrip("/") + "/")):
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
