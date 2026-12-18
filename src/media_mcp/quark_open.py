"""Quark official Agent authorization: signed requests to `open-api-drive.quark.cn` and the token file (M-936).

Owner 2026-12-16 (M-936 「已定决定」, 待办 ed9351fb): OpenList keeps only its QuarkTV storage, untouched; the
share transfer uses the Quark official Agent authorization. The Owner authorizes once; the token lives in
media-mcp. No Quark-supplied script is run: `media-mcp-quark-auth login` (this module) performs the Agent
authorization-code flow itself.

Protocol (public sources, not an official spec; see README "Quark authorization"):

- every request carries `x-pan-client-id`, `x-pan-tm` (ms) and
  `x-pan-token = sha256_hex("{METHOD}&{PATH}&{TM}&{SIGN_KEY}")`; logged-in calls add `access_token` (and
  `device_id`) as query parameters;
- authorization: `POST /agent/v1/get_authorize_page_url` -> the Owner opens `authorize_page_url` and
  approves -> `GET /agent/v1/oauth/get_aac_by_pagecode` returns `agent_auth_code` ->
  `GET /agent/v1/oauth/agent_auth_code` returns access / refresh token and their expiry (ms);
- `POST /agent/v1/oauth/access_token/rotate {refresh_token, device_id}` returns a new access token (and a
  new refresh token: rotation).

`client_id` / sign key default to the public values built into Quark's own Agent CLI ("wild mode":
`third_party_agent`); both can be overridden by settings.

Token file: JSON, written atomically (temp file 0600 + fsync + rename) into a 0700 directory below the
state volume. Rotation is serialised: an asyncio lock inside the process plus an exclusive `flock` on a
lock file next to the token (shared with the login command, which runs in another process in the same
Pod). Before rotating, the file is read again: when someone else already rotated, their token is used,
so media-mcp never rotates away a token it has just been given. Tokens never appear in return values,
job files, errors or logs (the access token travels in the query string: httpx request logging is kept
at WARNING).
"""

from __future__ import annotations

import argparse
import asyncio
import concurrent.futures
import contextlib
import fcntl
import getpass
import hashlib
import json
import logging
import os
import sys
import threading
import time
import uuid
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

import anyio
import httpx

from .errors import QuarkLoginError, QuarkUnavailableError

API = "https://open-api-drive.quark.cn"
DEFAULT_CLIENT_ID = "third_party_agent"
DEFAULT_SIGN_KEY = "cf134812e2de4032bd1cb7c3727e84b3"
# errnos that mean "access token expired / invalid": rotate once (CLI set 11001/11017/12003/12004, plus 31001)
EXPIRED_ERRNOS = frozenset({11001, 11017, 12003, 12004, 31001})
SIGNATURE_ERRNO = 10001
REFRESH_MARGIN_MS = 60_000
SHANGHAI = timezone(timedelta(hours=8))

# on the cluster's master node (writes go through master; Owner approval first), cluster named explicitly
AUTH_COMMAND = (
    "ssh -t root@master kubectl --context kubernetes-admin@kubernetes -n media exec -it deploy/media-mcp "
    "-- media-mcp-quark-auth login"
)
LOCK_POLL = 0.05  # seconds between non-blocking flock attempts
LOCK_RETRY = 0.5  # seconds between attempts to start a thread that releases the lock
NOT_AUTHORIZED = (
    "Quark: not authorized yet (no token from the official Agent authorization); 请 Owner 授权夸克一次: "
    f"`{AUTH_COMMAND}` (README \"Quark authorization\")"
)
REAUTHORIZE = (
    "Quark: the authorization expired or was revoked; 请 Owner 重新授权夸克: "
    f"`{AUTH_COMMAND}` (README \"Quark authorization\"); no automatic re-login"
)

# the access token travels in the query string: never let httpx log request URLs
for _name in ("httpx", "httpcore"):
    if logging.getLogger(_name).level < logging.WARNING:
        logging.getLogger(_name).setLevel(logging.WARNING)


def sign(method: str, path: str, tm: str, sign_key: str) -> str:
    return hashlib.sha256(f"{method}&{path}&{tm}&{sign_key}".encode("utf-8")).hexdigest()


def _ms(value: Any) -> int:
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else 0


def _token(value: Any) -> str:
    return value if isinstance(value, str) and value and value.isprintable() and not any(c.isspace() for c in value) else ""


def shanghai(ms: int) -> str:
    """A token expiry for humans (Asia/Shanghai), '' when unknown."""
    if not ms:
        return ""
    return datetime.fromtimestamp(ms / 1000, SHANGHAI).strftime("%Y-%m-%d %H:%M (Asia/Shanghai)")


@dataclass(frozen=True)
class Tokens:
    access_token: str
    refresh_token: str = ""
    device_id: str = ""
    access_expires_at: int = 0  # ms since epoch, 0 = unknown
    refresh_expires_at: int = 0
    # one id per Owner authorization (login), kept through rotations: a transfer job stays on the
    # authorization it started with and stops when the Owner authorized again (maybe another account)
    grant: str = ""

    def summary(self) -> dict[str, Any]:
        """Expiry only, never a token."""
        return {
            "access_expires_at": shanghai(self.access_expires_at),
            "refresh_expires_at": shanghai(self.refresh_expires_at),
            "can_refresh": bool(self.refresh_token),
        }


def tokens_from_response(data: dict[str, Any], previous: Tokens | None = None, now_ms: int | None = None) -> Tokens:
    """Tokens from an exchange / rotate answer. A missing refresh token keeps the previous one."""
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    access = _token(data.get("access_token"))
    if not access:
        raise QuarkUnavailableError("Quark: the token answer has no access token; the API may have changed")
    access_exp = _ms(data.get("access_token_expires_at")) or _ms(data.get("access_token_expired_at"))
    if not access_exp and _ms(data.get("expires_in")):
        access_exp = now_ms + int(data["expires_in"]) * 1000
    refresh = _token(data.get("refresh_token"))
    refresh_exp = _ms(data.get("refresh_token_expires_at")) or _ms(data.get("refresh_token_expired_at"))
    if not refresh and previous is not None:
        refresh, refresh_exp = previous.refresh_token, previous.refresh_expires_at
    device = _token(data.get("device_id")) or (previous.device_id if previous else "")
    return Tokens(access, refresh, device, access_exp, refresh_exp, previous.grant if previous else "")


class TokenStore:
    """The token file on the state volume. Only this class reads or writes it."""

    def __init__(self, path: str) -> None:
        self.path = path
        self.lock_path = path + ".lock"

    def exists(self) -> bool:
        return os.path.isfile(self.path)

    def load(self) -> Tokens | None:
        """None = never authorized (no file). An unreadable file is a login error, never a guess."""
        try:
            with open(self.path, encoding="utf-8") as f:
                raw = json.load(f)
        except FileNotFoundError:
            return None
        except (OSError, ValueError, UnicodeDecodeError):
            raise QuarkLoginError(f"{REAUTHORIZE} [token file unreadable]") from None
        if not isinstance(raw, dict) or not _token(raw.get("access_token")):
            raise QuarkLoginError(f"{REAUTHORIZE} [token file malformed]")
        return Tokens(
            access_token=raw["access_token"],
            refresh_token=_token(raw.get("refresh_token")),
            device_id=_token(raw.get("device_id")),
            access_expires_at=_ms(raw.get("access_expires_at")),
            refresh_expires_at=_ms(raw.get("refresh_expires_at")),
            grant=raw.get("grant") if isinstance(raw.get("grant"), str) else "",
        )

    def save(self, tokens: Tokens) -> None:
        directory = os.path.dirname(self.path) or "."
        os.makedirs(directory, mode=0o700, exist_ok=True)
        tmp = f"{self.path}.{uuid.uuid4().hex}.tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump({**asdict(tokens), "saved_at": int(time.time() * 1000)}, f)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self.path)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(tmp)
            raise
        with contextlib.suppress(OSError):  # make the rename durable
            dfd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)

    def acquire(self) -> int:
        """Exclusive lock shared with the login command (another process in the same Pod). Blocking:
        only for the login command; the server uses `acquire_async`."""
        fd = self._open_lock()
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
        except BaseException:
            os.close(fd)
            raise
        return fd

    async def acquire_async(self) -> "LockFile":
        """The same lock for the server. Every file operation runs in a worker thread (the state volume is
        an NFS `hard` mount: a stalled NAS must not stall the event loop, /healthz or unrelated requests);
        attempts are non-blocking, and `LockFile` serialises attempt and close, so a cancelled caller never
        leaves a lock behind: whatever an attempt still running did, the close in `except` undoes it."""
        with anyio.CancelScope(shield=True):  # never lose an opened descriptor to a cancellation
            lock = await anyio.to_thread.run_sync(LockFile, self)
        try:
            while not await anyio.to_thread.run_sync(lock.try_lock):
                await anyio.sleep(LOCK_POLL)
            return lock
        except BaseException:
            await release_async(lock)
            raise

    def _open_lock(self) -> int:
        os.makedirs(os.path.dirname(self.path) or ".", mode=0o700, exist_ok=True)
        return os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o600)

    @staticmethod
    def release(fd: int) -> None:
        with contextlib.suppress(OSError):
            fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)

    @contextlib.contextmanager
    def locked(self) -> Iterator[None]:
        fd = self.acquire()
        try:
            yield
        finally:
            self.release(fd)


class LockFile:
    """One open lock file. `try_lock` and `close` hold a mutex, so a close never races an attempt still
    running in a worker thread (no flock on a closed or reused descriptor), and close is idempotent."""

    def __init__(self, store: TokenStore) -> None:
        self.fd = store._open_lock()
        self._mu = threading.Lock()
        self.closed = False

    def try_lock(self) -> bool:
        with self._mu:
            if self.closed:
                return False
            try:
                fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return True
            except BlockingIOError:
                return False

    def close(self) -> None:
        with self._mu:
            if self.closed:
                return
            self.closed = True
            with contextlib.suppress(OSError):
                fcntl.flock(self.fd, fcntl.LOCK_UN)
            os.close(self.fd)  # closing drops the lock too


async def release_async(lock: LockFile) -> None:
    """Close in a worker thread, shielded from cancellation. Should that fail or the await still be
    interrupted (native asyncio cancellation), `close_in_background` takes over: the lock is released in
    every case, without file I/O on the event loop."""
    try:
        with anyio.CancelScope(shield=True):
            await anyio.to_thread.run_sync(lock.close)
    except BaseException:
        close_in_background(lock)
        raise


def close_in_background(lock: LockFile) -> None:
    """Close the lock in a daemon thread. When no thread can be started right now (resource limits), try
    again shortly from an event-loop timer: a callback, not a task, so shutdown cancellation does not drop
    it (and when the process exits, the kernel drops the lock anyway). Must be called on the loop thread."""
    try:
        threading.Thread(target=lock.close, name="quark-token-unlock", daemon=True).start()
    except Exception:  # noqa: BLE001 - "can't start new thread" and friends
        asyncio.get_running_loop().call_later(LOCK_RETRY, close_in_background, lock)


class QuarkOpenAuth:
    """Credentials for `/open/v1` calls: signing headers, the current access token, serialised rotation."""

    def __init__(
        self,
        store: TokenStore,
        *,
        client_id: str = DEFAULT_CLIENT_ID,
        sign_key: str = DEFAULT_SIGN_KEY,
        api: str = API,
        timeout: float = 15.0,
        transport: httpx.AsyncBaseTransport | None = None,
        sync_transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.store = store
        self.client_id = client_id
        self._sign_key = sign_key
        self.api = api.rstrip("/")
        self._timeout = timeout
        self._transport = transport
        # the refresh runs in its own thread with a blocking client (see rotate); a MockTransport serves both
        self._sync_transport = sync_transport if sync_transport is not None else transport
        self._lock = asyncio.Lock()

    def headers(self, method: str, path: str) -> dict[str, str]:
        tm = str(int(time.time() * 1000))
        return {
            "x-pan-client-id": self.client_id,
            "x-pan-tm": tm,
            "x-pan-token": sign(method, path, tm, self._sign_key),
            "Accept": "application/json",
        }

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(timeout=self._timeout, transport=self._transport, follow_redirects=False)

    def configured(self) -> bool:
        return self.store.exists()

    def status(self) -> dict[str, Any]:
        """For quark_status: authorized or not, expiry; never a token."""
        try:
            tokens = self.store.load()
        except QuarkLoginError as exc:
            return {"authorized": False, "error": str(exc)}
        if tokens is None:
            return {"authorized": False, "error": NOT_AUTHORIZED}
        return {"authorized": True, **tokens.summary()}

    async def credentials(self) -> Tokens:
        """The current tokens; rotated first when the access token is about to expire."""
        tokens = await anyio.to_thread.run_sync(self.store.load)
        if tokens is None:
            raise QuarkLoginError(NOT_AUTHORIZED)
        now = int(time.time() * 1000)
        if tokens.access_expires_at and tokens.access_expires_at - REFRESH_MARGIN_MS <= now:
            return await self.rotate(tokens.access_token)
        return tokens

    async def rotate(self, stale_access: str) -> Tokens:
        """Replace `stale_access` once. Serialised in-process and across processes; when the file already
        holds another access token (someone rotated or the Owner re-authorized), that one is used.

        Once the lock is held, the whole refresh — read the file, send the refresh token, store the answer,
        release the lock — runs in one dedicated non-daemon thread (blocking I/O, NFS state volume). No
        cancellation of the caller can split it: neither AnyIO's nor native `Task.cancel()` (Uvicorn
        shutdown: `asyncio.run` cancels every task; the interpreter then waits for the thread). So the lock
        is never released before the answer is stored, and an Owner login waiting for the lock always
        writes after it. A cancelled caller just stops waiting; the next caller re-reads the file."""
        async with self._lock:
            lock = await self.store.acquire_async()  # cancellable; releases on cancel
            # no await between here and the thread start: from now on the thread owns the lock
            done: concurrent.futures.Future[Tokens] = concurrent.futures.Future()

            def refresh() -> None:
                try:
                    done.set_result(self._rotate_locked(stale_access, lock))
                except BaseException as exc:  # noqa: BLE001 - handed to the waiting caller
                    done.set_exception(exc)

            try:
                threading.Thread(target=refresh, name="quark-token-refresh", daemon=False).start()
            except Exception:  # noqa: BLE001 - the thread never took over the lock: release it here
                with contextlib.suppress(Exception):  # on failure the release was handed to a background retry
                    await release_async(lock)
                raise QuarkUnavailableError(
                    "Quark token refresh could not start (no thread available in media-mcp); try again later"
                ) from None
            # shield: a cancelled caller must not cancel `done` (a plain Future, never cancelled at shutdown)
            return await asyncio.shield(asyncio.wrap_future(done))

    def _rotate_locked(self, stale_access: str, lock: "LockFile") -> Tokens:
        """In the refresh thread, with the lock held; releases it only after the answer is stored."""
        try:
            current = self.store.load()
            if current is None:
                raise QuarkLoginError(NOT_AUTHORIZED)
            if current.access_token != stale_access:
                return current
            if not current.refresh_token:
                raise QuarkLoginError(f"{REAUTHORIZE} [no refresh token]")
            if current.refresh_expires_at and current.refresh_expires_at <= int(time.time() * 1000):
                raise QuarkLoginError(f"{REAUTHORIZE} [refresh token expired]")
            data = self._rotate_request(current)
            fresh = tokens_from_response(data, previous=current)
            self.store.save(fresh)
            return fresh
        finally:
            lock.close()

    def _rotate_request(self, current: Tokens) -> dict[str, Any]:
        path = "/agent/v1/oauth/access_token/rotate"
        headers = {**self.headers("POST", path), "Content-Type": "application/json"}
        try:
            with httpx.Client(timeout=self._timeout, transport=self._sync_transport, follow_redirects=False) as client:
                resp = client.post(
                    self.api + path, params={"req_id": str(uuid.uuid4())}, headers=headers,
                    json={"refresh_token": current.refresh_token, "device_id": current.device_id},
                )
        except httpx.HTTPError as exc:
            raise QuarkUnavailableError(f"Quark API unavailable: token refresh request failed ({type(exc).__name__})") from None
        if resp.status_code == 401:
            raise_if_signature_refused(resp, "token refresh")
            raise QuarkLoginError(f"{REAUTHORIZE} [token refresh refused: HTTP 401]")
        body = envelope(resp, "token refresh")
        if body.get("status") != 0 or not isinstance(body.get("data"), dict):
            # a refused refresh token cannot be fixed by retrying: the Owner has to authorize again
            raise QuarkLoginError(f"{REAUTHORIZE} [token refresh refused: errno {known_errno(body.get('errno'))}]")
        return body["data"]

    async def call_unauthenticated(
        self, method: str, path: str, *, context: str, params: dict[str, Any] | None = None,
        json: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """A signed request without access token (the Owner's authorization flow). Returns the JSON envelope."""
        query = {"req_id": str(uuid.uuid4()), **(params or {})}
        headers = self.headers(method, path)
        if json is not None:
            headers["Content-Type"] = "application/json"
        try:
            async with self.client() as client:
                resp = await client.request(method, self.api + path, params=query, json=json, headers=headers)
        except httpx.HTTPError as exc:
            raise QuarkUnavailableError(f"Quark API unavailable: {context} request failed ({type(exc).__name__})") from None
        return envelope(resp, context)


KNOWN_ERRNOS = frozenset({
    0, 10001, 11001, 11017, 12003, 12004, 31001, 31003, 32003, 32004, 41004, 41006, 41007, 41008, 41013, 41035,
})
KNOWN_HTTP = frozenset({200, 400, 401, 403, 404, 405, 409, 429, 500, 502, 503, 504})


def known_errno(value: Any) -> str:
    """Only errnos from the local list are ever shown (anything else could echo request data)."""
    if isinstance(value, bool) or not isinstance(value, int) or value not in KNOWN_ERRNOS:
        return "other"
    return str(value)


def pan_envelope(body: Any) -> Any:
    """A pan-host answer (`{status: <HTTP-like>, code, message, data, metadata}`, drive-pc.quark.cn) in the
    API envelope shape, as Quark's own CLI converts it: code 0 -> status 0, else status -1 with errno = code."""
    if not isinstance(body, dict):
        return body
    status = body.get("status")
    if isinstance(status, bool) or not isinstance(status, int) or status < 100 or "code" not in body:
        return body
    out: dict[str, Any] = {"data": body.get("data")}
    if "metadata" in body:
        out["metadata"] = body["metadata"]
    if body.get("code") == 0:
        out.update(status=0, errno=0, error_info="")
    else:
        out.update(status=-1, errno=body.get("code"), error_info=body.get("message") or "")
    return out


def _signature_refused(context: str, http_status: int) -> QuarkUnavailableError:
    http = http_status if http_status in KNOWN_HTTP else "other"
    return QuarkUnavailableError(
        f"Quark API unavailable: {context} 签名被拒 (errno 10001, HTTP {http}): Quark refused the request "
        "signature; the endpoint, client id or sign key may have changed (QUARK_OPEN_CLIENT_ID / "
        "QUARK_OPEN_SIGN_KEY)"
    )


def raise_if_signature_refused(resp: httpx.Response, context: str, *, pan: bool = False) -> None:
    """errno 10001 in a JSON answer is "签名被拒" whatever the HTTP status, also HTTP 401: callers check this
    before treating a 401 as a refused token (a new token or a new authorization cannot fix a signature)."""
    try:
        body: Any = resp.json()
    except ValueError:
        return
    if pan:
        body = pan_envelope(body)
    if isinstance(body, dict) and body.get("errno") == SIGNATURE_ERRNO:
        raise _signature_refused(context, resp.status_code)


def envelope(resp: httpx.Response, context: str, *, pan: bool = False) -> dict[str, Any]:
    """The JSON envelope {status, errno, error_info, data}; `pan` = a pan-host answer, converted first.

    The body is read whatever the HTTP status: Quark answers refusals as HTTP 4xx with the envelope (the
    production signature refusal was HTTP 400 + errno 10001), and the errno is what says why. errno 10001 is
    always "签名被拒". A 4xx envelope with an error (status != 0) is returned like a 200 one, so callers
    classify it (share / quota / expired token); HTTP 429 / 5xx, a 4xx without error and anything without the
    envelope are "unavailable", with the HTTP status and any locally known errno."""
    http = resp.status_code if resp.status_code in KNOWN_HTTP else "other"
    try:
        body: Any = resp.json()
        parsed = True
    except ValueError:
        body, parsed = None, False
    if pan:
        body = pan_envelope(body)
    status = body.get("status") if isinstance(body, dict) else None
    if pan and isinstance(status, int) and status >= 100:
        status = None  # a pan answer without `code`: not converted, not an envelope
    if isinstance(status, bool) or not isinstance(status, int):
        if resp.status_code != 200:
            raise QuarkUnavailableError(f"Quark API unavailable: {context} answered HTTP {http}")
        if not parsed:
            raise QuarkUnavailableError(f"Quark API unavailable: {context} returned a non-JSON answer")
        raise QuarkUnavailableError(f"Quark API unavailable: {context} answered without the API envelope")
    errno = body.get("errno")
    if errno == SIGNATURE_ERRNO:
        raise _signature_refused(context, resp.status_code)
    if resp.status_code != 200 and (status == 0 or resp.status_code == 429 or resp.status_code >= 500):
        raise QuarkUnavailableError(
            f"Quark API unavailable: {context} answered HTTP {http} (errno {known_errno(errno)})"
        )
    return body


# ---- the Owner's one-time authorization (runs in the media-mcp Pod via kubectl exec) ----


async def authorize(
    auth: QuarkOpenAuth,
    *,
    out: Any = None,
    poll_interval: float = 3.0,
    timeout: float = 600.0,
    device_name: str = "media-mcp",
    code_prompt=None,
) -> Tokens:
    """Agent authorization-code flow. Prints the authorization page URL for the Owner, waits until the
    Owner approved it (or reads the code with `code_prompt` when given), exchanges the code, stores the
    tokens. Prints no token."""
    out = out or sys.stdout
    device_hint = str(uuid.uuid4())
    if code_prompt is None:
        body = await auth.call_unauthenticated(
            "POST",
            "/agent/v1/get_authorize_page_url",
            context="authorization page",
            json={"client_device_id": device_hint, "device_name": device_name, "agent_id": "media-mcp",
                  "client_id": auth.client_id, "work_dir": "/"},
        )
        data = body.get("data") if body.get("status") == 0 else None
        url = (data or {}).get("authorize_page_url")
        page_code = (data or {}).get("page_code")
        if not isinstance(url, str) or not url.startswith("https://") or not isinstance(page_code, str) or not page_code:
            raise QuarkUnavailableError(
                f"Quark API unavailable: no authorization page (errno {known_errno(body.get('errno'))})"
            )
        print("在浏览器打开下面的地址，用要转存进去的夸克账号确认授权（地址只在这里显示，不进日志）：", file=out)
        print(url, file=out)
        print(f"等待授权完成（最多 {int(timeout // 60)} 分钟）……", file=out, flush=True)
        code = await _wait_for_code(auth, page_code, poll_interval, timeout)
    else:
        code = code_prompt()
        if not _token(code):
            raise QuarkLoginError("Quark: no authorization code entered")
    body = await auth.call_unauthenticated(
        "GET", "/agent/v1/oauth/agent_auth_code", context="token exchange", params={"agent_auth_code": code}
    )
    if body.get("status") != 0 or not isinstance(body.get("data"), dict):
        raise QuarkLoginError(
            f"Quark: the authorization code was refused (errno {known_errno(body.get('errno'))}); start the login again"
        )
    tokens = replace(tokens_from_response(body["data"]), grant=uuid.uuid4().hex)
    await anyio.to_thread.run_sync(_save_locked, auth.store, tokens)
    print("授权成功，令牌已保存（不显示）。", file=out)
    summary = tokens.summary()
    if summary["access_expires_at"]:
        print(f"访问令牌有效期至 {summary['access_expires_at']}，到期前 media-mcp 自动续期。", file=out)
    if summary["refresh_expires_at"]:
        print(f"续期令牌有效期至 {summary['refresh_expires_at']}，过期后需要重新授权。", file=out)
    print("授权范围默认是网盘全部文件，可在夸克网盘 App「我的 - 登录授权管理 - 其他AI助手授权」里修改。", file=out, flush=True)
    return tokens


def _save_locked(store: TokenStore, tokens: Tokens) -> None:
    with store.locked():
        store.save(tokens)


async def _wait_for_code(auth: QuarkOpenAuth, page_code: str, poll_interval: float, timeout: float) -> str:
    deadline = time.monotonic() + timeout
    while True:
        body = await auth.call_unauthenticated(
            "GET", "/agent/v1/oauth/get_aac_by_pagecode", context="authorization result", params={"page_code": page_code}
        )
        if body.get("status") != 0:
            raise QuarkLoginError(
                f"Quark: the authorization page failed or expired (errno {known_errno(body.get('errno'))}); start again"
            )
        code = _token((body.get("data") or {}).get("agent_auth_code"))
        if code:
            return code
        if time.monotonic() >= deadline:
            raise QuarkLoginError("Quark: the authorization was not completed in time; start the login again")
        await asyncio.sleep(poll_interval)


def main(argv: list[str] | None = None) -> int:
    """`media-mcp-quark-auth login | login --code | status`. Settings come from the same environment as the
    server (QUARK_TOKEN_FILE, QUARK_OPEN_CLIENT_ID, QUARK_OPEN_SIGN_KEY)."""
    from .config import Settings

    parser = argparse.ArgumentParser(prog="media-mcp-quark-auth", description="Quark official Agent authorization")
    sub = parser.add_subparsers(dest="command", required=True)
    login = sub.add_parser("login", help="authorize once (prints the authorization page URL, waits)")
    login.add_argument("--code", action="store_true",
                       help="enter an agent_auth_code by hand instead (hidden prompt, not in shell history)")
    login.add_argument("--timeout", type=float, default=600.0, help="seconds to wait for the approval")
    sub.add_parser("status", help="authorized or not, token expiry (never prints a token)")
    args = parser.parse_args(argv)
    settings = Settings.from_env()
    auth = QuarkOpenAuth(
        TokenStore(settings.quark_token_file),
        client_id=settings.quark_open_client_id,
        sign_key=settings.quark_open_sign_key,
        timeout=settings.http_timeout,
    )
    if args.command == "status":
        print(json.dumps(auth.status(), ensure_ascii=False))
        return 0
    prompt = (lambda: getpass.getpass("agent_auth_code（输入不回显）: ").strip()) if args.code else None
    try:
        asyncio.run(authorize(auth, timeout=args.timeout, code_prompt=prompt))
    except (QuarkLoginError, QuarkUnavailableError) as exc:
        print(f"失败：{exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
