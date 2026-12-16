"""Quark web drive client: share link -> save into the Owner's drive (M-865, route B).

Unofficial web API (the one pan.quark.cn itself uses), so every response is checked and anything
unexpected becomes an explicit error instead of a guess:

- POST /1/clouddrive/share/sharepage/token   {pwd_id, passcode}      -> stoken
- GET  /1/clouddrive/share/sharepage/detail  pwd_id, stoken, pdir_fid -> entries (paged)
- GET  /1/clouddrive/file/sort               pdir_fid                 -> folder entries (paged)
- POST /1/clouddrive/file                    {dir_path}               -> mkdir (creates parents)
- POST /1/clouddrive/share/sharepage/save    {fid_list, fid_token_list, to_pdir_fid, ...} -> task_id
- GET  /1/clouddrive/task                    task_id                  -> status 2 = finished

Credentials (M-936): media-mcp stores no Quark cookie. Before every request it fetches the cookie of the
configured OpenList Quark storage (`quark_cookie.OpenListQuarkCookie`, OpenList admin token), puts it in
the `Cookie` request header of that one request and drops it; it never appears in return values, job
files, error messages or logs. Cookies Quark sets in a response are not kept (the httpx client lives
for one request) and not written back to OpenList. There is no automatic re-login: an expired cookie is
a `QuarkLoginError` telling the Owner to log in to Quark again in OpenList.
"""

from __future__ import annotations

import asyncio
import hashlib
import re
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Protocol
from urllib.parse import parse_qs, unquote, urlsplit

import httpx

from .errors import BackendError, QuarkLoginError, QuarkQuotaError, QuarkShareError
from .quark_cookie import RELOGIN_HINT, check_cookie

API = "https://drive-pc.quark.cn"
ACCOUNT_URL = "https://pan.quark.cn/account/info"
SHARE_HOSTS = ("pan.quark.cn",)
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) "
    "quark-cloud-drive/3.14.2 Chrome/112.0.5615.165 Electron/24.1.3.8 Safari/537.36 Channel/pckk_other_ch"
)
BASE_PARAMS = {"pr": "ucpro", "fr": "pc", "uc_param_str": ""}

# 31001 = "require login [guest]". Other login failures are recognised by their message.
LOGIN_CODES = {31001, 31002, 31003}
LOGIN_HINTS = ("require login", "login", "登录", "未登录", "guest")
QUOTA_HINTS = ("capacity", "容量", "空间不足", "空间已满", "会员", "vip", "超出", "exceed", "超过上限")
SHARE_HINTS = ("分享", "share", "提取码", "passcode", "失效", "取消", "违规", "删除", "过期", "不存在")

_PWD_ID_RE = re.compile(r"^[A-Za-z0-9]{4,64}$")
_FID_RE = re.compile(r"[0-9a-f]{32}")
# Only values defined here are ever shown in errors: anything else the upstream sends (which could
# echo request data, however short) is reported as "other".
KNOWN_HTTP_STATUSES = frozenset({200, 400, 401, 403, 404, 405, 409, 429, 500, 502, 503, 504})
KNOWN_CODES = frozenset({0, 31001, 31002, 31003, 32003, 41002, 41004, 41006, 41008, 41013, 41035})
KNOWN_TASK_STATES = frozenset({0, 1, 2, 3, 4})


def _known(value: Any, allowed: frozenset[int]) -> str:
    """Render a status / code only if it is an integer from the local list, else 'other'."""
    if isinstance(value, bool) or not isinstance(value, int) or value not in allowed:
        return "other"
    return str(value)

SAVE_BATCH = 100
PAGE_SIZE = 50


@dataclass(frozen=True)
class ShareRef:
    pwd_id: str
    passcode: str = ""
    pdir_fid: str = "0"  # "0" = share root; a sub-folder when the link points into one

    @property
    def public_url(self) -> str:
        """The share URL without the passcode (safe to store in job records)."""
        return f"https://pan.quark.cn/s/{self.pwd_id}"


def parse_share_url(url: str, passcode: str = "") -> ShareRef:
    """Accept https://pan.quark.cn/s/<id>[?pwd=xxxx][#/list/share/<fid>...]."""
    raw = (url or "").strip()
    parts = urlsplit(raw)
    if parts.scheme not in ("http", "https") or parts.hostname not in SHARE_HOSTS:
        raise QuarkShareError("not a Quark share link (expected https://pan.quark.cn/s/<id>)")
    m = re.match(r"^/s/([^/?#]+)", parts.path)
    if not m or not _PWD_ID_RE.match(m.group(1)):
        raise QuarkShareError("not a Quark share link (expected https://pan.quark.cn/s/<id>)")
    pwd = (passcode or "").strip() or (parse_qs(parts.query).get("pwd") or [""])[0].strip()
    if pwd and not re.match(r"^[A-Za-z0-9]{1,16}$", pwd):
        raise QuarkShareError("invalid share passcode")
    fids = _FID_RE.findall(unquote(parts.fragment or ""))
    return ShareRef(pwd_id=m.group(1), passcode=pwd, pdir_fid=fids[-1] if fids else "0")


class CookieSource(Protocol):
    """Where the cookie comes from: `get()` is awaited before every request (quark_cookie.OpenListQuarkCookie)."""

    def get(self) -> Awaitable[str]: ...

    def configured(self) -> bool: ...

    def describe(self) -> str: ...

    def verify_route(self) -> Awaitable[None]: ...


def _collect_page(
    body: dict[str, Any],
    entries: list[dict[str, Any]],
    seen: set[str],
    first_total: int | None,
    what: str,
    max_entries: int,
) -> tuple[bool, int]:
    """Append one listing page; return (complete, total). A listing only counts as complete when
    `_total` stayed the same on every page, no fid repeated, and exactly `_total` entries arrived.
    Anything else (reordering between pages, changing totals, short or long listings) is an error,
    because callers decide "does not exist" from it."""
    items = (body.get("data") or {}).get("list")
    total = (body.get("metadata") or {}).get("_total")
    if not isinstance(items, list) or isinstance(total, bool) or not isinstance(total, int) or total < 0:
        raise BackendError(f"Quark: {what} listing without list / _total; the web API may have changed")
    if first_total is not None and total != first_total:
        raise BackendError(f"Quark: {what} listing changed while paging (_total {first_total} -> {total}); try again")
    for item in items:
        fid = item.get("fid")
        if not fid or "file_name" not in item:
            raise BackendError(f"Quark: {what} entry without fid / file_name; the web API may have changed")
        if str(fid) in seen:
            raise BackendError(f"Quark: {what} listing repeated an entry while paging (reordered); try again")
        seen.add(str(fid))
        entries.append(item)
    if len(entries) > max_entries:
        raise BackendError(f"Quark: {what} has more than {max_entries} entries")
    if len(entries) > total:
        raise BackendError(f"Quark: {what} listing returned more entries than _total; try again")
    if len(entries) == total:
        return True, total
    if not items:
        raise BackendError(f"Quark: {what} listing ended before _total; cannot confirm its contents")
    return False, total


class QuarkClient:
    def __init__(
        self,
        cookies: CookieSource,
        *,
        timeout: float = 15.0,
        task_timeout: float = 120.0,
        poll_interval: float = 1.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._cookies = cookies
        self._timeout = timeout
        self._task_timeout = task_timeout
        self._poll = poll_interval
        self._transport = transport

    # ---- plumbing ----

    def cookie_source_configured(self) -> bool:
        """Settings for the OpenList cookie source are present (does not contact OpenList)."""
        return self._cookies.configured()

    def cookie_source(self) -> str:
        return self._cookies.describe()

    async def verify_cookie_route(self) -> None:
        """OpenList routes the save folder to the storage the cookie comes from (raises QuarkStorageError)."""
        await self._cookies.verify_route()

    async def check_cookie(self) -> None:
        """Fetch the cookie once from OpenList (raises the categorised error) and drop it."""
        check_cookie(await self._cookies.get(), "OpenList Quark storage")

    @staticmethod
    def _classify(status: Any, code: Any, message: Any, context: str) -> BackendError:
        """Map an upstream failure to a fixed error category.

        The upstream message is only used to pick the category; it is never copied into the error,
        because it could echo request data (cookie, tokens). Only a sanitised status / code is shown.
        """
        low = str(message or "").lower()
        try:
            icode = int(code)
        except (TypeError, ValueError):
            icode = None
        ref = f"[{context}: status {_known(status, KNOWN_HTTP_STATUSES)}, code {_known(code, KNOWN_CODES)}]"
        if status in (401, 403) or icode in LOGIN_CODES or any(h in low for h in LOGIN_HINTS):
            return QuarkLoginError(f"Quark: {RELOGIN_HINT} {ref}")
        if any(h in low for h in QUOTA_HINTS):
            return QuarkQuotaError(
                "Quark: refused by drive capacity / membership limits, nothing was saved "
                f"(free up space in the Quark drive or use a smaller share) {ref}"
            )
        if context.startswith("share") and any(h in low for h in SHARE_HINTS):
            return QuarkShareError(
                f"Quark: share link unusable (expired, cancelled, blocked or wrong passcode) {ref}"
            )
        return BackendError(f"Quark: unexpected API response, the web API may have changed {ref}")

    async def _request(
        self,
        method: str,
        url: str,
        *,
        context: str,
        params: dict[str, Any] | None = None,
        json: dict[str, Any] | None = None,
        envelope: bool = True,
    ) -> dict[str, Any]:
        # fresh from OpenList for this one request; a failure here is an OpenListAdminError /
        # QuarkStorageError / QuarkLoginError and nothing is sent to Quark
        cookie = check_cookie(await self._cookies.get(), "OpenList Quark storage")
        headers = {
            "Cookie": cookie,
            "User-Agent": USER_AGENT,
            "Referer": "https://pan.quark.cn/",
            "Accept": "application/json, text/plain, */*",
        }
        try:
            async with httpx.AsyncClient(timeout=self._timeout, transport=self._transport, follow_redirects=False) as client:
                resp = await client.request(method, url, params=params, json=json, headers=headers)
        except httpx.HTTPError as exc:
            # `from None`: the chained httpx exception carries the request (and its headers)
            raise BackendError(f"Quark: {context} request failed ({type(exc).__name__})") from None
        if resp.status_code in (401, 403) or resp.is_redirect:
            raise QuarkLoginError(f"Quark: {RELOGIN_HINT} [{context}: HTTP {resp.status_code}]")
        try:
            body = resp.json()
        except ValueError:
            raise BackendError(
                f"Quark: {context} returned a non-JSON response (HTTP {resp.status_code}); "
                "the web API may have changed or the login expired (check quark_status)"
            ) from None
        if not isinstance(body, dict):
            raise BackendError(f"Quark: {context} returned an unexpected response; the web API may have changed")
        if not envelope:
            return body
        status, code = body.get("status"), body.get("code")
        if code != 0 or status not in (None, 200):
            raise self._classify(status, code, body.get("message"), context)
        return body

    # ---- account ----

    async def account(self) -> dict[str, Any]:
        """Login check. Returns no personal data, only whether the cookie is accepted."""
        body = await self._request("GET", ACCOUNT_URL, context="account", params={"fr": "pc", "platform": "pc"}, envelope=False)
        if not body.get("data"):
            raise QuarkLoginError(f"Quark: {RELOGIN_HINT} [account: not logged in]")
        return {"logged_in": True}

    async def capacity(self) -> dict[str, Any] | None:
        """Best effort: drive capacity in bytes. None when the endpoint answers in an unknown shape."""
        body = await self._request(
            "GET",
            f"{API}/1/clouddrive/member",
            context="member",
            params={**BASE_PARAMS, "fetch_subscribe": "true", "_ch": "home", "fetch_identity": "true"},
        )
        data = body.get("data") or {}
        total, used = data.get("total_capacity"), data.get("use_capacity")
        if not isinstance(total, int) or not isinstance(used, int):
            return None
        return {"total_bytes": total, "used_bytes": used, "free_bytes": max(0, total - used)}

    # ---- share ----

    async def share_token(self, ref: ShareRef) -> str:
        body = await self._request(
            "POST",
            f"{API}/1/clouddrive/share/sharepage/token",
            context="share token",
            params={"pr": "ucpro", "fr": "pc"},
            json={"pwd_id": ref.pwd_id, "passcode": ref.passcode},
        )
        stoken = (body.get("data") or {}).get("stoken")
        if not stoken:
            raise BackendError("Quark: share token response has no stoken; the web API may have changed")
        return stoken

    async def share_list(self, ref: ShareRef, stoken: str, pdir_fid: str | None = None) -> list[dict[str, Any]]:
        entries: list[dict[str, Any]] = []
        seen: set[str] = set()
        first_total: int | None = None
        page = 1
        while True:
            body = await self._request(
                "GET",
                f"{API}/1/clouddrive/share/sharepage/detail",
                context="share detail",
                params={
                    "pr": "ucpro",
                    "fr": "pc",
                    "pwd_id": ref.pwd_id,
                    "stoken": stoken,
                    "pdir_fid": pdir_fid or ref.pdir_fid,
                    "force": "0",
                    "_page": page,
                    "_size": PAGE_SIZE,
                    "_fetch_banner": "0",
                    "_fetch_share": "0",
                    "_fetch_total": "1",
                    "_sort": "file_type:asc,updated_at:desc",
                },
            )
            done, first_total = _collect_page(body, entries, seen, first_total, "share", 100_000)
            if done:
                return entries
            page += 1

    async def share_walk(self, ref: ShareRef, stoken: str, max_entries: int = 5000) -> dict[str, Any]:
        """Top-level entries plus recursive file count / byte total (to size-check before saving) and the
        path of every file in the share (`files`, to refuse executables, M-917), a `fingerprint` of the
        whole file list (paths + sizes + file ids) and `dirs`: every folder (relative `path`, its share `pdir_fid`) with
        its files' save ids, so the transfer saves exactly the files it checked, file by file."""
        top = await self.share_list(ref, stoken)
        files = 0
        total = 0
        seen = 0
        paths: list[str] = []
        listed: list[str] = []
        dirs: dict[str, dict[str, Any]] = {"": {"path": "", "pdir_fid": ref.pdir_fid, "files": []}}

        def name_of(e: dict[str, Any]) -> str:
            name = str(e.get("file_name") or "")
            if not name or "/" in name or "\\" in name or name in (".", ".."):
                raise QuarkShareError(f"Quark: the share holds an entry with an unusable name ({name!r})")
            return name

        taken: set[str] = set()
        stack = [(e, name_of(e), "") for e in top]
        while stack:
            item, path, parent = stack.pop()
            seen += 1
            if seen > max_entries:
                raise QuarkShareError(f"Quark: share has more than {max_entries} entries, refusing to save it in one job")
            if path in taken:  # two entries with one path cannot be saved file by file into one tree
                raise QuarkShareError(f"Quark: the share holds two entries named {path!r}; refusing to save it")
            taken.add(path)
            if item.get("dir"):
                dirs[path] = {"path": path, "pdir_fid": str(item["fid"]), "files": []}
                stack.extend(
                    (c, f"{path}/{name_of(c)}", path) for c in await self.share_list(ref, stoken, str(item["fid"]))
                )
            else:
                files += 1
                total += int(item.get("size") or 0)
                paths.append(path)
                listed.append(f"{path}\t{int(item.get('size') or 0)}\t{item['fid']}")
                dirs[parent]["files"].append({
                    "name": path.rsplit("/", 1)[-1],
                    "size": int(item.get("size") or 0),
                    "fid": item["fid"],
                    "share_fid_token": item.get("share_fid_token", ""),
                })
        return {
            "files": sorted(paths),
            "dirs": [dirs[k] for k in sorted(dirs)],
            "fingerprint": hashlib.sha256("\n".join(sorted(listed)).encode("utf-8")).hexdigest(),
            "entries": [
                {
                    "name": e["file_name"],
                    "is_dir": bool(e.get("dir")),
                    "size": int(e.get("size") or 0),
                    "fid": e["fid"],
                    "share_fid_token": e.get("share_fid_token", ""),
                }
                for e in top
            ],
            "file_count": files,
            "total_bytes": total,
        }

    # ---- own drive ----

    async def list_dir(self, pdir_fid: str, max_entries: int = 10_000) -> list[dict[str, Any]]:
        """All entries of a drive folder. Raises on any error: callers rely on a complete listing."""
        entries: list[dict[str, Any]] = []
        seen: set[str] = set()
        first_total: int | None = None
        page = 1
        while True:
            body = await self._request(
                "GET",
                f"{API}/1/clouddrive/file/sort",
                context="list folder",
                params={
                    **BASE_PARAMS,
                    "pdir_fid": pdir_fid,
                    "_page": page,
                    "_size": PAGE_SIZE,
                    "_fetch_total": "1",
                    "_fetch_sub_dirs": "0",
                    "_sort": "file_type:asc,file_name:asc",
                    "fetch_all_file": 1,
                    "fetch_risk_file_name": 1,
                },
            )
            done, first_total = _collect_page(body, entries, seen, first_total, "folder", max_entries)
            if done:
                return entries
            page += 1

    async def find_dir(self, path: str) -> str | None:
        """fid of an absolute drive folder path; None only when a complete listing of a parent shows that
        the next segment does not exist. Any lookup error is raised (never treated as "missing")."""
        fid = "0"
        for segment in [p for p in path.split("/") if p]:
            match = [e for e in await self.list_dir(fid) if e["file_name"] == segment]
            if not match:
                return None
            if not match[0].get("dir"):
                raise BackendError(f"Quark: {path} exists but '{segment}' is a file, not a folder")
            fid = str(match[0]["fid"])
        return fid

    async def mkdir(self, path: str) -> str:
        body = await self._request(
            "POST",
            f"{API}/1/clouddrive/file",
            context="mkdir",
            params=BASE_PARAMS,
            json={"pdir_fid": "0", "file_name": "", "dir_path": path, "dir_init_lock": False},
        )
        fid = (body.get("data") or {}).get("fid")
        if not fid:
            raise BackendError("Quark: mkdir response has no fid; the web API may have changed")
        return str(fid)

    async def save(self, ref: ShareRef, stoken: str, entries: list[dict[str, Any]], to_pdir_fid: str, *,
                   pdir_fid: str | None = None) -> list[str]:
        """Save share entries into the folder `to_pdir_fid`; waits for Quark's save task. Returns task ids.
        `pdir_fid` = the share folder holding `entries` (default: the link's folder, `ref.pdir_fid`)."""
        task_ids = []
        for i in range(0, len(entries), SAVE_BATCH):
            batch = entries[i : i + SAVE_BATCH]
            body = await self._request(
                "POST",
                f"{API}/1/clouddrive/share/sharepage/save",
                context="share save",
                params={**BASE_PARAMS, "app": "clouddrive"},
                json={
                    "fid_list": [e["fid"] for e in batch],
                    "fid_token_list": [e["share_fid_token"] for e in batch],
                    "to_pdir_fid": to_pdir_fid,
                    "pwd_id": ref.pwd_id,
                    "stoken": stoken,
                    "pdir_fid": ref.pdir_fid if pdir_fid is None else pdir_fid,
                    "scene": "link",
                },
            )
            task_id = (body.get("data") or {}).get("task_id")
            if not task_id:
                raise BackendError("Quark: save response has no task_id; the web API may have changed")
            await self.wait_task(str(task_id))
            task_ids.append(str(task_id))
        return task_ids

    async def wait_task(self, task_id: str) -> dict[str, Any]:
        deadline = time.monotonic() + self._task_timeout
        retry = 0
        while True:
            body = await self._request(
                "GET",
                f"{API}/1/clouddrive/task",
                context="save task",
                params={**BASE_PARAMS, "task_id": task_id, "retry_index": retry},
            )
            data = body.get("data") or {}
            state = data.get("status")
            if state == 2:
                return data
            if state not in (0, 1):
                err = self._classify(200, None, data.get("message"), "save task")
                if type(err) is BackendError:
                    err = BackendError(f"Quark: save task failed [task status {_known(state, KNOWN_TASK_STATES)}]")
                raise err
            if time.monotonic() >= deadline:
                raise BackendError(f"Quark: save task did not finish within {int(self._task_timeout)}s")
            retry += 1
            await asyncio.sleep(self._poll)
