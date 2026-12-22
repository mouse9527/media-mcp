"""Quark drive client on the official Agent API (`open-api-drive.quark.cn`, M-936): share link -> save
into the Owner's drive.

Owner 2026-12-16 (待办 ed9351fb): the transfer uses the Quark official Agent authorization (`/open/v1`),
not a web cookie and not OpenList's QuarkTV token. Requests are signed and authorised by `quark_open`
(token file written by the Owner's one-time `media-mcp-quark-auth login`). Endpoints (from the public
protocol notes and Quark's own Agent CLI, see README "Quark authorization"; not an official spec, so every
answer is checked and anything unexpected is an explicit error):

- share/detail: POST drive-pc.quark.cn/1/clouddrive/share/sharepage/v2/detail {pwd_id, passcode}
                                                                    -> token_info.stoken
- share/page_detail: GET drive-pc.quark.cn/1/clouddrive/share/sharepage/detail pwd_id, stoken, pdir_fid,
                                     _page                          -> list (one share folder, paged)
- POST /open/v1/dir               {dir_path, pdir_fid}              -> fid (idempotent: an existing folder
                                                                       returns its fid)
- POST /open/v1/share/saveas      {pwd_id, stoken, fid_list, fid_token_list, to_pdir_fid} -> task_id
- POST /open/v1/task/query        {task_id}                         -> status 2 = finished
- POST /open/v1/file/delete       {action_type: 1, fid_list, exclude_fids} -> task_id (M-994: the job folder,
                                                                       after the NAS copy checked out; the deleted
                                                                       folder lands in Quark's recycle bin)
- GET  /open/v1/file/info         fid, fetch_full_path=1            -> filename, file_type, full_path[] (each
                                                                       ancestor's name under `missing` in
                                                                       production, `file_name` in Quark's CLI;
                                                                       null directly below the root) (M-994:
                                                                       where a recorded folder is now)
- POST /open/v1/file/list         {parent_fid, size, sort, query_cursor} -> file_list[{filename, file_type, size}],
                                                                       last_page, next_query_cursor (M-994: what
                                                                       a recorded folder holds now)
- GET  /open/v1/user/info, /open/v1/user/get_vip_info               -> login check, capacity

Reading a share does not go to open-api: Quark's own Agent CLI (quarkclouddrive 1.0.26) rewrites
`/open/v1/share/detail` and `/open/v1/share/page_detail` to the pan host `drive-pc.quark.cn` (the paths
above), drops the x-pan signature headers there and authorises with `Authorization: Bearer <access token>`;
the pan host answers `{status: <HTTP-like>, code, message, data, metadata}`, converted to the API envelope
(`quark_open.pan_envelope`). Sent signed to open-api instead, Quark refuses them: HTTP 400, errno 10001
"签名验证失败" (production, M-934). Like the CLI, every request also carries the Bearer header.

`dir` reuses an existing folder, so the transfer checks "the job folder is new" through OpenList (QuarkTV
storage, quark_transfer.py). The API can list the drive's own folders (`POST /open/v1/file/list`, seen in
production, M-994), but the fids it lists are encrypted and differ on every call: they can neither be compared
with the plain 32-hex fid `dir` returns nor be passed to `file/delete`. So a job folder is only ever addressed by
the plain fids `dir` returned when the transfer made it: `file/info` of that fid says where it is now, `file/list`
of that fid what it holds (names, sizes), and only then is that fid deleted.

An expired access token (errno 11001 / 31001 / ...) is rotated once and the request repeated; a refused
refresh is a `QuarkLoginError` asking the Owner to authorize again (no automatic re-login). Network /
HTTP / envelope / signature failures are `QuarkUnavailableError`. Tokens only travel in the request
(query string and Authorization header); they never appear in return values, job files, errors or logs.
"""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import hashlib
import re
import time
import uuid
from dataclasses import dataclass
from typing import Any, AsyncIterator, Awaitable, Callable
from urllib.parse import parse_qs, unquote, urlsplit

import anyio
import httpx

from .errors import BackendError, QuarkLoginError, QuarkQuotaError, QuarkRefusedError, QuarkShareError, QuarkUnavailableError
from .quark_open import EXPIRED_ERRNOS, REAUTHORIZE, QuarkOpenAuth, envelope, known_errno, raise_if_signature_refused
from .storage import is_nas_index_path, is_system_dir

SHARE_HOSTS = ("pan.quark.cn",)

# share reading on the pan host, as Quark's Agent CLI sends it (no x-pan signature; Bearer token)
PAN_API = "https://drive-pc.quark.cn"
PAN_SHARE_DETAIL = "/1/clouddrive/share/sharepage/v2/detail"
PAN_SHARE_LIST = "/1/clouddrive/share/sharepage/detail"
PAN_QUERY = {"pr": "ucpro", "fr": "third"}

QUOTA_ERRNOS = frozenset({32003, 32004})
SHARE_ERRNOS = frozenset({41004, 41006, 41007, 41008, 41013, 41035})
QUOTA_HINTS = ("capacity", "容量", "空间不足", "空间已满", "会员", "vip", "超出", "exceed", "超过上限")
SHARE_HINTS = ("分享", "share", "提取码", "passcode", "失效", "取消", "违规", "删除", "过期", "不存在")

_PWD_ID_RE = re.compile(r"^[A-Za-z0-9]{4,64}$")
_FID_RE = re.compile(r"[0-9a-f]{32}")
# a plain drive fid as `dir` returns it (M-994: `file/list` fids look like `~...|...` and are refused)
PLAIN_FID_RE = re.compile(r"^[0-9a-f]{32}$")
KNOWN_TASK_STATES = frozenset({0, 1, 2, 3, 4})
TASK_FAILED_STATES = frozenset({3, 4})  # terminal, not done (Quark's Agent CLI polls until 2 / 3 / 4)


def _known(value: Any, allowed: frozenset[int]) -> str:
    """Render a status only if it is an integer from the local list, else 'other'."""
    if isinstance(value, bool) or not isinstance(value, int) or value not in allowed:
        return "other"
    return str(value)


SAVE_BATCH = 100
PAGE_SIZE = 50
LIST_PAGE = 100  # file/list page size (Quark's Agent CLI: 1..100)


def _saved_fids(data: Any, count: int) -> list[str] | None:
    """The plain fids of the files a finished save task saved (`save_as.save_as_top_fids`, as Quark's web save
    task answers), when there is exactly one distinct plain fid per saved entry; else None."""
    save_as = data.get("save_as") if isinstance(data, dict) else None
    fids = save_as.get("save_as_top_fids") if isinstance(save_as, dict) else None
    if (not isinstance(fids, list) or len(fids) != count or len(set(map(str, fids))) != count
            or not all(isinstance(f, str) and PLAIN_FID_RE.match(f) for f in fids)):
        return None
    return list(fids)


def _ancestor_name(item: Any) -> str:
    """The name of one file/info `full_path` entry. Production answers carry it under `missing` (M-997 / M-998:
    `/来自：分享/media-mcp` -> `[{"missing": "来自：分享"}]`), Quark's Agent CLI reads `file_name`; either is
    taken, both only when they agree. No usable name -> error (the path cannot be confirmed, nothing is deleted)."""
    names = [item.get(k) for k in ("file_name", "missing") if k in item] if isinstance(item, dict) else []
    if (not names or not all(isinstance(n, str) and n for n in names) or len(set(names)) != 1
            or "/" in names[0] or names[0] in (".", "..")):
        raise BackendError("Quark: file/info full_path holds an entry without a usable name (file_name / missing); "
                           "cannot confirm the folder")
    return names[0]


def _is_folder(kind: Any) -> bool:
    """file/info, file/list: `file_type` "0" (string, as Quark's CLI compares it) or 0 = folder."""
    return kind == "0" or (kind == 0 and not isinstance(kind, bool))

class _Pin:
    """The Owner authorization the calls of an asyncio task are held to; None until the first call (see
    QuarkClient.pinned)."""

    def __init__(self, auth_id: str | None) -> None:
        self.auth_id = auth_id


_PIN: contextvars.ContextVar[_Pin | None] = contextvars.ContextVar("quark_pin", default=None)


def auth_id_of(grant: str) -> str:
    """What names an authorization (Tokens.grant, a random id per login) on job records: a digest, never the id itself."""
    return hashlib.sha256(f"media-mcp:{grant}".encode()).hexdigest()[:16]


AUTH_CHANGED = (
    "Quark: the authorization changed while this job was running (the Owner authorized again, maybe another "
    "account); stopped before writing more. Start the transfer again"
)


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


def _entry(item: Any, what: str) -> dict[str, Any]:
    """A share entry in one shape: fid, file_name, dir, size, share_fid_token. The pan host flags folders
    with `dir` (bool) and also sends `file_type` (0 = folder, other numbers = kinds of file); without `dir`,
    `file_type` decides. The name is `file_name` (some notes say `filename`)."""
    if not isinstance(item, dict) or not item.get("fid"):
        raise BackendError(f"Quark: {what} entry without fid; the API may have changed")
    name = item.get("file_name", item.get("filename"))
    if not isinstance(name, str):
        raise BackendError(f"Quark: {what} entry without file_name; the API may have changed")
    kind = item.get("file_type")
    if isinstance(item.get("dir"), bool):
        is_dir = item["dir"]
    elif isinstance(kind, int) and not isinstance(kind, bool) and kind >= 0:
        is_dir = kind == 0
    elif isinstance(kind, str) and kind.isascii() and kind.isdigit():
        is_dir = int(kind) == 0
    else:
        raise BackendError(f"Quark: {what} entry without dir / file_type; the API may have changed")
    return {
        "fid": str(item["fid"]),
        "file_name": name,
        "dir": is_dir,
        "size": int(item.get("size") or 0),
        "share_fid_token": str(item.get("share_fid_token") or ""),
    }


def _collect_page(
    items: Any,
    total: Any,
    entries: list[dict[str, Any]],
    seen: set[str],
    first_total: int | None,
    what: str,
    max_entries: int,
    page_size: int,
) -> tuple[bool, int | None]:
    """Append one listing page; return (complete, total).

    With `metadata._total` the listing only counts as complete when `_total` stayed the same on every page,
    no fid repeated and exactly `_total` entries arrived. Without it (the official API does not document
    one) the listing ends with the first page shorter than the page size, as Quark's own CLI does; repeated
    fids are still refused."""
    if not isinstance(items, list):
        raise BackendError(f"Quark: {what} listing without list; the API may have changed")
    if total is not None and (isinstance(total, bool) or not isinstance(total, int) or total < 0):
        raise BackendError(f"Quark: {what} listing with an unusable _total; the API may have changed")
    if first_total is not None and total != first_total:
        raise BackendError(f"Quark: {what} listing changed while paging (_total {first_total} -> {total}); try again")
    for raw in items:
        item = _entry(raw, what)
        if item["fid"] in seen:
            raise BackendError(f"Quark: {what} listing repeated an entry while paging (reordered); try again")
        seen.add(item["fid"])
        entries.append(item)
    if len(entries) > max_entries:
        raise BackendError(f"Quark: {what} has more than {max_entries} entries")
    if total is None:
        return len(items) < page_size, None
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
        auth: QuarkOpenAuth,
        *,
        timeout: float = 15.0,
        task_timeout: float = 120.0,
        poll_interval: float = 1.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._auth = auth
        self._timeout = timeout
        self._task_timeout = task_timeout
        self._poll = poll_interval
        self._transport = transport

    # ---- plumbing ----

    def authorized(self) -> bool:
        """A token file exists (does not contact Quark)."""
        return self._auth.configured()

    async def auth_status(self) -> dict[str, Any]:
        """Reads the token file in a worker thread (NFS state volume: never block the event loop)."""
        return await anyio.to_thread.run_sync(self._auth.status)

    @contextlib.asynccontextmanager
    async def pinned(self, auth_id: str | None = None) -> AsyncIterator[str]:
        """Pin the calls of the current task (a transfer job) to one authorization: the one in use now, or `auth_id`
        (as yielded by an earlier pin and kept on the job: a transfer watched again after a restart, M-1017).
        Rotations of it are fine, but once the Owner authorized again (new grant, maybe another account) every
        further call fails with AUTH_CHANGED instead of writing into another drive. Yields the auth_id."""
        pin = _Pin(auth_id or auth_id_of((await self._auth.credentials()).grant))
        reset = _PIN.set(pin)
        try:
            yield str(pin.auth_id)
        finally:
            _PIN.reset(reset)

    @contextlib.asynccontextmanager
    async def one_authorization(self) -> AsyncIterator[None]:
        """Everything inside runs on one authorization: the pinned one, else the one the first call uses. What was
        checked under one authorization is then never acted on under another (M-1017 review R1 #3)."""
        if _PIN.get() is not None:
            yield
            return
        reset = _PIN.set(_Pin(None))
        try:
            yield
        finally:
            _PIN.reset(reset)

    @staticmethod
    def _classify(errno: Any, message: Any, context: str) -> QuarkRefusedError:
        """Map an API failure to a fixed error category. The upstream message only picks the category; it is
        never copied (it could echo request data). Only a locally known errno is shown."""
        low = str(message or "").lower()
        ref = f"[{context}: errno {known_errno(errno)}]"
        if errno in QUOTA_ERRNOS or any(h in low for h in QUOTA_HINTS):
            return QuarkQuotaError(
                "Quark: refused by drive capacity / membership limits, nothing was saved "
                f"(free up space in the Quark drive or use a smaller share) {ref}"
            )
        if context.startswith("share") and (errno in SHARE_ERRNOS or any(h in low for h in SHARE_HINTS)):
            return QuarkShareError(f"Quark: share link unusable (expired, cancelled, blocked or wrong passcode) {ref}")
        return QuarkRefusedError(f"Quark: unexpected API answer, the API may have changed {ref}")

    async def _request(
        self,
        method: str,
        path: str,
        *,
        context: str,
        params: dict[str, Any] | None = None,
        json: dict[str, Any] | None = None,
        pan: bool = False,
    ) -> dict[str, Any]:
        """One logged-in call; returns the whole envelope (status 0). An expired access token is rotated once.

        `pan`: `path` is on the pan host (share reading): no x-pan signature headers, `pr` / `fr` in the
        query and the pan answer converted to the envelope, as Quark's Agent CLI does."""
        for attempt in (1, 2):
            tokens = await self._auth.credentials()
            pin = _PIN.get()
            if pin is not None:
                current = auth_id_of(tokens.grant)
                pin.auth_id = pin.auth_id or current
                if current != pin.auth_id:
                    raise QuarkLoginError(AUTH_CHANGED)
            query: dict[str, Any] = {"req_id": str(uuid.uuid4()), "access_token": tokens.access_token}
            if tokens.device_id:
                query["device_id"] = tokens.device_id
            if pan:
                query.update(PAN_QUERY)
            query.update(params or {})
            headers = {"Accept": "application/json"} if pan else self._auth.headers(method, path)
            headers["Authorization"] = f"Bearer {tokens.access_token}"
            if json is not None:
                headers["Content-Type"] = "application/json"
            try:
                async with httpx.AsyncClient(timeout=self._timeout, transport=self._transport, follow_redirects=False) as client:
                    base = PAN_API if pan else self._auth.api
                    resp = await client.request(method, base + path, params=query, json=json, headers=headers)
            except httpx.HTTPError as exc:
                # `from None`: the chained httpx exception carries the request URL (with the access token)
                raise QuarkUnavailableError(f"Quark API unavailable: {context} request failed ({type(exc).__name__})") from None
            if resp.status_code == 401:
                # an explicit signature refusal (errno 10001) is not a token problem: no refresh, no re-login
                raise_if_signature_refused(resp, context, pan=pan)
                # otherwise the token was refused at the HTTP level: an authorization failure, not an
                # unavailable API (gateway 5xx stays QuarkUnavailableError in envelope())
                body, errno, why = {}, None, "HTTP 401"
            else:
                body = envelope(resp, context, pan=pan)
                errno = body.get("errno")
                why = f"errno {known_errno(errno)}"
                if body["status"] == 0 and isinstance(body.get("data"), (dict, list)):
                    return body
            if resp.status_code == 401 or errno in EXPIRED_ERRNOS:
                if attempt == 1:
                    await self._auth.rotate(tokens.access_token)
                    continue
                raise QuarkLoginError(f"{REAUTHORIZE} [{context}: {why} after refresh]")
            if body["status"] == 0:
                raise BackendError(f"Quark: {context} answered without data; the API may have changed")
            raise self._classify(errno, body.get("error_info"), context)
        raise AssertionError("unreachable")

    # ---- account ----

    async def account(self) -> dict[str, Any]:
        """Login check. Returns no personal data, only whether the authorization is accepted."""
        await self._request("GET", "/open/v1/user/info", context="account")
        return {"logged_in": True}

    async def capacity(self) -> dict[str, Any] | None:
        """Best effort: drive capacity in bytes. None when the endpoint answers in an unknown shape."""
        body = await self._request("GET", "/open/v1/user/get_vip_info", context="member")
        data = body.get("data") or {}
        total, used = data.get("capacity"), data.get("used")
        if not isinstance(total, int) or not isinstance(used, int) or isinstance(total, bool):
            return None
        return {"total_bytes": total, "used_bytes": used, "free_bytes": max(0, total - used)}

    # ---- share ----

    async def share_token(self, ref: ShareRef) -> str:
        body = await self._request(
            "POST",
            PAN_SHARE_DETAIL,
            context="share token",
            json={"pwd_id": ref.pwd_id, "passcode": ref.passcode, "page": 1, "size": PAGE_SIZE, "force": 0},
            pan=True,
        )
        stoken = ((body.get("data") or {}).get("token_info") or {}).get("stoken")
        if not isinstance(stoken, str) or not stoken:
            raise BackendError("Quark: share detail has no stoken; the API may have changed")
        return stoken

    async def share_list(self, ref: ShareRef, stoken: str, pdir_fid: str | None = None) -> list[dict[str, Any]]:
        entries: list[dict[str, Any]] = []
        seen: set[str] = set()
        first_total: int | None = None
        page = 1
        while True:
            body = await self._request(
                "GET",
                PAN_SHARE_LIST,
                context="share detail",
                params={
                    "pwd_id": ref.pwd_id,
                    "stoken": stoken,
                    "pdir_fid": pdir_fid or ref.pdir_fid,
                    "_page": page,
                    "_size": PAGE_SIZE,
                    "_fetch_total": 1,
                    "_fetch_share": 1,
                },
                pan=True,
            )
            data = body.get("data") if isinstance(body.get("data"), dict) else {}
            total = (body.get("metadata") or {}).get("_total") if isinstance(body.get("metadata"), dict) else None
            done, first_total = _collect_page(data.get("list"), total, entries, seen, first_total, "share", 100_000, PAGE_SIZE)
            if done:
                return entries
            page += 1

    async def share_walk(self, ref: ShareRef, stoken: str, max_entries: int = 5000) -> dict[str, Any]:
        """Top-level entries plus recursive file count / byte total (to size-check before saving) and the
        path of every file in the share (`files`, to refuse executables, M-917), a `fingerprint` of the
        whole file list (paths + sizes + file ids) and `dirs`: every folder (relative `path`, its share `pdir_fid`) with
        its files' save ids, so the transfer saves exactly the files it checked, file by file.
        NAS index folders (`storage.SYSTEM_DIRS`, e.g. `@eaDir`) are neither saved nor counted
        (`skipped_dirs` lists them) -- only when every file in them is a NAS index file by exact name and
        place (`storage.is_nas_index_path`); anything else inside one refuses the whole share."""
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
        skipped: list[str] = []
        # (entry, path, parent dir, enclosing NAS index folder or "")
        stack = [(e, name_of(e), "", "") for e in top]
        while stack:
            item, path, parent, index = stack.pop()
            seen += 1
            if seen > max_entries:
                raise QuarkShareError(f"Quark: share has more than {max_entries} entries, refusing to save it in one job")
            if path in taken:  # two entries with one path cannot be saved file by file into one tree
                raise QuarkShareError(f"Quark: the share holds two entries named {path!r}; refusing to save it")
            taken.add(path)
            if not index and item.get("dir") and is_system_dir(path.rsplit("/", 1)[-1]):
                # a NAS index folder uploaded with the files (M-996): the NAS side (Storage.tree_stats) does
                # not count these folders, so they are not saved or counted here either -- but only once every
                # file in it is confirmed to be an index file (below); otherwise the share is refused
                skipped.append(path)
                index = path
            if index:
                if item.get("dir"):
                    stack.extend(
                        (c, f"{path}/{name_of(c)}", path, index)
                        for c in await self.share_list(ref, stoken, str(item["fid"]))
                    )
                elif not is_nas_index_path(path[len(index) + 1:]):
                    raise QuarkShareError(
                        f"Quark: the share holds {path!r} inside the NAS index folder {index!r}, but it is not a "
                        "NAS index file; media-mcp never saves or counts that folder, so this file would be lost. "
                        "Refusing to save the share; move the file out of that folder and share it again"
                    )
                continue
            if item.get("dir"):
                dirs[path] = {"path": path, "pdir_fid": str(item["fid"]), "files": []}
                stack.extend(
                    (c, f"{path}/{name_of(c)}", path, "") for c in await self.share_list(ref, stoken, str(item["fid"]))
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
            "skipped_dirs": sorted(skipped),
        }

    # ---- own drive ----

    async def mkdir(self, path: str) -> str:
        """fid of the drive folder `path` (absolute), created with its parents when missing. The API returns
        an existing folder too: callers that need a *new* folder check that first (quark_transfer.py)."""
        body = await self._request(
            "POST", "/open/v1/dir", context="mkdir", json={"dir_path": path.strip("/"), "pdir_fid": "0"}
        )
        fid = (body.get("data") or {}).get("fid")
        if not fid:
            raise BackendError("Quark: mkdir answer has no fid; the API may have changed")
        return str(fid)

    async def save(self, ref: ShareRef, stoken: str, entries: list[dict[str, Any]], to_pdir_fid: str, *,
                   pdir_fid: str | None = None,
                   after_batch: Callable[[list[dict[str, Any]], list[str] | None, str], Awaitable[None]] | None = None,
                   on_request: Callable[[str], Awaitable[None]] | None = None) -> list[str]:
        """Save share entries (their own file ids and share_fid_tokens, never a folder id) into the folder
        `to_pdir_fid`, SAVE_BATCH at a time; waits for each batch's save task, then awaits
        `after_batch(batch, saved_fids, task_id)` before the next batch is sent (M-994). `saved_fids`: the plain
        drive fids of the saved files as the finished task names them (`save_as.save_as_top_fids`), one per entry
        of the batch -- None when the task answer does not name exactly that (not verified that the official API
        sends it at all). `on_request` is awaited with "" right before each request is sent and with its task id as soon as
        Quark accepted it (M-1024: what to ask Quark about when nobody was there for the end). Returns task ids. `pdir_fid` (the share folder holding the entries) is not part of the official
        saveas request; it stays in the signature for the callers."""
        task_ids = []
        for i in range(0, len(entries), SAVE_BATCH):
            batch = entries[i : i + SAVE_BATCH]
            if any(not e.get("share_fid_token") for e in batch):
                raise BackendError("Quark: a share entry has no share_fid_token; the API may have changed")
            if on_request is not None:
                await on_request("")
            body = await self._request(
                "POST",
                "/open/v1/share/saveas",
                context="share save",
                json={
                    "pwd_id": ref.pwd_id,
                    "stoken": stoken,
                    "to_pdir_fid": to_pdir_fid,
                    "fid_list": [e["fid"] for e in batch],
                    "fid_token_list": [e["share_fid_token"] for e in batch],
                },
            )
            data = body.get("data") or {}
            task_id = data.get("task_id")
            if not task_id:
                raise BackendError("Quark: save answer has no task_id; the API may have changed")
            if on_request is not None:
                await on_request(str(task_id))
            if data.get("status") != 2:
                data = await self.wait_task(str(task_id))
            task_ids.append(str(task_id))
            if after_batch is not None:
                await after_batch(batch, _saved_fids(data, len(batch)), str(task_id))
        return task_ids

    # ---- drive delete (M-994) ----

    @staticmethod
    def _plain(fid: Any, what: str) -> str:
        """Only a plain 32-hex drive fid as `dir` returns it: never the root ("0"), never an encrypted
        `file/list` fid (they differ on every call). Refused before any request."""
        if not isinstance(fid, str) or not PLAIN_FID_RE.match(fid):
            raise BackendError(f"Quark: refusing to {what}: not a plain folder id recorded by this transfer")
        return fid

    async def folder_info(self, fid: str) -> dict[str, Any]:
        """Where a folder is now, by its plain fid: `GET /open/v1/file/info?fid=&fetch_full_path=1`, read the way
        Quark's own Agent CLI checks a declared path (`"/" + ancestor names in full_path + filename`, the drive root
        not included). Returns {"path", "is_dir"}. Any answer without those fields is an error, never a guess."""
        info = await self.file_info(fid)
        return {"path": info["path"], "is_dir": info["is_dir"]}

    async def file_info(self, fid: str) -> dict[str, Any]:
        """folder_info for any drive entry, plus what file/info says about it: {"path", "is_dir", "size",
        "created_at", "updated_at"} (the last three None when absent; created_at / updated_at: server clock, ms)."""
        fid = self._plain(fid, "look up")
        body = await self._request("GET", "/open/v1/file/info", context="file info",
                                   params={"fid": fid, "fetch_full_path": "1"})
        data = body.get("data")
        name = data.get("filename") if isinstance(data, dict) else None
        # no full_path, or null (seen in production for a folder directly below the root): no ancestors
        ancestors = (data.get("full_path") if data.get("full_path") is not None else []) if isinstance(data, dict) else None
        if not isinstance(name, str) or not name or not isinstance(ancestors, list):
            raise BackendError("Quark: file/info answer without filename / full_path; cannot confirm the folder")
        parts = [_ancestor_name(item) for item in ancestors]
        meta = {k: data.get(k) for k in ("size", "created_at", "updated_at")}
        for k, v in meta.items():
            if isinstance(v, bool) or not isinstance(v, int):
                meta[k] = None
        return {"path": "/" + "/".join([*parts, name]), "is_dir": _is_folder(data.get("file_type")), **meta}

    async def list_folder(self, fid: str, max_entries: int = 10_000) -> list[dict[str, Any]]:
        """Every direct child of a folder, by its plain fid: `POST /open/v1/file/list` paged with
        `next_query_cursor` like Quark's Agent CLI. Entries: {"name", "is_dir", "size", "created_at", "updated_at",
        "content_hash"} -- the last three as Quark sends them (server clock, ms; None when absent), so a later
        listing can tell an entry from another one with the same name and size. Their fids are encrypted and not
        returned. A listing that cannot be shown to be complete is an error."""
        fid = self._plain(fid, "list")
        entries: list[dict[str, Any]] = []
        cursors: set[str] = set()
        cursor: dict[str, Any] | None = None
        while True:
            request: dict[str, Any] = {"parent_fid": fid, "size": LIST_PAGE, "sort": "updated_at:desc"}
            if cursor is not None:
                request["query_cursor"] = cursor
            body = await self._request("POST", "/open/v1/file/list", context="file list", json=request)
            data = body.get("data") if isinstance(body.get("data"), dict) else None
            if data is None or not isinstance(data.get("last_page"), bool):
                raise BackendError("Quark: file/list answer without last_page; cannot confirm the folder contents")
            items = data.get("file_list") or []
            if not isinstance(items, list):
                raise BackendError("Quark: file/list answer without a list; cannot confirm the folder contents")
            for item in items:
                name = item.get("filename", item.get("file_name")) if isinstance(item, dict) else None
                size = item.get("size", 0) if isinstance(item, dict) else None
                if not isinstance(name, str) or not name or isinstance(size, bool) or not isinstance(size, int):
                    raise BackendError("Quark: file/list entry without filename / size; cannot confirm the folder contents")
                meta = {k: item.get(k) for k in ("created_at", "updated_at")}
                if any(v is not None and (isinstance(v, bool) or not isinstance(v, int)) for v in meta.values()):
                    raise BackendError("Quark: file/list entry with an unusable created_at / updated_at")
                content_hash = item.get("content_hash")
                entries.append({"name": name, "is_dir": _is_folder(item.get("file_type")), "size": size, **meta,
                                "content_hash": content_hash if isinstance(content_hash, str) and content_hash else None})
            if len(entries) > max_entries:
                raise BackendError(f"Quark: the folder holds more than {max_entries} entries")
            if data["last_page"]:
                return entries
            nxt = data.get("next_query_cursor")
            if not isinstance(nxt, dict) or not isinstance(nxt.get("version"), str) or not isinstance(nxt.get("token"), str):
                raise BackendError("Quark: file/list page is not the last one but has no next_query_cursor")
            key = f"{nxt['version']}\0{nxt['token']}"
            if key in cursors:
                raise BackendError("Quark: file/list repeated a cursor; cannot confirm the folder contents")
            cursors.add(key)
            cursor = nxt

    async def submit_delete(self, fid: str) -> str | None:
        """Ask Quark to delete ONE folder by its plain fid; returns the delete task id, or None when Quark
        accepted the request (status 0) without one -- the delete may then still happen, nothing says it did not.
        The folder goes to Quark's recycle bin (seen in production, M-994: `action_type` 1 through this
        authorization). Only for the job folder a transfer made itself, after quark_transfer.py confirmed it. A
        request without an answer (QuarkUnavailableError) may still have been carried out."""
        fid = self._plain(fid, "delete")
        body = await self._request(
            "POST",
            "/open/v1/file/delete",
            context="drive delete",
            json={"action_type": 1, "fid_list": [fid], "exclude_fids": []},
        )
        data = body.get("data") if isinstance(body.get("data"), dict) else {}
        task_id = data.get("task_id")
        if not task_id or not isinstance(task_id, (str, int)) or isinstance(task_id, bool):
            return None
        return str(task_id)

    async def task_state(self, task_id: str, what: str = "delete task") -> str:
        """One task/query: "done" (status 2), "running" (0 / 1) or "failed" (3 / 4: the terminal failures Quark's
        Agent CLI stops polling at besides 2). An answer without a status number, a status number not known to
        end a task, and request errors are raised: they say nothing certain about the task (M-994 review R3)."""
        body = await self._request("POST", "/open/v1/task/query", context=what, json={"task_id": task_id})
        state = (body.get("data") or {}).get("status") if isinstance(body.get("data"), dict) else None
        if isinstance(state, bool) or not isinstance(state, int):
            raise BackendError(f"Quark: {what} answer without a status; its result is unknown")
        if state == 2:
            return "done"
        if state in (0, 1):
            return "running"
        if state in TASK_FAILED_STATES:
            return "failed"
        raise BackendError(f"Quark: {what} answer with an unknown task status ({state}); its result is unknown")

    async def wait_delete(self, task_id: str) -> str:
        """Poll a delete task until it is done or failed, or the task timeout passes ("running")."""
        deadline = time.monotonic() + self._task_timeout
        while True:
            state = await self.task_state(task_id)
            if state != "running" or time.monotonic() >= deadline:
                return state
            await asyncio.sleep(self._poll)

    async def wait_task(self, task_id: str, what: str = "save task") -> dict[str, Any]:
        deadline = time.monotonic() + self._task_timeout
        while True:
            body = await self._request("POST", "/open/v1/task/query", context=what, json={"task_id": task_id})
            data = body.get("data") or {}
            state = data.get("status")
            if state == 2:
                return data
            if state not in (0, 1):
                err = self._classify(None, data.get("message") or data.get("error_info"), what)
                if type(err) is QuarkRefusedError:
                    err = BackendError(f"Quark: {what} failed [task status {_known(state, KNOWN_TASK_STATES)}]")
                raise err
            if time.monotonic() >= deadline:
                raise BackendError(f"Quark: {what} did not finish within {int(self._task_timeout)}s")
            await asyncio.sleep(self._poll)
