"""Stub Quark official Agent API (`/open/v1`, `/agent/v1`), its pan host for share reading
(`drive-pc.quark.cn`) + OpenList fs API for the M-865 / M-936 tests.
No real account, no network: every token below is a made-up CI value."""

from __future__ import annotations

import json
import os
import time
from urllib.parse import parse_qs

import httpx

from media_mcp.quark import PAN_SHARE_DETAIL, PAN_SHARE_LIST, QuarkClient
from media_mcp.quark_open import DEFAULT_CLIENT_ID, DEFAULT_SIGN_KEY, QuarkOpenAuth, Tokens, TokenStore, sign

ACCESS = "ci-secret-access-0001"
REFRESH = "ci-secret-refresh-0002"
AUTH_CODE = "ci-secret-authcode-0003"
DEVICE = "ci-device-0004"
STOKEN = "st-ci-0001"
# every value that must never show up in outputs, job files, errors or logs (rotated tokens: see FakeQuark)
SECRETS = (ACCESS, REFRESH, AUTH_CODE, "ci-secret-access-r", "ci-secret-refresh-r")
EXPIRED = 11001

# share entries in the shape media-mcp normalises to (the fake answers in the API's own shape)
SHARE_ROOT = [
    {"fid": "f-dir", "file_name": "Show", "dir": True, "size": 0, "share_fid_token": "t-dir"},
    {"fid": "f-a", "file_name": "a.mkv", "dir": False, "size": 100, "share_fid_token": "t-a"},
]
SHARE_SUB = {"f-dir": [{"fid": "f-b", "file_name": "b.mkv", "dir": False, "size": 50, "share_fid_token": "t-b"}]}
# what lands on the NAS after the copy: relative path -> size
NAS_FILES = {"a.mkv": 100, "Show/b.mkv": 50}

SHARE_STAGING = "/local/share-downloading"  # an OPENLIST_SHARE_DOWNLOADING_DIR
SAVE_MIRROR = "/mouse/quark/media-mcp"  # QUARK_OPENLIST_SAVE_DIR default: /media-mcp as served by OpenList


def hexfid(n):
    """A plain drive fid the way `dir` returns it (32 hex characters)."""
    return f"{n:032x}"


def now_ms():
    return int(time.time() * 1000)


def ok(data, **extra):
    return httpx.Response(200, json={"status": 0, "errno": 0, "error_info": "", "data": data, **extra})


def err(errno, message="", status=1):
    return httpx.Response(200, json={"status": status, "errno": errno, "error_info": message, "data": None})


def pan_ok(data, **extra):
    """A pan-host success answer (drive-pc.quark.cn: HTTP-like status + code, not the API envelope)."""
    return httpx.Response(200, json={"status": 200, "code": 0, "message": "ok", "data": data, **extra})


def pan_err(code, message="", http=400):
    return httpx.Response(http, json={"status": http, "code": code, "message": message, "data": None})


# what open-api answered in production for a signed share/detail (M-934): the reason for the pan route
SIGN_REFUSED = {"status": -1, "errno": 10001, "error_info": "签名验证失败，禁止访问"}


def api_shape(item):
    """A share entry as the pan host lists it: `dir` flag plus a numeric file_type (0 = folder)."""
    out = dict(item)
    out["file_type"] = 0 if item.get("dir") else 1
    return out


def share_path(fid, items=None, above=()):
    """[{fid, file_name}] from the top of the share down to the folder `fid`; [] for the share itself / not found."""
    for e in SHARE_ROOT if items is None else items:
        if e["dir"]:
            here = [*above, {"fid": e["fid"], "file_name": e["file_name"]}]
            found = here if e["fid"] == fid else share_path(fid, SHARE_SUB.get(e["fid"], []), here) if len(here) < 20 else []
            if found:
                return found
    return []


class FakeQuark:
    """The official API. Checks the request signature and the access token on every call; the rotate
    endpoint issues new token pairs (old refresh token refused afterwards)."""

    def __init__(self):
        self.requests: list[httpx.Request] = []
        self.dirs: dict[str, str] = {}  # "/media-mcp/job" -> fid
        self.made: dict[str, str] = {}  # every folder dir ever returned (kept after a delete)
        self.saves: list[dict] = []
        self.task_polls = 0
        self.passcode = ""  # required passcode for the share, if any
        self.save_error = None  # httpx.Response returned by saveas when set
        self.token_error = None  # ... by share detail (pan host)
        self.list_error = None  # httpx.Response (or exception) for the share listing (pan host) when set
        self.task_error = None  # ... for task/query
        self.saves_pending = False  # saveas is accepted, but its files do not appear (the task is not carried out yet)
        self.dir_error = None  # ... for dir
        self.deletes: list[dict] = []  # file/delete request bodies (M-994)
        self.delete_error = None  # httpx.Response (or exception) for file/delete
        self.delete_lost = False  # file/delete is carried out, then the answer is lost (connection error)
        self.trash: list[str] = []  # drive paths deleted (Quark's recycle bin)
        self.files: dict[str, int] = {}  # saved files in the drive: "/media-mcp/job/a.mkv" -> size
        self.created: dict[str, int] = {}  # drive path -> created_at (server ms) of folders and files
        self.clock = now_ms()  # server clock (ms) for created_at; every new entry gets its own (M-1003: near "now",
        # so a folder made by a job is not older than the job record)
        self.folder_created_at = True  # file/info of a folder carries its created_at (M-1003)
        self.no_created_at = False  # file/list entries carry no created_at / updated_at
        self.file_fids: dict[str, str] = {}  # drive path -> plain fid of the file there now
        # plain file fid -> {"path", "size", "created"}: kept after the file is replaced or deleted, still
        # reporting where it was (the worst case for the cleanup: file/info of an old fid looks unchanged)
        self.file_meta: dict[str, dict] = {}
        self.save_tops: dict[str, list[str]] = {}  # save task id -> fids of the files it saved
        self.no_top_fids = False  # finished save tasks name no saved files (no save_as.save_as_top_fids)
        self.delete_data = None  # data of a successful file/delete answer instead of {task_id, finish}
        self.delete_task_data = None  # data of a task/query answer for delete tasks instead of {status, ...}
        self.delete_task_status = 2  # task/query status of delete tasks (2 done, 1 running, 3 failed)
        self.delete_task_error = None  # httpx.Response (or exception) for task/query of delete tasks
        self.delete_polls = 0
        self.info_error = None  # httpx.Response (or exception) for file/info
        self.info_override = None  # callable(path, data) -> data: what file/info reports instead
        self.full_path_key = "missing"  # key of the ancestor names in file/info full_path ("file_name": Quark's CLI)
        self.drive_list_error = None  # httpx.Response (or exception) for file/list
        self.list_page = None  # file/list page size override (to test paging)
        self.share_total = False  # attach metadata._total to share listings
        self.page_len = {}  # share listings: page number -> how many entries it carries (the rest moves on)
        self.no_full_path = False  # share listings never say where the folder is in the share
        self.valid_access = {ACCESS}
        self.refresh = REFRESH
        self.rotations = 0
        self.rotate_error = None  # httpx.Response for the rotate endpoint
        self.echo_token = False  # error messages echo the access token (must never reach an error)
        self.refused_http = 200  # HTTP status of a "token refused" answer (401: refused at the HTTP level)
        self.refused_body = True  # False: the 401 carries no API envelope (plain text)
        self.rotate_gate = None  # threading.Event the rotate endpoint waits for (the refresh runs in a thread)
        self.rotate_started = None  # threading.Event set when a rotate request arrived
        self.pending_polls = 1  # authorization result polls answered "pending" before the code
        self.aac_polls = 0
        self.code_used = False

    # ---- helpers ----

    def path_of(self, fid):
        """Drive path of a folder fid, None if there is none."""
        return next((p for p, f in self.dirs.items() if f == fid), None)

    def stamp(self, path):
        """A new drive entry at path: its own created_at."""
        self.clock += 1000
        self.created[path] = self.clock

    def put_file(self, path, size):
        """Someone puts a file at path (an upload / another save): a new entry with its own fid, even with the same
        name and size. Returns that fid."""
        self.files[path] = size
        self.stamp(path)
        fid = hexfid(5000 + len(self.file_meta))
        self.file_fids[path] = fid
        self.file_meta[fid] = {"path": path, "size": size, "created": self.created[path]}
        return fid

    def revoke(self):
        """The Owner revoked the authorization in the App: access and refresh tokens stop working."""
        self.valid_access = set()
        self.refresh = None

    def expire_access(self):
        self.valid_access = set()

    def calls(self, path):
        return [r for r in self.requests if r.url.path == path]

    def handler(self, request: httpx.Request) -> httpx.Response:
        """Serves the async client and the refresh thread's blocking client alike."""
        if request.url.path == "/agent/v1/oauth/access_token/rotate" and self.rotate_gate is not None:
            self.rotate_started.set()
            assert self.rotate_gate.wait(10)
        return self.answer(request)

    def answer(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        q = parse_qs(request.url.query.decode())
        body = json.loads(request.content or b"{}") if request.method == "POST" else {}
        if request.url.host == "drive-pc.quark.cn":
            return self.pan(request, path, q, body)
        assert request.url.host == "open-api-drive.quark.cn", request.url.host
        if path in ("/open/v1/share/detail", "/open/v1/share/page_detail"):
            return httpx.Response(400, json=SIGN_REFUSED)  # Quark's CLI never sends these to open-api
        tm = request.headers.get("x-pan-tm", "")
        if (
            request.headers.get("x-pan-client-id") != DEFAULT_CLIENT_ID
            or not tm
            or request.headers.get("x-pan-token") != sign(request.method, path, tm, DEFAULT_SIGN_KEY)
            or not q.get("req_id")
        ):
            return err(10001, "sign error")
        if path.startswith("/agent/v1/"):
            return self.agent(path, q, body)
        if not path.startswith("/open/v1/"):
            return httpx.Response(404, text="not found")
        token = (q.get("access_token") or [""])[0]
        if token and request.headers.get("Authorization") != f"Bearer {token}":
            return err(10001, "authorization header does not match")
        if token not in self.valid_access:
            message = "access token expired" + (f" {token}" if self.echo_token else "")
            if self.refused_http != 200:
                if not self.refused_body:
                    return httpx.Response(self.refused_http, text="Unauthorized")
                return httpx.Response(self.refused_http, json={"status": 1, "errno": EXPIRED, "error_info": message})
            return err(EXPIRED, message)
        assert q.get("device_id") == [DEVICE]
        return self.open(path, q, body)

    def pan(self, request, path, q, body):
        """drive-pc.quark.cn as Quark's Agent CLI calls it: no x-pan signature headers, Bearer token (and the
        token in the query), pr / fr set; pan-shaped answers."""
        assert not any(h.startswith("x-pan-") for h in request.headers), "signature headers sent to the pan host"
        assert q.get("pr") == ["ucpro"] and q.get("fr") == ["third"] and q.get("req_id")
        token = (q.get("access_token") or [""])[0]
        if request.headers.get("Authorization") != f"Bearer {token}":
            return pan_err(31001, "require login [guest]", http=401)
        if token not in self.valid_access:
            message = "require login" + (f" {token}" if self.echo_token else "")
            if self.refused_http != 200:
                if not self.refused_body:
                    return httpx.Response(self.refused_http, text="Unauthorized")
                return pan_err(31001, message, http=self.refused_http)
            return pan_err(31001, message, http=200)
        assert q.get("device_id") == [DEVICE]
        if path == PAN_SHARE_DETAIL and request.method == "POST":
            if self.token_error is not None:
                return self.token_error
            if body.get("pwd_id") != "abc123":
                return pan_err(41006, "分享地址已失效", http=404)
            if body.get("passcode", "") != self.passcode:
                return pan_err(41008, "提取码错误", http=400)
            return pan_ok({"token_info": {"stoken": STOKEN}, "detail_info": {"list": []}})
        if path == PAN_SHARE_LIST and request.method == "GET":
            if isinstance(self.list_error, Exception):
                raise self.list_error
            if self.list_error is not None:
                return self.list_error
            assert q["stoken"] == [STOKEN]
            items = SHARE_ROOT if q["pdir_fid"] == ["0"] else SHARE_SUB.get(q["pdir_fid"][0], [])
            size, page = int(q["_size"][0]), int(q["_page"][0])
            start = sum(min(self.page_len.get(p, size), size) for p in range(1, page))
            data = [api_shape(i) for i in items[start : start + min(self.page_len.get(page, size), size)]]
            meta = {"_page": page, "_size": size, "_count": len(data)}
            if self.share_total:
                meta["_total"] = len(items)
            out = {"list": data}
            # production shape (checked on a public share, M-1025): only with both parameters
            if q.get("ver") == ["2"] and q.get("fetch_share_full_path") == ["1"] and not self.no_full_path:
                out["full_path"] = share_path(q["pdir_fid"][0])
            return pan_ok(out, metadata=meta)
        return httpx.Response(404, text="not found")

    def issue(self, n):
        return {
            "access_token": f"ci-secret-access-r{n}",
            "refresh_token": f"ci-secret-refresh-r{n}",
            "access_token_expires_at": now_ms() + 2 * 3600_000,
            "refresh_token_expires_at": now_ms() + 30 * 86400_000,
        }

    def agent(self, path, q, body):
        if path == "/agent/v1/oauth/access_token/rotate":
            if self.rotate_error is not None:
                return self.rotate_error
            if self.refresh is None or body.get("refresh_token") != self.refresh or body.get("device_id") != DEVICE:
                return err(EXPIRED, "refresh token invalid")
            self.rotations += 1
            fresh = self.issue(self.rotations)
            self.valid_access = {fresh["access_token"]}
            self.refresh = fresh["refresh_token"]
            return ok(fresh)
        if path == "/agent/v1/get_authorize_page_url":
            assert body["client_id"] == DEFAULT_CLIENT_ID and body["agent_id"] == "media-mcp"
            return ok({"authorize_page_url": "https://b.quark.cn/agent-auth?page_code=pc-1", "page_code": "pc-1",
                       "device_id": DEVICE})
        if path == "/agent/v1/oauth/get_aac_by_pagecode":
            assert q["page_code"] == ["pc-1"]
            self.aac_polls += 1
            if self.aac_polls <= self.pending_polls:
                return ok({"status": "pending"})
            return ok({"status": "authorized", "agent_auth_code": AUTH_CODE})
        if path == "/agent/v1/oauth/agent_auth_code":
            if q.get("agent_auth_code") != [AUTH_CODE] or self.code_used:
                return err(11003, "invalid code")
            self.code_used = True
            self.valid_access = {ACCESS}
            self.refresh = REFRESH
            return ok({"access_token": ACCESS, "refresh_token": REFRESH, "device_id": DEVICE, "user_id": "u-1",
                       "access_token_expires_at": now_ms() + 2 * 3600_000,
                       "refresh_token_expires_at": now_ms() + 30 * 86400_000})
        return httpx.Response(404, text="not found")

    def open(self, path, q, body):
        if path == "/open/v1/user/info":
            return ok({"nickname": "someone", "user_id": "u-1"})
        if path == "/open/v1/user/get_vip_info":
            return ok({"capacity": 1000, "used": 400})
        if path == "/open/v1/dir":
            if isinstance(self.dir_error, Exception):
                raise self.dir_error
            if self.dir_error is not None:
                return self.dir_error
            assert body["pdir_fid"] == "0" and not body["dir_path"].startswith("/")
            # creates missing parents and returns an existing folder, like the real dir_path mkdir
            parts = [p for p in body["dir_path"].split("/") if p]
            for i in range(1, len(parts) + 1):
                path_i = "/" + "/".join(parts[:i])
                if path_i not in self.dirs:
                    self.dirs[path_i] = hexfid(len(self.made) + 1)
                    self.stamp(path_i)
                self.made.setdefault(path_i, self.dirs[path_i])
            return ok({"fid": self.dirs["/" + "/".join(parts)]})
        if path == "/open/v1/share/saveas":
            if self.save_error is not None:
                return self.save_error
            assert "pdir_fid" not in body
            self.saves.append(body)
            # the saved files appear in the target folder (names / sizes of the share entries)
            index = {e["fid"]: e for e in [*SHARE_ROOT, *(x for v in SHARE_SUB.values() for x in v)]}
            target = self.path_of(body["to_pdir_fid"])
            tops = []
            for fid in body["fid_list"]:
                if fid in index and target is not None and not self.saves_pending:
                    tops.append(self.put_file(f"{target}/{index[fid]['file_name']}", int(index[fid]["size"])))
            self.save_tops[f"task-{len(self.saves)}"] = tops
            return ok({"task_id": f"task-{len(self.saves)}"})
        if path == "/open/v1/file/info":
            if isinstance(self.info_error, Exception):
                raise self.info_error
            if self.info_error is not None:
                return self.info_error
            assert q.get("fetch_full_path") == ["1"]
            where = self.path_of(q["fid"][0])
            meta = self.file_meta.get(q["fid"][0])
            if where is None and meta is None:
                return err(41001, "file not found")
            parts = [p for p in (where or meta["path"]).split("/") if p]
            # the production shape (M-997 / M-998): ancestor names under `missing`, null directly below the root
            ancestors = [{"fid": f"~enc|{i}", self.full_path_key: p} for i, p in enumerate(parts[:-1])]
            data = {"fid": q["fid"][0], "filename": parts[-1], "file_type": "0", "full_path": ancestors or None}
            if where is not None and self.folder_created_at and where in self.created:
                data["created_at"] = self.created[where]
            if where is None:
                where = meta["path"]
                data.update(file_type="1", size=meta["size"], created_at=meta["created"], updated_at=meta["created"])
            if self.info_override is not None:
                data = self.info_override(where, data)
            return ok(data)
        if path == "/open/v1/file/list":
            if isinstance(self.drive_list_error, Exception):
                raise self.drive_list_error
            if self.drive_list_error is not None:
                return self.drive_list_error
            where = self.path_of(body["parent_fid"])
            if where is None:
                return err(41001, "file not found")
            children = [{"fid": f"~enc|{n}|{len(self.requests)}", "filename": os.path.basename(p), "file_type": "0",
                         "size": 0, "_path": p} for n, p in enumerate(sorted(self.dirs)) if os.path.dirname(p) == where]
            children += [{"fid": f"~enc|f{n}|{len(self.requests)}", "filename": os.path.basename(p), "file_type": "1",
                          "size": size, "content_hash": f"h{size}", "_path": p}
                         for n, (p, size) in enumerate(sorted(self.files.items())) if os.path.dirname(p) == where]
            for c in children:
                at = self.created.get(c.pop("_path"))
                if at is not None and not self.no_created_at:
                    c["created_at"] = at
                    c["updated_at"] = at
            size = self.list_page or int(body["size"])
            start = int(body["query_cursor"]["token"]) if body.get("query_cursor") else 0
            page = children[start:start + size]
            if not children:
                return ok({"last_page": True})  # an empty folder: no file_list (seen in production)
            last = start + size >= len(children)
            data = {"file_list": page, "last_page": last}
            if not last:
                data["next_query_cursor"] = {"version": "1", "token": str(start + size)}
            return ok(data)
        if path == "/open/v1/file/delete":
            if isinstance(self.delete_error, Exception):
                raise self.delete_error
            if self.delete_error is not None:
                return self.delete_error
            assert body["action_type"] == 1 and body["exclude_fids"] == [] and len(body["fid_list"]) == 1
            self.deletes.append(body)
            gone = [p for p, fid in self.dirs.items() if fid in body["fid_list"]]
            if not gone:
                return err(41001, "file not found")
            for top in gone:  # the folder and everything below it
                for p in [p for p in self.dirs if p == top or p.startswith(top + "/")]:
                    del self.dirs[p]
                for p in [p for p in self.files if p.startswith(top + "/")]:
                    del self.files[p]
                    self.file_fids.pop(p, None)
                self.trash.append(top)
            if self.delete_lost:
                raise httpx.ReadTimeout("answer lost")
            if self.delete_data is not None:
                return ok(self.delete_data)
            return ok({"task_id": f"del-{len(self.deletes)}", "finish": True})
        if path == "/open/v1/task/query" and str(body.get("task_id", "")).startswith("del-"):
            self.delete_polls += 1
            if isinstance(self.delete_task_error, Exception):
                raise self.delete_task_error
            if self.delete_task_error is not None:
                return self.delete_task_error
            if self.delete_task_data is not None:
                return ok(self.delete_task_data)
            return ok({"status": self.delete_task_status, "task_title": "删除文件", "task_type": 4})
        if path == "/open/v1/task/query":
            if self.task_error is not None:
                return self.task_error
            self.task_polls += 1
            if self.task_polls % 2:
                return ok({"status": 1})
            data = {"status": 2}
            if not self.no_top_fids:
                data["save_as"] = {"to_pdir_fid": "x", "save_as_top_fids": self.save_tops.get(body.get("task_id"), [])}
            return ok(data)
        return httpx.Response(404, text="not found")


def write_tokens(directory, **overrides) -> TokenStore:
    """The token file as `media-mcp-quark-auth login` leaves it."""
    fields = {"access_token": ACCESS, "refresh_token": REFRESH, "device_id": DEVICE,
              "access_expires_at": now_ms() + 2 * 3600_000, "refresh_expires_at": now_ms() + 30 * 86400_000,
              "grant": "ci-grant-1"}
    fields.update(overrides)
    store = TokenStore(str(directory / "quark-open" / "token.json"))
    store.save(Tokens(**fields))
    return store


def open_auth(store, fake) -> QuarkOpenAuth:
    return QuarkOpenAuth(store, transport=httpx.MockTransport(fake.handler))


def quark_client(store, fake, **kw) -> QuarkClient:
    kw.setdefault("poll_interval", 0)
    kw.setdefault("task_timeout", 5)
    return QuarkClient(open_auth(store, fake), transport=httpx.MockTransport(fake.handler), **kw)


class FakeOpenList:
    """Static-token OpenList. `copy` writes the expected files into the NAS staging dir.

    With `quark` set, the QuarkTV mirror of the save folder (`SAVE_MIRROR`) lists the job folders the fake
    Quark drive holds (the same account); `hide_jobs` = OpenList serves another folder / account."""

    def __init__(self, vs_root: str, *, copy_state: int = 2, write_files: dict | None = None, quark: FakeQuark | None = None):
        self.vs_root = vs_root
        self.share_dir = ""  # host folder served as SHARE_STAGING (M-1026: games); "" = OpenList has no such storage
        self.copy_state = copy_state
        self.write_files = NAS_FILES if write_files is None else write_files
        self.quark = quark
        self.hide_jobs = False
        self.list_fail: set[str] = set()  # paths whose listing answers HTTP 500
        self.late_folder = 0  # that many listings of the save folder still miss the job folder (M-1024)
        self.late_folder_error = False  # ... by answering HTTP 500 instead of listing it without the folder
        self.late_files = 0  # that many listings of a job folder show only its first entry
        self.requests: list[tuple[str, dict]] = []
        self.tasks: list[dict] = []
        self.refreshed: list[str] = []
        self.tasks_fail = False  # task status endpoints answer HTTP 500 (non-JSON)
        self.copy_times_out = False  # /api/fs/copy registers running tasks, then the response is lost
        self.copy_lost_before_enqueue = False  # /api/fs/copy times out before OpenList enqueued anything
        self.copy_refused = False  # /api/fs/copy answers with an error and enqueues nothing
        self.after_task_query = None  # callback(path) run after a task list was answered (OpenList moving on)
        self.task_queries: list[str] = []
        self.copy_proxy_504 = False  # a reverse proxy answers /api/fs/copy with a JSON 504 (OpenList still working)

    def listing(self, path):
        if path == os.path.dirname(SAVE_MIRROR):
            return [{"name": os.path.basename(SAVE_MIRROR), "is_dir": True, "size": 0}]
        if path == SAVE_MIRROR:
            if self.quark is None or self.hide_jobs:
                return []
            return [{"name": os.path.basename(p), "is_dir": True, "size": 0}
                    for p in self.quark.dirs if os.path.dirname(p) == "/media-mcp"]
        if self.quark is not None and path.startswith(SAVE_MIRROR + "/"):  # the mirror of a job folder
            where = "/media-mcp" + path[len(SAVE_MIRROR):]
            return ([{"name": os.path.basename(p), "is_dir": True, "size": 0}
                     for p in sorted(self.quark.dirs) if os.path.dirname(p) == where]
                    + [{"name": os.path.basename(p), "is_dir": False, "size": size}
                       for p, size in sorted(self.quark.files.items()) if os.path.dirname(p) == where])
        return [{"name": "Show", "is_dir": True, "size": 0}, {"name": "a.mkv", "is_dir": False, "size": 100}]

    def handler(self, request: httpx.Request) -> httpx.Response:
        assert request.headers.get("Authorization") == "tok"
        body = json.loads(request.content or b"{}") if request.content else {}
        path = request.url.path
        self.requests.append((path, body))
        if path == "/api/fs/list":
            if body["path"] in self.list_fail:
                return httpx.Response(500, text="upstream error")
            if body.get("refresh"):
                self.refreshed.append(body["path"])
            content = self.listing(body["path"])
            if body["path"] == SAVE_MIRROR and content and self.late_folder > 0:
                self.late_folder -= 1
                if self.late_folder_error:
                    return httpx.Response(500, text="upstream error")
                content = []
            if os.path.dirname(body["path"]) == SAVE_MIRROR and self.late_files > 0:
                self.late_files -= 1
                content = content[:1]
            return httpx.Response(200, json={"code": 200, "message": "success", "data": {"content": content, "total": len(content)}})
        if path == "/api/fs/mkdir" and body["path"].startswith(SHARE_STAGING + "/"):
            if not self.share_dir:
                return httpx.Response(200, json={"code": 500, "message": "storage not found", "data": None})
            os.makedirs(os.path.join(self.share_dir, body["path"][len(SHARE_STAGING) + 1:]), exist_ok=True)
        if path == "/api/fs/mkdir":
            return httpx.Response(200, json={"code": 200, "message": "success", "data": None})
        if path == "/api/fs/copy" and self.copy_times_out:
            job_id = os.path.basename(body["dst_dir"])
            for name in body["names"]:
                self.tasks.append({"id": f"t{len(self.tasks)}", "name": f"copy [/mouse/quark](/media-mcp/{job_id}/{name}) to [/local](/downloading/{job_id})", "state": 1, "error": ""})
            raise httpx.ReadTimeout("response lost")
        if path == "/api/fs/copy" and self.copy_lost_before_enqueue:
            raise httpx.ReadTimeout("no response yet")
        if path == "/api/fs/copy" and self.copy_proxy_504:
            return httpx.Response(504, json={"code": 504, "message": "Gateway Timeout"})
        if path == "/api/fs/copy" and self.copy_refused:
            return httpx.Response(200, json={"code": 403, "message": "file [a.mkv] exists", "data": None})
        if path.startswith("/api/task/copy/") and self.tasks_fail:
            return httpx.Response(500, text="upstream timeout")
        if path == "/api/fs/copy":
            job_id = os.path.basename(body["dst_dir"])
            games = os.path.dirname(body["dst_dir"]) == SHARE_STAGING
            for rel, size in self.write_files.items():
                full = os.path.join(self.share_dir if games else os.path.join(self.vs_root, "downloading"), job_id, rel)
                os.makedirs(os.path.dirname(full), exist_ok=True)
                with open(full, "wb") as f:
                    f.write(b"x" * size)
            for name in body["names"]:
                self.tasks.append(
                    {
                        "id": f"t{len(self.tasks)}",
                        "name": f"copy [/mouse/quark](/media-mcp/{job_id}/{name}) to [/local]({body['dst_dir'][len('/local'):]})",
                        "state": self.copy_state,
                        "error": "failed to get link: https://drive.quark.example/dl?token=abc" if self.copy_state == 7 else "",
                    }
                )
            return httpx.Response(200, json={"code": 200, "message": "success", "data": {"tasks": self.tasks[-len(body["names"]):]}})
        if path in ("/api/task/copy/undone", "/api/task/copy/done"):
            states = (0, 1) if path.endswith("/undone") else (2, 4, 7)
            data = [dict(t) for t in self.tasks if t["state"] in states]
            self.task_queries.append(path.rsplit("/", 1)[-1])
            if self.after_task_query is not None:
                self.after_task_query(path)
            return httpx.Response(200, json={"code": 200, "message": "success", "data": data})
        return httpx.Response(404)
