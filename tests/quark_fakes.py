"""Stub Quark web API + OpenList (fs + admin storage API) for the M-865 / M-936 tests. No real account,
no network."""

from __future__ import annotations

import json
import os
from urllib.parse import parse_qs

import httpx

from media_mcp.quark_cookie import OpenListQuarkCookie

COOKIE = "__puus=ci-secret-puus-value-0001; __pus=ci-secret-pus-value-0002"
ADMIN_TOKEN = "ci-secret-admin-token-0003"
# every value that must never show up in outputs, job files, errors or logs
SECRETS = ("ci-secret-puus-value-0001", "ci-secret-pus-value-0002", ADMIN_TOKEN)
QUARK_MOUNT = "/mouse/quark"
STOKEN = "st-ci-0001"

SHARE_ROOT = [
    {"fid": "f-dir", "file_name": "Show", "dir": True, "size": 0, "share_fid_token": "t-dir"},
    {"fid": "f-a", "file_name": "a.mkv", "dir": False, "size": 100, "share_fid_token": "t-a"},
]
SHARE_SUB = {"f-dir": [{"fid": "f-b", "file_name": "b.mkv", "dir": False, "size": 50, "share_fid_token": "t-b"}]}
# what lands on the NAS after the copy: relative path -> size
NAS_FILES = {"a.mkv": 100, "Show/b.mkv": 50}


def ok(data, **extra):
    return httpx.Response(200, json={"status": 200, "code": 0, "message": "ok", "data": data, **extra})


def err(status, code, message):
    return httpx.Response(200, json={"status": status, "code": code, "message": message, "data": None})


class FakeQuark:
    def __init__(self):
        self.requests: list[httpx.Request] = []
        self.dirs: dict[str, str] = {}
        self.saves: list[dict] = []
        self.task_polls = 0
        self.passcode = ""  # required passcode for the share, if any
        self.save_error = None  # httpx.Response returned by /save when set
        self.token_error = None
        self.list_error = None  # httpx.Response (or exception) for /file/sort when set
        self.task_error = None  # httpx.Response for /task when set
        self.echo_cookie = False

    def _children(self, pdir_fid):
        parent = "/" if pdir_fid == "0" else next((p for p, f in self.dirs.items() if f == pdir_fid), None)
        assert parent is not None, pdir_fid
        return [
            {"fid": fid, "file_name": os.path.basename(p), "dir": True, "size": 0}
            for p, fid in self.dirs.items()
            if os.path.dirname(p) == parent
        ]

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path = request.url.path
        q = parse_qs(request.url.query.decode())
        body = json.loads(request.content or b"{}") if request.method == "POST" else {}
        if request.headers.get("Cookie") != COOKIE:
            if path == "/account/info":
                return httpx.Response(200, json={"success": False, "code": "AUTH_ERROR", "data": None})
            msg = "require login [guest]" + (f" {request.headers.get('Cookie')}" if self.echo_cookie else "")
            return err(401, 31001, msg)
        if path == "/account/info":
            return httpx.Response(200, json={"success": True, "code": "OK", "data": {"nickname": "someone"}})
        if path == "/1/clouddrive/member":
            return ok({"total_capacity": 1000, "use_capacity": 400})
        if path == "/1/clouddrive/share/sharepage/token":
            if self.token_error is not None:
                return self.token_error
            if body.get("pwd_id") != "abc123":
                return err(404, 41006, "分享地址已失效")
            if body.get("passcode", "") != self.passcode:
                return err(400, 41008, "提取码错误")
            return ok({"stoken": STOKEN})
        if path == "/1/clouddrive/share/sharepage/detail":
            assert q["stoken"] == [STOKEN]
            items = SHARE_ROOT if q["pdir_fid"] == ["0"] else SHARE_SUB.get(q["pdir_fid"][0], [])
            page = int(q["_page"][0])
            data = items if page == 1 else []
            return ok({"list": data}, metadata={"_total": len(items)})
        if path == "/1/clouddrive/file/sort":
            if isinstance(self.list_error, Exception):
                raise self.list_error
            if self.list_error is not None:
                return self.list_error
            items = self._children(q["pdir_fid"][0])
            size = int(q["_size"][0])
            page = int(q["_page"][0])
            return ok({"list": items[(page - 1) * size : page * size]}, metadata={"_total": len(items)})
        if path == "/1/clouddrive/file":
            # creates missing parents, like the real dir_path mkdir
            parts = [p for p in body["dir_path"].split("/") if p]
            for i in range(1, len(parts) + 1):
                sub = "/" + "/".join(parts[:i])
                self.dirs.setdefault(sub, f"d-{len(self.dirs) + 1}")
            return ok({"fid": self.dirs[body["dir_path"]]})
        if path == "/1/clouddrive/share/sharepage/save":
            if self.save_error is not None:
                return self.save_error
            self.saves.append(body)
            return ok({"task_id": f"task-{len(self.saves)}"})
        if path == "/1/clouddrive/task":
            if self.task_error is not None:
                return self.task_error
            self.task_polls += 1
            return ok({"status": 2 if self.task_polls % 2 == 0 else 1, "save_as": {"save_as_top_fids": ["x"]}})
        return httpx.Response(404, text="not found")


class FakeOpenList:
    """Static-token OpenList. `copy` writes the expected files into the NAS staging dir."""

    def __init__(self, vs_root: str, *, copy_state: int = 2, write_files: dict | None = None):
        self.vs_root = vs_root
        self.copy_state = copy_state
        self.write_files = NAS_FILES if write_files is None else write_files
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

    def handler(self, request: httpx.Request) -> httpx.Response:
        assert request.headers.get("Authorization") == "tok"
        body = json.loads(request.content or b"{}") if request.content else {}
        path = request.url.path
        self.requests.append((path, body))
        if path == "/api/fs/list":
            if body.get("refresh"):
                self.refreshed.append(body["path"])
            content = [{"name": "Show", "is_dir": True, "size": 0}, {"name": "a.mkv", "is_dir": False, "size": 100}]
            return httpx.Response(200, json={"code": 200, "message": "success", "data": {"content": content, "total": 2}})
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
            for rel, size in self.write_files.items():
                full = os.path.join(self.vs_root, "downloading", job_id, rel)
                os.makedirs(os.path.dirname(full), exist_ok=True)
                with open(full, "wb") as f:
                    f.write(b"x" * size)
            for name in body["names"]:
                self.tasks.append(
                    {
                        "id": f"t{len(self.tasks)}",
                        "name": f"copy [/mouse/quark](/media-mcp/{job_id}/{name}) to [/local](/downloading/{job_id})",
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


class FakeOpenListAdmin:
    """OpenList v4.2.10 admin storage API (`/api/admin/storage/list|get`), static admin token.

    `cookie` is the cookie currently stored in the Quark storage (the Owner logs in again in OpenList =
    the test assigns a new value). Answers like the real server: HTTP 200 + {code, message, data}."""

    def __init__(self):
        self.cookie = COOKIE
        self.driver = "Quark"
        self.disabled = False
        self.mount = QUARK_MOUNT
        self.quark_id = 3
        self.present = True
        self.down: Exception | None = None  # raised for every request (OpenList unreachable)
        self.proxy_status: int | None = None  # a reverse proxy answers instead of OpenList
        # storage/list rows are a snapshot taken before OpenList refreshes details: the driver may write a
        # renewed __puus to the database meanwhile, so the list can carry an older cookie than storage/get
        self.list_cookie: str | None = None
        self.get_db_error = False  # storage/get fails inside OpenList (code 500, not "record not found")
        self.requests: list[httpx.Request] = []
        self.extra = [  # other storages, listed before the Quark one
            {"id": 1, "mount_path": "/local", "driver": "Local", "disabled": False,
             "addition": json.dumps({"root_folder_path": "/video-station"})},
            {"id": 2, "mount_path": "/mouse/quarktv", "driver": "QuarkTV", "disabled": False,
             "addition": json.dumps({"refresh_token": "tv-refresh", "device_id": "d"})},
        ]

    def storages(self, cookie=None):
        out = list(self.extra)
        if self.present:
            addition = {"cookie": self.cookie if cookie is None else cookie, "root_folder_id": "0", "order_by": "none"}
            if self.driver == "QuarkTV":
                addition = {"refresh_token": "tv-refresh", "device_id": "d"}
            out.append({"id": self.quark_id, "mount_path": self.mount, "driver": self.driver, "status": "work",
                        "disabled": self.disabled, "addition": json.dumps(addition), "remark": ""})
        return out

    @staticmethod
    def answer(code, message="success", data=None):
        return httpx.Response(200, json={"code": code, "message": message, "data": data})

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.down is not None:
            raise self.down
        if self.proxy_status is not None:
            return httpx.Response(self.proxy_status, text="bad gateway")
        token = request.headers.get("Authorization", "")
        if token != ADMIN_TOKEN:
            # echo the token back like a careless server would: it must still not reach any error
            if token.startswith("user-jwt"):
                return self.answer(403, "You are not an admin " + token)
            return self.answer(401, "token is invalid " + token)
        q = parse_qs(request.url.query.decode())
        if request.url.path == "/api/admin/storage/list":
            page, per = int(q["page"][0]), int(q["per_page"][0])
            items = self.storages(self.list_cookie)
            return self.answer(200, data={"content": items[(page - 1) * per : page * per], "total": len(items)})
        if request.url.path == "/api/admin/storage/get":
            if self.get_db_error:  # the message echoes request data: it must never be shown
                return self.answer(500, "database is locked " + token)
            sid = int(q["id"][0])
            for item in self.storages():
                if item["id"] == sid:
                    return self.answer(200, data=item)
            return self.answer(500, "record not found")
        return httpx.Response(404, text="404 page not found")


def write_token(directory, token=ADMIN_TOKEN):
    """The admin token file as mounted from the Secret."""
    path = directory / "openlist-admin-token"
    path.write_text(token + "\n")
    return path


def openlist_cookies(admin, token_file, **kw):
    """The production cookie source, wired to the fake OpenList admin API."""
    kw.setdefault("mount_path", QUARK_MOUNT)
    kw.setdefault("save_dir", QUARK_MOUNT + "/media-mcp")
    return OpenListQuarkCookie("http://ol", token_file=str(token_file), transport=httpx.MockTransport(admin.handler), **kw)
