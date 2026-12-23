"""Fake aria2 / OpenList / Jellyfin on one port, for the image smoke test (CI only).

Each backend checks the credential the real one would: OpenList requires the JWT from its own
login, Jellyfin requires the MediaBrowser token, aria2 has no secret (matches S0).

aria2 is stateful for the M-864 task tools: magnet links (added paused, then unpaused) go metadata ->
followed download (paused, size from the magnet's `xl`) -> unpause -> complete, writing a file named after `dn` into the
requested `dir` (mapped to the host work dir). Jellyfin lists the files under the host VideoStation
dir as library items once a library refresh was requested.

Usage: fake_backends.py <port> <work dir>   (work dir holds vs/ and share/, mounted into the container)
"""

import hashlib
import json
import os
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

OL_USER, OL_PASS, OL_JWT = "media-mcp", "ci-openlist-pw", "ci-openlist-jwt"
JF_KEY = "ci-jellyfin-key"
JF_ID = "0123456789abcdef0123456789abcdef"
JF_VS = "/media/videostation"
LIBS = {"Movie": "a" * 32, "TV": "b" * 32, "Anime": "c" * 32}

WORK = sys.argv[2] if len(sys.argv) > 2 else "/tmp/media-mcp-smoke"
ROOTS = {"/video-station": os.path.join(WORK, "vs"), "/share": os.path.join(WORK, "share")}
LOCK = threading.Lock()
TASKS = {}
REFRESHED = set()
COUNTER = [0]


def host_path(aria2_dir):
    for prefix, host in ROOTS.items():
        if aria2_dir == prefix or aria2_dir.startswith(prefix + "/"):
            return host + aria2_dir[len(prefix):]
    raise ValueError(f"unmapped dir {aria2_dir}")


def new_task(**task):
    COUNTER[0] += 1
    gid = f"{COUNTER[0]:016x}"
    TASKS[gid] = {"gid": gid, **task}
    return gid


def status_of(task):
    if task["kind"] == "metadata" and task["status"] == "active":
        task["status"] = "complete"
        task["followedBy"] = [new_task(kind="download", status="paused", dir=task["dir"], size=task["size"], name=task["name"])]
    elif task["kind"] == "download" and task["status"] == "active":
        target = os.path.join(host_path(task["dir"]), task["name"])
        with open(target, "wb") as f:
            f.write(b"\0" * task["size"])
        task["status"] = "complete"
        task["files"] = [{"path": f"{task['dir']}/{task['name']}", "length": str(task["size"]), "selected": "true"}]
    planned = [{"path": f"{task['dir']}/{task['name']}", "length": str(task.get("size", 0)), "selected": "true"}]
    out = {"gid": task["gid"], "status": task["status"], "dir": task["dir"], "totalLength": str(task.get("size", 0)),
           "completedLength": str(task.get("size", 0) if task["status"] == "complete" else 0), "downloadSpeed": "0",
           "files": task.get("files") or (planned if task["kind"] == "download" else [])}
    if task.get("followedBy"):
        out["followedBy"] = task["followedBy"]
    if task["kind"] == "download":
        out["bittorrent"] = {"info": {"name": task["name"]}}
    return out


def library_items(lib, types):
    items = []
    base = os.path.join(ROOTS["/video-station"], lib)
    for dirpath, _, files in os.walk(base):
        for name in files:
            if not name.endswith((".mkv", ".mp4")):
                continue
            rel = os.path.relpath(os.path.join(dirpath, name), ROOTS["/video-station"])
            top = rel.split("/")[1]
            tmdb = re.search(r"\[tmdbid-(\d+)\]", top)
            items.append({"Id": "1" * 32, "Name": top, "Type": types, "Path": f"{JF_VS}/{rel}",
                          "ProviderIds": {"Tmdb": tmdb.group(1)} if tmdb else {}})
    return items


def tv_series():
    """{id: series item} and {id: episode item} of what lies in TV, scanned long ago (M-1050)."""
    series, episodes = {}, {}
    for item in library_items("TV", "Episode"):
        folder, name = item["Path"].split("/TV/", 1)[1].split("/", 1)[0], os.path.basename(item["Path"])
        sid, m = hashlib.md5(folder.encode()).hexdigest(), re.search(r"S(\d+)E(\d+)", name)
        series[sid] = {"Id": sid, "Name": folder, "Type": "Series", "Path": f"{JF_VS}/TV/{folder}"}
        eid = hashlib.md5(item["Path"].encode()).hexdigest()
        episodes[eid] = {**item, "Id": eid, "SeriesId": sid,
                         **({"ParentIndexNumber": int(m.group(1)), "IndexNumber": int(m.group(2))} if m else {})}
    return series, episodes


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        sys.stderr.write("fake: " + fmt % args + "\n")

    def _send(self, code, body=None):
        data = json.dumps(body).encode() if body is not None else b""
        self.send_response(code)
        if body is not None:
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n) or b"{}")

    def _aria2(self, body):
        params = body.get("params", [])
        if any(str(p).startswith("token:") for p in params):
            return {"id": body["id"], "error": {"code": 1, "message": "unexpected token"}}
        method = body.get("method")
        static = {
            "aria2.tellActive": [
                {"gid": "g1", "status": "active", "totalLength": "200", "completedLength": "50",
                 "downloadSpeed": "10", "files": [{"path": "/video-station/downloading/j/smoke.mkv"}]}
            ],
            "aria2.tellWaiting": [],
            "aria2.tellStopped": [],
        }
        if method in static:
            return {"jsonrpc": "2.0", "id": body["id"], "result": static[method]}
        with LOCK:
            if method == "aria2.addUri":
                uri, opts = params[0][0], params[1]
                if not opts.get("dir", "").startswith(("/video-station/", "/share/")):
                    return {"id": body["id"], "error": {"code": 1, "message": "dir outside the mounted volumes"}}
                q = parse_qs(uri[len("magnet:?"):]) if uri.startswith("magnet:") else {}
                gid = new_task(kind="metadata" if q else "download", status="paused" if opts.get("pause") == "true" else "active",
                               dir=opts["dir"],
                               size=int(q.get("xl", ["100"])[0]), name=q.get("dn", ["file.bin"])[0])
                return {"jsonrpc": "2.0", "id": body["id"], "result": gid}
            task = TASKS.get(params[0] if params else "")
            if task is None:
                return {"id": body["id"], "error": {"code": 1, "message": "GID not found"}}
            if method == "aria2.tellStatus":
                result = status_of(task)
            elif method == "aria2.getOption":
                result = {"dir": task["dir"]}
            elif method == "aria2.changeOption":
                result = "OK"
            elif method == "aria2.unpause":
                task["status"] = "active"
                result = task["gid"]
            elif method == "aria2.pause":
                task["status"] = "paused"
                result = task["gid"]
            elif method == "aria2.forceRemove":
                task["status"] = "removed"
                result = task["gid"]
            else:
                return {"id": body["id"], "error": {"code": 1, "message": "method not allowed in fake"}}
        return {"jsonrpc": "2.0", "id": body["id"], "result": result}

    def do_POST(self):
        url = urlparse(self.path)
        path = url.path
        if path.startswith("/Items/") or path == "/Library/Refresh":
            if f'Token="{JF_KEY}"' not in self.headers.get("Authorization", ""):
                return self._send(401, {})
            m = re.match(r"^/Items/([0-9a-f]{32})/Refresh$", path)
            REFRESHED.add(m.group(1) if m else "all")
            return self._send(204)
        body = self._body()
        if path == "/jsonrpc":
            return self._send(200, self._aria2(body))
        if path == "/api/auth/login":
            if body == {"username": OL_USER, "password": OL_PASS}:
                return self._send(200, {"code": 200, "message": "success", "data": {"token": OL_JWT}})
            return self._send(200, {"code": 400, "message": "password is incorrect"})
        if path.startswith("/api/fs/"):
            if self.headers.get("Authorization") != OL_JWT:
                return self._send(200, {"code": 401, "message": "unauthorized"})
            if path == "/api/fs/list":
                return self._send(200, {"code": 200, "message": "success", "data": {
                    "content": [{"name": "quark", "is_dir": True, "size": 0}], "total": 1, "provider": "unknown"}})
            if path == "/api/fs/search":
                return self._send(200, {"code": 200, "message": "success", "data": {
                    "content": [{"parent": "/mouse/quark", "name": "smoke.mkv", "is_dir": False, "size": 1}], "total": 1}})
        self._send(404, {"error": "not found"})

    def do_GET(self):
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        if url.path in ("/Items", "/Library/VirtualFolders"):
            if f'Token="{JF_KEY}"' not in self.headers.get("Authorization", ""):
                return self._send(401, {})
        if url.path == "/Library/VirtualFolders":
            return self._send(200, [{"Name": n, "ItemId": LIBS[lib], "Locations": [f"{JF_VS}/{lib}"]}
                                    for n, lib in (("电影", "Movie"), ("剧集", "TV"), ("动漫", "Anime"))])
        if url.path == "/Items":
            series, episodes = tv_series()
            items = None
            if q.get("IncludeItemTypes") == "Series" and q.get("ParentId") == LIBS["TV"]:
                items = list(series.values())
            elif q.get("ParentId") in series:
                items = [e for e in episodes.values() if e["SeriesId"] == q["ParentId"]]
            elif set(q.get("ids", "").split(",")) & set(episodes):
                items = [episodes[i] for i in q["ids"].split(",") if i in episodes]
            if items is not None:
                return self._send(200, {"Items": items, "TotalRecordCount": len(items)})
        if url.path == "/Items" and "ParentId" in q:
            lib = {v: k for k, v in LIBS.items()}.get(q["ParentId"])
            items = library_items(lib, q.get("IncludeItemTypes", "Movie")) if lib and q["ParentId"] in REFRESHED else []
            return self._send(200, {"Items": items, "TotalRecordCount": len(items)})
        if url.path == "/Items":
            item = {"Id": JF_ID, "Name": "Smoke Test Movie", "Type": "Movie", "ProductionYear": 2026,
                    "Path": "/media/videostation/Movie/Smoke Test Movie (2026)/Smoke Test Movie (2026).mkv"}
            return self._send(200, {"Items": [item], "TotalRecordCount": 1})
        self._send(404, {"error": "not found"})


if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
