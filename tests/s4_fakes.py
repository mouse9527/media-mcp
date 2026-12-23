"""Stateful fakes for the M-864 pipeline tests: aria2 JSON-RPC, Jellyfin, an HTTP source, NAS free space."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx

from media_mcp.guards import torrent_info_hash
from media_mcp.search import info_hash_from_magnet
from media_mcp.storage import Storage

JF_VS = "/media/videostation"
LIB_IDS = {"Movie": "a" * 32, "TV": "b" * 32, "Anime": "c" * 32}


class FakeStorage(Storage):
    """Real file operations on tmp dirs, but a configurable volume size / free space."""

    def __init__(self, roots: dict[str, str], *, total: int = 10**13, free: int = 10**12) -> None:
        super().__init__(roots)
        self.total = total
        self.free = free

    def free_space(self, root: str) -> dict[str, Any]:
        self._root_real(root)
        return {"root": root, "total_bytes": self.total, "free_bytes": self.free, "used_bytes": self.total - self.free}


class FakeAria2:
    """aria2 with tasks that finish after `complete_after` polls and write their files to the mapped host dir.

    addUri (magnet) -> metadata task -> followed download (paused, files from `files`); addTorrent ->
    paused download (same). Like aria2 1.37, a paused torrent reports totalLength 0 (the file list has
    the lengths); addMetalink -> one download of the metalink file. Like real
    aria2 with a Metalink size, a direct link whose real size (`http_actual`) differs from the declared
    one fails with "size mismatch" before writing, unless `enforce_size` is off (to test media-mcp's own
    checks). Every add honours `pause`."""

    def __init__(self, host_roots: dict[str, str]) -> None:
        self.host_roots = host_roots  # aria2 path prefix -> host path
        self.tasks: dict[str, dict[str, Any]] = {}
        self.calls: list[tuple[str, list[Any]]] = []
        self.dir_override: str | None = None
        self.files: list[tuple[str, int]] = [("movie.mkv", 1000)]
        self.torrent_name = "Torrent Name"
        self.complete_after = 1
        self.fail_add = False  # add calls answer an error and take nothing
        self.lost_response = False  # add calls take the task but the answer is lost (HTTP 502)
        self.broken_listing = False  # tellActive / tellWaiting / tellStopped fail
        self.http_actual: int | None = None  # real size behind a direct link (default: as declared)
        self.enforce_size = True
        self.broken_after_remove = False  # tellStatus answers garbage after forceRemove (RPC trouble)
        self.removed_any = False
        # BitTorrent tasks report `infoHash` like aria2 (from the magnet / the .torrent); set to fake another torrent
        self.info_hash_override: str | None = None
        self._n = 0

    def methods(self) -> list[str]:
        return [m for m, _ in self.calls]

    def params(self, method: str) -> list[list[Any]]:
        return [p for m, p in self.calls if m == method]

    def host_path(self, aria2_dir: str) -> str:
        for prefix, host in self.host_roots.items():
            if aria2_dir == prefix or aria2_dir.startswith(prefix + "/"):
                return host + aria2_dir[len(prefix):]
        raise AssertionError(f"unmapped aria2 dir {aria2_dir}")

    def _new(self, **task: Any) -> str:
        self._n += 1
        gid = f"{self._n:016x}"
        self.tasks[gid] = {"gid": gid, "polls": 0, **task}
        return gid

    def _write_files(self, task: dict[str, Any]) -> list[dict[str, Any]]:
        out = []
        base = self.host_path(task["dir"])
        for rel, size in task["plan"]:
            path = os.path.join(base, rel)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "wb") as f:
                f.write(b"x" * size)
            out.append({"path": f"{task['dir']}/{rel}", "length": str(size), "selected": "true"})
        return out

    def _bt_download(self, dir: str, status: str, info_hash: str = "") -> str:
        return self._new(kind="download", status=status, dir=dir, total=sum(s for _, s in self.files),
                         bt_name=self.torrent_name, plan=list(self.files),
                         info_hash=self.info_hash_override or info_hash)

    def _status(self, task: dict[str, Any]) -> dict[str, Any]:
        task["polls"] += 1
        if task["kind"] == "metadata" and task["status"] == "active":
            task["status"] = "complete"
            task["followedBy"] = [self._bt_download(task["dir"], "paused", task.get("info_hash", ""))]
        elif task["kind"] == "download" and task["status"] == "active":
            if task.get("declared") is not None and self.enforce_size and task["real"] != task["declared"]:
                task["status"] = "error"  # aria2 checks the response length against the Metalink size
                task["errorCode"] = "8"
                task["errorMessage"] = f"Size mismatch Expected:{task['declared']} Actual:{task['real']}"
            elif task["polls"] >= self.complete_after:
                task["status"] = "complete"
                task["files_out"] = self._write_files(task)
        total = task.get("total", 0)
        if task.get("bt_name") and task["status"] == "paused":
            total = 0  # aria2 knows a paused torrent's size only from its file list
        st: dict[str, Any] = {
            "gid": task["gid"],
            "status": task["status"],
            "dir": task["dir"],
            "totalLength": str(total),
            "completedLength": str(total if task["status"] == "complete" else 0),
            "downloadSpeed": "0",
            "files": task.get("files_out") or [
                {"path": f"{task['dir']}/{rel}", "length": str(size), "selected": "true"} for rel, size in task.get("plan", [])
            ],
        }
        for key in ("followedBy", "errorCode", "errorMessage"):
            if task.get(key):
                st[key] = task[key]
        if task.get("bt_name"):
            st["bittorrent"] = {"info": {"name": task["bt_name"]}}
        if task.get("info_hash"):
            st["infoHash"] = task["info_hash"]
        return st

    def handler(self, request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        method, params = body["method"], body.get("params", [])
        self.calls.append((method, params))

        def ok(result: Any) -> httpx.Response:
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

        def err(msg: str) -> httpx.Response:
            return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "error": {"code": 1, "message": msg}})

        if method in ("aria2.addUri", "aria2.addTorrent", "aria2.addMetalink"):
            if self.fail_add:
                return err(f"{method} failed")
            opts = params[-1]
            status = "paused" if opts.get("pause") == "true" else "active"
            d = self.dir_override or opts["dir"]
            if method == "aria2.addUri":
                assert params[0][0].startswith("magnet:"), "direct links go in as a Metalink"
                result: Any = self._new(kind="metadata", status=status, dir=d, uri=params[0][0], opts=opts,
                                        info_hash=info_hash_from_magnet(params[0][0]))
            elif method == "aria2.addTorrent":
                try:
                    info_hash = torrent_info_hash(base64.b64decode(params[0]))
                except Exception:
                    info_hash = ""
                result = self._bt_download(d, status, info_hash)
            else:
                xml = base64.b64decode(params[0]).decode()
                name = re.search(r'<file name="([^"]+)"', xml).group(1)
                declared = int(re.search(r"<size>(\d+)</size>", xml).group(1))
                real = self.http_actual if self.http_actual is not None else declared
                total = declared if self.enforce_size else real
                result = [self._new(kind="download", status=status, dir=d, total=total, declared=declared, real=real,
                                    plan=[(name, real)], metalink=xml, opts=opts)]
            if self.lost_response:
                return httpx.Response(502, text="bad gateway")
            return ok(result)
        if method in ("aria2.tellActive", "aria2.tellWaiting", "aria2.tellStopped"):
            if self.broken_listing:
                return httpx.Response(502, text="bad gateway")
            want = {"aria2.tellActive": ("active",), "aria2.tellWaiting": ("waiting", "paused"),
                    "aria2.tellStopped": ("complete", "error", "removed")}[method]
            return ok([{"gid": t["gid"], "status": t["status"], "dir": t["dir"]} for t in self.tasks.values()
                       if t["status"] in want])
        gid = params[0] if params else ""
        task = self.tasks.get(gid)
        if task is None:
            return err(f"GID {gid} is not found")
        if method == "aria2.tellStatus" and self.broken_after_remove and self.removed_any:
            return httpx.Response(502, text="bad gateway")
        if method == "aria2.tellStatus":
            return ok(self._status(task))
        if method == "aria2.getOption":
            return ok({"dir": task["dir"]})
        if method == "aria2.changeOption":
            return ok("OK")
        if method == "aria2.unpause":
            if task["status"] != "paused":
                return err(f"GID#{gid} cannot be unpaused now")
            task["status"] = "active"
            return ok(gid)
        if method == "aria2.pause":
            task["status"] = "paused"
            return ok(gid)
        if method == "aria2.forceRemove":
            self.removed_any = True
            if task["status"] in ("complete", "error", "removed"):
                return err(f"Active Download not found for GID#{gid}")
            task["status"] = "removed"
            return ok(gid)
        return err(f"unexpected method {method}")

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handler)


class FakeSource:
    """HTTP source answering HEAD with a Content-Length (or not); `bodies` are served whole (.torrent files)."""

    def __init__(self) -> None:
        self.sizes: dict[str, int | None] = {}
        self.bodies: dict[str, bytes] = {}
        self.requests: list[httpx.Request] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        key = str(request.url).split("?")[0]
        if key in self.bodies:
            return httpx.Response(200, content=self.bodies[key])
        size = self.sizes.get(key)
        if request.url.host == "redirect.example.org":
            return httpx.Response(302, headers={"location": "http://127.0.0.1/secret"})
        if request.url.host == "hop.example.org":
            return httpx.Response(302, headers={"location": "https://media.example.org/files/bbb.mkv?sig=final"})
        if size is None:
            return httpx.Response(200, headers={"content-type": "text/html"})
        if request.method == "HEAD":
            return httpx.Response(200, headers={"content-length": str(size)})
        return httpx.Response(206, headers={"content-range": f"bytes 0-0/{size}"}, content=b"x")

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handler)


class FakeJellyfin:
    """Libraries Movie / TV / Anime; after a refresh, items mirror the files under the host VideoStation dir."""

    def __init__(self, vs_host: str) -> None:
        self.vs_host = vs_host
        self.refreshed: list[str] = []
        self.identify = True
        self.merge_versions = False  # several files of one episode are one item, under the Path of the last one
        self.not_scanned: set[str] = set()  # file names Jellyfin does not know (yet)
        self.old: set[str] = set()  # file names of items too old for the "newest items" listing
        self.numbered: dict[str, tuple[int, int]] = {}  # file name -> season, episode Jellyfin knows although the name does not say
        self.unread: set[str] = set()  # file names Jellyfin lists already without having read season / episode
        self.measured: dict[str, tuple[int, int]] = {}  # file name -> width, height of its video stream
        self.seconds: dict[str, int] = {}  # file name -> duration
        self.stale: dict[str, int] = {}  # file name -> the size Jellyfin still knows of the file that was there before
        self.ghosts: set[str] = set()  # paths below VideoStation Jellyfin lists although the file is gone

    def _merged(self, items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        groups: dict[Any, list[dict[str, Any]]] = {}
        for item in items:
            key = (item["SeriesName"], item["ParentIndexNumber"], item["IndexNumber"]) if self.merge_versions else item["Path"]
            groups.setdefault(key, []).append(item)
        out = []
        for group in groups.values():
            group.sort(key=lambda i: i["Path"])
            out.append({**group[-1], "MediaSources": [self._source(i["Path"]) for i in group]})
        return out

    def _source(self, path: str) -> dict[str, Any]:
        name, host = os.path.basename(path), os.path.join(self.vs_host, path.removeprefix(f"{JF_VS}/"))
        size = self.measured.get(name)
        streams = [{"Type": "Audio"}, {"Type": "Video", "Width": size[0], "Height": size[1]}] if size else []
        out = {"Path": path, "MediaStreams": streams, "Size": self.stale.get(name, os.path.getsize(host) if os.path.exists(host) else 0)}
        return {**out, "RunTimeTicks": self.seconds[name] * 10_000_000} if name in self.seconds else out

    @staticmethod
    def _answer(items: list[dict[str, Any]], fields: str) -> httpx.Response:
        if "MediaSources" not in fields.split(","):
            items = [{k: v for k, v in i.items() if k != "MediaSources"} for i in items]
        return httpx.Response(200, json={"Items": items, "TotalRecordCount": len(items)})

    def _items(self, library: str) -> list[dict[str, Any]]:
        items = []
        base = os.path.join(self.vs_host, library)
        ghosts = [(os.path.join(self.vs_host, os.path.dirname(g)), [], [os.path.basename(g)]) for g in self.ghosts if g.startswith(library)]
        for dirpath, _, files in [*os.walk(base), *ghosts]:
            for name in files:
                if not name.endswith((".mkv", ".mp4")) or name in self.not_scanned:
                    continue
                rel = os.path.relpath(os.path.join(dirpath, name), self.vs_host)
                path = f"{JF_VS}/{rel}"
                top = rel.split("/")[1]
                tmdb = re.search(r"\[tmdbid-(\d+)\]", top)
                ids = {"Tmdb": tmdb.group(1)} if (tmdb and self.identify) else {}
                if library == "Movie":
                    items.append({"Id": "1" * 32, "Name": top, "Type": "Movie", "Path": path, "ProviderIds": ids})
                else:
                    m = re.search(r"S(\d+)E(\d+)", name)
                    season, episode = self.numbered.get(name) or ((int(m.group(1)), int(m.group(2))) if m else (None, None))
                    if name in self.unread:
                        season = episode = None
                    items.append({"Id": hashlib.md5(path.encode()).hexdigest(), "Name": name, "Type": "Episode", "Path": path, "SeriesId": "3" * 32,
                                  "SeriesName": top, "ParentIndexNumber": season, "IndexNumber": episode,
                                  "_series_ids": ids})
        return items if library == "Movie" else self._merged(items)

    def _known_episodes(self) -> list[dict[str, Any]]:
        return [i for lib in ("TV", "Anime") if LIB_IDS[lib] in self.refreshed for i in self._items(lib)]

    def handler(self, request: httpx.Request) -> httpx.Response:
        url = urlsplit(str(request.url))
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        if url.path == "/Library/VirtualFolders":
            return httpx.Response(200, json=[
                {"Name": name, "ItemId": LIB_IDS[lib], "Locations": [f"{JF_VS}/{lib}"]}
                for name, lib in (("电影", "Movie"), ("剧集", "TV"), ("动漫", "Anime"))
            ])
        m = re.match(r"^/Items/([0-9a-f]{32})/Refresh$", url.path)
        if m and request.method == "POST":
            self.refreshed.append(m.group(1))
            return httpx.Response(204)
        if url.path == "/Library/Refresh" and request.method == "POST":
            self.refreshed.append("all")
            return httpx.Response(204)
        if url.path == "/Items" and q.get("ParentId") == "3" * 32:
            return self._answer(self._known_episodes(), q["Fields"])
        if url.path == "/Items" and "ParentId" in q:
            lib = {v: k for k, v in LIB_IDS.items()}[q["ParentId"]]
            if q["IncludeItemTypes"] == "Series":
                return self._answer([{"Id": "3" * 32, "Type": "Series", "Path": f"{JF_VS}/{lib}/{d}"}
                                     for d in sorted(os.listdir(os.path.join(self.vs_host, lib)))], q["Fields"])
            items = self._items(lib) if q["ParentId"] in self.refreshed else []
            return self._answer([i for i in items if os.path.basename(i["Path"]) not in self.old], q["Fields"])
        if url.path == "/Items" and q.get("ids") == "3" * 32:
            eps = self._items("TV") + self._items("Anime")
            ids = eps[0]["_series_ids"] if eps else {}
            return httpx.Response(200, json={"Items": [{"Id": "3" * 32, "Name": "Series", "Type": "Series", "ProviderIds": ids}]})
        if url.path == "/Items" and "ids" in q:
            return self._answer([i for i in self._known_episodes() if i["Id"] in q["ids"].split(",")], q["Fields"])
        return httpx.Response(404)

    def transport(self) -> httpx.MockTransport:
        return httpx.MockTransport(self.handler)
