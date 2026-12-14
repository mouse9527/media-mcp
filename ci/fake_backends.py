"""Fake aria2 / OpenList / Jellyfin on one port, for the image smoke test (CI only).

Each backend checks the credential the real one would: OpenList requires the JWT from its own
login, Jellyfin requires the MediaBrowser token, aria2 has no secret (matches S0).
"""

import json
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

OL_USER, OL_PASS, OL_JWT = "media-mcp", "ci-openlist-pw", "ci-openlist-jwt"
JF_KEY = "ci-jellyfin-key"
JF_ID = "0123456789abcdef0123456789abcdef"


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        sys.stderr.write("fake: " + fmt % args + "\n")

    def _send(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n) or b"{}")

    def do_POST(self):
        path = urlparse(self.path).path
        body = self._body()
        if path == "/jsonrpc":
            if any(str(p).startswith("token:") for p in body.get("params", [])):
                return self._send(200, {"id": body["id"], "error": {"code": 1, "message": "unexpected token"}})
            result = {
                "aria2.tellActive": [
                    {"gid": "g1", "status": "active", "totalLength": "200", "completedLength": "50",
                     "downloadSpeed": "10", "files": [{"path": "/video-station/downloading/j/smoke.mkv"}]}
                ],
                "aria2.tellWaiting": [],
                "aria2.tellStopped": [],
            }.get(body.get("method"))
            if result is None:
                return self._send(200, {"id": body["id"], "error": {"code": 1, "message": "method not allowed in fake"}})
            return self._send(200, {"jsonrpc": "2.0", "id": body["id"], "result": result})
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
        if url.path == "/Items":
            if f'Token="{JF_KEY}"' not in self.headers.get("Authorization", ""):
                return self._send(401, {})
            item = {"Id": JF_ID, "Name": "Smoke Test Movie", "Type": "Movie", "ProductionYear": 2026,
                    "Path": "/media/videostation/Movie/Smoke Test Movie (2026)/Smoke Test Movie (2026).mkv"}
            return self._send(200, {"Items": [item], "TotalRecordCount": 1})
        self._send(404, {"error": "not found"})


if __name__ == "__main__":
    ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1])), Handler).serve_forever()
