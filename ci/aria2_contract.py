"""Contract test against a real aria2 (CI only, M-864 review R2).

The unit tests use a fake aria2; this checks the aria2 behaviours media-mcp's guard rails rely on:
- a paused add reports the requested dir back and writes nothing until unpaused;
- a job's tasks can be found by their dir (recovery when the answer to an add call is lost);
- a direct link handed over as a Metalink with a size never grows past that size, even when the
  server sends more (or sends no length at all);
- forceRemove of a paused task is confirmed by tellStatus;
- addTorrent with pause knows the file list and file lengths before anything starts (totalLength
  itself stays 0 while paused).

Usage: python ci/aria2_contract.py   (needs aria2c on PATH and media-mcp installed)
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import re
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from media_mcp.aria2 import Aria2Client, Aria2NotFound, make_metalink
from media_mcp.errors import BackendError
from media_mcp.guards import torrent_info_hash

SIZE = 100
BODY = bytes(range(SIZE))
RPC_PORT = 16800


class Source(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        sys.stderr.write("source: " + fmt % args + "\n")

    def _send(self, code, headers, body=b""):
        self.send_response(code)
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD" and body:
            self.wfile.write(body)

    def do_HEAD(self):
        self.do_GET()

    def do_GET(self):
        if self.path == "/ok.bin":
            m = re.match(r"bytes=(\d+)-(\d*)", self.headers.get("Range", ""))
            if m:
                start = int(m.group(1))
                end = int(m.group(2)) if m.group(2) else SIZE - 1
                part = BODY[start:end + 1]
                return self._send(206, {"Content-Length": str(len(part)),
                                        "Content-Range": f"bytes {start}-{end}/{SIZE}"}, part)
            return self._send(200, {"Content-Length": str(SIZE)}, BODY)
        if self.path == "/liar.bin":  # HEAD says 100 bytes, GET sends 10 000
            if self.command == "HEAD":
                return self._send(200, {"Content-Length": str(SIZE)})
            big = b"y" * 10_000
            return self._send(200, {"Content-Length": str(len(big))}, big)
        if self.path == "/chunked.bin":  # no length at all
            self.send_response(200)
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            for _ in range(10):
                chunk = b"z" * 1000
                self.wfile.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
            self.wfile.write(b"0\r\n\r\n")
            return None
        return self._send(404, {"Content-Length": "0"})


def bencode(v) -> bytes:
    if isinstance(v, int):
        return b"i%de" % v
    if isinstance(v, str):
        v = v.encode()
    if isinstance(v, bytes):
        return b"%d:%s" % (len(v), v)
    if isinstance(v, dict):
        items = sorted((k.encode() if isinstance(k, str) else k, val) for k, val in v.items())
        return b"d" + b"".join(bencode(k) + bencode(val) for k, val in items) + b"e"
    raise TypeError(type(v))


def options(d: str) -> dict[str, str]:
    os.makedirs(d, exist_ok=True)
    return {"dir": d, "pause": "true", "seed-time": "0", "allow-overwrite": "false", "rpc-save-upload-metadata": "false"}


async def wait_status(client: Aria2Client, gid: str, wanted: set[str], timeout: float = 60) -> dict:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        st = await client.tell_status(gid)
        if st.get("status") in wanted:
            return st
        assert loop.time() < deadline, st
        await asyncio.sleep(0.2)


def size_of(path: str) -> int:
    return os.path.getsize(path) if os.path.exists(path) else -1


async def main() -> None:
    work = tempfile.mkdtemp(prefix="aria2-contract-")
    server = ThreadingHTTPServer(("127.0.0.1", 0), Source)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    aria2 = subprocess.Popen([
        "aria2c", "--enable-rpc", f"--rpc-listen-port={RPC_PORT}", f"--dir={work}/default",
        "--allow-overwrite=false", "--auto-file-renaming=true", "--max-tries=2", "--retry-wait=1",
        "--enable-dht=false", "--bt-enable-lpd=false", "--enable-peer-exchange=false", "--console-log-level=warn",
    ])
    client = Aria2Client(f"http://127.0.0.1:{RPC_PORT}/jsonrpc", timeout=5)
    try:
        for _ in range(50):
            try:
                version = await client.version()
                break
            except BackendError:
                await asyncio.sleep(0.2)
        else:
            raise SystemExit("aria2 RPC did not come up")
        print("aria2", version.get("version"))

        # 1. paused Metalink with the right size
        d1 = f"{work}/job-ok"
        [gid] = await client.add_metalink(make_metalink(f"{base}/ok.bin", "ok.bin", SIZE), options(d1))
        assert (await client.tell_status(gid))["status"] == "paused"
        assert (await client.get_option(gid))["dir"] == d1
        await asyncio.sleep(1)
        assert not os.path.exists(f"{d1}/ok.bin"), "a paused task wrote data"
        assert [t["gid"] for t in await client.tasks_in_dir(d1)] == [gid], "task not found by its dir"
        await client.unpause(gid)
        st = await wait_status(client, gid, {"complete", "error"})
        assert st["status"] == "complete", st
        with open(f"{d1}/ok.bin", "rb") as f:
            assert f.read() == BODY
        print("1 ok: dir", sorted(os.listdir(d1)))

        # 2. the server sends more than the declared size: the file never exceeds it
        d2 = f"{work}/job-liar"
        [gid] = await client.add_metalink(make_metalink(f"{base}/liar.bin", "liar.bin", SIZE), options(d2))
        await client.unpause(gid)
        st = await wait_status(client, gid, {"complete", "error"})
        written = size_of(f"{d2}/liar.bin")
        print("2:", st["status"], st.get("errorCode"), st.get("errorMessage"), "written", written)
        assert st["status"] == "error", st
        assert written <= SIZE, written

        # 3. no length at all
        d3 = f"{work}/job-chunked"
        [gid] = await client.add_metalink(make_metalink(f"{base}/chunked.bin", "chunked.bin", SIZE), options(d3))
        await client.unpause(gid)
        st = await wait_status(client, gid, {"complete", "error"})
        written = size_of(f"{d3}/chunked.bin")
        print("3:", st["status"], st.get("errorCode"), st.get("errorMessage"), "written", written)
        assert written <= SIZE, written

        # 4. forceRemove of a paused task is confirmed
        d4 = f"{work}/job-remove"
        [gid] = await client.add_metalink(make_metalink(f"{base}/ok.bin", "ok.bin", SIZE), options(d4))
        await client.force_remove(gid)
        try:
            st = await wait_status(client, gid, {"removed"}, timeout=10)
        except Aria2NotFound:
            pass
        assert not os.path.exists(f"{d4}/ok.bin")
        print("4 ok")

        # 5. addTorrent with pause: size and files known before it starts
        d5 = f"{work}/job-torrent"
        torrent = bencode({
            "announce": "http://127.0.0.1:1/announce",
            "info": {"length": SIZE, "name": "t.bin", "piece length": 16384, "pieces": hashlib.sha1(BODY).digest()},
        })
        gid = await client.add_torrent(torrent, options(d5))
        st = await client.tell_status(gid)
        # M-917: infoHash (checked against the search candidate before unpausing) = SHA-1 of the bencoded info
        info = bencode({"length": SIZE, "name": "t.bin", "piece length": 16384, "pieces": hashlib.sha1(BODY).digest()})
        assert st.get("infoHash") == hashlib.sha1(info).hexdigest() == torrent_info_hash(torrent), st
        # paused: totalLength is still 0, the file list carries the length media-mcp reserves for
        assert st["status"] == "paused", st
        assert [(f["path"], f["length"], f["selected"]) for f in st["files"]] == [(f"{d5}/t.bin", str(SIZE), "true")], st
        assert (await client.get_option(gid))["dir"] == d5
        assert not os.path.exists(f"{d5}/t.bin")
        await client.force_remove(gid)
        print("5 ok: dir", sorted(os.listdir(d5)))

        # 6. a paused magnet reports the magnet's info hash too (M-917)
        d6 = f"{work}/job-magnet"
        btih = hashlib.sha1(b"media-mcp contract").hexdigest()
        gid = await client.add_uri([f"magnet:?xt=urn:btih:{btih}&dn=x"], {**options(d6), "pause-metadata": "true"})
        st = await client.tell_status(gid)
        assert st["status"] == "paused" and st.get("infoHash") == btih, st
        await client.force_remove(gid)
        print("6 ok: magnet infoHash")
        print("aria2 contract ok")
    finally:
        aria2.terminate()
        aria2.wait(timeout=10)
        server.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
