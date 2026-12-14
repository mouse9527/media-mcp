import json

import httpx
import pytest

from media_mcp.aria2 import Aria2Client, make_metalink
from media_mcp.errors import BackendError


def json_body(request: httpx.Request):
    return json.loads(request.content or b"{}")


ACTIVE = [
    {
        "gid": "a1",
        "status": "active",
        "totalLength": "1000",
        "completedLength": "250",
        "downloadSpeed": "100",
        "uploadSpeed": "0",
        "dir": "/video-station/downloading/job1",
        "files": [{"path": "/video-station/downloading/job1/sample.mkv", "uris": []}],
        "connections": "4",
    }
]
STOPPED = [
    {
        "gid": "b2",
        "status": "error",
        "totalLength": "0",
        "completedLength": "0",
        "dir": "/video-station/downloading/job2",
        "files": [{"path": "", "uris": [{"uri": "magnet:?xt=urn:btih:abc"}]}],
        "bittorrent": {"info": {"name": "Some.Show.S01"}},
        "numSeeders": "3",
        "errorCode": "1",
        "errorMessage": "boom",
    }
]


def make(secret, calls):
    def handler(request):
        body = json_body(request)
        calls.append(body)
        result = {"aria2.tellActive": ACTIVE, "aria2.tellWaiting": [], "aria2.tellStopped": STOPPED}[body["method"]]
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    return Aria2Client("http://aria2/jsonrpc", secret, transport=httpx.MockTransport(handler))


async def test_list_all_without_secret(recorder):
    client = make("", recorder)
    out = await client.list_tasks("all")
    assert [c["method"] for c in recorder] == ["aria2.tellActive", "aria2.tellWaiting", "aria2.tellStopped"]
    # S0: no rpc-secret -> no token param at all
    assert all(not str(c["params"][0]).startswith("token:") for c in recorder)
    assert out["count"] == 2
    a, b = out["tasks"]
    assert a["name"] == "sample.mkv" and a["progress_percent"] == 25.0 and a["download_speed_bps"] == 100
    assert b["name"] == "Some.Show.S01" and b["is_bittorrent"] and b["seeders"] == 3
    assert b["error_code"] == "1" and b["error_message"] == "boom"


async def test_secret_is_first_param(recorder):
    client = make("s3cret", recorder)
    await client.list_tasks("active")
    assert recorder[0]["params"][0] == "token:s3cret"


async def test_rpc_error_does_not_leak_secret():
    def handler(request):
        return httpx.Response(400, json={"jsonrpc": "2.0", "id": "x", "error": {"code": 1, "message": "Unauthorized"}})

    client = Aria2Client("http://aria2/jsonrpc", "s3cret", transport=httpx.MockTransport(handler))
    with pytest.raises(BackendError) as exc:
        await client.list_tasks("active")
    assert "Unauthorized" in str(exc.value) and "s3cret" not in str(exc.value)


async def test_bad_status():
    client = Aria2Client("http://aria2/jsonrpc", transport=httpx.MockTransport(lambda r: httpx.Response(200)))
    with pytest.raises(BackendError):
        await client.list_tasks("paused")


async def test_connection_error():
    def handler(request):
        raise httpx.ConnectError("refused")

    client = Aria2Client("http://aria2/jsonrpc", transport=httpx.MockTransport(handler))
    with pytest.raises(BackendError, match="request failed"):
        await client.list_tasks("active")


def test_metalink_escapes_url_and_name():
    xml = make_metalink("https://e.org/a.mkv?x=1&y=<2>", 'A & "B".mkv', 123)
    assert "<size>123</size>" in xml
    assert "<url>https://e.org/a.mkv?x=1&amp;y=&lt;2&gt;</url>" in xml
    assert "name='A &amp; \"B\".mkv'" in xml or 'name="A &amp; &quot;B&quot;.mkv"' in xml


async def test_add_metalink_and_torrent_send_base64_and_need_dir(recorder):
    def handler(request):
        body = json_body(request)
        recorder.append(body)
        result = ["0123456789abcdef"] if body["method"] == "aria2.addMetalink" else "0123456789abcdef"
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": result})

    client = Aria2Client("http://aria2/jsonrpc", transport=httpx.MockTransport(handler))
    assert await client.add_metalink("<metalink/>", {"dir": "/d", "pause": "true"}) == ["0123456789abcdef"]
    assert await client.add_torrent(b"d4:infodee", {"dir": "/d"}) == "0123456789abcdef"
    assert recorder[0]["params"] == ["PG1ldGFsaW5rLz4=", {"dir": "/d", "pause": "true"}]
    assert recorder[1]["params"] == ["ZDQ6aW5mb2RlZQ==", [], {"dir": "/d"}]
    with pytest.raises(BackendError, match="explicit dir"):
        await client.add_metalink("<metalink/>", {})
    with pytest.raises(BackendError, match="explicit dir"):
        await client.add_torrent(b"d4:infodee", {"dir": ""})


async def test_tasks_in_dir_filters_on_the_exact_dir():
    tasks = {
        "aria2.tellActive": [{"gid": "000000000000000a", "status": "active", "dir": "/vs/downloading/job1"}],
        "aria2.tellWaiting": [{"gid": "000000000000000b", "status": "paused", "dir": "/vs/downloading/job1/"},
                              {"gid": "000000000000000c", "status": "paused", "dir": "/vs/downloading/job10"}],
        "aria2.tellStopped": [{"gid": "000000000000000d", "status": "removed", "dir": "/vs/downloading"}],
    }

    def handler(request):
        body = json_body(request)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": body["id"], "result": tasks[body["method"]]})

    client = Aria2Client("http://aria2/jsonrpc", transport=httpx.MockTransport(handler))
    found = await client.tasks_in_dir("/vs/downloading/job1")
    assert [t["gid"] for t in found] == ["000000000000000a", "000000000000000b"]
