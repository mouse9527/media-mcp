import json

import httpx
import pytest

from media_mcp.errors import BackendError, ConfigError, PathError
from media_mcp.openlist import OpenListClient, normalize_openlist_path


def json_body(request: httpx.Request):
    return json.loads(request.content or b"{}")


def ok(data):
    return httpx.Response(200, json={"code": 200, "message": "success", "data": data})


class FakeOpenList:
    def __init__(self):
        self.logins = 0
        self.valid = set()
        self.requests = []

    def handler(self, request: httpx.Request):
        self.requests.append(request)
        body = json_body(request)
        if request.url.path == "/api/auth/login":
            if body != {"username": "media-mcp", "password": "pw"}:
                return httpx.Response(200, json={"code": 400, "message": "password is incorrect"})
            self.logins += 1
            token = f"jwt-{self.logins}"
            self.valid = {token}
            return ok({"token": token})
        if request.headers.get("Authorization") not in self.valid:
            return httpx.Response(200, json={"code": 401, "message": "token is expired"})
        if request.url.path == "/api/fs/list":
            assert body["path"] == "/mouse/quark"
            return ok(
                {
                    "content": [
                        {"name": "Movies", "is_dir": True, "size": 0, "modified": "2026-12-01T00:00:00Z"},
                        {"name": "a.mkv", "is_dir": False, "size": 123},
                    ],
                    "total": 2,
                    "provider": "QuarkTV",
                }
            )
        if request.url.path == "/api/fs/search":
            return ok({"content": [{"parent": "/local/downloading", "name": "x.mkv", "is_dir": False, "size": 9}], "total": 1})
        return httpx.Response(404)


async def test_login_list_and_relogin_on_expiry():
    fake = FakeOpenList()
    client = OpenListClient("http://ol", username="media-mcp", password="pw", transport=httpx.MockTransport(fake.handler))
    out = await client.list("/mouse/quark")
    assert fake.logins == 1
    assert out["provider"] == "QuarkTV" and out["total"] == 2
    assert out["entries"][0] == {"name": "Movies", "is_dir": True, "size": 0, "modified": "2026-12-01T00:00:00Z"}
    # token expires server-side -> one re-login, then success
    fake.valid = set()
    out = await client.list("mouse/quark/")
    assert fake.logins == 2 and out["path"] == "/mouse/quark"
    # the raw JWT is sent as Authorization (no Bearer prefix)
    assert fake.requests[-1].headers["Authorization"] == "jwt-2"


async def test_search():
    fake = FakeOpenList()
    client = OpenListClient("http://ol", username="media-mcp", password="pw", transport=httpx.MockTransport(fake.handler))
    out = await client.search("x", "/local")
    assert out["results"] == [{"name": "x.mkv", "is_dir": False, "size": 9, "parent": "/local/downloading", "path": "/local/downloading/x.mkv"}]
    with pytest.raises(BackendError):
        await client.search("  ")


async def test_bad_login_message_has_no_password():
    fake = FakeOpenList()
    client = OpenListClient("http://ol", username="media-mcp", password="wrong-pw", transport=httpx.MockTransport(fake.handler))
    with pytest.raises(BackendError) as exc:
        await client.list("/mouse/quark")
    assert "wrong-pw" not in str(exc.value)


async def test_static_token():
    seen = []

    def handler(request):
        seen.append(request.headers.get("Authorization"))
        return ok({"content": None, "total": 0})

    client = OpenListClient("http://ol", token="static", transport=httpx.MockTransport(handler))
    out = await client.list("/")
    assert seen == ["static"] and out["entries"] == []


async def test_not_configured():
    client = OpenListClient("http://ol", transport=httpx.MockTransport(lambda r: ok({})))
    with pytest.raises(ConfigError):
        await client.list("/")


@pytest.mark.parametrize("raw,expected", [("", "/"), ("/", "/"), ("a/b/", "/a/b"), ("/a//b/./c", "/a/b/c")])
def test_normalize(raw, expected):
    assert normalize_openlist_path(raw) == expected


def test_normalize_rejects_dotdot():
    with pytest.raises(PathError):
        normalize_openlist_path("/local/../etc")


# ---- M-936 review R2: OpenList treats a backslash as a path separator (utils.FixAndCleanPath) ----


@pytest.mark.parametrize("raw,expected", [("\\mouse\\quark", "/mouse/quark"), ("/mouse/quark/media\\inbox", "/mouse/quark/media/inbox")])
def test_normalize_backslash_like_openlist(raw, expected):
    assert normalize_openlist_path(raw) == expected


@pytest.mark.parametrize("raw", ["/local\\..\\etc", "..\\x"])
def test_normalize_rejects_dotdot_behind_backslash(raw):
    with pytest.raises(PathError):
        normalize_openlist_path(raw)


async def test_copy_refuses_names_with_backslash():
    seen = []
    client = OpenListClient("http://ol", token="tok", transport=httpx.MockTransport(lambda r: seen.append(r)))
    with pytest.raises(PathError):
        await client.copy("/a", "/b", ["sub\\x.mkv"])
    assert seen == []


# ---- M-865 review R4: only OpenList's own envelope counts as an answer ----


@pytest.mark.parametrize(
    "response",
    [
        httpx.Response(504, json={"code": 504, "message": "Gateway Timeout"}),  # proxy, JSON body
        httpx.Response(502, text="<html>bad gateway</html>"),
        httpx.Response(401, json={"code": 401, "message": "unauthorized"}),  # OpenList never sends HTTP 401
        httpx.Response(200, json={"error": "something else"}),  # no envelope
        httpx.Response(200, json={"code": "403", "message": "x"}),  # code not an int
        httpx.Response(200, json=["not", "an", "object"]),
    ],
)
async def test_non_openlist_answers_are_no_answer(response):
    from media_mcp.errors import NoAnswerError

    client = OpenListClient("http://ol", token="static", transport=httpx.MockTransport(lambda r: response))
    with pytest.raises(NoAnswerError):
        await client.copy("/a", "/b", ["x"])


async def test_openlist_refusal_is_an_answer():
    from media_mcp.errors import NoAnswerError

    refusal = httpx.Response(200, json={"code": 403, "message": "file [x] exists", "data": None})
    client = OpenListClient("http://ol", token="static", transport=httpx.MockTransport(lambda r: refusal))
    with pytest.raises(BackendError) as exc:
        await client.copy("/a", "/b", ["x"])
    assert not isinstance(exc.value, NoAnswerError) and "exists" in str(exc.value)
