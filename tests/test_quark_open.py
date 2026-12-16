"""M-936: the official Agent authorization (login command, token file, rotation). Fake API only."""

import asyncio
import hashlib
import io
import json
import os
import stat

import httpx
import pytest
from quark_fakes import ACCESS, AUTH_CODE, DEVICE, REFRESH, SECRETS, FakeQuark, err, open_auth, quark_client, write_tokens

from media_mcp import quark_open
from media_mcp.errors import QuarkLoginError, QuarkUnavailableError
from media_mcp.quark_open import QuarkOpenAuth, Tokens, TokenStore, authorize, sign, tokens_from_response


def assert_no_secret(text):
    for piece in SECRETS:
        assert piece not in text


def test_sign_matches_the_published_scheme():
    tm = "1700000000000"
    expected = hashlib.sha256(f"GET&/open/v1/user/info&{tm}&key".encode()).hexdigest()
    assert sign("GET", "/open/v1/user/info", tm, "key") == expected


def test_headers_carry_client_id_time_and_signature(tmp_path):
    auth = QuarkOpenAuth(TokenStore(str(tmp_path / "t.json")))
    h = auth.headers("POST", "/open/v1/dir")
    assert h["x-pan-client-id"] == "third_party_agent"
    assert h["x-pan-token"] == sign("POST", "/open/v1/dir", h["x-pan-tm"], quark_open.DEFAULT_SIGN_KEY)


def test_tokens_from_response_variants():
    t = tokens_from_response({"access_token": "a1", "expires_in": 7200}, now_ms=1_000)
    assert t.access_expires_at == 1_000 + 7_200_000 and t.refresh_token == ""
    prev = Tokens("a0", "r0", "dev", 5, 6)
    t = tokens_from_response({"access_token": "a1", "access_token_expired_at": 9}, previous=prev)
    assert (t.refresh_token, t.refresh_expires_at, t.device_id, t.access_expires_at) == ("r0", 6, "dev", 9)
    with pytest.raises(QuarkUnavailableError):
        tokens_from_response({"refresh_token": "r"})


def test_store_writes_0600_in_0700_dir_and_replaces_atomically(tmp_path):
    store = write_tokens(tmp_path)
    assert stat.S_IMODE(os.stat(store.path).st_mode) == 0o600
    assert stat.S_IMODE(os.stat(os.path.dirname(store.path)).st_mode) == 0o700
    store.save(Tokens("ci-secret-access-r9", "ci-secret-refresh-r9", DEVICE))
    assert store.load().access_token == "ci-secret-access-r9"
    assert sorted(os.listdir(os.path.dirname(store.path))) == ["token.json"]  # no temp files left
    assert stat.S_IMODE(os.stat(store.path).st_mode) == 0o600


def test_missing_store_is_not_authorized(tmp_path):
    store = TokenStore(str(tmp_path / "none" / "token.json"))
    assert store.load() is None and not store.exists()
    status = QuarkOpenAuth(store).status()
    assert status["authorized"] is False and "请 Owner 授权夸克一次" in status["error"]


def test_status_shows_expiry_never_tokens(tmp_path):
    store = write_tokens(tmp_path, access_expires_at=1_700_000_000_000, refresh_expires_at=1_702_592_000_000)
    status = QuarkOpenAuth(store).status()
    assert status == {"authorized": True, "access_expires_at": "2023-11-15 06:13 (Asia/Shanghai)",
                      "refresh_expires_at": "2023-12-15 06:13 (Asia/Shanghai)", "can_refresh": True}
    assert_no_secret(json.dumps(status))


async def test_concurrent_expired_calls_rotate_once(tmp_path):
    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.expire_access()
    c = quark_client(store, fake)
    await asyncio.gather(*(c.account() for _ in range(5)))
    assert fake.rotations == 1  # the others reuse the rotated token instead of rotating it away
    assert store.load().access_token == "ci-secret-access-r1"


async def test_two_processes_rotate_once(tmp_path):
    """Two QuarkOpenAuth objects (server + login command) share the file lock and re-read the file."""
    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.expire_access()
    a = quark_client(TokenStore(store.path), fake)
    b = quark_client(TokenStore(store.path), fake)
    await asyncio.gather(a.account(), b.account())
    assert fake.rotations == 1


async def test_token_replaced_on_disk_is_used_without_rotation(tmp_path):
    """The Owner authorized again (new file) while media-mcp ran: no restart, no rotation of the new token."""
    store = write_tokens(tmp_path, access_token="ci-secret-access-old")
    fake = FakeQuark()
    c = quark_client(store, fake)
    write_tokens(tmp_path)  # the new authorization
    await c.account()
    assert fake.rotations == 0
    assert fake.calls("/open/v1/user/info")[0].url.params["access_token"] == ACCESS


async def test_rotate_with_another_token_on_disk_keeps_it(tmp_path):
    store = write_tokens(tmp_path)
    fake = FakeQuark()
    auth = open_auth(store, fake)
    fresh = await auth.rotate("ci-secret-access-stale")  # someone already rotated that one away
    assert fresh.access_token == ACCESS and fake.requests == []


async def test_rotate_answer_without_refresh_keeps_the_old_one(tmp_path):
    store = write_tokens(tmp_path)

    def handler(request):
        return httpx.Response(200, json={"status": 0, "errno": 0, "data": {"access_token": "ci-secret-access-r5",
                                                                           "expires_in": 7200}})

    auth = QuarkOpenAuth(store, transport=httpx.MockTransport(handler))
    fresh = await auth.rotate(ACCESS)
    assert (fresh.access_token, fresh.refresh_token, fresh.device_id) == ("ci-secret-access-r5", REFRESH, DEVICE)
    assert store.load() == fresh


async def test_rotate_unavailable_is_not_a_login_error(tmp_path):
    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.rotate_error = httpx.Response(503, text="maintenance")
    with pytest.raises(QuarkUnavailableError, match="token refresh answered HTTP 503"):
        await open_auth(store, fake).rotate(ACCESS)
    assert store.load().access_token == ACCESS  # nothing overwritten, Owner not asked to re-authorize


# ---- the Owner's one-time authorization ----


async def test_login_flow_prints_url_and_never_tokens(tmp_path):
    store = TokenStore(str(tmp_path / "quark-open" / "token.json"))
    fake = FakeQuark()
    fake.pending_polls = 2
    out = io.StringIO()
    tokens = await authorize(open_auth(store, fake), out=out, poll_interval=0, timeout=5)
    text = out.getvalue()
    assert "https://b.quark.cn/agent-auth?page_code=pc-1" in text and "授权成功" in text
    assert "其他AI助手授权" in text  # where the Owner narrows or revokes the scope
    assert_no_secret(text)
    assert tokens.access_token == ACCESS and store.load() == tokens
    assert fake.aac_polls == 3
    paths = [r.url.path for r in fake.requests]
    assert paths[0] == "/agent/v1/get_authorize_page_url" and paths[-1] == "/agent/v1/oauth/agent_auth_code"
    # the authorization code only travels to Quark, never anywhere else
    assert fake.requests[-1].url.params["agent_auth_code"] == AUTH_CODE


async def test_login_with_code_prompt(tmp_path):
    store = TokenStore(str(tmp_path / "token.json"))
    fake = FakeQuark()
    out = io.StringIO()
    await authorize(open_auth(store, fake), out=out, code_prompt=lambda: AUTH_CODE)
    assert store.load().access_token == ACCESS
    assert [r.url.path for r in fake.requests] == ["/agent/v1/oauth/agent_auth_code"]
    assert_no_secret(out.getvalue())


async def test_login_code_refused(tmp_path):
    store = TokenStore(str(tmp_path / "token.json"))
    fake = FakeQuark()
    with pytest.raises(QuarkLoginError, match="refused"):
        await authorize(open_auth(store, fake), out=io.StringIO(), code_prompt=lambda: "ci-wrong-code")
    assert store.load() is None


async def test_login_times_out(tmp_path):
    store = TokenStore(str(tmp_path / "token.json"))
    fake = FakeQuark()
    fake.pending_polls = 10**6
    with pytest.raises(QuarkLoginError, match="not completed in time"):
        await authorize(open_auth(store, fake), out=io.StringIO(), poll_interval=0, timeout=0)
    assert store.load() is None


async def test_login_page_error(tmp_path):
    store = TokenStore(str(tmp_path / "token.json"))

    def handler(request):
        return err(10002, "client not allowed")

    with pytest.raises(QuarkUnavailableError, match="no authorization page"):
        await authorize(QuarkOpenAuth(store, transport=httpx.MockTransport(handler)), out=io.StringIO())


def test_cli_status_and_login(tmp_path, monkeypatch, capsys):
    token_file = tmp_path / "state" / "quark-open" / "token.json"
    monkeypatch.setenv("QUARK_TOKEN_FILE", str(token_file))
    assert quark_open.main(["status"]) == 0
    assert json.loads(capsys.readouterr().out)["authorized"] is False

    fake = FakeQuark()
    real_init = QuarkOpenAuth.__init__

    def with_fake(self, store, **kw):
        kw["transport"] = httpx.MockTransport(fake.handler)
        real_init(self, store, **kw)

    monkeypatch.setattr(QuarkOpenAuth, "__init__", with_fake)
    monkeypatch.setattr(quark_open.getpass, "getpass", lambda prompt: AUTH_CODE)
    assert quark_open.main(["login", "--code"]) == 0
    captured = capsys.readouterr()
    assert "授权成功" in captured.out
    assert_no_secret(captured.out + captured.err)
    assert quark_open.main(["status"]) == 0
    status = json.loads(capsys.readouterr().out)
    assert status["authorized"] is True and status["can_refresh"] is True
    # a second login with a used code fails cleanly, keeping the stored authorization
    assert quark_open.main(["login", "--code"]) == 1
    assert "失败" in capsys.readouterr().err
    assert TokenStore(str(token_file)).load().access_token == ACCESS
