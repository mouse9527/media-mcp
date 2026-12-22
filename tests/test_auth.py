import json
import time

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from media_mcp.audit import AuditLog
from media_mcp.auth import CALLER_SCOPE_KEY, CallerAuthMiddleware, CallerResolver, caller_from_context
from media_mcp.config import Settings, parse_callers
from media_mcp.errors import AuthError

MOUSE, SAKURA = "69924496-mouse-sub", "3d4221ee-sakura-sub"
ALLOWED = {MOUSE: "mouse", SAKURA: "sakura"}


def test_parse_callers():
    assert parse_callers(f"{MOUSE}=mouse, {SAKURA}=sakura,,x") == {MOUSE: "mouse", SAKURA: "sakura", "x": "x"}
    with pytest.raises(ValueError):
        parse_callers("=nobody")


def test_settings_from_env_auth():
    s = Settings.from_env({"MEDIA_MCP_AUTH_MODE": "router-header", "MEDIA_MCP_ALLOWED_CALLERS": f"{MOUSE}=mouse"})
    assert s.auth_mode == "router-header" and s.allowed_callers == {MOUSE: "mouse"}
    assert s.caller_header == "x-mcp-router-caller"
    with pytest.raises(ValueError):
        Settings.from_env({"MEDIA_MCP_AUTH_MODE": "trust-me"})


def resolver(**kw):
    return CallerResolver(Settings(**{"auth_mode": "router-header", "allowed_callers": ALLOWED, **kw}))


def test_router_header_mode():
    r = resolver()
    c = r.resolve({"x-mcp-router-caller": SAKURA})
    assert (c.sub, c.label) == (SAKURA, "sakura")
    with pytest.raises(AuthError, match="not allowed") as exc:
        r.resolve({"x-mcp-router-caller": "daca4bbf-someone-else"})
    assert exc.value.sub == "daca4bbf-someone-else"
    with pytest.raises(AuthError, match="no caller"):
        r.resolve({})


def test_fail_closed_without_mode_or_whitelist():
    with pytest.raises(AuthError, match="not configured"):
        resolver(auth_mode="").resolve({"x-mcp-router-caller": MOUSE})
    with pytest.raises(AuthError, match="no allowed callers"):
        resolver(allowed_callers={}).resolve({"x-mcp-router-caller": MOUSE})


@pytest.fixture
def keys(tmp_path):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    other = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    jwk = json.loads(RSAAlgorithm.to_jwk(key.public_key()))
    jwk.update({"kid": "k1", "alg": "RS256", "use": "sig"})
    path = tmp_path / "jwks.json"
    path.write_text(json.dumps({"keys": [jwk]}))
    return key, other, str(path)


def token(key, sub=MOUSE, kid="k1", **claims):
    now = int(time.time())
    payload = {"sub": sub, "iss": "litellm-mcp", "aud": "mcp-router", "iat": now, "exp": now + 300, **claims}
    return jwt.encode(payload, key, algorithm="RS256", headers={"kid": kid})


def test_jwt_mode(keys):
    key, other, path = keys
    r = resolver(auth_mode="jwt", jwt_jwks_file=path)
    assert r.resolve({"authorization": f"Bearer {token(key)}"}).sub == MOUSE
    # router header agreeing with the token is fine, disagreeing is not
    assert r.resolve({"authorization": f"Bearer {token(key)}", "x-mcp-router-caller": MOUSE}).label == "mouse"
    with pytest.raises(AuthError, match="does not match"):
        r.resolve({"authorization": f"Bearer {token(key)}", "x-mcp-router-caller": SAKURA})
    bad = [
        ({}, "no bearer"),
        ({"x-mcp-router-caller": MOUSE}, "no bearer"),
        ({"authorization": f"Bearer {token(other)}"}, "rejected"),
        ({"authorization": f"Bearer {token(key, kid='k2')}"}, "unknown key"),
        ({"authorization": f"Bearer {token(key, aud='someone-else')}"}, "rejected"),
        ({"authorization": f"Bearer {token(key, iss='evil')}"}, "rejected"),
        ({"authorization": f"Bearer {token(key, exp=int(time.time()) - 3600)}"}, "expired"),
        ({"authorization": f"Bearer {token(key, sub='stranger')}"}, "not allowed"),
        ({"authorization": "Bearer not-a-jwt"}, "malformed"),
    ]
    for headers, msg in bad:
        with pytest.raises(AuthError, match=msg):
            r.resolve(headers)


def test_jwt_mode_needs_jwks():
    with pytest.raises(ValueError):
        CallerResolver(Settings(auth_mode="jwt", allowed_callers=ALLOWED))


async def _inner_app(scope, receive, send):
    body = json.dumps({"caller": scope.get(CALLER_SCOPE_KEY)}).encode()
    await send({"type": "http.response.start", "status": 200, "headers": [(b"content-type", b"application/json")]})
    await send({"type": "http.response.body", "body": body})


async def test_middleware_gates_mcp_only(tmp_path):
    audit = AuditLog(str(tmp_path))
    app = CallerAuthMiddleware(_inner_app, resolver(), audit)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        ok = await client.post("/mcp", headers={"x-mcp-router-caller": MOUSE}, json={})
        assert ok.status_code == 200 and ok.json()["caller"] == {"sub": MOUSE, "label": "mouse"}
        denied = await client.post("/mcp", headers={"x-mcp-router-caller": "intruder"}, json={})
        assert denied.status_code == 403 and "not allowed" in denied.json()["message"]
        anon = await client.get("/mcp/")
        assert anon.status_code == 403
        health = await client.get("/healthz")
        assert health.status_code == 200 and health.json()["caller"] is None
    assert audit.flush(5)
    records = audit.tail()
    assert [r["event"] for r in records] == ["denied", "denied"]
    assert records[0]["caller"] == "intruder" and records[0]["path"] == "/mcp"


def test_caller_from_context_requires_verified_caller():
    class Req:
        scope = {CALLER_SCOPE_KEY: {"sub": MOUSE, "label": "mouse"}}

    class RC:
        request = Req()

    class Ctx:
        request_context = RC()

    assert caller_from_context(Ctx()).sub == MOUSE

    class NoCtx:
        @property
        def request_context(self):
            raise ValueError("outside a request")

    with pytest.raises(AuthError):
        caller_from_context(NoCtx())
    with pytest.raises(AuthError):
        caller_from_context(None)
