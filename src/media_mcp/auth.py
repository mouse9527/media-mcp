"""Caller identity + whitelist for every /mcp request (M-864).

Chain (M-873 / M-874): OWUI -> LiteLLM /mcp (per-user OAuth) -> LiteLLM `mcp-jwt-signer` signs an RS256
JWT whose `sub` is the caller's LiteLLM user_id -> mcp-router (Envoy) verifies it, strips client-sent
`x-mcp-router-*` headers and writes `sub` into `x-mcp-router-caller` -> media-mcp.

Two modes (MEDIA_MCP_AUTH_MODE), both fail closed:
- `router-header`: trust `x-mcp-router-caller`. Only safe while the NetworkPolicy admits nothing but
  mcp-router on :8080 -- anyone else who can reach the Pod can claim any identity.
- `jwt`: verify the LiteLLM-signed JWT from `Authorization: Bearer` ourselves (JWKS file, issuer,
  audience, expiry). Needs mcp-router to forward the token (Envoy jwt_authn `forward: true`). If the
  router header is present too it must name the same `sub`.
Unset mode, empty whitelist, missing identity or a `sub` not on the whitelist -> HTTP 403 before the
request reaches MCP. The verified caller is put into the ASGI scope; task tools record it on the job.
"""

from __future__ import annotations

import logging
import os
import threading
from dataclasses import dataclass
from typing import Any, Mapping

from starlette.responses import JSONResponse

from .audit import AuditLog
from .config import Settings
from .errors import AuthError

log = logging.getLogger("media_mcp.auth")

CALLER_SCOPE_KEY = "media_mcp.caller"
PROTECTED_PREFIX = "/mcp"
JWT_ALGORITHMS = ["RS256"]
JWT_LEEWAY_SECONDS = 30


@dataclass(frozen=True)
class Caller:
    sub: str
    label: str

    def as_dict(self) -> dict[str, str]:
        return {"sub": self.sub, "label": self.label}


class _Jwks:
    """JWKS file, reloaded when its mtime changes (ConfigMap updates)."""

    def __init__(self, path: str) -> None:
        if not path:
            raise ValueError("MEDIA_MCP_AUTH_MODE=jwt needs MEDIA_MCP_JWKS_FILE")
        self._path = path
        self._mtime: float | None = None
        self._keys: dict[str, Any] = {}
        self._lock = threading.Lock()
        self._load()  # fail at startup, not on the first request

    def _load(self) -> None:
        import jwt

        mtime = os.stat(self._path).st_mtime
        with open(self._path, encoding="utf-8") as f:
            data = f.read()
        jwk_set = jwt.PyJWKSet.from_json(data)
        keys = {}
        for i, k in enumerate(jwk_set.keys):
            keys[k.key_id or f"#{i}"] = k.key
        if not keys:
            raise ValueError(f"no usable keys in {self._path}")
        self._keys, self._mtime = keys, mtime

    def key_for(self, kid: str | None) -> Any:
        with self._lock:
            try:
                if os.stat(self._path).st_mtime != self._mtime:
                    self._load()
            except (OSError, ValueError) as exc:  # keep the last good keys
                log.warning("JWKS reload failed (%s); keeping the previous keys", type(exc).__name__)
            if kid:
                if kid in self._keys:
                    return self._keys[kid]
                raise AuthError("token signed with an unknown key")
            if len(self._keys) == 1:
                return next(iter(self._keys.values()))
            raise AuthError("token has no key id and the JWKS holds several keys")


class CallerResolver:
    def __init__(self, settings: Settings) -> None:
        self.mode = settings.auth_mode
        self.allowed = dict(settings.allowed_callers)
        self.header = settings.caller_header.lower()
        self._issuer = settings.jwt_issuer
        self._audience = settings.jwt_audience
        self._jwks = _Jwks(settings.jwt_jwks_file) if self.mode == "jwt" else None

    def describe(self) -> str:
        return f"mode={self.mode or 'unset (all /mcp requests refused)'}, {len(self.allowed)} allowed caller(s)"

    def _verify_jwt(self, headers: Mapping[str, str]) -> str:
        import jwt

        auth = headers.get("authorization", "")
        scheme, _, token = auth.partition(" ")
        if scheme.lower() != "bearer" or not token.strip():
            raise AuthError("no bearer token on the request (is mcp-router forwarding the JWT?)")
        token = token.strip()
        try:
            kid = jwt.get_unverified_header(token).get("kid")
        except jwt.PyJWTError as exc:
            raise AuthError("malformed token") from exc
        key = self._jwks.key_for(kid)  # type: ignore[union-attr]
        try:
            claims = jwt.decode(
                token,
                key,
                algorithms=JWT_ALGORITHMS,
                audience=self._audience,
                issuer=self._issuer,
                leeway=JWT_LEEWAY_SECONDS,
                options={"require": ["exp", "sub", "iss", "aud"]},
            )
        except jwt.ExpiredSignatureError as exc:
            raise AuthError("token expired") from exc
        except jwt.PyJWTError as exc:
            raise AuthError(f"token rejected ({type(exc).__name__})") from exc
        sub = str(claims.get("sub") or "").strip()
        routed = headers.get(self.header, "").strip()
        if routed and routed != sub:
            raise AuthError("router caller header does not match the token subject", sub=sub)
        return sub

    def resolve(self, headers: Mapping[str, str]) -> Caller:
        """`headers` keys must be lower-case. Raises AuthError (message safe to return)."""
        if self.mode not in ("router-header", "jwt"):
            raise AuthError("caller authentication is not configured (MEDIA_MCP_AUTH_MODE)")
        if not self.allowed:
            raise AuthError("no allowed callers configured (MEDIA_MCP_ALLOWED_CALLERS)")
        sub = headers.get(self.header, "").strip() if self.mode == "router-header" else self._verify_jwt(headers)
        if not sub:
            raise AuthError("no caller identity on the request")
        if sub not in self.allowed:
            raise AuthError("caller is not allowed to use media-mcp", sub=sub)
        return Caller(sub=sub, label=self.allowed[sub])


class CallerAuthMiddleware:
    """Pure ASGI wrapper: gate /mcp, pass everything else (healthz, lifespan) through untouched."""

    def __init__(self, app: Any, resolver: CallerResolver, audit: AuditLog) -> None:
        self.app = app
        self.resolver = resolver
        self.audit = audit

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") != "http" or not str(scope.get("path", "")).startswith(PROTECTED_PREFIX):
            await self.app(scope, receive, send)
            return
        headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers") or []}
        try:
            caller = self.resolver.resolve(headers)
        except AuthError as exc:
            self.audit.write(
                event="denied",
                caller=exc.sub,
                method=scope.get("method", ""),
                path=scope.get("path", ""),
                reason=str(exc),
            )
            response = JSONResponse({"error": "forbidden", "message": str(exc)}, status_code=403)
            await response(scope, receive, send)
            return
        scope = dict(scope)
        scope[CALLER_SCOPE_KEY] = caller.as_dict()
        await self.app(scope, receive, send)


def caller_from_context(ctx: Any) -> Caller:
    """The verified caller of the current tool call (set by CallerAuthMiddleware)."""
    try:
        request = ctx.request_context.request
    except (AttributeError, LookupError, ValueError):
        request = None
    info = getattr(request, "scope", {}).get(CALLER_SCOPE_KEY) if request is not None else None
    if not info:
        raise AuthError("no verified caller on this request")
    return Caller(sub=info["sub"], label=info["label"])
