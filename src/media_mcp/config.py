"""Settings, read from environment variables only (no config files, no secrets baked in)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Mapping

# Storage roots the tools may touch. The key is the public name agents pass as `root`.
ROOT_NAMES = ("VideoStation", "share")

# How the caller identity is established on /mcp (M-864, see README "Caller authentication").
AUTH_MODES = ("router-header", "jwt")

GiB = 1024**3


def _get(env: Mapping[str, str], name: str, default: str = "") -> str:
    value = env.get(name, default)
    return value.strip() if value is not None else default


def _get_float(env: Mapping[str, str], name: str, default: float, *, minimum: float = 0.0, strict: bool = True) -> float:
    raw = _get(env, name)
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc
    if value < minimum or (strict and value <= minimum):
        raise ValueError(f"{name} must be {'>' if strict else '>='} {minimum:g}")
    return value


def _get_int(env: Mapping[str, str], name: str, default: int, *, minimum: int = 0) -> int:
    raw = _get(env, name)
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}")
    return value


def parse_callers(raw: str) -> dict[str, str]:
    """`sub[=label],sub[=label],...` -> {sub: label}. The label (e.g. "mouse") is only for humans / audit."""
    out: dict[str, str] = {}
    for item in (raw or "").split(","):
        item = item.strip()
        if not item:
            continue
        sub, _, label = item.partition("=")
        sub, label = sub.strip(), label.strip()
        if not sub:
            raise ValueError(f"MEDIA_MCP_ALLOWED_CALLERS: empty sub in {item!r}")
        out[sub] = label or sub
    return out


@dataclass(frozen=True)
class Settings:
    host: str = "0.0.0.0"
    port: int = 8080

    # aria2 JSON-RPC. S0: rpc-secret is NOT set today, so the secret is optional.
    aria2_rpc_url: str = "http://downloader.media.svc:6800/jsonrpc"
    aria2_rpc_secret: str = ""

    # OpenList (alist). Either a static token, or username/password exchanged at /api/auth/login.
    openlist_url: str = "http://alist.media.svc"
    openlist_token: str = ""
    openlist_username: str = ""
    openlist_password: str = ""

    # Jellyfin, API key sent as `Authorization: MediaBrowser Token="..."`.
    jellyfin_url: str = "http://jellyfin.media.svc:8096"
    jellyfin_api_key: str = ""
    # Where Jellyfin sees the VideoStation export (S0: libraries at /media/videostation/{Movie,TV,Anime}).
    jellyfin_videostation_path: str = "/media/videostation"

    # Whitelisted storage roots: public name -> path inside the container.
    # VideoStation and share are two different NFS exports, configured separately.
    storage_roots: dict[str, str] = field(
        default_factory=lambda: {"VideoStation": "/video-station", "share": "/share"}
    )
    # The same roots as seen inside the aria2 container (S0: /video-station and /share). Every addUri
    # passes an explicit `dir` below these and the result is asserted (aria2's default dir is not used).
    aria2_roots: dict[str, str] = field(
        default_factory=lambda: {"VideoStation": "/video-station", "share": "/share"}
    )

    # Job state directory (NFS: nas:/volume2/k8s/media-mcp in the S2 deployment).
    state_dir: str = "/state"

    http_timeout: float = 15.0

    # ---- caller authentication + whitelist (M-864) ----
    # Empty = not configured: every /mcp request is refused (fail closed).
    auth_mode: str = ""
    # {LiteLLM user_id (JWT sub): label}; phase 1 = mouse, sakura.
    allowed_callers: dict[str, str] = field(default_factory=dict)
    # Header mcp-router fills from the verified JWT `sub` (it strips client-sent x-mcp-router-* first).
    caller_header: str = "x-mcp-router-caller"
    # jwt mode: JWKS of the LiteLLM mcp-jwt-signer, mounted from a ConfigMap; issuer / audience as signed.
    jwt_jwks_file: str = ""
    jwt_issuer: str = "litellm-mcp"
    jwt_audience: str = "mcp-router"

    # ---- capacity guard (M-864, shared with the Quark transfer) ----
    # Keep max(reserve_min_bytes, reserve_percent% of the volume) free (S0: volume2 also holds the cluster DBs).
    reserve_min_bytes: int = 500 * GiB
    reserve_percent: float = 5.0
    # A download needs size * size_factor of free space on top of the reserve.
    size_factor: float = 1.2
    # Downloads / transfers in flight at once (aria2 itself allows 5).
    max_active_downloads: int = 3

    # Extra host suffixes media_download refuses as sources, on top of the built-in private ones
    # (localhost, *.svc, *.cluster.local, *.local, private / loopback IPs ...), e.g. the home domain.
    blocked_host_suffixes: tuple[str, ...] = ()
    # aria2 resolves and connects on its own; media-mcp cannot police that. The deployment confirms here
    # that the downloader Pod's egress NetworkPolicy blocks private / cluster ranges. False = downloads refused.
    downloader_egress_isolated: bool = False

    # ---- task timing ----
    poll_interval: float = 10.0
    metadata_timeout: float = 900.0
    ingest_timeout: float = 600.0

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Settings":
        env = os.environ if env is None else env
        port_raw = _get(env, "MEDIA_MCP_PORT", "8080")
        try:
            port = int(port_raw)
        except ValueError as exc:
            raise ValueError(f"MEDIA_MCP_PORT must be an integer, got {port_raw!r}") from exc
        defaults = cls()
        auth_mode = _get(env, "MEDIA_MCP_AUTH_MODE").lower()
        if auth_mode and auth_mode not in AUTH_MODES:
            raise ValueError(f"MEDIA_MCP_AUTH_MODE must be one of {', '.join(AUTH_MODES)} (or empty), got {auth_mode!r}")
        return cls(
            host=_get(env, "MEDIA_MCP_HOST", defaults.host) or defaults.host,
            port=port,
            aria2_rpc_url=_get(env, "ARIA2_RPC_URL", defaults.aria2_rpc_url) or defaults.aria2_rpc_url,
            aria2_rpc_secret=_get(env, "ARIA2_RPC_SECRET"),
            openlist_url=(_get(env, "OPENLIST_URL", defaults.openlist_url) or defaults.openlist_url).rstrip("/"),
            openlist_token=_get(env, "OPENLIST_TOKEN"),
            openlist_username=_get(env, "OPENLIST_USERNAME"),
            openlist_password=env.get("OPENLIST_PASSWORD", ""),
            jellyfin_url=(_get(env, "JELLYFIN_URL", defaults.jellyfin_url) or defaults.jellyfin_url).rstrip("/"),
            jellyfin_api_key=_get(env, "JELLYFIN_API_KEY"),
            jellyfin_videostation_path=(
                _get(env, "JELLYFIN_VIDEOSTATION_PATH") or defaults.jellyfin_videostation_path
            ).rstrip("/"),
            storage_roots={
                "VideoStation": _get(env, "STORAGE_ROOT_VIDEOSTATION", "/video-station") or "/video-station",
                "share": _get(env, "STORAGE_ROOT_SHARE", "/share") or "/share",
            },
            aria2_roots={
                "VideoStation": (_get(env, "ARIA2_ROOT_VIDEOSTATION") or "/video-station").rstrip("/"),
                "share": (_get(env, "ARIA2_ROOT_SHARE") or "/share").rstrip("/"),
            },
            state_dir=_get(env, "MEDIA_MCP_STATE_DIR", defaults.state_dir) or defaults.state_dir,
            http_timeout=_get_float(env, "MEDIA_MCP_HTTP_TIMEOUT", defaults.http_timeout),
            auth_mode=auth_mode,
            allowed_callers=parse_callers(_get(env, "MEDIA_MCP_ALLOWED_CALLERS")),
            caller_header=(_get(env, "MEDIA_MCP_CALLER_HEADER") or defaults.caller_header).lower(),
            jwt_jwks_file=_get(env, "MEDIA_MCP_JWKS_FILE"),
            jwt_issuer=_get(env, "MEDIA_MCP_JWT_ISSUER") or defaults.jwt_issuer,
            jwt_audience=_get(env, "MEDIA_MCP_JWT_AUDIENCE") or defaults.jwt_audience,
            reserve_min_bytes=_get_int(env, "MEDIA_MCP_RESERVE_MIN_BYTES", defaults.reserve_min_bytes),
            reserve_percent=_get_float(env, "MEDIA_MCP_RESERVE_PERCENT", defaults.reserve_percent, strict=False),
            size_factor=_get_float(env, "MEDIA_MCP_SIZE_FACTOR", defaults.size_factor, minimum=1.0, strict=False),
            max_active_downloads=_get_int(env, "MEDIA_MCP_MAX_ACTIVE_DOWNLOADS", defaults.max_active_downloads, minimum=1),
            blocked_host_suffixes=tuple(
                x.strip().lower() for x in _get(env, "MEDIA_MCP_BLOCKED_HOST_SUFFIXES").split(",") if x.strip()
            ),
            downloader_egress_isolated=_get(env, "MEDIA_MCP_DOWNLOADER_EGRESS_ISOLATED").lower() in ("1", "true", "yes"),
            poll_interval=_get_float(env, "MEDIA_MCP_POLL_INTERVAL", defaults.poll_interval),
            metadata_timeout=_get_float(env, "MEDIA_MCP_METADATA_TIMEOUT", defaults.metadata_timeout),
            ingest_timeout=_get_float(env, "MEDIA_MCP_INGEST_TIMEOUT", defaults.ingest_timeout),
        )
