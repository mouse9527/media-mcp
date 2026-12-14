"""Settings, read from environment variables only (no config files, no secrets baked in)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Mapping

# Storage roots the tools may touch. The key is the public name agents pass as `root`.
ROOT_NAMES = ("VideoStation", "share")


def _get(env: Mapping[str, str], name: str, default: str = "") -> str:
    value = env.get(name, default)
    return value.strip() if value is not None else default


def _get_float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = _get(env, name)
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc
    if value <= 0:
        raise ValueError(f"{name} must be > 0")
    return value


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

    # Whitelisted storage roots: public name -> path inside the container.
    # VideoStation and share are two different NFS exports, configured separately.
    storage_roots: dict[str, str] = field(
        default_factory=lambda: {"VideoStation": "/video-station", "share": "/share"}
    )

    # Job state directory (NFS: nas:/volume2/k8s/media-mcp in the S2 deployment).
    state_dir: str = "/state"

    http_timeout: float = 15.0

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Settings":
        env = os.environ if env is None else env
        port_raw = _get(env, "MEDIA_MCP_PORT", "8080")
        try:
            port = int(port_raw)
        except ValueError as exc:
            raise ValueError(f"MEDIA_MCP_PORT must be an integer, got {port_raw!r}") from exc
        defaults = cls()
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
            storage_roots={
                "VideoStation": _get(env, "STORAGE_ROOT_VIDEOSTATION", "/video-station") or "/video-station",
                "share": _get(env, "STORAGE_ROOT_SHARE", "/share") or "/share",
            },
            state_dir=_get(env, "MEDIA_MCP_STATE_DIR", defaults.state_dir) or defaults.state_dir,
            http_timeout=_get_float(env, "MEDIA_MCP_HTTP_TIMEOUT", defaults.http_timeout),
        )
