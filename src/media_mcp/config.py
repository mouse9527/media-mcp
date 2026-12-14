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


def _get_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = _get(env, name)
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, got {raw!r}") from exc
    if value < 0:
        raise ValueError(f"{name} must be >= 0")
    return value


def _get_percent(env: Mapping[str, str], name: str, default: float) -> float:
    raw = _get(env, name)
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a number, got {raw!r}") from exc
    if not 0 <= value < 100:
        raise ValueError(f"{name} must be in [0, 100)")
    return value


def _get_bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    raw = _get(env, name).lower()
    if not raw:
        return default
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off"):
        return False
    raise ValueError(f"{name} must be true or false, got {raw!r}")


def validate_drive_dir(path: str) -> str:
    """A directory setting (Quark drive / OpenList path): absolute, below the root, no '..'."""
    path = "/" + (path or "").strip().strip("/")
    if path == "/" or any(s in ("", ".", "..") for s in path.split("/")[1:]):
        raise ValueError(f"directory setting {path!r} must be below the root and must not contain '..'")
    return path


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

    # Quark share transfer (M-865). The login cookie lives in a file mounted from a Secret and is read
    # on every call; Settings only holds the path, never the value.
    quark_cookie_file: str = "/secrets/quark/cookie"
    # Dedicated folder in the Quark drive; each job saves into <quark_save_dir>/<job_id>.
    quark_save_dir: str = "/media-mcp"
    # The same dedicated folder as seen through OpenList (QuarkTV storage mounted at /mouse/quark, S0),
    # and OpenList's path for VideoStation/downloading.
    quark_openlist_save_dir: str = "/mouse/quark/media-mcp"
    openlist_downloading_dir: str = "/local/downloading"
    quark_task_timeout: float = 120.0
    copy_timeout: float = 6 * 3600.0
    copy_poll_interval: float = 10.0
    # NAS reserve kept free on VideoStation (same volume as the cluster databases, S0 / M-860):
    # reserve = max(min_free_bytes, min_free_percent of the volume); needed = size * 1.2 + reserve
    # + what in-flight transfers still have to write.
    min_free_bytes: int = 500 * 1024**3
    min_free_percent: float = 5.0
    # Kill switch: false makes quark_share_save refuse new transfers (rollback without a new image).
    quark_transfer_enabled: bool = True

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
            quark_cookie_file=_get(env, "QUARK_COOKIE_FILE") or defaults.quark_cookie_file,
            quark_save_dir=validate_drive_dir(_get(env, "QUARK_SAVE_DIR") or defaults.quark_save_dir),
            quark_openlist_save_dir=validate_drive_dir(_get(env, "QUARK_OPENLIST_SAVE_DIR") or defaults.quark_openlist_save_dir),
            openlist_downloading_dir=validate_drive_dir(_get(env, "OPENLIST_DOWNLOADING_DIR") or defaults.openlist_downloading_dir),
            quark_task_timeout=_get_float(env, "QUARK_TASK_TIMEOUT", defaults.quark_task_timeout),
            copy_timeout=_get_float(env, "OPENLIST_COPY_TIMEOUT", defaults.copy_timeout),
            copy_poll_interval=_get_float(env, "OPENLIST_COPY_POLL_INTERVAL", defaults.copy_poll_interval),
            min_free_bytes=_get_int(env, "MEDIA_MCP_MIN_FREE_BYTES", defaults.min_free_bytes),
            min_free_percent=_get_percent(env, "MEDIA_MCP_MIN_FREE_PERCENT", defaults.min_free_percent),
            quark_transfer_enabled=_get_bool(env, "QUARK_TRANSFER_ENABLED", defaults.quark_transfer_enabled),
        )
