"""Settings, read from environment variables only (no config files, no secrets baked in)."""

from __future__ import annotations

import os
import posixpath
from dataclasses import dataclass, field
from typing import Mapping

# Storage roots the tools may touch. The key is the public name agents pass as `root`.
ROOT_NAMES = ("VideoStation", "share")

# How the caller identity is established on /mcp (M-864, see README "Caller authentication").
AUTH_MODES = ("router-header", "jwt")

GiB = 1024**3

# M-1025: the longest a tool call may spend reading a share (seconds): callers cut a call off after 120 s
CALL_TIMEOUT_MAX = 100.0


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


def _get_call_timeout(env: Mapping[str, str], name: str, default: float) -> float:
    value = _get_float(env, name, default)
    if value > CALL_TIMEOUT_MAX:
        raise ValueError(f"{name} must be <= {CALL_TIMEOUT_MAX:g} (callers give up after 120 s)")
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


def _get_list(env: Mapping[str, str], name: str, default: tuple[str, ...], *, lower: bool = False) -> tuple[str, ...]:
    """Comma-separated list. Unset = default; set but empty = empty list (e.g. no site without seeders)."""
    if name not in env or env.get(name) is None:
        return default
    items = [x.strip() for x in str(env[name]).split(",") if x.strip()]
    return tuple(x.lower() for x in items) if lower else tuple(items)


# BT sites enabled for search (Owner 2026-12-15, M-904): the five sites reachable from home.
SEARCH_BT_SITES = ("dmhy", "mikan", "acgrip", "nyaa", "thepiratebay")
# Sites whose seeder counts mean nothing: mikan / acgrip definitions in Prowlarr hard-code seeders=1,
# dmhy's RSS has none (M-904). Remove a site here once S9 shows Prowlarr returns real counts for it.
SEARCH_NO_SEEDER_SITES = ("dmhy", "mikan", "acgrip")
# Release groups that may lift a candidate from a site without seeders to high (M-904, Owner may edit).
SEARCH_TRUSTED_GROUPS = ("VCB-Studio", "DBD-Raws", "LoliHouse", "Judas", "GM-Team", "桜都字幕组", "喵萌奶茶屋")


def validate_drive_dir(path: str) -> str:
    """A directory setting (Quark drive / OpenList path): absolute, below the root, no '..'.
    No backslash (M-936 review R2): OpenList treats it as a path separator (`utils.FixAndCleanPath`), so
    `/a/b\\c` would be checked here as one name but routed by OpenList as `/a/b/c`."""
    raw = path or ""
    if "\\" in raw or not raw.isprintable():
        raise ValueError(f"directory setting {raw!r} must not contain a backslash or control characters")
    path = "/" + raw.strip().strip("/")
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

    # ---- capacity guard (M-864, one pool for downloads and Quark transfers) ----
    # The keep-free reserve is min_free_bytes / min_free_percent below (shared with the Quark transfer).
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

    # Quark share transfer (M-865). M-936 (Owner 2026-12-16): the Quark official Agent authorization. The
    # token file is written by the Owner's one-time `media-mcp-quark-auth login` and rotated by media-mcp in
    # place (0600, in the state volume); settings only hold its path, never a token. client id / sign key:
    # the public constants of Quark's own Agent CLI ("wild" mode, the same for every user), overridable.
    quark_token_file: str = "/state/quark-open/token.json"
    quark_open_client_id: str = "third_party_agent"
    quark_open_sign_key: str = "cf134812e2de4032bd1cb7c3727e84b3"
    # Dedicated folder in the Quark drive; each job saves into <quark_save_dir>/<job_id>.
    quark_save_dir: str = "/media-mcp"
    # The same dedicated folder as seen through OpenList (QuarkTV storage mounted at /mouse/quark, S0),
    # and OpenList's path for VideoStation/downloading.
    quark_openlist_save_dir: str = "/mouse/quark/media-mcp"
    openlist_downloading_dir: str = "/local/downloading"
    # M-1026: OpenList's path for share/.media-mcp/downloading, where games arrive. Empty = OpenList cannot write there
    # (yet): Quark transfers of type game are refused, everything else works.
    openlist_share_downloading_dir: str = ""
    quark_task_timeout: float = 120.0
    # M-1025: reading a share inside one tool call. The caller gives up after 120 s, so both limits stay below
    # CALL_TIMEOUT_MAX: a preview returns what it has by then (or after so many listing requests), a transfer whose
    # selection cannot be read completely by then is refused (choose a smaller part).
    quark_preview_timeout: float = 60.0
    quark_preview_max_requests: int = 150
    quark_check_timeout: float = 80.0
    # M-1026: reading the games on the NAS (both folders together) to tell what is there already, inside one tool call. Not
    # read completely by then = refused. Measured: about 25 s for 66,000 files on a busy NAS; twice that, and two calls
    # that wait for each other (media_organize) still stay below the 120 s. A Quark transfer reads the share first and
    # shortens this to what is left of its call (quark_transfer.CALL_LIMIT).
    games_check_timeout: float = 50.0
    # M-1017: OpenList's copy onto the NAS fails only after this long without any progress (seconds); there is no
    # limit on the whole copy any more (OPENLIST_COPY_TIMEOUT is ignored).
    copy_stall_timeout: float = 3600.0
    copy_poll_interval: float = 10.0
    # M-1024: how long (seconds) a transfer waits, in the background, for OpenList to show what Quark just made (the new
    # job folder, then the files saved into it) before it fails; looked at every copy_poll_interval.
    openlist_show_timeout: float = 120.0
    # NAS reserve kept free on VideoStation (same volume as the cluster databases, S0 / M-860):
    # reserve = max(min_free_bytes, min_free_percent of the volume); needed = size * 1.2 + reserve
    # + what in-flight transfers still have to write.
    min_free_bytes: int = 500 * 1024**3
    min_free_percent: float = 5.0
    # Kill switch: false makes quark_share_save refuse new transfers (rollback without a new image).
    quark_transfer_enabled: bool = True
    # M-994 (Owner 2026-12-21): delete a transfer's own Quark job folder (into Quark's recycle bin) once the NAS
    # copy matched the share file by file. false keeps the folders (rollback without a new image).
    quark_cleanup_enabled: bool = True

    # ---- resource search (M-916, S11) ----
    # Empty URL = that source is reported unavailable; the other one still works.
    prowlarr_url: str = ""
    prowlarr_api_key: str = ""
    pansou_url: str = ""
    pansou_token: str = ""
    # Per backend request; PanSou fans out to many channels / plugin sites per search.
    search_timeout: float = 45.0
    search_bt_sites: tuple[str, ...] = SEARCH_BT_SITES
    search_no_seeder_sites: tuple[str, ...] = SEARCH_NO_SEEDER_SITES
    search_trusted_groups: tuple[str, ...] = SEARCH_TRUSTED_GROUPS
    # PanSou sources (e.g. `tg:somechannel`, `plugin:xyz`) known to post ads; never rated high.
    search_quark_ad_sources: tuple[str, ...] = ()
    # Candidates are kept in memory this long (seconds) for the download / transfer step (S12).
    search_candidate_ttl: float = 1800.0
    # Quark links checked through PanSou per search (the rest are reported unchecked).
    search_quark_check_limit: int = 60
    # Downloads + Quark transfers one caller (`sub`) may start per Asia/Shanghai calendar day (M-917,
    # Owner 2026-12-15: 10). Counted from the job records, so a restart does not reset it.
    daily_job_limit: int = 10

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
            size_factor=_get_float(env, "MEDIA_MCP_SIZE_FACTOR", defaults.size_factor, minimum=1.0, strict=False),
            max_active_downloads=_get_int(env, "MEDIA_MCP_MAX_ACTIVE_DOWNLOADS", defaults.max_active_downloads, minimum=1),
            blocked_host_suffixes=tuple(
                x.strip().lower() for x in _get(env, "MEDIA_MCP_BLOCKED_HOST_SUFFIXES").split(",") if x.strip()
            ),
            downloader_egress_isolated=_get_bool(env, "MEDIA_MCP_DOWNLOADER_EGRESS_ISOLATED", defaults.downloader_egress_isolated),
            poll_interval=_get_float(env, "MEDIA_MCP_POLL_INTERVAL", defaults.poll_interval),
            metadata_timeout=_get_float(env, "MEDIA_MCP_METADATA_TIMEOUT", defaults.metadata_timeout),
            ingest_timeout=_get_float(env, "MEDIA_MCP_INGEST_TIMEOUT", defaults.ingest_timeout),
            quark_token_file=_get(env, "QUARK_TOKEN_FILE") or posixpath.join(
                _get(env, "MEDIA_MCP_STATE_DIR", defaults.state_dir) or defaults.state_dir, "quark-open", "token.json"
            ),
            quark_open_client_id=_get(env, "QUARK_OPEN_CLIENT_ID") or defaults.quark_open_client_id,
            quark_open_sign_key=_get(env, "QUARK_OPEN_SIGN_KEY") or defaults.quark_open_sign_key,
            quark_save_dir=validate_drive_dir(_get(env, "QUARK_SAVE_DIR") or defaults.quark_save_dir),
            quark_openlist_save_dir=validate_drive_dir(_get(env, "QUARK_OPENLIST_SAVE_DIR") or defaults.quark_openlist_save_dir),
            openlist_downloading_dir=validate_drive_dir(_get(env, "OPENLIST_DOWNLOADING_DIR") or defaults.openlist_downloading_dir),
            openlist_share_downloading_dir=(
                validate_drive_dir(_get(env, "OPENLIST_SHARE_DOWNLOADING_DIR")) if _get(env, "OPENLIST_SHARE_DOWNLOADING_DIR") else ""
            ),
            quark_task_timeout=_get_float(env, "QUARK_TASK_TIMEOUT", defaults.quark_task_timeout),
            quark_preview_timeout=_get_call_timeout(env, "QUARK_PREVIEW_TIMEOUT", defaults.quark_preview_timeout),
            quark_preview_max_requests=_get_int(
                env, "QUARK_PREVIEW_MAX_REQUESTS", defaults.quark_preview_max_requests, minimum=1),
            quark_check_timeout=_get_call_timeout(env, "QUARK_CHECK_TIMEOUT", defaults.quark_check_timeout),
            games_check_timeout=_get_call_timeout(env, "GAMES_CHECK_TIMEOUT", defaults.games_check_timeout),
            copy_stall_timeout=_get_float(env, "OPENLIST_COPY_STALL_TIMEOUT", defaults.copy_stall_timeout),
            copy_poll_interval=_get_float(env, "OPENLIST_COPY_POLL_INTERVAL", defaults.copy_poll_interval),
            openlist_show_timeout=_get_float(env, "OPENLIST_SHOW_TIMEOUT", defaults.openlist_show_timeout),
            min_free_bytes=_get_int(env, "MEDIA_MCP_MIN_FREE_BYTES", defaults.min_free_bytes),
            min_free_percent=_get_percent(env, "MEDIA_MCP_MIN_FREE_PERCENT", defaults.min_free_percent),
            quark_transfer_enabled=_get_bool(env, "QUARK_TRANSFER_ENABLED", defaults.quark_transfer_enabled),
            quark_cleanup_enabled=_get_bool(env, "QUARK_CLEANUP_ENABLED", defaults.quark_cleanup_enabled),
            prowlarr_url=_get(env, "PROWLARR_URL").rstrip("/"),
            prowlarr_api_key=_get(env, "PROWLARR_API_KEY"),
            pansou_url=_get(env, "PANSOU_URL").rstrip("/"),
            pansou_token=_get(env, "PANSOU_TOKEN"),
            search_timeout=_get_float(env, "MEDIA_SEARCH_TIMEOUT", defaults.search_timeout),
            search_bt_sites=_get_list(env, "MEDIA_SEARCH_BT_SITES", SEARCH_BT_SITES, lower=True),
            search_no_seeder_sites=_get_list(env, "MEDIA_SEARCH_NO_SEEDER_SITES", SEARCH_NO_SEEDER_SITES, lower=True),
            search_trusted_groups=_get_list(env, "MEDIA_SEARCH_TRUSTED_GROUPS", SEARCH_TRUSTED_GROUPS),
            search_quark_ad_sources=_get_list(env, "MEDIA_SEARCH_QUARK_AD_SOURCES", (), lower=True),
            search_candidate_ttl=_get_float(env, "MEDIA_SEARCH_CANDIDATE_TTL", defaults.search_candidate_ttl),
            search_quark_check_limit=_get_int(env, "MEDIA_SEARCH_QUARK_CHECK_LIMIT", defaults.search_quark_check_limit),
            daily_job_limit=_get_int(env, "MEDIA_MCP_DAILY_JOB_LIMIT", defaults.daily_job_limit, minimum=1),
        )
