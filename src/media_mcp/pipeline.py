"""Task pipeline (M-864): direct link / magnet / .torrent -> aria2 -> organize -> Jellyfin.

Job life cycle (one JSON file per job, see jobs.py):

    queued -> downloading -> downloaded -> organizing -> organized -> ingesting -> done   (movie/tv/anime)
                                                    \\-> done                              (game / other)
    any step -> failed;  queued/downloading/downloaded -> cancelled (media_job_cancel)

Guard rails:
- every job downloads into its own new staging dir: `VideoStation/downloading/<job_id>` (video) or
  `share/.media-mcp/downloading/<job_id>` (game / other, same export as their targets, S0 option A).
  Every add call passes that `dir` and adds the task *paused*; `getOption` must report the dir back
  before anything is unpaused, or the task is removed;
- submission is serialized with everything else on the job: the job lock is taken before the job
  record exists and held until the gid is recorded. If aria2's answer to the add call is lost, the
  job's tasks are found by their staging dir (they are paused, so they cannot write meanwhile);
- capacity: `CapacityGuard` (shared with the Quark transfer) refuses when free space minus running
  reservations minus max(500 GiB, 5%) is below size x 1.2, and caps active downloads at 3.
  Direct links: sized with HEAD / Range before anything is created, then handed to aria2 as a
  one-file Metalink with that size, so aria2 aborts on any other length before writing (write-time
  cap). Magnets: metadata first (`pause-metadata`); .torrent links: fetched by media-mcp (16 MiB
  cap) and added with addTorrent. Torrents are sized from the metadata, reserved, and only then
  unpaused; their pieces cannot exceed that size. The monitor still compares what aria2 reports (and,
  on completion, what is on disk) with the reservation; a download that no longer fits the rule is
  stopped and its staging dir removed;
- a job only gives up its reservation and slot (failed / cancelled) once aria2 confirms that none of
  its tasks runs any more. Until then it stays `queued` / `downloading` with `stopping` set, and the
  monitor keeps trying;
- duplicates are checked before any file data is fetched, against the identity fixed at download
  time (`target`): movie / tv / anime need `name` ("Title (Year)"), other needs its category, games are
  compared with both games folders (games.py, M-1026). media_organize uses the same identity and refuses another
  one. Torrents are checked again on their real file list after metadata, before unpausing. Files whose names do not
  give the right season / episode (a multi-season pack) get them from media_download's `episode_overrides` (M-1024),
  checked and fixed the same way;
- sources: host checks, plus media-mcp's own requests (size probe, .torrent fetch) connect only to
  public addresses (netguard.py) and aria2 gets the vetted final URL; aria2's own connections are
  isolated by the downloader's egress NetworkPolicy, which the deployment must confirm
  (MEDIA_MCP_DOWNLOADER_EGRESS_ISOLATED) or downloads are refused;
- per-job lock: submit / cancel / organize / ingest / the monitor never act on one job concurrently;
- archives (M-1021): media_extract (extract.py) unpacks them inside the staging dir while the job stays `downloaded`;
  meanwhile organize and cancel refuse the job. organize refuses a movie / tv / anime download with zip files that were
  not unpacked yet (the job could not be unpacked any more afterwards), unless told to leave them;
- seeding is off (`seed-time=0`), so finished files are not held open by aria2 while being moved;
- organize moves files only between the staging dir and the whitelisted library folders of the same
  export, never overwrites (the whole plan is checked first, every move refuses an existing target),
  and rolls back what it moved when a move fails. It is recorded on the job before anything moves;
- organizing a part (M-1029): media_organize(files=[...]) places only the files the caller names, the others stay in the
  staging dir and the job says which are where (`partial`); it may be called again for them while the job is `organized` or
  `done`. `organize_plan.moves` then holds every file of the job that is in the library (the check before a Quark cleanup
  looks there), media_ingest waits for those Jellyfin has not shown yet, never for files that were left. The choice is the
  caller's: what the library already holds is only reported, by the dry run (in_library.py), and never a rule here;
- library files are exchanged for better ones of a job only by media_replace (replace.py, M-1050), when the user asked for it.
  The replaced files wait in the job's staging dir (`replace.dir`): they are not part of the download, so organize leaves them alone
  and cancel refuses the job;
- nothing is deleted except the job's own staging dir (cancel before organize, or a download that
  broke the capacity rule), and only after aria2 confirmed the stop; what organize left in it goes only when the calling agent
  says so (staging_cleanup.py, M-1047);
- a call is answered in time (callwatch.py, M-1035): waiting for its turn, the locks and all reading count. Too late before the
  job is written / the first file is moved = refused; after that the work goes on and the caller gets the job_id. An organize
  whose outcome is not on the job (restart, the NAS did not take the record) ends as failed and says where each file is
  (`_settle_interrupted`); nothing is moved again or tidied up;
- every call is attributed to the verified caller (auth.py) and written to the audit log;
- M-917: at most `daily_job_limit` jobs per caller per Asia/Shanghai day (guards.DailyQuota, checked
  again under the NAS pool lock right before the job record is written, shared with Quark transfers);
  executables (guards.executable_files) are refused in every torrent's file list (whatever the type) and
  in the file of every non-`other` direct link, before any file data is fetched (type other keeps
  accepting installers from direct http(s) links only). A search candidate (`candidate`) is recorded on the
  job and in the audit log: id, source, trust, whether the agent started it without the user choosing.
  Every torrent job records its info hash (candidate, magnet btih, or the fetched .torrent); the same
  torrent in a job in progress or done is refused under the pool lock, before the staging folder exists
  (guards.live_duplicate), whichever entry point started either. For candidates, the torrent aria2 actually holds must carry the
  candidate's info_hash before it is unpaused.
"""

from __future__ import annotations

import asyncio
import ipaddress
import logging
import posixpath
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable
from urllib.parse import parse_qs, quote, unquote, urlsplit, urlunsplit

import anyio
import httpx

from .archives import archive_summary, split_archives
from .aria2 import Aria2Client, Aria2NotFound, make_metalink
from .audit import AuditLog
from .auth import Caller
from .callwatch import CallerWatch
from .capacity import INFLOW_STATUSES, CapacityGuard
from .config import Settings
from .errors import (
    BackendError,
    CallerGoneError,
    CallTimeError,
    CapacityError,
    ConflictError,
    DisabledError,
    MediaMCPError,
    NotFoundError,
)
from . import in_library
from .games import check_games, game_library, plan_game
from .guards import (
    DailyQuota,
    duplicate_refusal,
    executable_files,
    executable_refusal,
    live_duplicate,
    torrent_info_hash,
)
from .jellyfin import JellyfinClient
from .jobs import (
    ACTIVE_STATUSES,
    FINAL_STATUSES,
    JOB_TYPES,
    NEXT_CHECK_INGEST,
    NEXT_CHECK_LATER,
    NEXT_GAME_DONE,
    NEXT_PART_LEFT,
    STAGING,
    VIDEO_TYPES,
    JobStore,
    being_replaced,
    holds_replaced,
    job_target,
    manifest_mismatch,
    new_job_id,
    refuse_while_extracting,
    unfinished_swaps,
    without_replaced,
)
from .netguard import PublicOnlyTransport
from .naming import (
    LIBRARIES,
    MULTI_SEASON_HINT,
    check_category,
    check_season,
    check_year,
    clean_name,
    episode_code,
    episode_number,
    episode_numbers,
    episode_target,
    find_same_title,
    main_videos,
    parse_override,
    plan_movie,
    plan_other,
    plan_series,
    same_name,
    subtitles_of,
    unknown_overrides,
)
from .progress import marked
from .search import info_hash_from_magnet, normalize_info_hash
from .storage import Storage, human_bytes

log = logging.getLogger("media_mcp.pipeline")

MAX_BACKEND_ERRORS = 30
CRASH_RETRY_MAX_DELAY = 60.0  # seconds between stop attempts after a monitor error
CANCEL_WAIT_POLLS = 30
FAST_POLLS = 10  # first polls of a new download are quick, so a size overrun is caught early
TORRENT_MAX_BYTES = 16 * 1024 * 1024
# copies of uploaded metadata aria2 may keep in the dir (rpc-save-upload-metadata); never library content
_JOB_DIR = re.compile(r"^\d{8}-\d{6}-[0-9a-f]{6}$")  # jobs.new_job_id()
_ARIA2_META = re.compile(r"^[0-9a-f]{40}\.(?:meta4|torrent)$")
BLOCKED_SUFFIXES = (".local", ".localdomain", ".internal", ".svc", ".cluster.local", ".lan", ".home", ".arpa")
_BTIH = re.compile(r"^(?:[0-9a-fA-F]{40}|[A-Za-z2-7]{32})$")
_YEAR_IN_NAME = re.compile(r"^(.*?)\s*\((\d{4})\)\s*$")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


# ---- sources ----


@dataclass(frozen=True)
class SourceRef:
    kind: str  # "http" | "bittorrent"
    url: str  # what aria2 gets (kept in memory and in aria2 only)
    display: str  # redacted form stored on the job and in the audit log

    @property
    def is_magnet(self) -> bool:
        return self.url.lower().startswith("magnet:")


def check_public_host(host: str, extra_blocked: tuple[str, ...] = ()) -> None:
    host = (host or "").strip("[]").rstrip(".").lower()
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if ip is not None:
        if not ip.is_global:
            raise MediaMCPError(f"source host {host} is not a public internet address")
        return
    blocked = BLOCKED_SUFFIXES + tuple(s.lower() if s.startswith(".") else "." + s.lower() for s in extra_blocked)
    if not host or "." not in host or host == "localhost" or any(host.endswith(s) or host == s[1:] for s in blocked):
        raise MediaMCPError(f"source host {host!r} is not a public internet host")


def redact_source(url: str) -> str:
    """Drop what may carry credentials: URL user info, query string, fragment; magnet trackers."""
    if url.lower().startswith("magnet:"):
        q = parse_qs(url[len("magnet:?"):])
        parts = [f"xt={x}" for x in q.get("xt", [])[:1]] + [f"dn={quote(d)}" for d in q.get("dn", [])[:1]]
        return ("magnet:?" + "&".join(parts))[:1000]
    p = urlsplit(url)
    netloc = (p.hostname or "") + (f":{p.port}" if p.port else "")
    out = urlunsplit((p.scheme, netloc, p.path, "", ""))
    if p.query:
        out += "?<redacted>"
    return out[:1000]


def parse_source(source: str, extra_blocked: tuple[str, ...] = ()) -> SourceRef:
    s = (source or "").strip()
    if not s:
        raise MediaMCPError("source must not be empty")
    if len(s) > 8192 or any(c in s for c in "\r\n\t "):
        raise MediaMCPError("source must be a single URL or magnet link (no whitespace)")
    if s.lower().startswith("magnet:?"):
        q = parse_qs(s[len("magnet:?"):])
        hashes = [x[len("urn:btih:"):] for x in q.get("xt", []) if x.lower().startswith("urn:btih:")]
        if not hashes or not _BTIH.match(hashes[0]):
            raise MediaMCPError("magnet link needs xt=urn:btih:<40 hex or 32 base32 characters>")
        return SourceRef("bittorrent", s, redact_source(s))
    p = urlsplit(s)
    if p.scheme.lower() not in ("http", "https") or not p.hostname:
        raise MediaMCPError("source must be an http(s) URL, an http(s) .torrent URL or a magnet link")
    if p.username or p.password:
        raise MediaMCPError("URLs with user:password are not accepted")
    host = p.hostname.lower()
    if host == "pan.quark.cn" or host.endswith(".quark.cn"):
        raise MediaMCPError("Quark share links go through the Quark transfer, not media_download")
    check_public_host(host, extra_blocked)
    kind = "bittorrent" if p.path.lower().endswith(".torrent") else "http"
    return SourceRef(kind, s, redact_source(s))


def safe_redact(source: str) -> str:
    try:
        return redact_source((source or "").strip())
    except ValueError:
        return "<unparseable>"


def split_title_year(name: str) -> tuple[str, int | None]:
    m = _YEAR_IN_NAME.match(name or "")
    if m:
        return m.group(1).strip(), int(m.group(2))
    return (name or "").strip(), None


def _int(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _content_length(resp: httpx.Response) -> int | None:
    raw = resp.headers.get("content-length")
    if raw and raw.isdigit() and not resp.headers.get("content-encoding"):
        return int(raw)
    return None


def _content_range_total(value: str | None) -> int | None:
    m = re.match(r"^\s*bytes\s+\d+-\d+/(\d+)\s*$", value or "")
    return int(m.group(1)) if m else None


class DirMismatch(BackendError):
    """aria2 reports another dir than the job's staging dir."""


def _staging_path(staging: dict[str, Any]) -> str:
    """Root-relative staging dir: `path` for downloads, `local_path` for Quark transfers (M-865)."""
    return str(staging.get("path") or staging.get("local_path") or "")


def _content_tree(tree: dict[str, Any]) -> dict[str, Any]:
    """storage.tree() without the metadata copies aria2 may save at the top of the dir."""
    files = [f for f in tree["files"] if not _ARIA2_META.match(f["path"])]
    return {**tree, "files": files, "bytes": sum(f["size"] for f in files)}


def _filename(resp: httpx.Response) -> str:
    cd = resp.headers.get("content-disposition", "")
    m = re.search(r"filename\*\s*=\s*(?:UTF-8|utf-8)''([^;]+)", cd)
    raw = unquote(m.group(1)) if m else ""
    if not raw:
        m = re.search(r'filename\s*=\s*"?([^";]+)"?', cd)
        raw = m.group(1) if m else ""
    if not raw:
        raw = unquote(posixpath.basename(resp.url.path or ""))
    try:
        return clean_name(posixpath.basename(raw.replace("\\", "/")), "filename")
    except MediaMCPError:
        return ""


# ---- pipeline ----


class Pipeline:
    def __init__(
        self,
        settings: Settings,
        *,
        aria2: Aria2Client,
        jellyfin: JellyfinClient,
        storage: Storage,
        jobs: JobStore,
        guard: CapacityGuard,
        audit: AuditLog,
        http_transport: httpx.AsyncBaseTransport | None = None,
        sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
        quota: DailyQuota | None = None,
    ) -> None:
        self._s = settings
        self.quota = quota if quota is not None else DailyQuota(jobs, settings.daily_job_limit)
        self._aria2 = aria2
        self._jellyfin = jellyfin
        self._storage = storage
        self._jobs = jobs
        self._guard = guard
        self._audit = audit
        # direct-link probes connect only to public addresses (netguard.py); tests inject a mock
        self._http_transport = http_transport if http_transport is not None else PublicOnlyTransport()
        self._sleep = sleep
        self._tasks: dict[str, asyncio.Task[Any]] = {}
        self._organize_lock = self.organize_lock = asyncio.Lock()  # replace.py moves library files under it too (M-1050)
        # one lock per job: every state check + the file / aria2 work that depends on it runs under it,
        # so cancel, organize, ingest and the monitor never act on the same job at once
        self._job_locks: dict[str, asyncio.Lock] = {}

    def _lock(self, job_id: str) -> asyncio.Lock:
        lock = self._job_locks.get(job_id)
        if lock is None:
            lock = self._job_locks[job_id] = asyncio.Lock()
        return lock

    job_lock = _lock  # extract.py starts under it (M-1021)

    # ---- small helpers ----

    async def _get(self, job_id: str) -> dict[str, Any]:
        return await anyio.to_thread.run_sync(self._jobs.get, job_id)

    async def _update(self, job_id: str, **kwargs: Any) -> dict[str, Any]:
        return await anyio.to_thread.run_sync(lambda: self._jobs.update(job_id, **kwargs))

    async def _fail(self, job_id: str, message: str, **fields: Any) -> dict[str, Any]:
        log.warning("job %s failed: %s", job_id, message)
        job = await self._update(job_id, status="failed", error=message, note=message, **fields)
        self._audit.write(event="job_failed", job_id=job_id, caller=job.get("caller", ""), reason=message)
        return job

    def _audit_call(self, tool: str, caller: Caller, **fields: Any) -> None:
        self._audit.write(event=tool, caller=caller.sub, caller_label=caller.label, **fields)

    @staticmethod
    def summary(job: dict[str, Any]) -> dict[str, Any]:
        keys = ("id", "type", "status", "name", "caller", "source", "dest", "error")
        out = {k: job.get(k) for k in keys}
        staging = job.get("staging") or {}
        if staging:
            out["staging"] = f"{staging.get('root')}/{_staging_path(staging)}"
        if job.get("progress"):
            out["progress"] = job["progress"]
        if job.get("stopping"):
            out["stopping"] = job["stopping"]
        return out

    def _spawn(self, job_id: str, fn: Callable[[str], Awaitable[Any]]) -> None:
        current = self._tasks.get(job_id)
        if current is not None and not current.done():
            return
        task = asyncio.get_running_loop().create_task(fn(job_id), name=f"media-mcp-{job_id}")
        self._tasks[job_id] = task

        def _done(t: asyncio.Task[Any], j: str = job_id) -> None:
            if self._tasks.get(j) is t:
                self._tasks.pop(j, None)

        task.add_done_callback(_done)

    async def wait_idle(self, timeout: float = 30.0) -> None:
        """Tests: wait until every background task finished."""
        with anyio.fail_after(timeout):
            while self._tasks:
                await asyncio.gather(*list(self._tasks.values()), return_exceptions=True)

    async def shutdown(self) -> None:
        tasks = list(self._tasks.values())
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def _dir_names(self, root: str, path: str) -> list[str]:
        try:
            listing = self._storage.list(root, path, 0, 1000)
        except MediaMCPError:
            return []
        return [e["name"] for e in listing.get("entries", []) if not e["name"].startswith(("@", "#", "."))]

    # ---- media_download ----

    def ensure_downloads_enabled(self) -> None:
        """The M-864 download switch: the deployment confirms the downloader's egress isolation."""
        if not self._s.downloader_egress_isolated:
            raise DisabledError(
                "未启用：下载开关关着。downloads are disabled: the deployment has not confirmed that the "
                "downloader's egress NetworkPolicy blocks private / cluster addresses "
                "(MEDIA_MCP_DOWNLOADER_EGRESS_ISOLATED)"
            )

    def _source_client(self) -> httpx.AsyncClient:
        """Client for media-mcp's own requests to a source: every hop host-checked here and connected
        through the public-only transport (netguard.py)."""
        extra = self._s.blocked_host_suffixes

        async def check(request: httpx.Request) -> None:
            check_public_host(request.url.host, extra)

        return httpx.AsyncClient(
            follow_redirects=True,
            max_redirects=5,
            timeout=self._s.http_timeout,
            transport=self._http_transport,
            event_hooks={"request": [check]},
            headers={"User-Agent": "media-mcp"},
        )

    async def _probe_http(self, url: str) -> tuple[int, str, str]:
        """(size, filename, final URL after redirects)."""
        size: int | None = None
        try:
            async with self._source_client() as client:
                resp = await client.head(url)
                final = resp
                if resp.status_code < 400:
                    size = _content_length(resp)
                if size is None:
                    async with client.stream("GET", url, headers={"Range": "bytes=0-0"}) as r:
                        final = r
                        if r.status_code == 206:
                            size = _content_range_total(r.headers.get("content-range"))
                        elif r.status_code == 200:
                            size = _content_length(r)
                        elif r.status_code >= 400:
                            raise MediaMCPError(f"the source answered HTTP {r.status_code}")
        except httpx.HTTPError as exc:
            raise BackendError(f"could not reach the source ({type(exc).__name__})") from exc
        if not size or size <= 0:
            raise MediaMCPError(
                "the source does not tell its size (no Content-Length / Content-Range); "
                "refusing because the capacity check needs it"
            )
        check_public_host(final.url.host, self._s.blocked_host_suffixes)
        return size, _filename(final), str(final.url)

    async def fetch_torrent(self, url: str) -> bytes:
        """A .torrent file from a public http(s) URL (public-only transport, 16 MiB cap)."""
        check_public_host(urlsplit(url).hostname or "", self._s.blocked_host_suffixes)
        return await self._fetch_torrent(url)

    async def _fetch_torrent(self, url: str) -> bytes:
        """Download a .torrent file (at most 16 MiB) so aria2 never fetches an unbounded body itself."""
        data = bytearray()
        try:
            async with self._source_client() as client, client.stream("GET", url) as r:
                if r.status_code >= 400:
                    raise MediaMCPError(f"the .torrent link answered HTTP {r.status_code}")
                check_public_host(r.url.host, self._s.blocked_host_suffixes)
                async for chunk in r.aiter_bytes():
                    data += chunk
                    if len(data) > TORRENT_MAX_BYTES:
                        raise MediaMCPError(f"the .torrent file is larger than {human_bytes(TORRENT_MAX_BYTES)}; refusing")
        except httpx.HTTPError as exc:
            raise BackendError(f"could not fetch the .torrent file ({type(exc).__name__})") from exc
        if not data.startswith(b"d") or b"4:info" not in data:
            raise MediaMCPError("the link did not return a .torrent file")
        return bytes(data)

    @staticmethod
    def _target_identity(type: str, name: str, category: str, season: int | None = None,
                         episode_overrides: dict[str, str] | None = None) -> dict[str, Any]:
        """What the job will become in the library, fixed before anything is downloaded. The duplicate
        check runs against it and media_organize must use the same identity (for tv / anime that
        includes the episode numbers, see _precheck_target)."""
        season = check_season(season)
        if season is not None and type not in ("tv", "anime"):
            raise MediaMCPError("season only applies to tv / anime")
        overrides: dict[str, str] = {}
        for path, value in (episode_overrides or {}).items():
            number = parse_override(value)
            if number is None:
                raise MediaMCPError(f"episode_overrides[{path!r}] must look like S01E02")
            overrides[path] = episode_code(number)
        if overrides and type not in ("tv", "anime"):
            raise MediaMCPError("episode_overrides only applies to tv / anime")
        if type in VIDEO_TYPES:
            if not name:
                raise MediaMCPError(
                    f'name is required for {type} (e.g. "Title (2020)"): it fixes the library title that the '
                    "duplicate check and media_organize both use"
                )
            title, year = split_title_year(name)
            out: dict[str, Any] = {"title": clean_name(title, "name"), "year": check_year(year)}
            if type != "movie":
                out["season"] = season
                if overrides:
                    out["overrides"] = overrides
            return out
        if type == "other":
            if not category:
                raise MediaMCPError(
                    "dest_hint is required for type other (category such as software/windows or os-images/linux): "
                    "it is the folder the duplicate check and media_organize both use"
                )
            return {"category": category}
        return {}  # game: identity = TitleID and version of each file, filled in by the precheck

    def _precheck_target(self, type: str, target: dict[str, Any], files: list[str],
                         no_executables: bool | None = None, sizes: dict[str, int] | None = None,
                         watch: CallerWatch | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
        """Duplicate check before any file data is downloaded (organize checks the exact targets again).

        `files` = what will be downloaded (relative paths): the probed file name of a direct link, or
        the torrent's file list once its metadata is known. Executables in it are refused for every type
        but `other`, and always when `no_executables` (torrents, search candidates): only a direct http(s)
        link of type other may be an installer. `sizes` = the sizes of `files`, as far as known (games). `watch`: the
        tool call that waits for this, if any. Returns
        (info for the caller, target with what the files add to the identity)."""
        if no_executables is None:
            no_executables = type != "other"
        bad = executable_files(files) if no_executables else []
        if bad:
            raise MediaMCPError(executable_refusal(bad, "文件列表"))
        info: dict[str, Any] = {}
        out = dict(target)
        if type == "movie":
            hits = find_same_title(self._dir_names("VideoStation", "Movie"), target["title"], target.get("year"))
            if hits:
                raise ConflictError(f"VideoStation/Movie/{hits[0]} already exists; not downloading a second copy")
        elif type in ("tv", "anime"):
            library, title = LIBRARIES[type], target["title"]
            hits = find_same_title(self._dir_names("VideoStation", library), title, target.get("year"))
            if len(hits) > 1:
                raise ConflictError(
                    f"several {library}/ folders match {title!r} ({', '.join(hits[:5])}); put the year in name"
                )
            folder = hits[0] if hits else ""
            if folder:
                info["existing_series_folder"] = [f"VideoStation/{library}/{folder}"]
            # episode numbers by the rule media_organize uses (naming.episode_number, with the season
            # given to media_download); recorded on the job, and media_organize cannot renumber them
            episodes: dict[str, str | None] = {}
            seen: dict[str, str] = {}
            videos = [v["path"] for v in main_videos([{"path": p, "size": 0} for p in files])]
            given = target.get("overrides") or {}
            wrong = unknown_overrides(given, videos) if files else ""
            if wrong:
                raise MediaMCPError(f"{wrong.lstrip('; ')}; its video files: {', '.join(videos[:10])}")
            for path in videos:
                number = parse_override(given[path]) if path in given else episode_number(path, target.get("season"))
                if number is None:
                    episodes[path] = None
                    continue
                episodes[path] = episode_code(number)
                rel = episode_target(library, folder or "?", title, number, path)
                if rel in seen:
                    raise ConflictError(
                        f"{seen[rel]} and {path} would both become {episode_code(number)}; refusing. "
                        + MULTI_SEASON_HINT.format(how="call media_download again with",
                                                   base="the download (video_files in media_job_status lists them all)")
                    )
                seen[rel] = path
                if folder and self._storage.exists("VideoStation", rel):
                    raise ConflictError(f"VideoStation/{rel} already exists; not downloading it again")
            unnumbered = [p for p, code in episodes.items() if code is None]
            if folder and unnumbered:
                raise MediaMCPError(
                    f"cannot tell the episode number of {', '.join(unnumbered[:5])}, so it cannot be checked against "
                    f"VideoStation/{library}/{folder} before downloading; refusing (names need SxxEyy, 1x02, "
                    "\" - 02\" or 第2集)"
                )
            if files:
                out["episodes"] = episodes
        elif type == "game":
            if files:
                out["games"], info["games"] = check_games(
                    [{"path": f, "size": (sizes or {}).get(f)} for f in files],
                    self._games_there(watch))
        elif type == "other":
            category = target["category"]
            for top in sorted({p.split("/", 1)[0] for p in files if p}):
                if self._storage.exists("share", f"{category}/{top}"):
                    raise ConflictError(f"share/{category}/{top} already exists")
        return info, out

    def _games_there(self, watch: CallerWatch | None) -> list[dict[str, Any]]:
        limit = self._s.games_check_timeout
        return game_library(self._storage, limit) if watch is None else watch.read(lambda s: game_library(self._storage, s), limit)

    async def download(self, *, source: str, type: str, name: str, dest_hint: str, caller: Caller,
                       season: int | None = None, torrent: bytes | None = None, torrent_display: str = "",
                       candidate: dict[str, Any] | None = None, episode_overrides: dict[str, str] | None = None,
                       watch: CallerWatch | None = None) -> dict[str, Any]:
        """`source` = link / magnet; or `torrent` = .torrent bytes already fetched (search candidates,
        acquire.py), shown as `torrent_display`. `candidate` = the search candidate it came from. `watch` = the tool call,
        which this accepts right before the job is written."""
        watch = watch or CallerWatch()
        # recorded with every audit line of this call (M-917: caller, candidate, source, auto or chosen)
        cand = {"candidate": candidate} if candidate else {}
        shown_source = (torrent_display or "torrent") if torrent is not None else safe_redact(source)
        try:
            if type not in JOB_TYPES:
                raise MediaMCPError(f"type must be one of {', '.join(JOB_TYPES)}")
            if torrent is not None:
                ref = SourceRef("bittorrent", "", shown_source)
            else:
                ref = parse_source(source, self._s.blocked_host_suffixes)
            name = clean_name(name, "name") if (name or "").strip() else ""
            dest_hint = (dest_hint or "").strip()[:200]
            category = check_category(dest_hint) if (type == "other" and dest_hint) else ""
            self.ensure_downloads_enabled()
            target = self._target_identity(type, name, category, season, episode_overrides)
            await anyio.to_thread.run_sync(self.quota.check, caller.sub)  # early; again under the pool lock
        except MediaMCPError as exc:
            self._audit_call("media_download", caller, outcome="refused", type=type, source=shown_source,
                             reason=str(exc), **cand)
            raise
        root, prefix = STAGING[type]
        size: int | None = None
        filename = ""
        aria2_url = ref.url
        try:
            if ref.kind == "http":
                # aria2 gets the vetted final URL, so it does not follow redirects media-mcp has not checked
                size, filename, aria2_url = await self._probe_http(ref.url)
                filename = filename or "download"
            elif torrent is None and not ref.is_magnet:
                torrent = await self._fetch_torrent(ref.url)
            # the torrent's identity, the same whichever entry point (link / search candidate) is used
            info_hash = str((candidate or {}).get("info_hash") or "").lower()
            if not info_hash and ref.is_magnet:
                info_hash = info_hash_from_magnet(ref.url)
            elif not info_hash and torrent is not None:
                info_hash = torrent_info_hash(torrent)
            precheck, target = await anyio.to_thread.run_sync(
                self._precheck_target, type, target, [filename] if filename else [],
                True if (candidate or ref.kind == "bittorrent") else None, {filename: size} if filename and size else None,
                watch,
            )
        except MediaMCPError as exc:
            self._audit_call("media_download", caller, outcome="refused", type=type, source=ref.display, reason=str(exc),
                             **cand)
            raise

        aria2_root = self._s.aria2_roots[root]
        job_id = new_job_id()
        path = f"{prefix}/{job_id}"
        written = False

        def create(reservation: dict[str, Any] | None, report: dict[str, Any] | None) -> dict[str, Any]:
            # under the NAS pool lock (guard.admit), together with writing the job: concurrent calls can
            # neither overrun the daily limit nor both start the same candidate torrent
            nonlocal written
            self.quota.check(caller.sub)
            dup = live_duplicate(self._jobs, info_hash=info_hash) if info_hash else None
            if dup:
                raise ConflictError(duplicate_refusal(dup, "种子"))
            fields = dict(
                backend="aria2",
                source_kind=ref.kind,
                caller_label=caller.label,
                name=name or filename,
                dest_hint=dest_hint,
                target=target,
                staging={"root": root, "path": path, "aria2_dir": posixpath.join(aria2_root, path)},
                aria2={"gid": "", "phase": "submitting"},
                reservation=reservation,
                capacity=report,
                total_bytes=size,
                info_hash=info_hash or None,
                **cand,
            )
            watch.commit(job_id)  # after every wait (pool lock, NAS): only in time, and for a caller that is still there
            job = self._jobs.create(type=type, source=ref.display, caller=caller.sub, job_id=job_id, extra=fields)
            written = True
            try:
                self._storage.make_new_dir(root, path)
            except Exception as exc:
                msg = str(exc) if isinstance(exc, MediaMCPError) else f"cannot create {root}/{path} ({type_name(exc)})"
                self._jobs.update(job_id, status="failed", error=msg, note=msg)
                raise MediaMCPError(msg) from exc
            note = f"accepted from {caller.label}; staging {root}/{path}"
            if size is not None:
                note += f"; {human_bytes(size)} reserved x{self._guard.size_factor:g}"
            return self._jobs.update(job["id"], note=note)

        # the job lock is taken before the job record exists: cancel / the monitor see it only once the
        # gid is recorded (or the submission was settled)
        async with self._lock(job_id):
            try:
                job = await anyio.to_thread.run_sync(lambda: self._guard.admit(root=root, size_bytes=size, create=create))
            except MediaMCPError as exc:
                self._audit_call("media_download", caller, outcome="refused", type=type, source=ref.display,
                                 reason=str(exc), **cand)
                raise
            except Exception:
                if written:
                    self._spawn(job_id, self._monitor)  # see below
                raise
            try:
                job = await self._submit(job, ref, aria2_url, filename, size, torrent)
                submit_error: MediaMCPError | None = None
            except MediaMCPError as exc:
                submit_error = exc
            except Exception:  # the NAS did not take the record: the monitor finds out what aria2 has and settles the job
                self._spawn(job_id, self._monitor)
                raise
        if submit_error is not None:
            self._audit_call("media_download", caller, outcome="failed", job_id=job_id, type=type, source=ref.display,
                             reason=str(submit_error), **cand)
            if (await self._get(job_id)).get("status") in INFLOW_STATUSES:
                self._spawn(job_id, self._monitor)  # still stopping: keep trying
            raise submit_error

        self._audit_call(
            "media_download",
            caller,
            outcome="accepted",
            job_id=job_id,
            type=type,
            source=ref.display,
            staging=f"{root}/{path}",
            size_bytes=size,
            **cand,
        )
        self._spawn(job_id, self._monitor)
        out = self.summary(job)
        out.update(
            {
                "job_id": job_id,
                "source_kind": ref.kind,
                "size_bytes": size,
                "capacity": job.get("capacity"),
                "target": target,
                "next": NEXT_CHECK_LATER,
            }
        )
        out.update(precheck)
        return out

    async def _submit(self, job: dict[str, Any], ref: SourceRef, url: str, filename: str, size: int | None,
                      torrent: bytes | None) -> dict[str, Any]:
        """Hand the job to aria2 (job lock held). Everything is added paused and only unpaused after
        the dir check; a torrent file stays paused until the monitor has checked and reserved it."""
        job_id, staging = job["id"], job["staging"]
        options = {
            "dir": staging["aria2_dir"],
            "pause": "true",
            "seed-time": "0",
            "allow-overwrite": "false",
            "rpc-save-upload-metadata": "false",
        }
        try:
            if ref.kind == "http":
                assert size is not None
                gids = await self._aria2.add_metalink(make_metalink(url, filename, size), options)
                if len(gids) != 1:
                    job = await self._abort(job, f"aria2 made {len(gids)} downloads out of one link", gids=gids)
                    raise MediaMCPError(f"job {job_id}: aria2 made {len(gids)} downloads out of one link; {self._outcome(job)}")
                gid, phase = gids[0], "download"
            elif torrent is not None:
                gid, phase = await self._aria2.add_torrent(torrent, options), "torrent"
            else:
                gid, phase = await self._aria2.add_uri([url], {**options, "pause-metadata": "true"}), "metadata"
        except BackendError as exc:
            # the answer may be lost although aria2 took the task: find it by the job's staging dir
            reason = f"aria2 did not confirm the submission ({exc})"
            job = await self._abort(job, reason, gids=[], lookup=True)
            raise BackendError(f"job {job_id}: {reason}; {self._outcome(job)}") from exc
        # recorded before the dir check so a restart finds the task; `dir_ok` stays False until the
        # check passes and nothing (monitor, downloader_resume) unpauses a task without it
        aria2 = {"gid": gid, "phase": phase, "unpaused": False, "dir_ok": False}
        job = await self._update(job_id, aria2=aria2)
        try:
            await self._assert_dir(gid, staging["aria2_dir"])
        except DirMismatch as exc:
            job = await self._abort(job, str(exc))
            raise MediaMCPError(f"job {job_id}: {exc}; {self._outcome(job)}") from exc
        except BackendError as exc:
            job = await self._abort(job, f"could not check the dir aria2 uses ({exc})")
            raise BackendError(f"job {job_id}: could not check the dir aria2 uses ({exc}); {self._outcome(job)}") from exc
        aria2["dir_ok"] = True
        job = await self._update(job_id, aria2=aria2)
        if phase != "torrent":  # direct link: reserved and size-capped; magnet: only fetches metadata
            try:
                await self._aria2.unpause(gid)
                aria2["unpaused"] = True
            except BackendError as exc:  # stays paused; the monitor unpauses it
                log.warning("job %s: unpause %s failed (%s); the monitor retries", job_id, gid, exc)
        wait = {"metadata": "; waiting for torrent metadata before reserving space",
                "torrent": "; checking the torrent's files and reserving space before it starts"}.get(phase, "")
        return await self._update(
            job_id,
            status="downloading",
            aria2=aria2,
            note=f"submitted to aria2 (gid {gid}, dir {staging['aria2_dir']}){wait}",
        )

    async def _assert_dir(self, gid: str, expected: str) -> None:
        option = await self._aria2.get_option(gid)
        actual = str(option.get("dir", "")).rstrip("/")
        if actual != expected.rstrip("/"):
            raise DirMismatch(f"aria2 reports dir {actual!r} instead of {expected!r}")

    # ---- stopping a job ----

    @staticmethod
    def _job_gids(job: dict[str, Any]) -> list[str]:
        a = job.get("aria2") or {}
        gids = [a.get("gid"), a.get("metadata_gid")] + list((job.get("stopping") or {}).get("gids") or [])
        return list(dict.fromkeys(g for g in gids if g))

    @staticmethod
    def _outcome(job: dict[str, Any]) -> str:
        if job.get("status") in INFLOW_STATUSES:
            return ("aria2 has not confirmed that it stopped; the job keeps its space reservation and slot "
                    "while media-mcp keeps trying (see media_job_status)")
        return "nothing of it runs in aria2 any more"

    async def _try_remove(self, gid: str) -> None:
        try:
            await self._aria2.force_remove(gid)
        except MediaMCPError as exc:  # whether it stopped is decided by _wait_stopped, not by this call
            log.info("forceRemove %s: %s", gid, exc)

    async def _wait_stopped(self, gid: str) -> bool:
        """True only when aria2 itself says the task no longer writes: status removed / complete /
        error, or "gid not found". Timeouts and other RPC errors prove nothing -> False after the wait."""
        for _ in range(CANCEL_WAIT_POLLS):
            try:
                st = await self._aria2.tell_status(gid)
            except Aria2NotFound:
                return True
            except BackendError:
                st = {}
            if st.get("status") in ("removed", "complete", "error"):
                return True
            await self._sleep(min(1.0, self._s.poll_interval))
        return False

    async def _stop_confirmed(self, job: dict[str, Any], gids: list[str], lookup: bool) -> tuple[bool, list[str]]:
        """Remove the given tasks (plus, with `lookup`, every task in the job's staging dir) and wait
        until aria2 confirms each one stopped. (confirmed, gids)."""
        gids = list(dict.fromkeys(gids))
        if lookup:
            try:
                found = await self._aria2.tasks_in_dir(job["staging"]["aria2_dir"])
            except BackendError:
                return False, gids
            gids += [t["gid"] for t in found if t["gid"] not in gids]
        for gid in gids:
            await self._try_remove(gid)
        for gid in gids:
            if not await self._wait_stopped(gid):
                return False, gids
        return True, gids

    async def _abort(self, job: dict[str, Any], reason: str, *, gids: list[str] | None = None, clean: bool = False,
                     lookup: bool = False) -> dict[str, Any]:
        """End a job that must not continue. The decision is recorded as `stopping` *before* any stop
        RPC, so a restart while aria2 is being asked resumes the stop, never the download. Its tasks
        are removed; only when aria2 confirms that none of them runs is the job marked failed (which
        releases its reservation and slot) and, with `clean`, its staging dir removed. Otherwise the job
        stays queued / downloading with `stopping` recorded, keeps its reservation and slot, and the
        monitor retries."""
        job_id = job["id"]
        gids = list(dict.fromkeys(self._job_gids(job) if gids is None else gids))
        intent = {"reason": reason, "gids": gids, "clean": clean, "lookup": lookup}
        old = job.get("stopping") or {}
        if {k: old.get(k) for k in intent} != intent:
            job = await self._update(
                job_id, stopping={**intent, "since": old.get("since") or _now()},
                note=f"stopping ({reason}): asking aria2 to stop the job's tasks; the job keeps its space "
                "reservation and slot until aria2 confirms",
            )
        confirmed, found = await self._stop_confirmed(job, gids, lookup)
        if not confirmed:
            stopping = job.get("stopping") or {}
            if found != gids or not stopping.get("unconfirmed"):  # tasks found by dir are stopped on every retry too
                job = await self._update(
                    job_id, stopping={**stopping, "gids": found, "unconfirmed": True},
                    note=f"stopping ({reason}): aria2 has not confirmed the stop; nothing deleted, the job keeps "
                    "its space reservation and slot and media-mcp keeps trying",
                )
            return job
        removed = False
        if clean:
            staging = job["staging"]
            removed = await anyio.to_thread.run_sync(self._storage.remove_job_dir, staging["root"], staging["path"])
        return await self._fail(job_id, reason + ("; stopped and staging dir removed" if removed else ""), stopping=None)

    # ---- download monitor ----

    async def _monitor(self, job_id: str) -> None:
        try:
            await self._monitor_loop(job_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.exception("monitor of job %s crashed", job_id)
            msg = str(exc) if isinstance(exc, MediaMCPError) else f"internal error ({type_name(exc)})"
            await self._stop_after_crash(job_id, f"monitor error: {msg}")

    async def _stop_after_crash(self, job_id: str, reason: str) -> None:
        """The monitor hit an unexpected error: stop the job, retrying (like the `stopping` path of the
        monitor) until aria2 confirms the stop or the job left flight some other way (cancel). Until
        then the job keeps its reservation and slot. Every pass looks up the job's tasks by its staging
        dir as well, so nothing the job started is missed."""
        attempt = 0
        while True:
            attempt += 1
            try:
                async with self._lock(job_id):
                    job = await self._get(job_id)
                    if job.get("status") not in INFLOW_STATUSES or job.get("cancel_requested"):
                        return
                    stopping = job.get("stopping") or {}
                    job = await self._abort(job, stopping.get("reason") or reason, gids=self._job_gids(job),
                                            clean=bool(stopping.get("clean")), lookup=True)
                    if job.get("status") not in INFLOW_STATUSES:
                        return
            except asyncio.CancelledError:
                raise
            except Exception:  # keep trying; a restart resumes the job from its record as well
                log.exception("job %s: stop after monitor error not confirmed (attempt %d)", job_id, attempt)
            await self._sleep(min(self._s.poll_interval * min(attempt, 30), CRASH_RETRY_MAX_DELAY))

    async def _monitor_loop(self, job_id: str) -> None:
        errors = 0
        polls = 0
        started = time.monotonic()
        while True:
            polls += 1
            delay = min(self._s.poll_interval, 0.5) if polls <= FAST_POLLS else self._s.poll_interval
            async with self._lock(job_id):
                job = await self._get(job_id)
                if job.get("status") not in INFLOW_STATUSES or job.get("cancel_requested"):
                    return
                a = job.get("aria2") or {}
                stopping = job.get("stopping")
                if stopping:
                    job = await self._abort(job, stopping["reason"], gids=stopping.get("gids") or [],
                                            clean=bool(stopping.get("clean")), lookup=bool(stopping.get("lookup")))
                    step = "wait" if job.get("status") in INFLOW_STATUSES else "stop"
                elif not a.get("gid"):
                    # restarted (or lost aria2's answer) before the gid was recorded
                    job = await self._abort(job, "interrupted before aria2 confirmed the submission", gids=[], lookup=True)
                    step = "wait" if job.get("status") in INFLOW_STATUSES else "stop"
                else:
                    try:
                        st = await self._aria2.tell_status(a["gid"])
                        step = await self._step(job, st, started)
                        errors = 0
                    except DirMismatch as exc:
                        await self._abort(job, str(exc))
                        step = "continue"
                    except BackendError as exc:
                        errors += 1
                        step = "wait"
                        if errors >= MAX_BACKEND_ERRORS:
                            await self._abort(job, f"lost track of the aria2 download: {exc}")
                            errors = 0
            if step == "stop":
                return
            if step == "wait":
                await self._sleep(delay)

    async def _step(self, job: dict[str, Any], st: dict[str, Any], started: float) -> str:
        a = job["aria2"]
        if (a.get("phase") in ("metadata", "download") and a.get("dir_ok") is not True
                and st.get("status") in ("paused", "waiting", "active")):
            # the gid was recorded but the dir check never passed (e.g. restarted in between): check it
            # before anything can unpause it; DirMismatch -> the loop stops the job, RPC errors -> retried.
            # (A task that already stopped goes on below: failed, or checked for files outside the dir.)
            await self._assert_dir(a["gid"], job["staging"]["aria2_dir"])
            await self._update(job["id"], aria2={**a, "dir_ok": True})
            return "continue"
        if a.get("unpaused") is False and a.get("phase") in ("metadata", "download") and st.get("status") == "paused":
            # added (or reserved) but the unpause did not go through: retry it
            await self._aria2.unpause(a["gid"])
            await self._update(job["id"], aria2={**a, "unpaused": True})
            return "continue"
        if a.get("phase") == "metadata":
            return await self._metadata_step(job, st, started)
        if a.get("phase") == "torrent":
            if st.get("status") in ("error", "removed"):
                await self._fail(job["id"], f"torrent {st.get('status')}: {st.get('errorMessage') or ''}".strip())
                return "stop"
            return await self._admit_torrent(job, a["gid"], None)
        return await self._download_step(job, st)

    async def _metadata_step(self, job: dict[str, Any], st: dict[str, Any], started: float) -> str:
        job_id, a = job["id"], job["aria2"]
        status = st.get("status")
        if status == "complete":
            followed = list(st.get("followedBy") or [])
            if len(followed) != 1:
                await self._abort(job, f"metadata finished but {len(followed)} downloads followed; expected exactly one torrent",
                                  gids=[a["gid"], *followed])
                return "continue"
            return await self._admit_torrent(job, followed[0], a["gid"])
        if status in ("error", "removed"):
            await self._fail(job_id, f"metadata download {status}: {st.get('errorMessage') or st.get('errorCode') or ''}".strip())
            return "stop"
        if time.monotonic() - started > self._s.metadata_timeout:
            await self._abort(job, f"no torrent metadata within {int(self._s.metadata_timeout)}s (no peers?)")
            return "continue"
        return "wait"

    async def _admit_torrent(self, job: dict[str, Any], gid: str, metadata_gid: str | None) -> str:
        """A paused torrent download whose metadata is known: check the dir, the duplicates on its real
        file list and the space, reserve, then unpause. Refusals remove it before any data is fetched."""
        job_id, staging = job["id"], job["staging"]
        gids = [g for g in (gid, metadata_gid) if g]
        try:
            await self._assert_dir(gid, staging["aria2_dir"])
        except DirMismatch as exc:
            await self._abort(job, str(exc), gids=gids)
            return "continue"
        fst = await self._aria2.tell_status(gid)
        # a paused torrent reports totalLength 0 until it starts (aria2 1.37, ci/aria2_contract.py);
        # the file list already carries the real lengths
        total = sum(
            _int(f.get("length")) for f in (fst.get("files") or []) if str(f.get("selected", "true")) == "true"
        ) or _int(fst.get("totalLength"))
        if total <= 0:
            await self._abort(job, "the torrent reports no size", gids=gids)
            return "continue"
        expected = str((job.get("candidate") or {}).get("info_hash") or "").lower()
        if expected:
            # the torrent aria2 holds (from the magnet's metadata or the fetched .torrent) must be the one the
            # search rated; otherwise the candidate's trust and the audit record would describe another torrent
            actual = normalize_info_hash(str(fst.get("infoHash") or ""))
            if actual != expected:
                await self._abort(job, f"拒绝：aria2 里的种子 info_hash（{actual or '未知'}）和搜索候选（{expected}）不一致",
                                  gids=gids)
                return "continue"
        torrent_name = ((fst.get("bittorrent") or {}).get("info") or {}).get("name") or ""
        prefix = staging["aria2_dir"].rstrip("/") + "/"
        sizes = {
            str(f.get("path", ""))[len(prefix):]: _int(f.get("length"))
            for f in (fst.get("files") or []) if str(f.get("path", "")).startswith(prefix)
        }
        torrent_files = list(sizes)
        try:
            # duplicate check on what the torrent really contains, still before any file data is fetched
            info, target = await anyio.to_thread.run_sync(
                self._precheck_target, job["type"], job.get("target") or {}, torrent_files, True, sizes,
            )
            await anyio.to_thread.run_sync(lambda: self._guard.reserve(job_id, root=staging["root"], size_bytes=total))
        except BackendError:
            raise
        except MediaMCPError as exc:
            # the paths a new media_download with episode_overrides needs (M-1024)
            videos = [v["path"] for v in main_videos([{"path": p, "size": 0} for p in torrent_files])]
            await self._update(job_id, total_bytes=total,
                               **({"video_files": videos[:1000]} if job["type"] in ("tv", "anime") else {}))
            await self._abort(job, f"refused after reading the torrent ({human_bytes(total)}): {exc}", gids=gids)
            return "continue"
        try:
            await self._aria2.change_option(gid, {"seed-time": "0"})
        except BackendError as exc:
            log.warning("job %s: could not set seed-time=0 on %s (%s)", job_id, gid, exc)
        aria2 = {"gid": gid, "metadata_gid": metadata_gid, "phase": "download", "unpaused": False, "dir_ok": True}
        await self._update(
            job_id,
            aria2=aria2,
            target=target,
            total_bytes=total,
            name=job.get("name") or torrent_name,
            note=f"torrent: {torrent_name or '?'} {human_bytes(total)}; download gid {gid}",
            **({"games": info["games"]} if info.get("games") else {}),
        )
        await self._aria2.unpause(gid)
        await self._update(job_id, aria2={**aria2, "unpaused": True})
        return "continue"

    async def _download_step(self, job: dict[str, Any], st: dict[str, Any]) -> str:
        job_id, staging = job["id"], job["staging"]
        status = st.get("status")
        total, done = _int(st.get("totalLength")), _int(st.get("completedLength"))
        if status == "complete":
            prefix = staging["aria2_dir"].rstrip("/") + "/"
            outside = [
                f.get("path", "")
                for f in (st.get("files") or [])
                if str(f.get("selected", "true")) == "true" and not str(f.get("path", "")).startswith(prefix)
            ]
            if outside:
                await self._fail(job_id, f"aria2 wrote outside the job dir: {outside[0]}")
                return "stop"
            tree = await anyio.to_thread.run_sync(self._storage.tree, staging["root"], staging["path"])
            tree = _content_tree(tree)
            # it may have finished between two polls: what is on disk must still fit the capacity rule
            actual = max(total, done, int(tree["bytes"]))
            if await self._enforce_reservation(job, actual, actual, finished=True):
                return "continue"
            archives = archive_summary(tree["files"]) if job.get("type") in VIDEO_TYPES else None
            job = await self._update(
                job_id,
                status="downloaded",
                progress={"completed_bytes": done, "total_bytes": total, "percent": 100.0},
                downloaded={"files": len(tree["files"]), "bytes": tree["bytes"], "at": _now()},
                **({"archives": archives} if archives else {}),
                note=f"download complete: {len(tree['files'])} file(s), {human_bytes(tree['bytes'])} in "
                f"{staging['root']}/{staging['path']}",
            )
            self._audit.write(event="downloaded", job_id=job_id, caller=job.get("caller", ""),
                              staging=f"{staging['root']}/{staging['path']}", bytes=tree["bytes"])
            return "stop"
        if status == "error":
            await self._fail(job_id, f"aria2 error {st.get('errorCode', '')}: {st.get('errorMessage', '')}".strip())
            return "stop"
        if status == "removed":
            await self._fail(job_id, "the download was removed in aria2 outside media-mcp")
            return "stop"
        if status in ("active", "waiting", "paused"):
            if await self._enforce_reservation(job, max(total, done), done, finished=False):
                return "continue"
        progress = {
            "completed_bytes": done,
            "total_bytes": total,
            "percent": round(done * 100 / total, 1) if total else 0.0,
            "speed_bps": _int(st.get("downloadSpeed")),
            "aria2_status": status,
        }
        pace = marked(job.get("pace"), done, active=status == "active")  # for the `slow` notice only (M-1024)
        if progress != job.get("progress") or pace != (job.get("pace") or []):
            await self._update(job_id, progress=progress, pace=pace)
        return "wait"

    async def _enforce_reservation(self, job: dict[str, Any], observed: int, written: int, *, finished: bool) -> bool:
        """The download must stay inside its reservation (aria2 caps direct links at the probed size, but
        this does not rely on it). A bigger size is re-checked against the capacity rule, counting what
        is already on disk; if it does not fit, the download is stopped and its staging dir removed (once
        aria2 confirms the stop). Returns True when the job is being stopped."""
        res = job.get("reservation") or {}
        reserved = _int(res.get("size_bytes"))
        if not reserved or observed <= reserved:
            return False
        job_id, staging = job["id"], job["staging"]
        try:
            await anyio.to_thread.run_sync(
                lambda: self._guard.reserve(job_id, root=staging["root"], size_bytes=observed, written_bytes=written)
            )
        except CapacityError as exc:
            what = "finished at" if finished else "grew to"
            await self._abort(job, f"download {what} {human_bytes(observed)} (reserved {human_bytes(reserved)}): {exc}", clean=True)
            return True
        await self._update(job_id, note=f"download is {human_bytes(observed)}, more than the "
                           f"{human_bytes(reserved)} reserved; re-reserved within the capacity rule")
        return False

    # ---- media_job_cancel ----

    async def cancel(self, job_id: str, *, caller: Caller) -> dict[str, Any]:
        async with self._lock(job_id):
            return await self._cancel_locked(job_id, caller)

    async def _cancel_locked(self, job_id: str, caller: Caller) -> dict[str, Any]:
        job = await self._get(job_id)
        status = job.get("status")
        if status in FINAL_STATUSES:
            raise ConflictError(f"job {job_id} is already {status}")
        if job.get("backend") != "aria2":
            raise ConflictError(f"job {job_id} is not a download job; it cannot be cancelled here")
        if status not in ("queued", "downloading", "downloaded"):
            raise ConflictError(
                f"job {job_id} is {status}: its files are already in the library; cancel only clears "
                "downloading/<job_id> before organize and never deletes library files. media_staging_cleanup(job_id) deletes what is "
                "left in that folder once the job is organized"
            )
        refuse_while_extracting(job)
        if holds_replaced(job):
            raise ConflictError(f"job {job_id} keeps library files it replaced in its folder; put them back first (media_replace with "
                                "undo=true)")
        await self._update(job_id, cancel_requested=True, note=f"cancel requested by {caller.label}")
        task = self._tasks.get(job_id)
        if task is not None:  # the monitor waits for this job's lock (held here), so it is idle now
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        staging = job["staging"]
        # the recorded gids plus whatever aria2 holds in this job's staging dir
        confirmed, _gids = await self._stop_confirmed(job, self._job_gids(job), lookup=True)
        if not confirmed:
            await self._update(job_id, cancel_requested=False,
                               note="cancel: aria2 did not confirm the stop; nothing deleted, the job keeps its slot")
            if job.get("status") in INFLOW_STATUSES:
                self._spawn(job_id, self._monitor)
            raise BackendError("aria2 did not confirm that the download stopped; nothing was deleted, try again")
        removed = await anyio.to_thread.run_sync(self._storage.remove_job_dir, staging["root"], staging["path"])
        await anyio.to_thread.run_sync(self._drop_unpack_dir, staging["root"], staging["path"])
        job = await self._update(
            job_id,
            status="cancelled",
            stopping=None,
            staging_removed=removed,
            note=f"cancelled by {caller.label}; removed {staging['root']}/{staging['path']}" if removed
            else f"cancelled by {caller.label}; staging dir was already gone",
        )
        self._audit_call("media_job_cancel", caller, job_id=job_id, removed=f"{staging['root']}/{staging['path']}" if removed else "")
        return self.summary(job)

    # ---- downloader_resume guard ----

    async def check_unpause_allowed(self, gid: str) -> None:
        """downloader_resume must not start a media-mcp task that is not cleared to write: a torrent
        waiting for its duplicate check / reservation, a job being stopped or cancelled, or a leftover
        of a failed / cancelled job. Such tasks sit in a job staging dir."""
        gid = Aria2Client.validate_gid(gid)
        option = await self._aria2.get_option(gid)
        task_dir = str(option.get("dir", "")).rstrip("/")
        for base in sorted({posixpath.join(self._s.aria2_roots[sroot], prefix) + "/" for sroot, prefix in STAGING.values()}):
            if not task_dir.startswith(base):
                continue
            job_id = task_dir[len(base):]
            if not _JOB_DIR.match(job_id):
                continue  # e.g. a folder someone chose in AriaNg: not a media-mcp staging dir
            try:
                job = await self._get(job_id)
            except (NotFoundError, MediaMCPError):
                raise ConflictError(f"gid {gid} sits in the media-mcp staging dir of unknown job {job_id!r}; not resuming it")
            a = job.get("aria2") or {}
            cleared = (
                job.get("status") in INFLOW_STATUSES
                and not job.get("stopping")
                and not job.get("cancel_requested")
                and a.get("phase") == "download"
                and a.get("gid") == gid
                and a.get("dir_ok") is True
                and a.get("unpaused") is True
            )
            if not cleared:
                raise ConflictError(
                    f"gid {gid} belongs to media-mcp job {job_id} ({job.get('status')}), which is not cleared to "
                    "download (duplicate check / space reservation pending, or being stopped); see media_job_status"
                )

    # ---- media_organize ----

    @staticmethod
    def _bound_title(target: dict[str, Any], p: dict[str, Any]) -> tuple[str, int | None]:
        """The library title / year of a video job: the identity fixed at download time (`name`), which
        the duplicate check used. Another title or year is refused instead of silently re-targeting."""
        given_title, given_year = split_title_year(p.get("title") or "")
        year = p.get("year") or given_year or None
        fixed = target.get("title") or ""
        if not fixed:  # jobs created before identities were recorded
            if not given_title:
                raise MediaMCPError("title is required for movie / tv / anime (the name Jellyfin should show)")
            return given_title, year
        if given_title and not same_name(given_title, fixed):
            raise ConflictError(
                f"title {given_title!r} differs from {fixed!r}, the name this job was downloaded and checked for "
                "duplicates under; a job's library identity is fixed at download time (cancel and download again "
                "to change it)"
            )
        fixed_year = target.get("year")
        if fixed_year and year and int(year) != int(fixed_year):
            raise ConflictError(
                f"year {year} differs from {fixed_year}, the year this job was downloaded and checked for duplicates under"
            )
        return fixed, fixed_year or year

    @staticmethod
    def _bound_episodes(target: dict[str, Any], p: dict[str, Any]) -> tuple[int | None, dict[str, str]]:
        """season / episode_overrides for plan_series, bound to the episode numbers the pre-download
        duplicate check used (target["episodes"], by the same rule). A different default season, or an
        override that renumbers a file that was numbered then, is refused; overrides are only for files
        whose names carried no number (those were downloaded only when no series folder existed yet). The numbers
        given to media_download (target["overrides"], M-1024) count without being passed again. The numbers of a Quark transfer are
        not fixed: the season it was saved for (M-1084) is only the default."""
        season = check_season(p.get("season"))
        overrides = dict(p.get("episode_overrides") or {})
        if "episodes" not in target:  # Quark transfers and jobs from before episode numbers were recorded
            return (season if season is not None else target.get("season")), overrides
        fixed = target.get("season")
        if season is not None and season != (fixed if fixed is not None else 1):
            raise ConflictError(
                f"season {season} differs from the default season {fixed if fixed is not None else 1} this job was "
                "checked for duplicates under before downloading; episode numbers are fixed at download time "
                "(pass season to media_download)"
            )
        recorded = target.get("episodes") or {}
        for path, value in overrides.items():
            code = recorded.get(path)
            number = parse_override(value)
            if code and (number is None or episode_code(number) != code):
                raise ConflictError(
                    f"{path} was checked for duplicates as {code} before downloading; episode_overrides cannot "
                    "renumber it (cancel and download again with the right season to change it)"
                )
        return fixed, {**(target.get("overrides") or {}), **overrides}

    def _make_plan(self, job: dict[str, Any], files: list[dict[str, Any]], p: dict[str, Any],
                   everything: list[dict[str, Any]], watch: CallerWatch) -> dict[str, Any]:
        """`files` = the ones to place; `everything` = all files of the job, those placed by an earlier call with `to`, where
        they were put (below the storage root)."""
        t = job["type"]
        target = job_target(job)
        if t in VIDEO_TYPES:
            title, year = self._bound_title(target, p)
            library = LIBRARIES[t]
            entries = self._dir_names("VideoStation", library)
            if t == "movie":
                return plan_movie(files, title=title, year=year, tmdb_id=p.get("tmdb_id"), library_entries=entries)
            season, overrides = self._bound_episodes(target, p)
            unchosen = {f["path"] for f in everything} - {f["path"] for f in files}
            overrides = {path: v for path, v in overrides.items() if path not in unchosen}
            plan = plan_series(files, library=library, title=title, year=year, tmdb_id=p.get("tmdb_id"),
                               season=season, episode_overrides=overrides, library_entries=entries)
            recorded = target.get("episodes") or {}
            for m in plan["moves"]:
                code = recorded.get(m["from"])
                if m.get("kind") == "video" and code and code != episode_code((m["season"], m["episode"])):
                    raise ConflictError(f"{m['from']} was checked for duplicates as {code} before downloading, "
                                        f"not {episode_code((m['season'], m['episode']))}")
            return plan
        if t == "game":
            if job.get("backend") == "quark":  # file by file before anything goes into the games folder (M-1026)
                # what an earlier call placed counts as it is on the NAS now, not as the plan says (M-1029 review R1 #3)
                now = [{**f, "size": self._storage.regular_file_size("share", f["to"])} if "to" in f else f for f in everything]
                why = manifest_mismatch(job.get("manifest"), {"files": [f for f in now if f["size"] is not None]})
                if why:
                    raise MediaMCPError(f"the files on the NAS do not match the share: {why}; nothing was moved. Tell the user")
            plan = plan_game(files, self._games_there(watch), base=target.get("base") or "",
                             name=p.get("title") or "", title_id=p.get("title_id") or "", version=p.get("version") or "")
            checked = target.get("games") or {}
            for m in plan["moves"]:
                want = checked.get(m["from"]) or checked.get(posixpath.basename(m["from"]))  # by file name: before M-1026
                if want and (want["title_id"] != m["title_id"]
                             or (want["version"] and m["version"] and want["version"] != m["version"])):
                    raise ConflictError(
                        f"{posixpath.basename(m['from'])} was checked for duplicates as [{want['title_id']}][v{want['version']}] "
                        f"before downloading; title_id / version [{m['title_id']}][v{m['version']}] would file it as another game"
                    )
            return plan
        fixed = target.get("category") or job.get("dest_hint") or ""
        given = p.get("category") or ""
        if fixed and given and check_category(given) != check_category(fixed):
            raise ConflictError(
                f"category {given!r} differs from {fixed!r}, the folder this job was checked for duplicates against"
            )
        category = fixed or given
        if not category:
            raise MediaMCPError("category is required for type other (e.g. software/windows, os-images/linux)")
        return plan_other(files, category=category)

    def _conflicts(self, plan: dict[str, Any], earlier: list[dict[str, Any]]) -> list[str]:
        root = plan["root"]
        # type other: a folder this very job made when a part of it was organized before may get the rest (M-1029)
        own = {f for f in plan["must_not_exist"] if plan["library"] is None and any(m["to"].startswith(f + "/") for m in earlier)}
        paths = [f for f in plan["must_not_exist"] if f not in own] + [m["to"] for m in plan["moves"]]
        return [f"{root}/{p}" for p in dict.fromkeys(paths) if self._storage.exists(root, p)]

    def _execute(self, root: str, moves: list[dict[str, Any]]) -> dict[str, Any]:
        done: list[dict[str, Any]] = []
        try:
            for m in moves:
                self._storage.move_no_replace(root, m["from"], m["to"])
                done.append(m)
        except Exception as exc:
            error = str(exc) if isinstance(exc, MediaMCPError) else f"{type_name(exc)}: {exc}"
            rollback_errors = []
            for m in reversed(done):
                try:
                    self._storage.move_no_replace(root, m["to"], m["from"])
                except Exception as rexc:
                    rollback_errors.append(f"{root}/{m['to']}: {rexc}")
            return {"ok": False, "error": error, "moved": len(done), "rollback_errors": rollback_errors}
        return {"ok": True, "moved": len(done)}

    @staticmethod
    def _check_archives(job: dict[str, Any], files: list[dict[str, Any]], leave: bool) -> None:
        """M-1021: a video download whose zip files were not unpacked yet is not organized: only what lies next to them
        would be placed, and an organized job cannot be unpacked any more. Archives media_extract could not unpack do
        not hold it up."""
        ex = job.get("extract") or {}
        tried = {a["path"] for a in ex.get("archives") or [] if a.get("status") in ("done", "failed")}
        own = f"{ex['dir']}/" if ex.get("dir") else None
        zips, others = split_archives([f for f in files if own is None or not f["path"].startswith(own)])
        left = [f["path"] for f in zips if f["path"] not in tried]
        if left and not leave:
            raise MediaMCPError(
                f"the download holds {len(left)} zip archive(s) that are not unpacked ({', '.join(left[:3])}): call "
                "media_extract(job_id) first and organize once it is finished, or pass leave_archives=true to organize "
                "without them (they cannot be unpacked afterwards)"
            )
        if (left or others) and not main_videos(files):
            raise MediaMCPError(f"no video file in the download, only archives that are not unpacked "
                                f"({', '.join((left + [f['path'] for f in others])[:3])})")

    # ---- organizing a part of a job (M-1029) ----

    @staticmethod
    def _choose(files: list[dict[str, Any]], chosen: list[str] | None, prefix: str, video: bool) -> list[dict[str, Any]]:
        """The files of the job folder to place: all of them, or those `chosen` names (paths below the job folder; a folder
        stands for everything in it). The subtitles named after a chosen video belong to it."""
        if chosen is None:
            return files
        names = [str(c).removeprefix(prefix).rstrip("/") for c in chosen]
        if not names or not all(names):
            raise MediaMCPError("files names no file; leave it out to organize everything, or name the files to organize")
        picked = {f["path"]: f for f in files for n in names if f["path"] == n or f["path"].startswith(n + "/")}
        unknown = [n for n in names if not any(p == n or p.startswith(n + "/") for p in picked)]
        if unknown:
            raise MediaMCPError(
                f"files: not in the job's folder: {', '.join(unknown[:5])}; nothing was moved. Paths are relative to that folder, it "
                f"holds: {', '.join(f['path'] for f in files[:10])}" + (f" and {len(files) - 10} more" if len(files) > 10 else ""))
        if video:
            videos = main_videos(list(picked.values()))
            if not videos:
                raise MediaMCPError("files names no video file; subtitles are placed together with their video")
            for v in videos:
                picked.update({f["path"]: f for f in subtitles_of(v, files)})
        return [f for f in files if f["path"] in picked]

    @staticmethod
    def _organized_before(job: dict[str, Any]) -> list[dict[str, Any]]:
        """The moves of a job whose part is in its place already, [] for a job nothing was organized of. ConflictError when
        there is nothing (more) to organize now."""
        job_id, status, partial = job["id"], job.get("status"), job.get("partial") or {}
        if status == "downloaded":
            return []
        if status not in ("organized", "done", "ingesting") or not partial.get("left"):
            raise ConflictError(f"job {job_id} is {status}; only a finished download (downloaded) can be organized"
                                + (", and all of it is organized already" if partial and not job.get("staging_cleanup") else "")
                                + (", and what was left of it was deleted (staging_cleanup)" if job.get("staging_cleanup") else ""))
        if status == "ingesting":
            raise ConflictError(f"job {job_id} is ingesting: Jellyfin is still looking for the files organized before; organize the "
                                "others once media_job_status shows done or organized (if it stays ingesting, media_ingest(job_id) "
                                "takes the look up again)")
        plan = job["organize_plan"]
        tmdb = (plan.get("naming") or {}).get("tmdb_id") or 0  # each call may name another title
        return [{"tmdb_id": tmdb, **m} for m in plan["moves"]] if job["type"] in VIDEO_TYPES else list(plan["moves"])

    @staticmethod
    def _refuse_half_replaced(job: dict[str, Any]) -> None:
        """An exchange that stopped half way (M-1050) has its files at the places its record names; moving one of them elsewhere
        would make finishing and undoing it impossible, and the library may be without that episode."""
        left = unfinished_swaps(job)
        if left:
            lost = [s["episode"] for s in left if s.get("state") == "lost"]
            raise ConflictError(
                f"job {job['id']}: the exchange of {', '.join(s['episode'] for s in left[:10])} stopped half way (`replace` in "
                "media_job_status), the library may be without it; nothing was done. "
                + (f"A file of {', '.join(lost[:10])} is missing: tell the user. " if lost else "")
                + "Finish it with media_replace first, or put the old file back with undo=true")

    @staticmethod
    def _partial(root: str, spath: str, moves: list[dict[str, Any]], left: list[str]) -> dict[str, Any]:
        """What the job says about its files once a part was organized: which are where."""
        return {
            "organized": [{"file": m["from"].removeprefix(f"{spath}/"), "to": f"{root}/{m['to']}",
                           **({"in_jellyfin": True} if m.get("in_jellyfin") else {})} for m in moves],
            "left": left,
        }

    async def _library_facts(self, job: dict[str, Any], files: list[dict[str, Any]], p: dict[str, Any]) -> dict[str, Any]:
        """For the dry run: every video still in the job folder, chosen or not, with its episode and what the library holds
        of it. Raises only for a title / season / number the job cannot be organized with at all."""
        target = job_target(job)
        title, year = self._bound_title(target, p)
        videos, numbers = main_videos(files), None
        if job["type"] != "movie":
            season, overrides = self._bound_episodes(target, p)
            given = {path: parse_override(v) for path, v in overrides.items()}
            numbers = {v["path"]: ([given[v["path"]]] if given[v["path"]] else []) if v["path"] in given
                       else episode_numbers(v["path"], season) for v in videos}
        return await in_library.look(
            self._storage, self._jellyfin, self._s.jellyfin_videostation_path, library=LIBRARIES[job["type"]],
            title=clean_name(title), year=check_year(year), videos=videos, numbers=numbers,
            source_title=str((job.get("candidate") or {}).get("title") or ""))

    async def organize(self, job_id: str, *, caller: Caller, dry_run: bool = False, leave_archives: bool = False,
                       files: list[str] | None = None, watch: CallerWatch | None = None, **params: Any) -> dict[str, Any]:
        """`files`: only these, see `_choose`; None = everything in the job folder. The dry run of a movie / tv / anime job
        also says what the library holds, and then returns why the call would be refused (`refused`) instead of raising.
        `watch` = the tool call, which this accepts right before the first file is moved."""
        watch = watch or CallerWatch()
        try:
            return await self._organize(job_id, caller, dry_run, leave_archives, files, watch, params)
        except (CallTimeError, CallerGoneError) as exc:
            self._audit_call("media_organize", caller, outcome="refused", job_id=job_id, reason=str(exc))
            raise
        except MediaMCPError:
            raise
        except Exception as exc:
            if not watch.accepted:
                raise
            log.exception("job %s: organize broke off after files began to move", job_id)
            self._spawn(job_id, self._settle_interrupted)
            raise BackendError(
                f"the files were being moved, but how that ended could not be recorded ({type_name(exc)}). Do not repeat it: "
                "media-mcp looks where each file is and puts it on the job (status failed, error) as soon as the NAS answers") from exc

    async def _organize(self, job_id: str, caller: Caller, dry_run: bool, leave_archives: bool, files: list[str] | None,
                        watch: CallerWatch, params: dict[str, Any]) -> dict[str, Any]:
        # global lock: two jobs never race for the same library target; job lock: no cancel meanwhile
        async with self._organize_lock, self._lock(job_id):
            job = await self._get(job_id)
            earlier = self._organized_before(job)
            refuse_while_extracting(job)
            self._refuse_half_replaced(job)
            video = job["type"] in VIDEO_TYPES
            staging = job["staging"]
            root, spath = staging["root"], _staging_path(staging)  # aria2 jobs: path; Quark transfers: local_path
            tree = without_replaced(job, _content_tree(await anyio.to_thread.run_sync(self._storage.tree, root, spath)))
            if tree["other"]:
                raise MediaMCPError(f"the download contains symlinks or special files ({', '.join(tree['other'][:5])}); refusing")
            if video:  # a job organized in part cannot be unpacked any more: that was decided then
                self._check_archives(job, tree["files"], leave_archives or bool(earlier))
            chosen = self._choose(tree["files"], files, f"{root}/{spath}/", video)
            facts = None
            if dry_run and video:
                facts = await self._library_facts(job, tree["files"], params)
                if files is not None:
                    for entry in facts["files"]:
                        entry["chosen"] = any(f["path"] == entry["file"] for f in chosen)
            everything = tree["files"] + [{"path": m["from"].removeprefix(f"{spath}/"), "size": m["size"], "to": m["to"]}
                                          for m in earlier]
            try:
                plan = await anyio.to_thread.run_sync(self._make_plan, job, chosen, params, everything, watch)
            except (MediaMCPError, OSError) as exc:
                if facts is None:
                    raise
                why = str(exc) if isinstance(exc, MediaMCPError) else f"the NAS reported an error ({type_name(exc)})"
                await self._update(job_id, note=f"organize dry run, would be refused: {why[:300]}")
                return {"job_id": job_id, "dry_run": True, "refused": why, "plan": None, **facts}
            moved = {m["from"] for m in plan["moves"]}
            plan["left"] = [f["path"] for f in tree["files"] if f["path"] not in moved]
            if plan.get("games"):
                plan["games"]["not_placed"] = plan["left"][:50]
            for m in plan["moves"]:
                m["from"] = f"{spath}/{m['from']}"
            conflicts = await anyio.to_thread.run_sync(self._conflicts, plan, earlier)
            record = {**plan, "moves": earlier + plan["moves"], "planned_by": caller.sub, "planned_at": _now(),
                      "dry_run": bool(dry_run), "conflicts": conflicts}
            # once files of the job are in the library, `organize_plan` says where they are: a plan that is not carried out
            # must not take its place
            recorded = {} if earlier else {"organize_plan": record}
            view = {
                "root": root,
                "dest": f"{root}/{plan['dest']}",
                "moves": [{"from": f"{root}/{m['from']}", "to": f"{root}/{m['to']}", "size": m["size"]} for m in plan["moves"]],
                "left_in_staging": plan["left"],
                **({"games": plan["games"]} if plan.get("games") else {}),
            }
            if conflicts:
                await self._update(job_id, note=f"organize refused, target exists: {conflicts[0]}", **recorded)
                self._audit_call("media_organize", caller, outcome="refused", job_id=job_id, conflicts=conflicts[:20])
                why = "target already exists, nothing was moved: "
                if facts is not None:
                    return {"job_id": job_id, "dry_run": True, "refused": why + ", ".join(conflicts), "plan": view, **facts}
                raise ConflictError(why + ", ".join(conflicts[:5]))
            if dry_run:
                await self._update(job_id, note="organize plan computed (dry run, nothing moved)", **recorded)
                return {"job_id": job_id, "dry_run": True, "plan": view, **(facts or {})}
            await watch.commit_here(job_id)
            try:
                await self._update(job_id, status="organizing", organize_plan=record,
                                   note=f"organizing by {caller.label}: {len(plan['moves'])} file(s) -> {root}/{plan['dest']}")
            except OSError as exc:
                self._spawn(job_id, self._settle_interrupted)  # should the NAS have taken it all the same
                self._audit_call("media_organize", caller, outcome="failed", job_id=job_id, error=type_name(exc))
                raise BackendError(f"the NAS did not take the record that has to come before the move ({type_name(exc)}); nothing "
                                   "was moved. Once the NAS answers, media_organize can be called again") from exc
            result = await anyio.to_thread.run_sync(self._execute, root, plan["moves"])
            if not result["ok"]:
                if result["rollback_errors"]:
                    await self._fail(job_id, f"organize failed ({result['error']}) and rollback was incomplete: "
                                     + "; ".join(result["rollback_errors"][:5]), organize_result=result)
                else:
                    await self._update(job_id, status=job["status"], organize_result=result,
                                       note=f"organize failed and was rolled back: {result['error']}",
                                       **({"organize_plan": job["organize_plan"]} if earlier else {}))
                self._audit_call("media_organize", caller, outcome="failed", job_id=job_id, error=result["error"])
                raise MediaMCPError(f"organize failed: {result['error']}"
                                    + (" (rolled back)" if not result["rollback_errors"] else " (rollback incomplete, see job)"))
            pruned = await anyio.to_thread.run_sync(self._prune_quietly, root, spath)
            await anyio.to_thread.run_sync(self._drop_unpack_dir, root, spath)
            final = "organized" if video else "done"
            part: dict[str, Any] = {}
            if files is not None or earlier or job.get("partial"):
                part = {"partial": self._partial(root, spath, record["moves"], plan["left"])}
                if job.get("ingest"):  # it was about the files organized before; their moves say in_jellyfin
                    part["ingest"] = None
            left = f"; {len(plan['left'])} file(s) left in {root}/{spath}" if part and plan["left"] else ""
            job = await self._update(
                job_id,
                status=final,
                dest=f"{root}/{plan['dest']}",
                organize_result={**result, "at": _now(), "by": caller.sub, "left_in_staging": plan["left"], "staging_pruned": pruned},
                note=f"organized: {result['moved']} file(s) -> {root}/{plan['dest']}{left}"
                + ("; next: media_ingest" if final == "organized" else ""),
                **part,
            )
            self._audit_call("media_organize", caller, outcome="moved", job_id=job_id,
                             dest=f"{root}/{plan['dest']}", moves=[m["to"] for m in plan["moves"]][:50],
                             **({"left": len(plan["left"])} if part else {}))
            return {"job_id": job_id, "dry_run": False, "status": final, "plan": view,
                    "next": ("call media_ingest(job_id)" if final == "organized" else
                             NEXT_GAME_DONE if job["type"] == "game" else "done") + (f". {NEXT_PART_LEFT}" if left else "")}

    def _where_files_are(self, job: dict[str, Any]) -> dict[str, list[str]]:
        """Of the files an organize was moving. OSError when the NAS cannot tell."""
        plan = job.get("organize_plan") or {}
        root = plan.get("root")
        where: dict[str, list[str]] = {"at_target": [], "in_staging": [], "at_both": [], "missing": []}
        for m in plan.get("moves") or []:
            there, here = self._storage.is_there(root, m["to"]), self._storage.is_there(root, m["from"])
            kind = "at_both" if there and here else "at_target" if there else "in_staging" if here else "missing"
            where[kind].append(f"{root}/{m['from' if kind == 'in_staging' else 'to']}")
        return where

    async def _settle_interrupted(self, job_id: str) -> None:
        """An organize ended without its outcome on the job, which would stay `organizing` for ever (M-1035): failed, with where
        each file is. Only looks: nothing is moved, repeated or deleted. Again until the NAS answers and takes the record."""
        attempt = 0
        while True:
            attempt += 1
            try:
                async with self._lock(job_id):
                    job = await self._get(job_id)
                    if job.get("status") != "organizing" or being_replaced(job):
                        return
                    where = await anyio.to_thread.run_sync(self._where_files_are, job)
                    names = {"at_target": "in the library", "in_staging": "still in the job's folder",
                             "at_both": "in both places (one file under two names)", "missing": "in neither place"}
                    found = "; ".join(f"{len(paths)} {names[kind]}: {', '.join(paths[:3])}{' ...' if len(paths) > 3 else ''}"
                                      for kind, paths in where.items() if paths)
                    await self._fail(
                        job_id, "organize was interrupted (media-mcp restarted, or the NAS did not take the record) and is not "
                        f"repeated. Files: {found or 'unknown, the job has no plan'}. Nothing was tidied up; organize_result has "
                        "the whole list. Tell the user where they are", organize_result={"ok": False, "interrupted": True, **where})
                    return
            except NotFoundError:
                return
            except Exception:
                log.exception("job %s: cannot settle the interrupted organize yet (attempt %d)", job_id, attempt)
            await self._sleep(min(self._s.poll_interval * min(attempt, 30), CRASH_RETRY_MAX_DELAY))

    def _drop_unpack_dir(self, root: str, path: str) -> None:
        """What an unpacking could not delete itself (M-1021): the job cannot be unpacked any more."""
        try:
            self._storage.remove_unpack_dir(root, path)
        except (OSError, MediaMCPError) as exc:
            log.warning("the unpack folder of %s/%s stays (%s)", root, path, type_name(exc))

    def _prune_quietly(self, root: str, path: str) -> bool:
        try:
            self._storage.prune_empty_dirs(root, path)
        except (OSError, MediaMCPError):
            return False
        return not self._storage.exists(root, path)

    # ---- media_ingest ----

    async def ingest(self, job_id: str, *, caller: Caller) -> dict[str, Any]:
        async with self._lock(job_id):
            return await self._ingest_locked(job_id, caller)

    async def _ingest_locked(self, job_id: str, caller: Caller) -> dict[str, Any]:
        job = await self._get(job_id)
        if job.get("type") not in VIDEO_TYPES:
            raise MediaMCPError("only movie / tv / anime jobs go into Jellyfin")
        if job.get("status") == "ingesting":
            self._spawn(job_id, self._ingest_watch)
            return {"job_id": job_id, "status": "ingesting", "next": NEXT_CHECK_INGEST}
        if job.get("status") != "organized":
            raise ConflictError(f"job {job_id} is {job.get('status')}; run media_organize first")
        self._refuse_half_replaced(job)
        plan = job["organize_plan"]
        base = self._s.jellyfin_videostation_path
        library_path = f"{base}/{plan['library']}"
        libraries = await self._jellyfin.libraries()
        lib = next((lib for lib in libraries if library_path in lib["locations"]), None)
        if lib is None:
            raise BackendError(f"no Jellyfin library has the folder {library_path}")
        await self._jellyfin.refresh(lib["item_id"])
        expected = [  # what Jellyfin has not shown yet: after a part was organized and confirmed, only the files added since
            {k: v for k, v in {"path": f"{base}/{m['to']}", "season": m.get("season"), "episode": m.get("episode"),
                               "tmdb_id": m.get("tmdb_id")}.items() if v is not None}
            for m in plan["moves"]
            if m.get("kind") == "video" and not m.get("in_jellyfin")
        ]
        if not expected:
            raise ConflictError(f"job {job_id} has no file in the library that Jellyfin has not shown yet")
        job = await self._update(
            job_id,
            status="ingesting",
            ingest={"library": lib["name"], "library_id": lib["item_id"], "expected": expected, "started_at": _now(), "by": caller.sub},
            note=f"Jellyfin scan of library {lib['name']} requested by {caller.label}",
        )
        self._audit_call("media_ingest", caller, job_id=job_id, library=lib["name"], paths=[e["path"] for e in expected][:50])
        self._spawn(job_id, self._ingest_watch)
        return {"job_id": job_id, "status": "ingesting", "library": lib["name"], "expected_items": len(expected),
                "next": NEXT_CHECK_INGEST}

    async def _ingest_watch(self, job_id: str) -> None:
        try:
            await self._ingest_loop(job_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.exception("ingest watch of job %s crashed", job_id)
            msg = str(exc) if isinstance(exc, MediaMCPError) else f"internal error ({type_name(exc)})"
            try:
                # M-995 review R2: the reason goes into ingest.error too, so a caller sees why it is not confirmed
                ing = (await self._get(job_id)).get("ingest") or {}
                await self._update(job_id, status="organized", ingest={**ing, "error": msg, "failed_at": _now()},
                                   note=f"ingest check failed: {msg}; files stay in place, run media_ingest again")
            except Exception:
                log.exception("could not record the ingest failure of job %s", job_id)

    async def _recognition(self, job: dict[str, Any], found: list[tuple[dict[str, Any], dict[str, Any]]]) -> dict[str, Any]:
        named = (job["organize_plan"].get("naming") or {}).get("tmdb_id")
        if job["type"] == "movie":
            movies = []
            for exp, item in found:
                ids, tmdb = item.get("ProviderIds") or {}, exp.get("tmdb_id", named)
                movies.append({
                    "item_id": item.get("Id"),
                    "name": item.get("Name"),
                    "year": item.get("ProductionYear"),
                    "provider_ids": ids,
                    "identified": bool(ids.get("Tmdb") or ids.get("Imdb")),
                    "tmdb_matched": (str(ids.get("Tmdb")) == str(tmdb)) if tmdb else None,
                })
            if len(movies) == 1:
                return movies[0]
            matched = [m["tmdb_matched"] for m in movies if m["tmdb_matched"] is not None]
            return {"movies": movies, "identified": all(m["identified"] for m in movies),
                    "tmdb_matched": all(matched) if matched else None}
        series: dict[str, dict[str, Any]] = {}
        for _, item in found:
            sid = item.get("SeriesId")
            if sid and sid not in series:
                try:
                    series[sid] = await self._jellyfin.item(sid)
                except MediaMCPError:
                    series[sid] = {"id": sid}
        episodes = []
        unread = 0
        for exp, item in found:
            numbers = (item.get("ParentIndexNumber"), item.get("IndexNumber"))
            unread += None in numbers
            episodes.append({
                "path": exp["path"],
                "item_id": item.get("Id"),
                "series": item.get("SeriesName"),
                "season": numbers[0],
                "episode": numbers[1],
                # null = Jellyfin has not said yet, which is not a wrong number (M-1049)
                "numbers_match": None if None in numbers else numbers == (exp.get("season"), exp.get("episode")),
            })
            if len(item.get("MediaSources") or []) > 1:
                episodes[-1]["versions"] = len(item["MediaSources"])
        sinfo = [{"id": s.get("id"), "name": s.get("name"), "provider_ids": s.get("provider_ids") or {}} for s in series.values()]
        identified = bool(sinfo) and all((s["provider_ids"].get("Tmdb") or s["provider_ids"].get("Tvdb")) for s in sinfo)
        # each file against the series Jellyfin put it in: a job organized in parts may hold several (M-1029 review R1 #4)
        matched = [str((series.get(item.get("SeriesId")) or {}).get("provider_ids", {}).get("Tmdb")) == str(tmdb)
                   for exp, item in found if (tmdb := exp.get("tmdb_id", named))]
        return {
            "series": sinfo,
            "episodes": episodes,
            "identified": identified,
            "tmdb_matched": all(matched) if matched else None,
            **({"not_numbered_yet": unread} if unread else {}),
        }

    async def _placed_episodes(self, job: dict[str, Any], library_id: str, paths: list[str]) -> dict[str, dict[str, Any]]:
        """{path: Jellyfin item} for those of `paths` that the newest items did not show although Jellyfin has them
        (M-1024): it lists several files of one episode as one item, under the Path (and the age) of one of them. The
        episodes of the series folder(s) of these files are looked at: by Path, then the files merged into the episodes with the
        same numbers (`MediaSources`). Only a file Jellyfin itself names counts: an episode with the right number
        that does not hold the file proves nothing."""
        out: dict[str, dict[str, Any]] = {}
        for folder in sorted({posixpath.dirname(posixpath.dirname(p)) for p in paths}):  # <series>/Season NN/<file>
            series = await self._jellyfin.series_at(library_id, folder)
            if not series:
                continue
            wanted = {p for p in paths if p.startswith(f"{folder}/")}
            episodes = await self._jellyfin.episodes(series)
            out.update({str(i.get("Path", "")): i for i in episodes if str(i.get("Path", "")) in wanted})
            numbers = {(e.get("season"), e.get("episode")) for e in job["ingest"]["expected"]
                       if e["path"] in wanted and e["path"] not in out}
            same = [str(i["Id"]) for i in episodes
                    if i.get("Id") and (i.get("ParentIndexNumber"), i.get("IndexNumber")) in numbers]
            for item in await self._jellyfin.with_versions(same):
                for source in item.get("MediaSources") or []:
                    path = str(source.get("Path") or "")
                    if path in wanted:
                        out.setdefault(path, item)
        return out

    def _confirmed_part(self, job: dict[str, Any]) -> dict[str, Any]:
        """For a job organized in part (M-1029): its record with the files Jellyfin just showed marked, so that the next
        media_ingest only waits for those added later."""
        if not job.get("partial"):
            return {}
        plan, shown = job["organize_plan"], {e["path"] for e in job["ingest"]["expected"]}
        base = self._s.jellyfin_videostation_path
        moves = [{**m, "in_jellyfin": True} if f"{base}/{m['to']}" in shown else m for m in plan["moves"]]
        return {"organize_plan": {**plan, "moves": moves},
                "partial": self._partial(plan["root"], _staging_path(job["staging"]), moves, job["partial"]["left"])}

    async def _ingest_loop(self, job_id: str) -> None:
        deadline = time.monotonic() + self._s.ingest_timeout
        while True:
            job = await self._get(job_id)
            if job.get("status") != "ingesting":
                return
            ing = job["ingest"]
            types = "Movie" if job["type"] == "movie" else "Episode"
            items = await self._jellyfin.recent_items(ing["library_id"], types, limit=500)
            by_path = {str(i.get("Path", "")): i for i in items}
            unseen = [e["path"] for e in ing["expected"] if e["path"] not in by_path]
            lookup_error = ""
            if unseen and job["type"] != "movie":
                try:
                    by_path.update(await self._placed_episodes(job, ing["library_id"], unseen))
                except MediaMCPError as exc:  # not found this time; the next look, or the timeout, says so
                    lookup_error = str(exc)
            found = [(e, by_path[e["path"]]) for e in ing["expected"] if e["path"] in by_path]
            missing = [e["path"] for e in ing["expected"] if e["path"] not in by_path]
            timed_out = time.monotonic() >= deadline
            if not missing:
                result = await self._recognition(job, found)
                swapped = await in_library.check_replaced(self._storage, self._jellyfin, self._s.jellyfin_videostation_path, job)
                if swapped and swapped["problems"]:  # M-1050: the replaced files have to be gone from Jellyfin as well
                    if timed_out:
                        why = "; ".join(swapped["problems"][:5])
                        await self._update(
                            job_id, status="organized",
                            ingest={**ing, "result": result, "replaced": swapped, "timed_out_at": _now(), "error": why},
                            note=f"Jellyfin does not show the exchanged episodes as they are now within {int(self._s.ingest_timeout)}s: "
                            f"{why}; files are in place, run media_ingest again")
                        return
                    await self._sleep(self._s.poll_interval)
                    continue
                if swapped:
                    ing = {**ing, "replaced": swapped}
                # Jellyfin lists a new file first and reads its season / episode later, minutes later for a big pack: as long
                # as some have none the job stays `ingesting`, so nobody reports them as not recognised (M-1049)
                unread = result.get("not_numbered_yet", 0)
                if (result["identified"] and not unread) or timed_out:
                    await self._update(
                        job_id,
                        **self._confirmed_part(job),
                        status="done",
                        ingest={**ing, "result": result, "finished_at": _now()},
                        note="in Jellyfin: " + ("identified" if result["identified"] else "found but not identified yet")
                        + (f", tmdb match {result['tmdb_matched']}" if result["tmdb_matched"] is not None else "")
                        + (f"; Jellyfin has not read the season / episode of {unread} file(s) yet" if unread else ""),
                    )
                    self._audit.write(event="ingested", job_id=job_id, caller=job.get("caller", ""), result=result)
                    return
            elif timed_out:
                await self._update(
                    job_id,
                    status="organized",
                    ingest={**ing, "timed_out_at": _now(), "missing": missing, "found": [e["path"] for e, _ in found],
                            **({"error": lookup_error} if lookup_error else {})},
                    note=f"Jellyfin did not show {len(missing)} file(s) within {int(self._s.ingest_timeout)}s; "
                    "files are in place, run media_ingest again",
                )
                return
            await self._sleep(self._s.poll_interval)

    # ---- jellyfin_scan ----

    async def scan(self, library: str, *, caller: Caller) -> dict[str, Any]:
        library = (library or "").strip()
        if not library:
            await self._jellyfin.refresh("")
            self._audit_call("jellyfin_scan", caller, library="all")
            return {"scanned": "all libraries"}
        libraries = await self._jellyfin.libraries()
        base = self._s.jellyfin_videostation_path
        lib = next(
            (lib for lib in libraries if lib["name"] == library or f"{base}/{library}" in lib["locations"]),
            None,
        )
        if lib is None:
            names = ", ".join(sorted(lib["name"] for lib in libraries))
            raise MediaMCPError(f"no Jellyfin library {library!r}; libraries: {names}")
        await self._jellyfin.refresh(lib["item_id"])
        self._audit_call("jellyfin_scan", caller, library=lib["name"])
        return {"scanned": lib["name"], "locations": lib["locations"]}

    # ---- restart ----

    async def resume(self) -> dict[str, int]:
        """Raises when the records could not be read or not every job could be picked up: then it has to be called again, before
        any call changes a job (server.py); what is running already is left alone."""
        counts = {"monitors": 0, "ingests": 0, "failed": 0}
        broken: list[str] = []
        for job in await anyio.to_thread.run_sync(self._jobs.all, ACTIVE_STATUSES):
            try:
                await self._resume_job(job, counts)
            except Exception:  # one job that cannot be picked up does not keep the others from it
                log.exception("resuming job %s failed", job["id"])
                broken.append(job["id"])
        log.info("resumed: %s", counts)
        if broken:
            raise BackendError(f"could not pick up job(s) {', '.join(broken)}")
        return counts

    async def _resume_job(self, job: dict[str, Any], counts: dict[str, int]) -> None:
        job_id, status = job["id"], job.get("status")
        if being_replaced(job):
            return  # replace.py looks where its files are
        if status == "organizing":  # this and the next: downloads and Quark transfers alike
            self._spawn(job_id, self._settle_interrupted)
            counts["failed"] += 1
        elif status == "ingesting":
            self._spawn(job_id, self._ingest_watch)
            counts["ingests"] += 1
        elif status in INFLOW_STATUSES and job.get("backend") == "aria2":
            # no gid yet: the monitor looks for the job's tasks by staging dir before giving up its slot
            if job.get("cancel_requested") and not job.get("stopping"):
                # the cancel was decided (and may have reached aria2): finish it as a stop, never
                # resume the download
                await self._update(
                    job_id, cancel_requested=False,
                    stopping={"reason": "cancel was interrupted by a service restart", "gids": self._job_gids(job),
                              "clean": True, "lookup": True, "since": _now()},
                    note="service restarted during cancel: stopping the download and removing its staging dir",
                )
            elif job.get("cancel_requested"):
                await self._update(job_id, cancel_requested=False, note="service restarted during cancel; still stopping")
            self._spawn(job_id, self._monitor)
            counts["monitors"] += 1


def type_name(exc: BaseException) -> str:
    return type(exc).__name__
