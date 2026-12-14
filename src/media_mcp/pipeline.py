"""Task pipeline (M-864): direct link / magnet / .torrent -> aria2 -> organize -> Jellyfin.

Job life cycle (one JSON file per job, see jobs.py):

    queued -> downloading -> downloaded -> organizing -> organized -> ingesting -> done   (movie/tv/anime)
                                                    \\-> done                              (game/other)
    any step -> failed;  queued/downloading/downloaded -> cancelled (media_job_cancel)

Guard rails:
- every job downloads into its own new staging dir: `VideoStation/downloading/<job_id>` (video) or
  `share/.media-mcp/downloading/<job_id>` (game / other, same export as their targets, S0 option A).
  addUri always passes that `dir`, and `getOption` must report it back or the download is removed;
- capacity: `CapacityGuard` (shared with the Quark transfer) refuses when free space minus running
  reservations minus max(500 GiB, 5%) is below size x 1.2, and caps active downloads at 3. Direct
  links are sized with HEAD / Range before anything is created; magnets and .torrent links are added
  with `pause-metadata`, sized from the metadata, reserved, and only then unpaused. While downloading,
  a size above the reservation is re-checked; if it no longer fits, the download is stopped and its
  staging dir removed;
- duplicates are checked before any file data is fetched (movies need a `name`; torrents are checked
  again on their real file list after metadata);
- sources: host checks, plus direct-link probes connect only to public addresses (netguard.py) and
  aria2 gets the vetted final URL; aria2's own connections are isolated by the downloader's egress
  NetworkPolicy, which the deployment must confirm (MEDIA_MCP_DOWNLOADER_EGRESS_ISOLATED) or downloads
  are refused;
- per-job lock: cancel / organize / ingest / the monitor never act on one job concurrently; cancel
  deletes the staging dir only after aria2 confirms the task stopped;
- seeding is off (`seed-time=0`), so finished files are not held open by aria2 while being moved;
- organize moves files only between the staging dir and the whitelisted library folders of the same
  export, never overwrites (the whole plan is checked first, every move refuses an existing target),
  and rolls back what it moved when a move fails. It is recorded on the job before anything moves;
- nothing is deleted except the job's own staging dir, by media_job_cancel before organize;
- every call is attributed to the verified caller (auth.py) and written to the audit log.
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

from .aria2 import Aria2Client, Aria2NotFound
from .audit import AuditLog
from .auth import Caller
from .capacity import INFLOW_STATUSES, CapacityGuard
from .config import Settings
from .errors import BackendError, CapacityError, ConflictError, MediaMCPError
from .jellyfin import JellyfinClient
from .jobs import ACTIVE_STATUSES, FINAL_STATUSES, JOB_TYPES, JobStore
from .netguard import PublicOnlyTransport
from .naming import (
    GAME_EXT,
    GAMES_DIR,
    LIBRARIES,
    check_category,
    clean_name,
    find_same_title,
    plan_game,
    plan_movie,
    plan_other,
    plan_series,
)
from .storage import Storage, human_bytes

log = logging.getLogger("media_mcp.pipeline")

VIDEO_TYPES = ("movie", "tv", "anime")
STAGING = {
    "movie": ("VideoStation", "downloading"),
    "tv": ("VideoStation", "downloading"),
    "anime": ("VideoStation", "downloading"),
    "game": ("share", ".media-mcp/downloading"),
    "other": ("share", ".media-mcp/downloading"),
}
MAX_BACKEND_ERRORS = 30
CANCEL_WAIT_POLLS = 30
FAST_POLLS = 10  # first polls of a new download are quick, so a size overrun is caught early
_GAME_TAG = re.compile(r"\[(01[0-9A-Fa-f]{14})\]\s*\[v(\d+)\]")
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
    ) -> None:
        self._s = settings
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
        self._organize_lock = asyncio.Lock()
        # one lock per job: every state check + the file / aria2 work that depends on it runs under it,
        # so cancel, organize, ingest and the monitor never act on the same job at once
        self._job_locks: dict[str, asyncio.Lock] = {}

    def _lock(self, job_id: str) -> asyncio.Lock:
        lock = self._job_locks.get(job_id)
        if lock is None:
            lock = self._job_locks[job_id] = asyncio.Lock()
        return lock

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
            out["staging"] = f"{staging.get('root')}/{staging.get('path')}"
        if job.get("progress"):
            out["progress"] = job["progress"]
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

    async def _probe_http(self, url: str) -> tuple[int, str, str]:
        """(size, filename, final URL after redirects). Every hop is host-checked here and connected
        through the public-only transport, so names resolving to private addresses are refused too."""
        extra = self._s.blocked_host_suffixes

        async def check(request: httpx.Request) -> None:
            check_public_host(request.url.host, extra)

        size: int | None = None
        try:
            async with httpx.AsyncClient(
                follow_redirects=True,
                max_redirects=5,
                timeout=self._s.http_timeout,
                transport=self._http_transport,
                event_hooks={"request": [check]},
                headers={"User-Agent": "media-mcp"},
            ) as client:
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
        final_url = str(final.url)
        check_public_host(final.url.host, extra)
        return size, _filename(final), final_url

    def _precheck_target(self, type: str, name: str, files: list[str], category: str) -> dict[str, Any]:
        """Duplicate check before any file data is downloaded (organize checks the exact targets again).

        `files` = what will be downloaded (relative paths): the probed file name of a direct link, or
        the torrent's file list once its metadata is known. movie: the required `name` against the
        library; game: file names and [TitleID][vN] against share/switch/games; other: top-level
        names against the category folder."""
        info: dict[str, Any] = {}
        title, year = split_title_year(name)
        if type == "movie":
            if not title:
                raise MediaMCPError('name is required for movies (e.g. "Title (2020)"): it is the duplicate check')
            hits = find_same_title(self._dir_names("VideoStation", "Movie"), title, year)
            if hits:
                raise ConflictError(f"VideoStation/Movie/{hits[0]} already exists; not downloading a second copy")
        elif type in ("tv", "anime") and title:
            library = LIBRARIES[type]
            hits = find_same_title(self._dir_names("VideoStation", library), title, year)
            if hits:
                info["existing_series_folder"] = [f"VideoStation/{library}/{h}" for h in hits]
        elif type == "game":
            entries = [e.casefold() for e in self._dir_names("share", GAMES_DIR)]
            for path in files:
                base = posixpath.basename(path)
                if posixpath.splitext(base)[1].lower() not in GAME_EXT:
                    continue
                if self._storage.exists("share", f"{GAMES_DIR}/{base}"):
                    raise ConflictError(f"share/{GAMES_DIR}/{base} already exists")
                m = _GAME_TAG.search(base)
                if m:
                    tag = f"[{m.group(1).upper()}][v{m.group(2)}]".casefold()
                    if any(tag in e for e in entries):
                        raise ConflictError(f"share/{GAMES_DIR} already holds {tag.upper()}")
        elif type == "other" and category:
            for top in sorted({p.split("/", 1)[0] for p in files if p}):
                if self._storage.exists("share", f"{category}/{top}"):
                    raise ConflictError(f"share/{category}/{top} already exists")
        return info

    async def download(self, *, source: str, type: str, name: str, dest_hint: str, caller: Caller) -> dict[str, Any]:
        try:
            if type not in JOB_TYPES:
                raise MediaMCPError(f"type must be one of {', '.join(JOB_TYPES)}")
            ref = parse_source(source, self._s.blocked_host_suffixes)
            name = clean_name(name, "name") if (name or "").strip() else ""
            dest_hint = (dest_hint or "").strip()[:200]
            category = check_category(dest_hint) if (type == "other" and dest_hint) else ""
            if not self._s.downloader_egress_isolated:
                raise MediaMCPError(
                    "downloads are disabled: the deployment has not confirmed that the downloader's egress "
                    "NetworkPolicy blocks private / cluster addresses (MEDIA_MCP_DOWNLOADER_EGRESS_ISOLATED)"
                )
        except MediaMCPError as exc:
            self._audit_call("media_download", caller, outcome="refused", type=type, source=safe_redact(source), reason=str(exc))
            raise
        root, prefix = STAGING[type]
        size: int | None = None
        filename = ""
        aria2_url = ref.url
        try:
            if ref.kind == "http":
                # aria2 gets the vetted final URL, so it does not follow redirects media-mcp has not checked
                size, filename, aria2_url = await self._probe_http(ref.url)
            precheck = await anyio.to_thread.run_sync(
                self._precheck_target, type, name, [filename] if filename else [], category
            )
        except MediaMCPError as exc:
            self._audit_call("media_download", caller, outcome="refused", type=type, source=ref.display, reason=str(exc))
            raise

        aria2_root = self._s.aria2_roots[root]

        def create(reservation: dict[str, Any] | None, report: dict[str, Any] | None) -> dict[str, Any]:
            job = self._jobs.create(type=type, source=ref.display, caller=caller.sub)
            job_id = job["id"]
            path = f"{prefix}/{job_id}"
            fields = dict(
                backend="aria2",
                source_kind=ref.kind,
                caller_label=caller.label,
                name=name or filename,
                dest_hint=dest_hint,
                staging={"root": root, "path": path, "aria2_dir": posixpath.join(aria2_root, path)},
                reservation=reservation,
                capacity=report,
                total_bytes=size,
            )
            try:
                self._storage.make_new_dir(root, path)
            except Exception as exc:
                msg = str(exc) if isinstance(exc, MediaMCPError) else f"cannot create {root}/{path} ({type_name(exc)})"
                self._jobs.update(job_id, status="failed", error=msg, note=msg, **fields)
                raise MediaMCPError(msg) from exc
            note = f"accepted from {caller.label}; staging {root}/{path}"
            if size is not None:
                note += f"; {human_bytes(size)} reserved x{self._guard.size_factor:g}"
            return self._jobs.update(job_id, note=note, **fields)

        try:
            job = await anyio.to_thread.run_sync(lambda: self._guard.admit(root=root, size_bytes=size, create=create))
        except MediaMCPError as exc:
            self._audit_call("media_download", caller, outcome="refused", type=type, source=ref.display, reason=str(exc))
            raise

        job_id = job["id"]
        staging = job["staging"]
        options = {"dir": staging["aria2_dir"], "seed-time": "0", "allow-overwrite": "false"}
        if ref.kind == "bittorrent":
            options["pause-metadata"] = "true"
        try:
            gid = await self._aria2.add_uri([aria2_url], options)
        except MediaMCPError as exc:
            await self._fail(job_id, f"aria2 did not accept the download: {exc}")
            raise MediaMCPError(f"job {job_id} failed: aria2 did not accept the download: {exc}") from exc
        phase = "metadata" if ref.kind == "bittorrent" else "download"
        await self._update(job_id, aria2={"gid": gid, "phase": phase})
        try:
            await self._assert_dir(gid, staging["aria2_dir"])
        except MediaMCPError as exc:
            await self._fail(job_id, str(exc))
            raise MediaMCPError(f"job {job_id} failed: {exc}") from exc
        job = await self._update(
            job_id,
            status="downloading",
            note=f"submitted to aria2 (gid {gid}, dir {staging['aria2_dir']})"
            + ("; waiting for torrent metadata before reserving space" if phase == "metadata" else ""),
        )
        self._audit_call(
            "media_download",
            caller,
            outcome="accepted",
            job_id=job_id,
            type=type,
            source=ref.display,
            staging=f"{root}/{staging['path']}",
            size_bytes=size,
        )
        self._spawn(job_id, self._monitor)
        out = self.summary(job)
        out.update(
            {
                "job_id": job_id,
                "source_kind": ref.kind,
                "size_bytes": size,
                "capacity": job.get("capacity"),
                "next": "poll media_job_status(job_id) until status is downloaded, then call media_organize",
            }
        )
        out.update(precheck)
        return out

    async def _assert_dir(self, gid: str, expected: str) -> None:
        option = await self._aria2.get_option(gid)
        actual = str(option.get("dir", "")).rstrip("/")
        if actual != expected.rstrip("/"):
            try:
                await self._aria2.force_remove(gid)
            except MediaMCPError:
                pass
            raise BackendError(f"aria2 reports dir {actual!r} instead of {expected!r}; the download was removed")

    # ---- download monitor ----

    async def _monitor(self, job_id: str) -> None:
        try:
            await self._monitor_loop(job_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.exception("monitor of job %s crashed", job_id)
            msg = str(exc) if isinstance(exc, MediaMCPError) else f"internal error ({type_name(exc)})"
            try:
                job = await self._get(job_id)
                if job.get("status") in INFLOW_STATUSES and not job.get("cancel_requested"):
                    await self._fail(job_id, msg)
            except Exception:
                log.exception("could not record the failure of job %s", job_id)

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
                gid = a.get("gid")
                if not gid:
                    await self._fail(job_id, "interrupted before the download was submitted to aria2")
                    return
                try:
                    st = await self._aria2.tell_status(gid)
                    errors = 0
                except BackendError as exc:
                    errors += 1
                    if errors >= MAX_BACKEND_ERRORS:
                        await self._fail(job_id, f"lost track of the aria2 download: {exc}")
                        return
                    st = None
                if st is None:
                    step = "wait"
                elif a.get("phase") == "metadata":
                    step = await self._metadata_step(job, st, started)
                else:
                    step = await self._download_step(job, st)
            if step == "stop":
                return
            if step == "wait":
                await self._sleep(delay)

    async def _metadata_step(self, job: dict[str, Any], st: dict[str, Any], started: float) -> str:
        job_id, a, staging = job["id"], job["aria2"], job["staging"]
        status = st.get("status")
        if status == "complete":
            followed = list(st.get("followedBy") or [])
            if len(followed) != 1:
                for g in followed:
                    await self._try_remove(g)
                await self._fail(job_id, f"metadata finished but {len(followed)} downloads followed; expected exactly one torrent")
                return "stop"
            new = followed[0]
            await self._assert_dir(new, staging["aria2_dir"])
            fst = await self._aria2.tell_status(new)
            total = _int(fst.get("totalLength"))
            if total <= 0:
                await self._try_remove(new)
                await self._fail(job_id, "the torrent reports no size")
                return "stop"
            torrent_name = ((fst.get("bittorrent") or {}).get("info") or {}).get("name") or ""
            prefix = staging["aria2_dir"].rstrip("/") + "/"
            torrent_files = [
                str(f.get("path", ""))[len(prefix):] for f in (fst.get("files") or []) if str(f.get("path", "")).startswith(prefix)
            ]
            category = check_category(job["dest_hint"]) if (job["type"] == "other" and job.get("dest_hint")) else ""
            try:
                # duplicate check on what the torrent really contains, still before any file data is fetched
                await anyio.to_thread.run_sync(
                    self._precheck_target, job["type"], job.get("name") or "", torrent_files, category
                )
                await anyio.to_thread.run_sync(
                    lambda: self._guard.reserve(job_id, root=staging["root"], size_bytes=total)
                )
            except (CapacityError, ConflictError) as exc:
                await self._try_remove(new)
                await self._fail(job_id, f"refused after reading the torrent ({human_bytes(total)}): {exc}", total_bytes=total)
                return "stop"
            try:
                await self._aria2.change_option(new, {"seed-time": "0"})
            except BackendError as exc:
                log.warning("job %s: could not set seed-time=0 on %s (%s)", job_id, new, exc)
            await self._update(
                job_id,
                aria2={"gid": new, "metadata_gid": a["gid"], "phase": "download", "unpaused": False},
                total_bytes=total,
                name=job.get("name") or torrent_name,
                note=f"torrent metadata: {torrent_name or '?'} {human_bytes(total)}; download gid {new}",
            )
            await self._aria2.unpause(new)
            await self._update(job_id, aria2={"gid": new, "metadata_gid": a["gid"], "phase": "download", "unpaused": True})
            return "continue"
        if status in ("error", "removed"):
            await self._fail(job_id, f"metadata download {status}: {st.get('errorMessage') or st.get('errorCode') or ''}".strip())
            return "stop"
        if time.monotonic() - started > self._s.metadata_timeout:
            await self._try_remove(a["gid"])
            await self._fail(job_id, f"no torrent metadata within {int(self._s.metadata_timeout)}s (no peers?)")
            return "stop"
        return "wait"

    async def _download_step(self, job: dict[str, Any], st: dict[str, Any]) -> str:
        job_id, a, staging = job["id"], job["aria2"], job["staging"]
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
            job = await self._update(
                job_id,
                status="downloaded",
                progress={"completed_bytes": done, "total_bytes": total, "percent": 100.0},
                downloaded={"files": len(tree["files"]), "bytes": tree["bytes"], "at": _now()},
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
            stop = await self._enforce_reservation(job, total, done)
            if stop:
                return "stop"
        if status == "paused" and a.get("metadata_gid") and a.get("unpaused") is False:
            # restarted between reserving and unpausing
            await self._aria2.unpause(a["gid"])
            await self._update(job_id, aria2={**a, "unpaused": True})
        progress = {
            "completed_bytes": done,
            "total_bytes": total,
            "percent": round(done * 100 / total, 1) if total else 0.0,
            "speed_bps": _int(st.get("downloadSpeed")),
            "aria2_status": status,
        }
        if progress != job.get("progress"):
            await self._update(job_id, progress=progress)
        return "wait"

    async def _enforce_reservation(self, job: dict[str, Any], total: int, done: int) -> bool:
        """The real download must stay inside its reservation (the probe may have lied, or the object
        changed). A bigger size is re-checked against the capacity rule; if it does not fit, the
        download is stopped and its staging dir removed. Returns True when the job was stopped."""
        res = job.get("reservation") or {}
        reserved = _int(res.get("size_bytes"))
        observed = max(total, done)
        if not reserved or observed <= reserved:
            return False
        job_id, staging = job["id"], job["staging"]
        try:
            await anyio.to_thread.run_sync(
                lambda: self._guard.reserve(job_id, root=staging["root"], size_bytes=observed)
            )
            await self._update(job_id, note=f"download is {human_bytes(observed)}, more than the "
                               f"{human_bytes(reserved)} reserved; re-reserved within the capacity rule")
            return False
        except CapacityError as exc:
            reason = f"download grew to {human_bytes(observed)} (reserved {human_bytes(reserved)}): {exc}"
        cleaned = await self._stop_and_clean(job)
        await self._fail(job_id, reason + ("; stopped and staging dir removed" if cleaned
                                           else "; aria2 did not confirm the stop, staging dir kept"))
        return True

    async def _stop_and_clean(self, job: dict[str, Any]) -> bool:
        """Stop every aria2 task of the job and delete its staging dir, only once aria2 confirms
        nothing is writing any more. Returns False (and deletes nothing) if that cannot be confirmed."""
        a = job.get("aria2") or {}
        gids = [g for g in (a.get("gid"), a.get("metadata_gid")) if g]
        for gid in gids:
            await self._try_remove(gid)
        for gid in gids:
            if not await self._wait_stopped(gid):
                return False
        staging = job["staging"]
        return await anyio.to_thread.run_sync(self._storage.remove_job_dir, staging["root"], staging["path"])

    async def _try_remove(self, gid: str) -> None:
        try:
            await self._aria2.force_remove(gid)
        except MediaMCPError as exc:  # whether it stopped is decided by _wait_stopped, not by this call
            log.info("forceRemove %s: %s", gid, exc)

    # ---- media_job_cancel ----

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
                "downloading/<job_id> before organize and never deletes library files"
            )
        await self._update(job_id, cancel_requested=True, note=f"cancel requested by {caller.label}")
        task = self._tasks.get(job_id)
        if task is not None:  # the monitor waits for this job's lock (held here), so it is idle now
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        staging = job["staging"]
        a = job.get("aria2") or {}
        gids = [g for g in (a.get("gid"), a.get("metadata_gid")) if g]
        for gid in gids:
            await self._try_remove(gid)
        for gid in gids:
            if not await self._wait_stopped(gid):
                await self._update(job_id, cancel_requested=False,
                                   note="cancel: aria2 did not confirm the stop; nothing deleted, the job keeps its slot")
                if job.get("status") in INFLOW_STATUSES:
                    self._spawn(job_id, self._monitor)
                raise BackendError("aria2 did not confirm that the download stopped; nothing was deleted, try again")
        removed = await anyio.to_thread.run_sync(self._storage.remove_job_dir, staging["root"], staging["path"])
        job = await self._update(
            job_id,
            status="cancelled",
            staging_removed=removed,
            note=f"cancelled by {caller.label}; removed {staging['root']}/{staging['path']}" if removed
            else f"cancelled by {caller.label}; staging dir was already gone",
        )
        self._audit_call("media_job_cancel", caller, job_id=job_id, removed=f"{staging['root']}/{staging['path']}" if removed else "")
        return self.summary(job)

    # ---- media_organize ----

    def _make_plan(self, job: dict[str, Any], files: list[dict[str, Any]], p: dict[str, Any]) -> dict[str, Any]:
        t = job["type"]
        if t in VIDEO_TYPES:
            title = p.get("title") or ""
            year = p.get("year") or None
            if not title:
                raise MediaMCPError("title is required for movie / tv / anime (the name Jellyfin should show)")
            title, parsed_year = split_title_year(title)
            year = year or parsed_year
            library = LIBRARIES[t]
            entries = self._dir_names("VideoStation", library)
            if t == "movie":
                return plan_movie(files, title=title, year=year, tmdb_id=p.get("tmdb_id"), library_entries=entries)
            return plan_series(files, library=library, title=title, year=year, tmdb_id=p.get("tmdb_id"),
                               season=p.get("season"), episode_overrides=p.get("episode_overrides"), library_entries=entries)
        if t == "game":
            return plan_game(files, name=p.get("title") or "", title_id=p.get("title_id") or "", version=p.get("version") or "",
                             library_entries=self._dir_names("share", GAMES_DIR))
        category = p.get("category") or job.get("dest_hint") or ""
        if not category:
            raise MediaMCPError("category is required for type other (e.g. software/windows, os-images/linux)")
        return plan_other(files, category=category)

    def _conflicts(self, plan: dict[str, Any]) -> list[str]:
        root = plan["root"]
        paths = list(plan["must_not_exist"]) + [m["to"] for m in plan["moves"]]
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

    async def organize(self, job_id: str, *, caller: Caller, dry_run: bool = False, **params: Any) -> dict[str, Any]:
        # global lock: two jobs never race for the same library target; job lock: no cancel meanwhile
        async with self._organize_lock, self._lock(job_id):
            job = await self._get(job_id)
            if job.get("status") != "downloaded":
                raise ConflictError(f"job {job_id} is {job.get('status')}; only a finished download (downloaded) can be organized")
            staging = job["staging"]
            root, spath = staging["root"], staging["path"]
            tree = await anyio.to_thread.run_sync(self._storage.tree, root, spath)
            if tree["other"]:
                raise MediaMCPError(f"the download contains symlinks or special files ({', '.join(tree['other'][:5])}); refusing")
            plan = await anyio.to_thread.run_sync(self._make_plan, job, tree["files"], params)
            for m in plan["moves"]:
                m["from"] = f"{spath}/{m['from']}"
            conflicts = await anyio.to_thread.run_sync(self._conflicts, plan)
            record = {**plan, "planned_by": caller.sub, "planned_at": _now(), "dry_run": bool(dry_run), "conflicts": conflicts}
            view = {
                "root": root,
                "dest": f"{root}/{plan['dest']}",
                "moves": [{"from": f"{root}/{m['from']}", "to": f"{root}/{m['to']}", "size": m["size"]} for m in plan["moves"]],
                "left_in_staging": plan["left"],
            }
            if conflicts:
                await self._update(job_id, note=f"organize refused, target exists: {conflicts[0]}", organize_plan=record)
                self._audit_call("media_organize", caller, outcome="refused", job_id=job_id, conflicts=conflicts[:20])
                raise ConflictError("target already exists, nothing was moved: " + ", ".join(conflicts[:5]))
            if dry_run:
                await self._update(job_id, note="organize plan computed (dry run, nothing moved)", organize_plan=record)
                return {"job_id": job_id, "dry_run": True, "plan": view}
            await self._update(job_id, status="organizing", organize_plan=record,
                               note=f"organizing by {caller.label}: {len(plan['moves'])} file(s) -> {root}/{plan['dest']}")
            result = await anyio.to_thread.run_sync(self._execute, root, plan["moves"])
            if not result["ok"]:
                if result["rollback_errors"]:
                    await self._fail(job_id, f"organize failed ({result['error']}) and rollback was incomplete: "
                                     + "; ".join(result["rollback_errors"][:5]), organize_result=result)
                else:
                    await self._update(job_id, status="downloaded", organize_result=result,
                                       note=f"organize failed and was rolled back: {result['error']}")
                self._audit_call("media_organize", caller, outcome="failed", job_id=job_id, error=result["error"])
                raise MediaMCPError(f"organize failed: {result['error']}"
                                    + (" (rolled back)" if not result["rollback_errors"] else " (rollback incomplete, see job)"))
            pruned = await anyio.to_thread.run_sync(self._prune_quietly, root, spath)
            final = "organized" if job["type"] in VIDEO_TYPES else "done"
            job = await self._update(
                job_id,
                status=final,
                dest=f"{root}/{plan['dest']}",
                organize_result={**result, "at": _now(), "by": caller.sub, "left_in_staging": plan["left"], "staging_pruned": pruned},
                note=f"organized: {result['moved']} file(s) -> {root}/{plan['dest']}"
                + ("; next: media_ingest" if final == "organized" else ""),
            )
            self._audit_call("media_organize", caller, outcome="moved", job_id=job_id,
                             dest=f"{root}/{plan['dest']}", moves=[m["to"] for m in plan["moves"]][:50])
            return {"job_id": job_id, "dry_run": False, "status": final, "plan": view,
                    "next": "call media_ingest(job_id)" if final == "organized" else "done"}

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
            return {"job_id": job_id, "status": "ingesting", "next": "poll media_job_status(job_id)"}
        if job.get("status") != "organized":
            raise ConflictError(f"job {job_id} is {job.get('status')}; run media_organize first")
        plan = job["organize_plan"]
        base = self._s.jellyfin_videostation_path
        library_path = f"{base}/{plan['library']}"
        libraries = await self._jellyfin.libraries()
        lib = next((lib for lib in libraries if library_path in lib["locations"]), None)
        if lib is None:
            raise BackendError(f"no Jellyfin library has the folder {library_path}")
        await self._jellyfin.refresh(lib["item_id"])
        expected = [
            {k: v for k, v in {"path": f"{base}/{m['to']}", "season": m.get("season"), "episode": m.get("episode")}.items() if v is not None}
            for m in plan["moves"]
            if m.get("kind") == "video"
        ]
        job = await self._update(
            job_id,
            status="ingesting",
            ingest={"library": lib["name"], "library_id": lib["item_id"], "expected": expected, "started_at": _now(), "by": caller.sub},
            note=f"Jellyfin scan of library {lib['name']} requested by {caller.label}",
        )
        self._audit_call("media_ingest", caller, job_id=job_id, library=lib["name"], paths=[e["path"] for e in expected][:50])
        self._spawn(job_id, self._ingest_watch)
        return {"job_id": job_id, "status": "ingesting", "library": lib["name"], "expected_items": len(expected),
                "next": "poll media_job_status(job_id) until done (ingest.result holds what Jellyfin recognised)"}

    async def _ingest_watch(self, job_id: str) -> None:
        try:
            await self._ingest_loop(job_id)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.exception("ingest watch of job %s crashed", job_id)
            msg = str(exc) if isinstance(exc, MediaMCPError) else f"internal error ({type_name(exc)})"
            try:
                await self._update(job_id, status="organized", note=f"ingest check failed: {msg}; files stay in place, run media_ingest again")
            except Exception:
                log.exception("could not record the ingest failure of job %s", job_id)

    async def _recognition(self, job: dict[str, Any], found: list[tuple[dict[str, Any], dict[str, Any]]]) -> dict[str, Any]:
        tmdb = (job["organize_plan"].get("naming") or {}).get("tmdb_id")
        if job["type"] == "movie":
            _, item = found[0]
            ids = item.get("ProviderIds") or {}
            return {
                "item_id": item.get("Id"),
                "name": item.get("Name"),
                "year": item.get("ProductionYear"),
                "provider_ids": ids,
                "identified": bool(ids.get("Tmdb") or ids.get("Imdb")),
                "tmdb_matched": (str(ids.get("Tmdb")) == str(tmdb)) if tmdb else None,
            }
        series: dict[str, dict[str, Any]] = {}
        for _, item in found:
            sid = item.get("SeriesId")
            if sid and sid not in series:
                try:
                    series[sid] = await self._jellyfin.item(sid)
                except MediaMCPError:
                    series[sid] = {"id": sid}
        episodes = []
        for exp, item in found:
            episodes.append({
                "path": exp["path"],
                "item_id": item.get("Id"),
                "series": item.get("SeriesName"),
                "season": item.get("ParentIndexNumber"),
                "episode": item.get("IndexNumber"),
                "numbers_match": item.get("ParentIndexNumber") == exp.get("season") and item.get("IndexNumber") == exp.get("episode"),
            })
        sinfo = [{"id": s.get("id"), "name": s.get("name"), "provider_ids": s.get("provider_ids") or {}} for s in series.values()]
        identified = bool(sinfo) and all((s["provider_ids"].get("Tmdb") or s["provider_ids"].get("Tvdb")) for s in sinfo)
        return {
            "series": sinfo,
            "episodes": episodes,
            "identified": identified,
            "tmdb_matched": (any(str(s["provider_ids"].get("Tmdb")) == str(tmdb) for s in sinfo)) if tmdb else None,
        }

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
            found = [(e, by_path[e["path"]]) for e in ing["expected"] if e["path"] in by_path]
            missing = [e["path"] for e in ing["expected"] if e["path"] not in by_path]
            timed_out = time.monotonic() >= deadline
            if not missing:
                result = await self._recognition(job, found)
                if result["identified"] or timed_out:
                    await self._update(
                        job_id,
                        status="done",
                        ingest={**ing, "result": result, "finished_at": _now()},
                        note="in Jellyfin: " + ("identified" if result["identified"] else "found but not identified yet")
                        + (f", tmdb match {result['tmdb_matched']}" if result["tmdb_matched"] is not None else ""),
                    )
                    self._audit.write(event="ingested", job_id=job_id, caller=job.get("caller", ""), result=result)
                    return
            elif timed_out:
                await self._update(
                    job_id,
                    status="organized",
                    ingest={**ing, "timed_out_at": _now(), "missing": missing, "found": [e["path"] for e, _ in found]},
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
        counts = {"monitors": 0, "ingests": 0, "failed": 0}
        for job in await anyio.to_thread.run_sync(self._jobs.all, ACTIVE_STATUSES):
            if job.get("backend") != "aria2":
                continue
            job_id, status = job["id"], job.get("status")
            if status in INFLOW_STATUSES:
                if not (job.get("aria2") or {}).get("gid"):
                    await self._fail(job_id, "service restarted before the download was submitted to aria2")
                    counts["failed"] += 1
                    continue
                if job.get("cancel_requested"):
                    await self._update(job_id, cancel_requested=False, note="service restarted during cancel; run media_job_cancel again")
                self._spawn(job_id, self._monitor)
                counts["monitors"] += 1
            elif status == "organizing":
                await self._fail(job_id, "service restarted during organize; some files may already be at their "
                                 "targets, see organize_plan and the staging dir")
                counts["failed"] += 1
            elif status == "ingesting":
                self._spawn(job_id, self._ingest_watch)
                counts["ingests"] += 1
        log.info("resumed: %s", counts)
        return counts


def type_name(exc: BaseException) -> str:
    return type(exc).__name__
