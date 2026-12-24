"""Job state storage skeleton.

One JSON file per job under `<state_dir>/jobs/<job_id>.json`, written atomically
(tmp file + fsync + os.replace). JSON files rather than SQLite because the state dir is on NFS,
where SQLite locking is unreliable; the service runs as a single replica.

Writers: the download pipeline (S4, M-864) and the Quark transfer (S5). Updates are serialized by
a process-wide lock (read-modify-write of one file); the service runs as a single replica.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import tempfile
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator

from .errors import BackendError, ConflictError, MediaMCPError, NotFoundError

JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
JOB_TYPES = ("movie", "tv", "anime", "game", "other")
VIDEO_TYPES = ("movie", "tv", "anime")
# where a job's files arrive ((root, folder of the job folders)): on the same NAS export as where they go in the end, so
# that organizing is a rename (S0). For downloads and Quark transfers alike.
STAGING = {
    "movie": ("VideoStation", "downloading"),
    "tv": ("VideoStation", "downloading"),
    "anime": ("VideoStation", "downloading"),
    "game": ("share", ".media-mcp/downloading"),
    "other": ("share", ".media-mcp/downloading"),
}
# queued/downloading = data still arriving (counted by the capacity guard); organized = in the library
# folders, waiting for media_ingest (video types only).
ACTIVE_STATUSES = ("queued", "downloading", "downloaded", "organizing", "organized", "ingesting")
FINAL_STATUSES = ("done", "failed", "cancelled")
STATUSES = ACTIVE_STATUSES + FINAL_STATUSES
SCHEMA_VERSION = 1

# M-995: the `next` hint of results that start a long-running step. Platform-neutral on purpose: the caller
# decides how to come back later (see FOLLOW_UP in server.py); no client or scheduling tool is named.
# M-995 follow-up (Owner 2026-12-21): no ban on any way of waiting; the caller weighs the factors and picks one.
# Times for the user: the Beijing times every tool result carries (localtime.py) or "in about N minutes".
# M-1024 (Owner 2026-12-22): accepted is not started (`download_started` says when it is), and a wait of more than a few
# minutes happens between turns, by whatever means the caller's platform has, not inside one.
NEXT_CHECK_LATER = (
    "accepted, not started yet: check media_job_status(job_id) in about a minute and tell the user the download has "
    "started only once download_started is true. Later checks at the interval in its description: when that is more than "
    "a few minutes away, have your platform run you again then and end this turn (if it cannot, tell the user to ask "
    "again later). Tell the user the Beijing times media-mcp returns (+08:00) or \"in about N minutes\", never a UTC time"
)
# After media_ingest (M-995 review R1 / R2): only `ingesting` gets another check. Every way back to `organized`
# (files not shown in time -> ingest.missing; the check itself failed -> ingest.error) is reported as not
# confirmed and ends the checks; nothing retries by itself, so the caller never checks forever.
NEXT_CHECK_INGEST = (
    "check media_job_status(job_id) again in a few minutes, and again only while it is still ingesting: done -> "
    "tell the user it is in the library (ingest.result; with ingest.result.not_numbered_yet Jellyfin has the files but was "
    "still reading the season / episode of that many: normal shortly after many files were added and no question for the "
    "user, look at some with jellyfin_item(item_id) a few minutes later before you call them not recognised) and clean up what the job left (media_staging_cleanup); back to organized -> it is not confirmed in the library: "
    "tell the user why (the files Jellyfin did not show in ingest.missing, or the failed check in ingest.error and "
    "the last event note) and stop checking; never report it as in the library (media_ingest(job_id) may be run "
    "again later)"
)
# After media_extract (M-1021): the job stays `downloaded` while its archives are unpacked.
NEXT_CHECK_EXTRACT = (
    "unpacking takes a while (every byte is read, written and checked). First the archives and the NAS space are checked "
    "(extract.phase checking): look at media_job_status(job_id) after a minute or two, it shows whether unpacking began or "
    "why not (extract.reason); tell the user, and check again after about extract.progress.remaining_minutes (10 minutes "
    "when it is not shown yet); choose how to wait as for a download. extract.status: running -> check again later; done -> tell the user "
    "how many files came out and go on with media_organize; incomplete -> tell the user which archives failed and why"
)
# After media_organize of a game (M-1026): the job is done, nothing is scanned.
NEXT_GAME_DONE = (
    "done: tell the user where each game is (plan.moves), which files kept their own name and why (plan.games.kept_names), "
    "what may have been there already (plan.games.maybe_there), which archives still have to be unpacked by the user, and "
    "what was not placed and stays in the staging folder (plan.left_in_staging), which media_staging_cleanup(job_id) deletes"
)
# After media_organize placed only a part of the files (M-1029).
NEXT_PART_LEFT = (
    "The files in plan.left_in_staging are still in the job's folder (partial.left in media_job_status); "
    "media_organize(job_id, ...) can place them later, all or with files=[...] again, and media_staging_cleanup(job_id) deletes "
    "them once nobody wants them"
)
# After media_replace exchanged library files (M-1050).
NEXT_REPLACED = (
    "tell the user which episodes were exchanged and that the old files are kept for now, then media_ingest(job_id): it scans the library and is done only once Jellyfin "
    "shows every new file and none of the replaced ones (ingest.replaced); follow it like any other ingest. The replaced files are "
    "in the job's folder and can be put back with undo=true as long as they are there: before they are cleaned up, let the user "
    "know that this ends it"
)
# what media_job_list shows per job; `progress` (M-995) is the last recorded one, the same as media_job_status
LIST_KEYS = ("id", "type", "status", "name", "caller", "source", "dest", "created_at", "updated_at", "error")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def new_job_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S-") + secrets.token_hex(3)


def validate_job_id(job_id: str) -> str:
    job_id = (job_id or "").strip()
    if not JOB_ID_RE.match(job_id):
        raise MediaMCPError("invalid job_id")
    return job_id


def job_target(job: dict[str, Any]) -> dict[str, Any]:
    """`target` with the season a Quark transfer was saved for (M-1084). That one is in `quark.season` on purpose: a version from before it takes
    a `target.season` for certain, but does not know what speaks against it (the folders of the share, "Show 2")."""
    season = (job.get("quark") or {}).get("season")
    return {**(job.get("target") or {}), **({} if season is None else {"season": season})}


def manifest_mismatch(manifest: Any, tree: dict[str, Any]) -> str:
    """Why the NAS copy (`Storage.tree` of the job staging dir) does not match the share, or "" when every file
    is there with its size and nothing else is."""
    if not isinstance(manifest, list) or not manifest:
        return "the job has no per-file list of the share (started before M-994)"
    want = {str(f["path"]): int(f["size"]) for f in manifest}
    have = {str(f["path"]): int(f["size"]) for f in tree.get("files") or []}
    problems = []
    if tree.get("other"):
        problems.append(f"not regular files: {', '.join(tree['other'][:3])}")
    missing = sorted(set(want) - set(have))
    if missing:
        problems.append(f"{len(missing)} missing ({', '.join(missing[:3])})")
    extra = sorted(set(have) - set(want))
    if extra:
        problems.append(f"{len(extra)} not in the share ({', '.join(extra[:3])})")
    sized = sorted(p for p in set(want) & set(have) if want[p] != have[p])
    if sized:
        problems.append(
            f"{len(sized)} with another size ("
            + ", ".join(f"{p}: {have[p]} instead of {want[p]} bytes" for p in sized[:3]) + ")"
        )
    return "; ".join(problems)


# ---- unpacked archives (M-1021): the job's `extract` record, written by extract.py ----


def is_extracting(job: dict[str, Any]) -> bool:
    return (job.get("extract") or {}).get("status") == "running"


def refuse_while_extracting(job: dict[str, Any]) -> None:
    """Organize, cancel and the Quark cleanups must not act on a job whose archives are being unpacked."""
    if is_extracting(job):
        raise ConflictError(f"the archives of job {job.get('id')} are being unpacked (extract.status running in "
                            "media_job_status); try again once that is finished")


def extracted_files(job: dict[str, Any]) -> dict[str, int]:
    """{path relative to the staging dir: size} of every file media-mcp unpacked itself for this job."""
    ex = job.get("extract") or {}
    return {
        f"{ex.get('dir')}/{a['path']}/{f['path']}": int(f["size"])
        for a in ex.get("archives") or [] if a.get("status") == "done"
        for f in a.get("files") or []
    }


def extract_view(ex: dict[str, Any]) -> dict[str, Any]:
    """The `extract` record as tools show it: without the per-file lists."""
    archives = [{**{k: v for k, v in a.items() if k != "files"}, "file_count": len(a.get("files") or [])}
                for a in ex.get("archives") or []]
    return {**ex, "archives": archives}


# ---- what a job left in its staging dir, deleted (M-1047): the job's `staging_cleanup` record, written by staging_cleanup.py ----

MAX_CLEANED_SHOWN = 50  # names media_job_status shows; the record has all of them


def cleaned_files(job: dict[str, Any]) -> dict[str, int]:
    """{path relative to the staging dir: size} of every file media_staging_cleanup itself deleted, each with the size it had
    right before. Not the ones that disappeared while it ran, nor those whose fate is not recorded yet."""
    files = (job.get("staging_cleanup") or {}).get("files") or []
    return {str(f["path"]): int(f["size"]) for f in files if not f.get("link")}


def cleanup_view(state: dict[str, Any]) -> dict[str, Any]:
    """The `staging_cleanup` record as tools show it: long lists of files cut (media_staging_cleanup shows all of them), without
    what only a run that was cut off needs."""
    out = {k: v for k, v in state.items() if k not in ("deleting", "taken", "stuck", "nfs_temporary", "vanished_now", "audit_due", "deleted_now", "trees", "folders", "runs")}
    for key in ("files", "left", "vanished"):
        names = [f if key == "left" else f["path"] for f in state.get(key) or []]
        out[key] = names[:MAX_CLEANED_SHOWN]
        if len(names) > MAX_CLEANED_SHOWN:
            out[f"{key}_not_shown"] = len(names) - MAX_CLEANED_SHOWN
    return out


# ---- library files exchanged for files of the job (M-1050): the job's `replace` record, written by replace.py ----


def replaced_dir(job: dict[str, Any]) -> str:
    """The folder in the job's staging dir that holds the replaced library files, "" without one. Nothing in it is part of what
    the job downloaded."""
    return str((job.get("replace") or {}).get("dir") or "")


def without_replaced(job: dict[str, Any], tree: dict[str, Any]) -> dict[str, Any]:
    """`Storage.tree` of the staging dir without the replaced library files."""
    prefix = replaced_dir(job)
    if not prefix:
        return tree
    files = [f for f in tree["files"] if not f["path"].startswith(f"{prefix}/")]
    return {**tree, "files": files, "bytes": sum(f["size"] for f in files)}


def being_replaced(job: dict[str, Any]) -> bool:
    """Whether an exchange is under way, or was cut off and not looked at yet. The job is `organizing` then, but not by organize."""
    return (job.get("replace") or {}).get("status") == "running"


def holds_replaced(job: dict[str, Any]) -> bool:
    """Whether library files may be in the staging dir: then it must not be removed as a mere download."""
    return any(s.get("state") != "back" or s.get("stays") for s in (job.get("replace") or {}).get("swaps") or [])


def unfinished_swaps(job: dict[str, Any]) -> list[dict[str, Any]]:
    """The episodes whose exchange stopped half way: the library may be without them, and the only copy of the old file is in the
    staging dir. Nothing may delete that before they were finished or put back."""
    return [s for s in (job.get("replace") or {}).get("swaps") or [] if s.get("state") not in ("done", "back")]


def replace_view(rep: dict[str, Any]) -> dict[str, Any]:
    """The `replace` record as tools show it: for each episode its state and where the files are."""
    return {**{k: v for k, v in rep.items() if k not in ("swaps", "running", "listed_before")}, "episodes": [
        {"episode": s["episode"], "state": s.get("state"), "new": s["in"][0]["to"],
         "old": [{"was": m["from"], "kept_as": m["to"]} for m in s["out"]]}
        for s in rep.get("swaps") or [] if s.get("state") != "back"]}


class JobClaims:
    """In-memory: which kind of long step (unpacking, Quark cleanup, staging cleanup, replacing library files) holds a job right now. Steps of the same kind may
    overlap (they have their own lock); another kind is refused. Taking a claim does not await anything, so of two
    calls arriving together exactly one gets the job (single process, one event loop)."""

    def __init__(self) -> None:
        self._held: dict[str, list[str]] = {}

    def take(self, job_id: str, what: str) -> None:
        held = self._held.setdefault(job_id, [])
        if held and held[0] != what:
            raise ConflictError(f"job {job_id}: {held[0]} is still running; try again in a few minutes")
        held.append(what)

    def release(self, job_id: str) -> None:
        held = self._held.get(job_id) or []
        if held:
            held.pop()
        if not held:
            self._held.pop(job_id, None)

    @contextmanager
    def hold(self, job_id: str, what: str) -> Iterator[None]:
        self.take(job_id, what)
        try:
            yield
        finally:
            self.release(job_id)


class JobStore:
    def __init__(self, state_dir: str) -> None:
        self._dir = os.path.join(state_dir, "jobs")
        self._lock = threading.RLock()

    def _path(self, job_id: str) -> str:
        return os.path.join(self._dir, f"{validate_job_id(job_id)}.json")

    def _write(self, job: dict[str, Any]) -> None:
        os.makedirs(self._dir, exist_ok=True)
        fd, tmp = tempfile.mkstemp(prefix=".tmp-", suffix=".json", dir=self._dir)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(job, f, ensure_ascii=False, indent=2, sort_keys=True)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, self._path(job["id"]))
        except BaseException:
            try:
                os.unlink(tmp)
            except FileNotFoundError:
                pass
            raise

    def create(self, **kwargs: Any) -> dict[str, Any]:
        """BackendError when the NAS does not take the record: there is no job then."""
        job_id = kwargs["job_id"] = validate_job_id(kwargs.get("job_id") or new_job_id())
        try:
            with self._lock:
                return self._create(**kwargs)
        except OSError as exc:
            raise BackendError(f"job {job_id} could not be recorded on the NAS ({type(exc).__name__}); nothing was started") from exc

    def _create(
        self,
        *,
        type: str,
        source: str,
        caller: str = "",
        dest: str = "",
        job_id: str,
        extra: dict[str, Any] | None = None,
        note: str = "",
    ) -> dict[str, Any]:
        if type not in JOB_TYPES:
            raise MediaMCPError(f"type must be one of {', '.join(JOB_TYPES)}")
        if os.path.exists(self._path(job_id)):
            raise MediaMCPError(f"job {job_id} already exists")
        now = _now()
        job: dict[str, Any] = {
            "schema": SCHEMA_VERSION,
            "id": job_id,
            "type": type,
            "source": source,
            "status": "queued",
            "caller": caller,
            "dest": dest,
            "created_at": now,
            "updated_at": now,
            "error": "",
            "events": [{"at": now, "status": "queued", **({"note": note} if note else {})}],
        }
        if extra:
            job.update({k: v for k, v in extra.items() if k not in job})
        self._write(job)
        return job

    def update(self, job_id: str, *, status: str | None = None, note: str = "", **fields: Any) -> dict[str, Any]:
        with self._lock:
            return self._update(job_id, status=status, note=note, **fields)

    def _update(self, job_id: str, *, status: str | None = None, note: str = "", **fields: Any) -> dict[str, Any]:
        job = self.get(job_id)
        if status is not None:
            if status not in STATUSES:
                raise MediaMCPError(f"status must be one of {', '.join(STATUSES)}")
            job["status"] = status
        for key in ("id", "schema", "created_at", "events"):
            fields.pop(key, None)
        job.update(fields)
        now = _now()
        job["updated_at"] = now
        if status is not None or note:
            event: dict[str, Any] = {"at": now, "status": job["status"]}
            if note:
                event["note"] = note
            job.setdefault("events", []).append(event)
        self._write(job)
        return job

    def get(self, job_id: str) -> dict[str, Any]:
        path = self._path(job_id)
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except FileNotFoundError as exc:
            raise NotFoundError(f"job {job_id} not found") from exc
        except json.JSONDecodeError as exc:
            raise MediaMCPError(f"job {job_id} state file is corrupt") from exc

    def all(self, statuses: tuple[str, ...] | None = None) -> list[dict[str, Any]]:
        """Full job records (optionally only those in `statuses`), unordered."""
        jobs: list[dict[str, Any]] = []
        try:
            names = os.listdir(self._dir)
        except FileNotFoundError:
            names = []
        for name in names:
            if not name.endswith(".json") or name.startswith("."):
                continue
            job_id = name[: -len(".json")]
            if not JOB_ID_RE.match(job_id):
                continue
            try:
                job = self.get(job_id)
            except MediaMCPError:
                continue
            if statuses is not None and job.get("status") not in statuses:
                continue
            jobs.append(job)
        return jobs

    def list(self, active_only: bool = False, limit: int = 50) -> dict[str, Any]:
        limit = max(1, min(int(limit), 500))
        jobs = self.all(ACTIVE_STATUSES if active_only else None)
        jobs.sort(key=lambda j: j.get("created_at", ""), reverse=True)
        return {"active_only": active_only, "total": len(jobs), "jobs": [self.summary(j) for j in jobs[:limit]]}

    @staticmethod
    def summary(job: dict[str, Any]) -> dict[str, Any]:
        out = {k: job.get(k) for k in LIST_KEYS}
        if job.get("progress"):
            out["progress"] = job["progress"]
        if job.get("total_bytes"):  # Quark transfers keep the share size here; their progress has no total
            out["total_bytes"] = job["total_bytes"]
        if job.get("extract"):  # M-1021: unpacking runs while the job is `downloaded`
            out["extract"] = {k: job["extract"].get(k) for k in ("status", "progress")}
        if job.get("partial"):  # M-1029: organized in part, how many files are where
            out["partial"] = {k: len(job["partial"].get(k) or []) for k in ("organized", "left")}
        if job.get("staging_cleanup"):  # M-1047
            out["staging_cleanup"] = {k: job["staging_cleanup"].get(k) for k in ("status", "file_count", "bytes")}
        return out
