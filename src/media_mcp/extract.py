"""Unpack the archives a finished download brought along (M-1021, tool media_extract).

`start(job_id)` only records the run on the job and returns: no look at the NAS files, which can take longer than a
gateway lets a call last. The background run first checks the zip files in the job's own staging dir (never a path from
the caller) and the NAS space (`extract.phase` checking), then unpacks (unpacking); it is followed with media_job_status.
The job stays `downloaded` all the time, so an older media-mcp can still read its record.

    downloading/<job_id>/01.zip                       the archives: only read, never changed or deleted
    downloading/.unpacking/<job_id>/                  the archive being unpacked, outside of the staging dir
    downloading/<job_id>/_extracted/01.zip/<files>    a complete, checked archive: put there by one rename

- One folder per archive, named like the archive file, so files of two archives never meet. A folder that exists is
  never written into. What is on disk decides what is still to do: a call for a finished job unpacks nothing again, a
  call after a failure or an interrupted run only does the archives that are missing.
- A bad archive (archives.py) is reported with its reason and does not stop the others; the run then ends `incomplete`,
  never `done`. An error of the NAS, or its free space falling below the reserve, ends the run.
- Space: the sizes the archives state x 1.2 must fit above the keep-free reserve, next to the downloads that are running
  (capacity.py, one lock); no file may get bigger than stated; free space is looked at again while writing. What an
  interrupted run left in the work folder is deleted before the space is checked.
- Nothing else touches the job meanwhile: organize and cancel refuse it (they check the record under the job lock this
  module takes to start), and it excludes the Quark cleanups through `JobClaims`.
- After a restart `resume` starts the run again: it does the archives that are missing, the half-unpacked one from the
  beginning.
- The job records every file it unpacked (`extract.archives[].files`): the check before a Quark cleanup compares the
  staging dir with the share and leaves out exactly these.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from datetime import datetime, timezone
from typing import Any

import anyio

from .archives import ArchiveError, Contents, is_archive, read_contents, split_archives, unpack
from .audit import AuditLog
from .auth import Caller
from .capacity import CapacityGuard
from .config import Settings
from .errors import BackendError, CapacityError, ConflictError, MediaMCPError, PathError
from .jobs import NEXT_CHECK_EXTRACT, JobClaims, JobStore, extract_view, is_extracting
from .pipeline import VIDEO_TYPES, Pipeline, _staging_path
from .storage import Storage, human_bytes

log = logging.getLogger("media_mcp.extract")

FOLDER = "_extracted"
CLAIM = "unpacking its archives"
MAX_ARCHIVES = 1000  # per job
MAX_FILES = 20_000  # per job, all archives together (they are listed on the job record)
# some file systems (btrfs) give the space of deleted files back only after a while: how long, and how often, the space is
# looked at again after the leftovers of an interrupted run were deleted (seconds)
RECLAIM_WAIT = 120.0
RECLAIM_POLL = 5.0


class _Stopped(Exception):
    """media-mcp is shutting down: leave the record `running`, `resume` goes on."""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _why(exc: BaseException) -> str:
    if isinstance(exc, MediaMCPError):
        return str(exc)
    if isinstance(exc, OSError):
        return f"the NAS reported an error ({type(exc).__name__}: {exc.strerror or 'unknown'})"
    return f"internal error ({type(exc).__name__})"


class Extractor:
    def __init__(self, settings: Settings, *, storage: Storage, jobs: JobStore, guard: CapacityGuard, audit: AuditLog,
                 pipeline: Pipeline, claims: JobClaims) -> None:
        self._s = settings
        self._storage = storage
        self._jobs = jobs
        self._guard = guard
        self._audit = audit
        self._pipeline = pipeline
        self._claims = claims
        self._one = asyncio.Lock()  # one job is unpacked at a time: they all share one NAS
        self._stop = threading.Event()
        self._tasks: dict[str, asyncio.Task[Any]] = {}  # job_id -> its run

    # ---- media_extract ----

    async def start(self, job_id: str, *, caller: Caller) -> dict[str, Any]:
        try:
            async with self._pipeline.job_lock(job_id):  # no organize / cancel between the check and the record
                job = await anyio.to_thread.run_sync(self._jobs.get, job_id)
                self._refuse(job)
                # a record left `running` without a run (its outcome could not be written) is started again
                if is_extracting(job) and job_id in self._tasks:
                    return self._result(job, "already running, nothing was started again")
                self._claims.take(job_id, CLAIM)
                try:
                    with anyio.CancelScope(shield=True):  # recorded and started, or neither
                        job = await anyio.to_thread.run_sync(self._accept, job, caller)
                except OSError as exc:
                    self._claims.release(job_id)
                    raise BackendError(f"{_why(exc)}; nothing was started, try again later") from exc
                except BaseException:
                    self._claims.release(job_id)
                    raise
                self._spawn(job_id)
        except MediaMCPError as exc:
            self._audit.write(event="media_extract", caller=caller.sub, caller_label=caller.label, outcome="refused",
                              job_id=job_id, reason=str(exc))
            raise
        self._audit.write(event="media_extract", caller=caller.sub, caller_label=caller.label, job_id=job_id,
                          outcome="accepted")
        return self._result(job, "started: the archives and the NAS space are checked first, then unpacked; "
                                 "media_job_status shows whether the check passed")

    @staticmethod
    def _refuse(job: dict[str, Any]) -> None:
        job_id, status = job["id"], job.get("status")
        if job.get("type") not in VIDEO_TYPES:
            raise MediaMCPError(f"job {job_id} is of type {job.get('type')}: only movie / tv / anime downloads are unpacked "
                                "(archives of other types are filed as they are)")
        if status == "failed" and job.get("backend") == "quark":
            raise ConflictError(f"job {job_id} is failed; first take it back with quark_transfer_recheck(job_id) (it checks that "
                                "every file arrived), then call media_extract again")
        if status != "downloaded":
            raise ConflictError(f"job {job_id} is {status}; only a finished download (downloaded, not organized yet) can be "
                                "unpacked")

    @staticmethod
    def _result(job: dict[str, Any], message: str) -> dict[str, Any]:
        ex = job["extract"]
        return {"job_id": job["id"], "status": job["status"], "message": message, "extract": extract_view(ex),
                "next": NEXT_CHECK_EXTRACT}

    def _accept(self, job: dict[str, Any], caller: Caller) -> dict[str, Any]:
        """Record the run. What an earlier one unpacked stays on the record (the Quark cleanup check needs it)."""
        old = job.get("extract") or {}
        ex = {"status": "running", "phase": "checking", "dir": str(old.get("dir") or ""), "archives": old.get("archives") or [],
              "unsupported": old.get("unsupported") or [], "remaining_bytes": 0, "by": caller.sub, "started_at": _now()}
        return self._jobs.update(job["id"], extract=ex, note=f"unpacking requested by {caller.label}: checking the archives "
                                                             "and the NAS space")

    # ---- what there is to do (worker thread) ----

    def _reserve(self, job_id: str, ex: dict[str, Any], root: str, spath: str, reclaimed: bool) -> None:
        """Reserve the space for the archives still to unpack and record them. `reclaimed`: leftovers were just deleted,
        their space may take a moment to come back."""
        pending = sum(1 for a in ex["archives"] if a["status"] == "pending")

        def record() -> dict[str, Any]:
            if not ex["dir"]:
                ex["dir"] = self._new_folder(root, spath)
            ex["phase"] = "unpacking"
            return self._jobs.update(job_id, extract=ex, note=f"unpacking {pending} archive(s): "
                                     f"{human_bytes(ex['remaining_bytes'])} into {root}/{spath}/{ex['dir']}")

        deadline = time.monotonic() + (RECLAIM_WAIT if reclaimed else 0)
        while True:
            try:
                self._guard.reserve_extract(job_id, root=root, size_bytes=ex["remaining_bytes"], record=record)
                return
            except CapacityError:
                if time.monotonic() >= deadline:
                    raise
            if self._stop.wait(RECLAIM_POLL):
                raise _Stopped

    def _survey(self, root: str, spath: str, folder: str) -> dict[str, Any]:
        """The archives in the staging dir and the state of each, from what is on the NAS now: done (its folder holds
        exactly its files), pending, or failed with the reason."""
        tree = self._storage.tree(root, spath, strict=True)
        inside = f"{folder}/" if folder else None
        zips, unsupported = split_archives(
            [f for f in tree["files"] if inside is None or not f["path"].startswith(inside)])
        if not zips and not unsupported:
            raise MediaMCPError("there is no archive in this download; nothing to unpack")
        if len(zips) > MAX_ARCHIVES:
            raise MediaMCPError(f"the download holds {len(zips)} archives, more than {MAX_ARCHIVES}; refusing")
        archives, files = [], 0
        for z in zips:
            if self._stop.is_set():
                raise _Stopped
            entry: dict[str, Any] = {"path": z["path"], "size": z["size"], "status": "pending", "files": [], "bytes": 0}
            archives.append(entry)
            try:
                if "\\" in z["path"]:
                    raise ArchiveError("its own name holds a backslash, which media-mcp reads as a folder; not supported")
                contents = read_contents(self._storage.staging_path(root, spath, z["path"]))
                files += len(contents.members)
                if files > MAX_FILES:
                    raise ArchiveError(f"the archives of this download hold more than {MAX_FILES} files; refusing this one")
                entry.update(files=contents.files, bytes=contents.bytes, encoding=contents.encoding)
                if contents.skipped:
                    entry["skipped"] = contents.skipped[:20]
                nested = [m.path for m in contents.members if is_archive(m.path)]
                if nested:
                    entry["nested_archives"] = nested[:20]  # come out as files, are not unpacked themselves
                if folder and self._unpacked(root, spath, folder, entry):
                    entry["status"] = "done"
            except ArchiveError as exc:
                entry.update(status="failed", reason=str(exc))
        ex = {"dir": folder, "archives": archives, "unsupported": unsupported}
        self._progress(ex)
        return ex

    def _unpacked(self, root: str, spath: str, folder: str, entry: dict[str, Any]) -> bool:
        """Is this archive in place? Its folder only ever appears complete; one that holds something else is left alone."""
        rel = f"{folder}/{entry['path']}"
        self._storage.staging_path(root, spath, rel)
        if not self._storage.exists(root, f"{spath}/{rel}"):
            return False
        try:
            tree = self._storage.tree(root, f"{spath}/{rel}", strict=True)
        except PathError as exc:
            raise ArchiveError(f"{rel} exists and cannot be compared ({exc}); not overwritten") from exc
        if tree["other"] or tree["files"] != sorted(entry["files"], key=lambda f: f["path"]):
            raise ArchiveError(f"{rel} exists but does not hold exactly the files of the archive; not overwritten")
        return True

    def _new_folder(self, root: str, spath: str) -> str:
        """A folder name the download itself does not use."""
        for n in range(1, 100):
            name = FOLDER if n == 1 else f"{FOLDER}-{n}"
            try:
                self._storage.make_new_dir(root, f"{spath}/{name}")
                return name
            except ConflictError:
                continue
        raise ConflictError(f"no free folder name for the unpacked files in {root}/{spath}")

    # ---- the record ----

    @staticmethod
    def _progress(ex: dict[str, Any], current: str = "", written: int = 0, speed: float = 0.0) -> None:
        """`progress` and `remaining_bytes` from the state of the archives plus what the current one has written."""
        by = {s: [a for a in ex["archives"] if a["status"] == s] for s in ("done", "pending", "failed")}
        done = sum(a["bytes"] for a in by["done"]) + written
        total = sum(a["bytes"] for a in by["done"] + by["pending"])
        ex["remaining_bytes"] = max(0, total - done)
        ex["progress"] = {
            "completed_bytes": done, "total_bytes": total, "percent": round(done * 100 / total, 1) if total else 0.0,
            "speed_bps": int(speed), "archives_done": len(by["done"]), "archives_failed": len(by["failed"]),
            "archives_total": len(ex["archives"]), "files_done": sum(len(a["files"]) for a in by["done"]),
        }
        if current:
            ex["progress"]["current"] = current

    @staticmethod
    def _final(ex: dict[str, Any]) -> str:
        complete = all(a["status"] == "done" for a in ex["archives"]) and not ex["unsupported"] and not ex.get("reason")
        return "done" if complete else "incomplete"

    @staticmethod
    def _outcomes(ex: dict[str, Any]) -> list[dict[str, Any]]:
        rows = [{k: a[k] for k in ("path", "status", "bytes", "reason") if k in a} for a in ex["archives"]]
        return (rows + [{"path": u["path"], "status": "unsupported", "reason": u["reason"]} for u in ex["unsupported"]])[:200]

    @staticmethod
    def _note(ex: dict[str, Any]) -> str:
        p = ex["progress"]
        bad = [f"{a['path']}: {a.get('reason')}" for a in ex["archives"] if a["status"] == "failed"]
        bad += [f"{u['path']}: {u['reason']}" for u in ex["unsupported"]]
        left = sum(1 for a in ex["archives"] if a["status"] == "pending")
        note = (f"unpacking {'finished' if ex['status'] == 'done' else 'incomplete'}: {p['archives_done']} of "
                f"{len(ex['archives']) + len(ex['unsupported'])} archive(s), {p['files_done']} file(s), "
                f"{human_bytes(p['completed_bytes'])}")
        if ex.get("reason"):
            note += f"; stopped: {ex['reason']}"
            if left:
                note += f" ({left} archive(s) not unpacked yet, media_extract goes on with them)"
        if bad:
            note += "; not unpacked: " + "; ".join(bad[:5]) + (f" and {len(bad) - 5} more" if len(bad) > 5 else "")
        return note

    # ---- the run ----

    def _spawn(self, job_id: str) -> None:
        """The caller holds the claim; it is given back when the run ends."""
        task = asyncio.get_running_loop().create_task(self._run(job_id), name=f"media-mcp-extract-{job_id}")
        self._tasks[job_id] = task

        def _done(t: asyncio.Task[Any]) -> None:
            if self._tasks.get(job_id) is t:
                self._tasks.pop(job_id)
            self._claims.release(job_id)

        task.add_done_callback(_done)

    async def _run(self, job_id: str) -> None:
        async with self._one:
            await anyio.to_thread.run_sync(self._work, job_id)

    def _work(self, job_id: str) -> None:
        """The whole run of one job, in a worker thread. Never raises; the outcome is on the job and in the audit log."""
        try:
            if self._stop.is_set():
                return
            job = self._jobs.get(job_id)
            ex, root, spath = job["extract"], job["staging"]["root"], _staging_path(job["staging"])
            try:
                # first of all, whatever comes next: an interrupted run may have left most of an archive there
                reclaimed = self._storage.remove_unpack_dir(root, spath)
                if job.get("status") != "downloaded":  # e.g. organized by an older media-mcp before this restart
                    raise MediaMCPError(f"the job is {job.get('status')} now")
                ex.update(self._survey(root, spath, str(ex.get("dir") or "")))
                if any(a["status"] == "pending" for a in ex["archives"]):
                    self._reserve(job_id, ex, root, spath, reclaimed)
                    self._unpack_all(job_id, ex, root, spath)
            except _Stopped:
                return
            except Exception as exc:
                if not isinstance(exc, (MediaMCPError, OSError)):
                    log.exception("unpacking job %s crashed", job_id)
                ex["reason"] = _why(exc)
            self._finish(job, ex)
        except Exception:
            # the record could not be read or written: it stays `running`; the next call or restart picks it up
            log.exception("unpacking job %s: could not record the outcome", job_id)

    def _finish(self, job: dict[str, Any], ex: dict[str, Any]) -> None:
        self._progress(ex)
        ex.pop("phase", None)
        ex.update(status=self._final(ex), finished_at=_now())
        self._jobs.update(job["id"], extract=ex, note=self._note(ex))
        fields = {"reason": ex["reason"]} if ex.get("reason") else {}
        self._audit.write(event="extracted", job_id=job["id"], caller=ex.get("by", ""), outcome=ex["status"],
                          archives=self._outcomes(ex), files=ex["progress"]["files_done"],
                          bytes=ex["progress"]["completed_bytes"], **fields)

    def _unpack_all(self, job_id: str, ex: dict[str, Any], root: str, spath: str) -> None:
        for entry in ex["archives"]:
            if entry["status"] != "pending":
                continue
            low = self._guard.below_reserve(root)
            if low:
                raise MediaMCPError(low)
            work = self._storage.new_unpack_dir(root, spath)
            try:
                self._unpack_one(job_id, ex, entry, root, spath, work)
                entry["status"] = "done"
            except ArchiveError as exc:
                entry.update(status="failed", reason=str(exc))
            except ConflictError as exc:  # something appeared under the name meanwhile
                entry.update(status="failed", reason=f"{exc}; not overwritten")
            finally:
                if not self._stop.is_set():
                    self._storage.remove_unpack_dir(root, spath)
            self._progress(ex)
            self._jobs.update(job_id, extract=ex)

    def _unpack_one(self, job_id: str, ex: dict[str, Any], entry: dict[str, Any], root: str, spath: str, work: str) -> None:
        written = reported = 0
        last = time.monotonic()

        def on_bytes(n: int) -> None:
            nonlocal written, reported, last
            if self._stop.is_set():
                raise _Stopped
            written += n
            now = time.monotonic()
            if now - last < self._s.poll_interval:
                return
            low = self._guard.below_reserve(root)
            if low:
                raise MediaMCPError(low)
            self._progress(ex, entry["path"], written, (written - reported) / max(now - last, 1e-6))
            self._jobs.update(job_id, extract=ex)
            last, reported = now, written

        archive = self._storage.staging_path(root, spath, entry["path"])
        contents = read_contents(archive)
        if contents.files != entry["files"]:  # what the space check counted
            raise ArchiveError("it changed since it was checked")
        parts = unpack(archive, contents, work, on_bytes)
        self._storage.publish_unpacked(root, spath, ex["dir"], parts, entry["path"])

    # ---- restart, shutdown ----

    async def resume(self) -> dict[str, int]:
        """At startup, before any request is served: start the runs a restart interrupted again, in the background."""
        counts = {"extracts": 0}
        for job in await anyio.to_thread.run_sync(self._jobs.all):
            if not is_extracting(job) or job["id"] in self._tasks:
                continue
            self._claims.take(job["id"], CLAIM)
            self._spawn(job["id"])
            counts["extracts"] += 1
        log.info("resumed unpacking: %s", counts)
        return counts

    async def wait_idle(self, timeout: float = 30.0) -> None:
        """Tests: wait until nothing is being unpacked."""
        with anyio.fail_after(timeout):
            while self._tasks:
                await asyncio.gather(*list(self._tasks.values()), return_exceptions=True)
                await asyncio.sleep(0)

    async def shutdown(self) -> None:
        """Stop after the chunk being written; the jobs stay `running` and `resume` picks them up."""
        self._stop.set()
        await asyncio.gather(*list(self._tasks.values()), return_exceptions=True)
