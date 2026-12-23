"""Delete what a job left in its own staging dir once its content is in the library (M-1047, tool media_staging_cleanup).

After media_organize the staging dir may still hold archives, unpacked files nobody organized and other versions. The calling
agent decides when they go (Owner 2026-12-23) and nothing here does it by itself. The rules that do not depend on that decision:

- Only `<staging folder>/<job_id>` of the job, taken from its record and compared with what a job of its type must have; no path
  comes from the caller. Links are deleted, never followed; folders are opened one by one without following any (storage.py).
- Only a job that is `organized` or `done` with a file in the library: for movie / tv / anime one that Jellyfin showed
  (media_ingest) and that is still there, for the other types one that is where organize put it. Everything else is refused,
  saying why.
- Nothing else works on the job meanwhile: the job lock (organize, ingest, cancel, start of an unpacking) and `JobClaims`
  (unpacking, Quark drive cleanup). A delete Quark accepted and may still be carrying out counts as well, although no call waits
  for it any more. State, folder and files are read again under both, right before the first file goes. A NAS that cannot be
  read ends the call before anything is deleted.
- **A file counts as deleted only when there is proof that media-mcp deleted it.** A run (`_delete_now`) records its list
  (`deleting`), moves these files into `.cleaning/<job_id>`, records which ones it has there (`taken`), and deletes them there: each
  is opened, checked, and emptied as the open file, with a marker as its only content. Those whose own inode holds the marker are
  recorded as deleted (`files`), then the markers are removed. Wherever it is cut off, `_settle` can tell from the folders: the
  marker in the file's own inode = deleted; the file in `.cleaning` = taken; not there = `vanished`: somebody else moved or deleted
  it, or nobody can say. Only `files` lets the Quark cleanup go on without the file (`jobs.cleaned_files`, quark_transfer.py).
- A file that took the place of a listed one, at whatever moment, is not deleted: it is put back, or kept in `.cleaning` (`stuck`) and
  reported with its path until somebody took it away. The one it replaced then counts as not known to be deleted. A file with
  another name on the NAS (hard link) is left alone: its content may be a library file's.
- `status` on the record: `deleting`, then `done` or `incomplete` with what is left and why. A run that was cut off is settled by
  the next start or call; it is not carried on by itself, the next call does. Until it is settled there is no look either: the
  list would not be complete. With nothing left the answer says so; no error.
- The audit line of a run is on the record (`audit_due`) until it is on disk, so a restart in between does not lose it. It may
  then be there twice, with the same `run`.
- A call is answered after ANSWER_WITHIN seconds at the latest (callers give up after 120) and never waits for the audit log. Too
  late before the first file goes: refused, and nothing is deleted later either. After that the run goes on and
  media_job_status shows how it ends.

The look before (`dry_run`) shows the whole list that would be deleted, page by page, and what the library holds of the videos in it
(in_library.py). These are facts for the agent, never a rule: "not in the library" keeps nothing, and not known is never shown
as "not there".
"""

from __future__ import annotations

import asyncio
import errno
import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Callable, Coroutine

import anyio

from . import in_library
from .archives import is_archive
from .audit import AuditLog
from .auth import Caller
from .config import Settings
from .errors import BackendError, ConflictError, MediaMCPError, PathError
from .jellyfin import JellyfinClient
from .jobs import STAGING, VIDEO_TYPES, JobClaims, JobStore, refuse_while_extracting, validate_job_id
from .naming import episode_numbers, main_videos, parse_episode
from .pipeline import Pipeline, _staging_path
from .quark_transfer import drive_delete_open
from .storage import CLEANING_DIR, Storage, human_bytes, same_file

log = logging.getLogger("media_mcp.staging_cleanup")

CLAIM = "the cleanup of its staging folder"
ANSWER_WITHIN = 100.0  # seconds from the start of a call to its answer
PAGE = 500  # files one answer lists; `offset` shows the next ones
AUDIT_PART = 1000  # files in one audit line; a longer list goes on in the next line (part / parts)
MAX_REFUSALS = 100  # refused calls waiting to be written to the audit log; more are only in the log
RETRY = 5.0  # seconds before the outcome is looked at / written again, longer each time up to RETRY_MAX
RETRY_MAX = 60.0
SHUTDOWN_WAIT = 5.0  # seconds for the file being deleted and the record, when media-mcp stops
CUT_OFF = "media-mcp stopped while it was deleting; nothing goes on by itself, call media_staging_cleanup again for the rest"

NOT_NOW = {
    "queued": "it is still being downloaded",
    "downloading": "it is still being downloaded",
    "organizing": "its files are being moved into the library right now; try again once media_job_status shows organized or done",
    "ingesting": "Jellyfin is still looking for its files; try again once media_job_status shows done or organized",
    "failed": "nothing is known to be in the library for certain; tell the user why it failed (error) and where its files are",
    "cancelled": "a cancelled job has no files in the library, and its staging folder was removed when it was cancelled",
}


class _TooLate(BackendError):
    pass


class _Stopping(BackendError):
    pass


class _Run:
    """One deleting run. `begin` is the line between "refused, nothing was deleted" and "it goes on"."""

    def __init__(self, caller: Caller) -> None:
        self.caller = caller
        self.task: asyncio.Task[Any] | None = None
        self._mutex = threading.Lock()
        self._begun = self._given_up = False

    def begin(self) -> bool:
        """In the worker thread, right before the first file goes: may it?"""
        with self._mutex:
            self._begun = not self._given_up
            return self._begun

    def give_up(self) -> bool:
        """The call must be answered now: True when nothing was deleted, and nothing will be."""
        with self._mutex:
            self._given_up = not self._begun
            return self._given_up


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _file(e: dict[str, Any], **more: Any) -> dict[str, Any]:
    """An entry as it is recorded and shown."""
    return {k: e[k] for k in ("path", "size", "link", "index", "hard_link") if k in e} | more


def _bytes(entries: list[dict[str, Any]]) -> int:
    return sum(int(e["size"]) for e in entries)


def _page(items: list[Any], name: str, offset: int = 0) -> dict[str, Any]:
    """One page of a list, with `next_offset` when there is more."""
    end = offset + PAGE
    return {name: items[offset:end], **({"next_offset": end} if len(items) > end else {})}


def _unsettled(job: dict[str, Any]) -> bool:
    """A run was cut off before its outcome was recorded."""
    state = job.get("staging_cleanup") or {}
    return state.get("status") == "deleting" or "deleting" in state


class StagingCleaner:
    def __init__(self, settings: Settings, *, storage: Storage, jobs: JobStore, audit: AuditLog, pipeline: Pipeline,
                 jellyfin: JellyfinClient, claims: JobClaims) -> None:
        self._s = settings
        self._storage = storage
        self._jobs = jobs
        self._audit = audit
        self._pipeline = pipeline
        self._jellyfin = jellyfin
        self._claims = claims
        self._stop = threading.Event()
        self._runs: dict[str, _Run] = {}  # job_id -> the run deleting its files
        self._tasks: set[asyncio.Task[Any]] = set()
        # refused calls are answered without waiting for the NAS the audit log is on
        self._refusals = ThreadPoolExecutor(max_workers=1, thread_name_prefix="media-mcp-cleanup-audit")
        self._room = threading.BoundedSemaphore(MAX_REFUSALS)

    # ---- media_staging_cleanup ----

    async def cleanup(self, job_id: str, *, caller: Caller, dry_run: bool = True, offset: int = 0) -> dict[str, Any]:
        job_id = validate_job_id(job_id)
        if dry_run:
            return await self._answer(self._task(self._look(job_id, max(0, int(offset)))), None, job_id)
        run = self._runs.get(job_id)
        if run is None:  # else: the same thing is being done already, and this call gets its answer too
            run = self._runs[job_id] = _Run(caller)
            run.task = self._task(self._delete(job_id, run))
            run.task.add_done_callback(lambda _: self._runs.pop(job_id, None))
        assert run.task is not None
        try:
            return await self._answer(run.task, run, job_id)
        except MediaMCPError as exc:
            self._audit_refusal(event="media_staging_cleanup", caller=caller.sub, caller_label=caller.label, job_id=job_id,
                                outcome="interrupted" if isinstance(exc, _Stopping) else "refused", reason=str(exc))
            raise

    def _audit_refusal(self, **line: Any) -> None:
        if not self._room.acquire(blocking=False):
            log.warning("audit log is not keeping up, only logged here: %s", line)
            return
        try:
            self._refusals.submit(self._audit.write, **line).add_done_callback(lambda _: self._room.release())
        except RuntimeError:  # media-mcp is stopping
            self._room.release()
            log.warning("media-mcp is stopping, only logged here: %s", line)

    def _task(self, work: Coroutine[Any, Any, Any]) -> asyncio.Task[Any]:
        task = asyncio.get_running_loop().create_task(work)
        self._tasks.add(task)

        def ended(t: asyncio.Task[Any]) -> None:
            self._tasks.discard(t)
            if not t.cancelled():
                t.exception()  # the call may have been answered without it

        task.add_done_callback(ended)
        return task

    async def _answer(self, task: asyncio.Task[Any], run: _Run | None, job_id: str) -> dict[str, Any]:
        try:
            await asyncio.wait({task}, timeout=ANSWER_WITHIN)
        except asyncio.CancelledError:
            if run is not None:
                run.give_up()
            raise
        if not task.done():
            if run is None or run.give_up():
                raise _TooLate(f"this took longer than {ANSWER_WITHIN:g} s (the NAS is slow, or the job is busy); nothing was "
                               "deleted and nothing will be. Try again in a few minutes")
            return {"job_id": job_id, "dry_run": False, "result": "still_running", "still_running": True,
                    "next": "it goes on deleting in the background; this is no error. Look at staging_cleanup in "
                            "media_job_status(job_id) in a few minutes: deleting = still at it, done / incomplete = the result to "
                            "tell the user"}
        try:
            return task.result()
        except OSError as exc:  # only before anything was deleted: from then on `_delete_now` deals with them
            raise BackendError(f"the NAS cannot be read now ({type(exc).__name__}: {exc.strerror or 'unknown'}); nothing was "
                               "deleted, try again later") from exc

    # ---- what must hold, whoever asks (worker thread) ----

    @staticmethod
    def _refuse(job: dict[str, Any]) -> None:
        job_id, status = job["id"], str(job.get("status"))
        refuse_while_extracting(job)
        if status == "downloaded":
            raise ConflictError(
                f"job {job_id} is downloaded, but nothing of it is in the library yet; nothing was deleted. Organize what the user "
                "wants first (media_organize)" + ("" if job.get("backend") == "quark" else
                                                  "; when they want none of it, media_job_cancel removes the download"))
        if status not in ("organized", "done"):
            raise ConflictError(f"job {job_id} is {status}: {NOT_NOW.get(status, 'not a finished job')}. Nothing was deleted")
        why = drive_delete_open(job)
        if why:
            raise ConflictError(f"job {job_id}: {why}. Nothing was deleted")

    @staticmethod
    def _folder(job: dict[str, Any]) -> tuple[str, str]:
        """(root, staging dir below it) as the job records them, when these are the ones a job of this id and type has."""
        staging = job.get("staging") or {}
        root, prefix = STAGING[job["type"]]
        path = f"{prefix}/{job['id']}"
        if staging.get("root") != root or _staging_path(staging) != path:
            raise ConflictError(f"job {job['id']} does not record {root}/{path} as its staging folder; nothing was deleted")
        return root, path

    def _in_library(self, job: dict[str, Any]) -> dict[str, Any]:
        """How many of the files organize placed are there now, and which are not. ConflictError when none is, or, for a movie /
        tv / anime job, when none of them is one Jellyfin showed."""
        plan = job.get("organize_plan") or {}
        moves = plan.get("moves") or []
        missing = [str(m["to"]) for m in moves if self._storage.file_size(plan["root"], m["to"]) is None]
        if len(missing) == len(moves):
            raise ConflictError(f"job {job['id']}: " + ("no file of it was put into the library" if not moves else
                                f"none of the files it put into the library is there any more, e.g. {plan['root']}/{missing[0]}")
                                + ". What is in its staging folder may be the only copy, so nothing was deleted. Tell the user")
        out: dict[str, Any] = {"files": len(moves) - len(missing)}
        if missing:
            out["missing"] = [f"{plan['root']}/{to}" for to in missing[:PAGE]]
            out["missing_count"] = len(missing)
        if job["type"] in VIDEO_TYPES:
            out["in_jellyfin"] = len(self._shown_by_jellyfin(job) - set(missing))
            if not out["in_jellyfin"]:
                raise ConflictError(f"job {job['id']}: its files were moved into the library folder, but Jellyfin has not shown any of "
                                    "them yet, so it is not certain that anything of it is in the library; nothing was deleted. Run "
                                    "media_ingest(job_id) and clean up once it confirms them")
        return out

    def _shown_by_jellyfin(self, job: dict[str, Any]) -> set[str]:
        """The placed videos (below the storage root) media_ingest found in Jellyfin: all of a job that is done, those marked
        when a part was confirmed (M-1029), and those a scan found before it gave up on the others."""
        videos = [m for m in job["organize_plan"]["moves"] if m.get("kind") == "video"]
        base = f"{self._s.jellyfin_videostation_path}/"
        found = {str(p).removeprefix(base) for p in (job.get("ingest") or {}).get("found") or []}
        return {str(m["to"]) for m in videos if job.get("status") == "done" or m.get("in_jellyfin") or m["to"] in found}

    # ---- looking ----

    def _survey(self, job_id: str) -> tuple[dict[str, Any], list[dict[str, Any]] | None, list[dict[str, Any]], dict[str, Any]]:
        """(job, what is in its staging dir, what earlier runs left in `.cleaning`: `taken` and `stuck` files that are there, what
        of the job is in the library), or a refusal."""
        job = self._jobs.get(job_id)
        self._refuse(job)
        state = job.get("staging_cleanup") or {}
        if _unsettled(job):
            raise ConflictError(f"job {job_id}: a cleanup of its staging folder is running or was cut off, and which files are left is not "
                                "settled yet" + (f" ({state['reason']})" if state.get("reason") else "") + ". Nothing was deleted by this call. "
                                "Look at staging_cleanup in media_job_status(job_id) in a minute and try again; if it stays like "
                                "this, tell the user")
        root, spath = self._folder(job)
        found, aside = self._storage.job_files(root, spath), self._storage.aside_files(root, spath)
        kept = [e for e in [*(state.get("taken") or []), *(state.get("stuck") or [])] if e["as"].split(".")[0] in aside]
        return job, found, kept, self._in_library(job) if found is not None or kept else {}

    async def _look(self, job_id: str, offset: int) -> dict[str, Any]:
        try:
            job, found, kept, placed = await anyio.to_thread.run_sync(self._survey, job_id)
        except ConflictError:
            if job_id not in self._runs:  # nobody is at it: settle it now, if it was cut off, for the next look
                self._task(self._catch_up(job_id))
            raise
        if found is None and not kept:
            return self._nothing_left(job, dry_run=True, offset=offset)
        # an earlier run already took these out of the folder; the next one deletes them as well
        files = [*(_file(e) for e in found or []), *(_file(e, set_aside=True) for e in kept if "kept_as" not in e)]
        page = _page(files, "files", offset)
        shown = [f for f in page["files"] if not f.get("link") and not f.get("index")]
        out = {**self._head(job, dry_run=True), "result": "nothing_deleted_yet", "file_count": len(files), "bytes": _bytes(files),
               "human": human_bytes(_bytes(files)), "offset": offset, **page}
        archives = self._archives(job, shown)
        if archives:
            out["archives"] = archives
        out.update(await self._library_facts(job, shown))
        out["organized"] = placed
        stuck = [_file(e, kept_as=e["kept_as"]) for e in kept if "kept_as" in e]
        if stuck:
            out["not_deleted"] = stuck  # neither listed nor deleted by the next call: somebody has to move them by hand
        out["next"] = ("nothing was deleted. " + (f"This is not all of it: offset={page['next_offset']} lists the next files. "
                                                  if "next_offset" in page else "")
                       + "media_staging_cleanup(job_id, dry_run=false) deletes all file_count files, for good. You decide: when what "
                       "the user asked for is in the library, go ahead; ask only when you cannot tell whether they still want some of it")
        return out

    @staticmethod
    def _archives(job: dict[str, Any], files: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """For each archive the download brought: was it unpacked, and how many of the files in it were organized."""
        ex, spath = job.get("extract") or {}, _staging_path(job["staging"])
        moved = {str(m["from"]).removeprefix(f"{spath}/") for m in job["organize_plan"]["moves"]}
        unpacked = {a["path"]: a for a in ex.get("archives") or [] if a.get("status") == "done"}
        out = []
        for f in files:
            if not is_archive(f["path"]) or (ex.get("dir") and f["path"].startswith(f"{ex['dir']}/")):
                continue
            a = unpacked.get(f["path"])
            if a is None:
                out.append({"file": f["path"], "unpacked": False, "note": "没查到: it was not unpacked, so what is in it was not "
                                                                          "compared with the library"})
                continue
            inside = [f"{ex['dir']}/{a['path']}/{x['path']}" for x in a.get("files") or []]
            out.append({"file": f["path"], "unpacked": True, "files_in_it": len(inside), "organized": sum(p in moved for p in inside)})
        return out

    @staticmethod
    def _numbers(job: dict[str, Any], videos: list[dict[str, Any]]) -> dict[str, list[tuple[int, int]]]:
        """The episodes of each video left. A season its name and folders do not state is taken from the organized files of
        this job that state none either, when these all went into one season; else the file is not numbered."""
        spath = _staging_path(job["staging"])

        def stated(path: str) -> int | None:
            parsed = parse_episode(path)
            return parsed[0] if parsed and parsed[0] is not None else in_library.folder_season(path)

        moves = [(str(m["from"]).removeprefix(f"{spath}/"), m) for m in job["organize_plan"]["moves"] if m.get("kind") == "video"]
        seasons = {m["season"] for path, m in moves if "season" in m and parse_episode(path) and stated(path) is None}
        common = seasons.pop() if len(seasons) == 1 else None
        out = {}
        for v in videos:
            season = stated(v["path"])
            season = common if season is None else season
            out[v["path"]] = [] if season is None else episode_numbers(v["path"], season)
        return out

    async def _library_facts(self, job: dict[str, Any], files: list[dict[str, Any]]) -> dict[str, Any]:
        """`videos` / `library` as in the dry run of media_organize."""
        def unknown(why: str) -> dict[str, Any]:
            return {"library": {"checked": False, "reason": f"没查到 (not known, which does not mean that nothing is there): {why}"}}

        if job["type"] not in VIDEO_TYPES:
            return unknown("only movie / tv / anime files are compared with the library")
        videos = main_videos(files)
        if not videos:
            return {}
        plan = job["organize_plan"]
        naming = plan.get("naming") or {}
        if not naming.get("title"):
            return unknown("the job does not say under which title it was organized")
        try:
            facts = await in_library.look(
                self._storage, self._jellyfin, self._s.jellyfin_videostation_path, library=plan["library"], title=naming["title"],
                year=naming.get("year"), videos=videos, numbers=None if job["type"] == "movie" else self._numbers(job, videos),
                source_title=str((job.get("candidate") or {}).get("title") or ""))
        except Exception as exc:  # the facts are extra: what would be deleted is known without them
            log.exception("job %s: cannot compare what is left with the library", job["id"])
            return unknown(str(exc) if isinstance(exc, MediaMCPError) else type(exc).__name__)
        for entry in facts["files"]:
            if job["type"] != "movie" and entry.get("episode") is None:
                entry["note"] = "neither its name, its folder nor the organized files of the job tell its season and episode"
            if entry["in_library"] is None:
                entry["note"] = f"没查到: {entry.get('note', 'not known')}"
        return {"videos": facts["files"], "library": facts["library"]}

    # ---- deleting ----

    async def _delete(self, job_id: str, run: _Run) -> dict[str, Any]:
        # as it is when the call comes in: a call that arrives while the job is busy does not wait for it to become deletable
        self._refuse(await anyio.to_thread.run_sync(self._jobs.get, job_id))
        async with self._pipeline.job_lock(job_id):
            with self._claims.hold(job_id, CLAIM):
                try:
                    return await anyio.to_thread.run_sync(self._delete_now, job_id, run)
                finally:
                    if not self._stop.is_set():  # else the next start does it
                        self._task(self._catch_up(job_id))  # its audit line, without the caller waiting for it

    def _delete_now(self, job_id: str, run: _Run) -> dict[str, Any]:
        """Worker thread, under the job lock and the claim."""
        if _unsettled(self._jobs.get(job_id)):
            self._settle(job_id, CUT_OFF, trigger="cut_off")
        job, found, kept, placed = self._survey(job_id)
        before = job.get("staging_cleanup")
        old = before or {}
        if found is None and not old.get("taken"):
            if old.get("status") == "incomplete":  # what an earlier run left was organized or taken away since
                job, last = self._settle(job_id)
                if kept:  # files that could not be put back
                    return self._result(job, last, placed)
            return self._nothing_left(job, dry_run=False)
        root, spath = self._folder(job)
        n = int(old.get("runs") or 0) + 1
        plan = [{**e, "as": f"{n}-{i}"} for i, e in enumerate(found or [])]
        todo = [*plan, *(old.get("taken") or [])]
        state = {"files": [], "file_count": 0, "bytes": 0, **old, "status": "deleting", "deleting": plan, "runs": n,
                 "by": run.caller.sub, "by_label": run.caller.label, "started_at": _now()}
        for key in ("finished_at", "left", "reason"):
            state.pop(key, None)

        def put_back() -> None:  # nothing was touched: the record must not say that something is going on
            if _unsettled(self._jobs.get(job_id)):
                self._jobs.update(job_id, staging_cleanup=before, note="staging cleanup not started, nothing was deleted")

        try:
            self._jobs.update(job_id, staging_cleanup=state, note=f"{run.caller.label} deletes what is left in {root}/{spath}: "
                                                                  f"{len(todo)} file(s), {human_bytes(_bytes(todo))}")
        except OSError:
            self._until_written(put_back)  # an error does not say whether the NAS took the record
            raise
        if not run.begin():
            self._until_written(put_back)
            raise _TooLate("the call took too long; nothing was deleted")
        links: set[str] = set()  # the links this run removed; unlike a file they leave no marker
        why, problems = self._step(job_id, lambda: self._storage.set_aside(root, spath, plan, self._stop.is_set))
        # recorded before the first one is deleted
        job, _ = self._until_written(lambda: self._settle(job_id, why, problems, final=False))
        taken = (job["staging_cleanup"].get("taken") or []) if _unsettled(job) else []
        if taken and not self._stop.is_set():
            failed, more = self._step(job_id, lambda: self._storage.delete_aside(root, spath, taken, self._stop.is_set, links))
            why, problems = why or failed, {**problems, **more}
        if not self._stop.is_set() and not job["staging_cleanup"].get("stuck"):  # else the folder they belong into stays
            failed, _ = self._step(job_id, lambda: self._storage.remove_empty_job_dir(root, spath) or {})
            why = why or failed
        if self._stop.is_set():
            why = why or CUT_OFF
        job, last = self._until_written(lambda: self._settle(job_id, why, problems, links=links))
        return self._result(job, last, placed)

    @staticmethod
    def _step(job_id: str, work: Callable[[], dict[str, str]]) -> tuple[str, dict[str, str]]:
        """(why it ended early or "", the files it could not do). Never raises: how far it got is read from the folders."""
        try:
            return "", work()
        except PathError as exc:
            return str(exc), {}
        except OSError as exc:
            return f"the NAS reported an error ({type(exc).__name__})", {}
        except Exception as exc:
            log.exception("staging cleanup of job %s crashed", job_id)
            return f"internal error ({type(exc).__name__})", {}

    def _until_written(self, step: Callable[[], Any]) -> Any:
        """Files may be gone already, so the record has to say so: again until the NAS can be read and takes it. At shutdown the
        record stays as it is and the next start settles it."""
        attempt = 0
        while True:
            try:
                return step()
            except OSError as exc:
                attempt += 1
                log.warning("staging cleanup: the outcome is not recorded yet (%s, attempt %d)", type(exc).__name__, attempt)
            if self._stop.wait(min(RETRY * attempt, RETRY_MAX)):
                raise _Stopping("media-mcp is stopping; media_job_status shows what was deleted once it runs again")

    def _settle(self, job_id: str, why: str = "", problems: dict[str, str] | None = None, *, final: bool = True,
                trigger: str = "call", links: set[str] | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
        """Record what became of the files of a run, from what is in the staging dir and in `.cleaning` now: (job, what is new:
        its audit entry). `final=False`: only which files the run has in `.cleaning`, before it deletes them. `links`: the links
        (`as`) this very run removed. OSError when the NAS cannot tell; the record is unchanged then."""
        job = self._jobs.get(job_id)
        state, problems = dict(job["staging_cleanup"]), problems or {}
        root, spath = self._folder(job)
        try:
            found, aside = self._storage.job_files(root, spath), self._storage.aside_files(root, spath)
        except PathError as exc:  # e.g. somebody put a link there: nobody can say any more, the lists stay on the record
            state.update(status="incomplete", reason=f"what was deleted cannot be told: {exc}", finished_at=_now())
            job = self._jobs.update(job_id, staging_cleanup=state, note=f"staging cleanup: {state['reason']}")
            return job, {"deleted": [], "vanished": []}
        there = {e["path"]: e for e in found or []}
        place = f"{root}/{spath.rpartition('/')[0]}/{CLEANING_DIR}/{job_id}"
        stuck = [e for e in state.get("stuck") or [] if e["as"].split(".")[0] in aside]
        vanished, deleted, taken = state.pop("vanished_now", []), [], []
        for e in [*(state.get("taken") or []), *state.pop("deleting", [])]:
            now = aside.get(e["as"].split(".")[0])
            if now is None:
                if e.get("link") and e["as"] in (links or ()):
                    deleted.append(_file(e))
                elif e["path"] not in there:
                    vanished.append(_file(e))  # no marker: nothing says that media-mcp deleted it
            elif now.get("deleted") and now["ino"] == e["ino"]:
                deleted.append(_file(e)) if final else taken.append(e)
            elif same_file(now, e):
                taken.append({**e, "as": now["as"]})
            else:  # another file is in its place: what became of the listed one is not known, and this one is nobody's to delete
                stuck.append({**_file(now, path=e["path"]), "as": now["as"], "kept_as": f"{place}/{now['as']}"})
                vanished.append(_file(e))
        state.update(taken=taken, stuck=stuck)
        if not final:
            return self._jobs.update(job_id, staging_cleanup={**state, "vanished_now": vanished}), {}
        state["vanished"] = [*(state.get("vanished") or []), *vanished]
        state["sweep"] = True  # the markers go once this record is written (`_sweep`)
        files = [*(state.get("files") or []), *deleted]
        left = [_file(e, **({"reason": problems[p]} if p in problems else {})) for p, e in there.items()]
        left += [_file(e, set_aside=True, reason=problems.get(e["path"], "taken out of the folder, not deleted yet")) for e in taken]
        left += [_file(e, set_aside=True, kept_as=e["kept_as"], reason="another file is in its place, and it could "
                       "not be put back. media-mcp does not delete it: tell the user, somebody has to move it by hand") for e in stuck]
        done = found is None and not taken and not stuck
        state.pop("reason", None)
        if not done:
            told = "; ".join(f"{p}: {reason}" for p, reason in list(problems.items())[:3])
            state["reason"] = why or told or ("a file could not be put back into the folder (kept_as in left)" if stuck else
                                              "something new appeared in the folder")
        state.update(status="done" if done else "incomplete", files=files, file_count=len(files), bytes=_bytes(files), left=left,
                     finished_at=_now())
        last = {"run": f"{job_id}/{state.get('runs', 0)}", "finished_at": state["finished_at"], "trigger": trigger,
                "caller": state.get("by", ""), "caller_label": state.get("by_label", ""), "outcome": state["status"],
                "reason": state.get("reason", ""), "folder": f"{root}/{spath}", "deleted": deleted, "vanished": vanished,
                "left_count": len(left)}
        state["audit_due"] = [*(state.get("audit_due") or []), last]
        fields: dict[str, Any] = {"staging_cleanup": state}
        if job.get("partial"):  # M-1029: what media_organize could still place
            fields["partial"] = {**job["partial"], "left": [p for p in job["partial"].get("left") or [] if p in there]}
        note = (f"staging cleanup by {state.get('by_label') or state.get('by')}: deleted {len(deleted)} file(s), "
                f"{human_bytes(_bytes(deleted))}, from {root}/{spath}")
        if vanished:
            note += f"; {len(vanished)} not there any more, not known to be deleted by media-mcp"
        if not done:
            note += f"; {len(left)} left: {state['reason']}"
        return self._jobs.update(job_id, **fields, note=note), last

    def _sweep(self, job_id: str) -> None:
        """Worker thread, under the job lock: the markers of files that are on the record as deleted."""
        job = self._jobs.get(job_id)
        state = dict(job.get("staging_cleanup") or {})
        if _unsettled(job) or not state.pop("sweep", None):
            return
        self._storage.sweep_aside(*self._folder(job))
        self._jobs.update(job_id, staging_cleanup=state)

    def _write_audit(self, job_id: str) -> None:
        """Worker thread, under the job lock: the audit lines of finished runs. They leave the record only once they are on disk."""
        job = self._jobs.get(job_id)
        state = dict(job.get("staging_cleanup") or {})
        due = state.pop("audit_due", None)
        if not due:
            return
        for item in due:
            files, gone = item["deleted"], item["vanished"]
            parts = max(1, -(-len(files) // AUDIT_PART))
            for part in range(parts):
                line = {**item, "event": "media_staging_cleanup", "job_id": job_id, "job_caller": job.get("caller", ""),
                        "deleted": files[part * AUDIT_PART:(part + 1) * AUDIT_PART], "deleted_count": len(files),
                        "deleted_bytes": _bytes(files), "vanished": gone if part == 0 else [], "part": part + 1, "parts": parts}
                if not self._audit.record(**line):
                    raise OSError(errno.EIO, "the audit log could not be written")
        self._jobs.update(job_id, staging_cleanup=state)

    # ---- answers ----

    def _head(self, job: dict[str, Any], *, dry_run: bool) -> dict[str, Any]:
        out = {"job_id": job["id"], "job_status": job.get("status"), "dry_run": dry_run, "folder": "/".join(self._folder(job))}
        if job.get("backend") == "quark":
            status = (job.get("quark_cleanup") or {}).get("status")
            out["quark_drive_copy"] = "deleted already" if status == "done" else (
                f"not deleted (quark_cleanup: {status or 'not tried'}); quark_drive_cleanup(job_id) deletes it, before or after this "
                "cleanup")
        return out

    def _nothing_left(self, job: dict[str, Any], *, dry_run: bool, offset: int = 0) -> dict[str, Any]:
        state = job.get("staging_cleanup") or {}
        out = {**self._head(job, dry_run=dry_run), "result": "nothing_left", "file_count": 0, "bytes": 0}
        if state.get("file_count"):
            out["deleted_before"] = {"file_count": state["file_count"], "bytes": state["bytes"], "human": human_bytes(state["bytes"]),
                                     "offset": offset, **_page(state["files"], "files", offset)}
        return {**out, "next": "the job's staging folder is gone: nothing is left to delete, and this call deleted nothing"}

    def _result(self, job: dict[str, Any], last: dict[str, Any], placed: dict[str, Any]) -> dict[str, Any]:
        state, gone, vanished = job["staging_cleanup"], last["deleted"], last["vanished"]
        done = state["status"] == "done"
        out = {**self._head(job, dry_run=False), "result": "deleted" if done else "incomplete", "file_count": len(gone),
               "bytes": _bytes(gone), "human": human_bytes(_bytes(gone)), "deleted": gone[:PAGE], "organized": placed}
        told = "tell the user what was deleted and how much space that frees (the NAS may show it a little later)"
        if vanished:
            out.update(vanished=vanished[:PAGE], vanished_count=len(vanished))
            told += ("; `vanished` files are not there any more, but nothing shows that media-mcp deleted them: somebody else moved or "
                     "deleted them. A Quark drive copy that holds them is kept: they cannot be compared any more")
        if not done:
            left = state.get("left") or []
            out.update(left=left[:PAGE], left_count=len(left), reason=state.get("reason", ""))
            told += "; and what is left and why. Calling this again goes on with the rest"
        if len(gone) > PAGE:
            told += (f". `deleted` shows the first {PAGE} of file_count; once nothing is left, media_staging_cleanup(job_id, offset={PAGE}) "
                     "lists the others (deleted_before)")
        return {**out, "next": told}

    # ---- restart, shutdown ----

    def resume(self) -> None:
        """At startup: record how far the runs got that were cut off, and write the audit lines that are still due. Deletes
        nothing. In the background, and again until the NAS answers."""
        self._task(self._catch_up())

    async def _catch_up(self, only: str = "") -> None:
        attempt = 0
        while True:
            attempt += 1
            try:
                jobs = [await anyio.to_thread.run_sync(self._jobs.get, only)] if only else (
                    await anyio.to_thread.run_sync(self._jobs.all))
                for job in jobs:
                    state = job.get("staging_cleanup") or {}
                    if _unsettled(job) or state.get("audit_due") or state.get("sweep"):
                        async with self._pipeline.job_lock(job["id"]):
                            await anyio.to_thread.run_sync(self._catch_up_one, job["id"])
                return
            except OSError as exc:
                log.warning("staging cleanups: records or audit lines are still due (%s, attempt %d)", type(exc).__name__, attempt)
            await asyncio.sleep(min(RETRY * attempt, RETRY_MAX))

    def _catch_up_one(self, job_id: str) -> None:
        try:
            if _unsettled(self._jobs.get(job_id)):  # else a call settled it meanwhile
                self._settle(job_id, CUT_OFF, trigger="cut_off")
            self._write_audit(job_id)
            self._sweep(job_id)
        except MediaMCPError:  # this record cannot be used; the others still can
            log.exception("cannot settle the interrupted staging cleanup of job %s", job_id)

    async def wait_idle(self, timeout: float = 30.0) -> None:
        """Tests: wait until nothing runs in the background."""
        with anyio.fail_after(timeout):
            while self._tasks:
                await asyncio.gather(*list(self._tasks), return_exceptions=True)
                await asyncio.sleep(0)

    async def shutdown(self) -> None:
        """Stop before the next file. What cannot be recorded in time is settled at the next start."""
        self._stop.set()
        self._refusals.shutdown(wait=False)
        tasks = list(self._tasks)
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=SHUTDOWN_WAIT)
            for task in pending:
                task.cancel()
