"""Delete what a job left in its own staging dir once its content is in the library (M-1047, tool media_staging_cleanup).

After media_organize the staging dir may still hold archives, unpacked files nobody organized and other versions. The calling
agent decides when they go (Owner 2026-12-23) and nothing here does it by itself. The rules that do not depend on that decision:

- Only `<staging folder>/<job_id>` of the job, taken from its record and compared with what a job of its type must have; no path
  comes from the caller. Links are deleted, never followed (storage.py, `job_files` / `delete_job_files`).
- Only a job that is `organized` or `done` and still has a file in the library. Everything else is refused, saying why.
- Nothing else works on the job meanwhile: the job lock (organize, ingest, cancel, start of an unpacking) and `JobClaims`
  (unpacking, Quark drive cleanup). State, folder and files are read again under both, right before the first file goes. A NAS
  that cannot be read ends the call before anything is deleted.
- `staging_cleanup` on the job: the files about to go are written there first (`status` deleting), then what became of them:
  `done`, or `incomplete` with what is left and why. Which files are gone is always read from the folder, so a run that was cut
  off is settled by the next start or the next call, and calling again goes on with the rest. A cut-off run is not carried on by
  itself. With nothing left the answer says so; it is no error.
- The Quark drive copy can be deleted before or after this. Its check compares the drive with the files on the NAS;
  for a file deleted here it uses the size noted right before (`jobs.cleaned_files`, quark_transfer.py).
- A call is answered after ANSWER_WITHIN seconds at the latest (callers give up after 120). Too late before the first file goes:
  refused, and nothing is deleted later either. After that the run goes on and media_job_status shows how it ends.

The look before (`dry_run`) also says what the library holds of the videos in the folder (in_library.py). These are facts for the
agent, never a rule: "not in the library" keeps nothing, and not known is never shown as "not there".
"""

from __future__ import annotations

import asyncio
import logging
import threading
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
from .storage import Storage, human_bytes

log = logging.getLogger("media_mcp.staging_cleanup")

CLAIM = "the cleanup of its staging folder"
ANSWER_WITHIN = 100.0  # seconds from the start of a call to its answer
MAX_SHOWN = 500  # files, videos ... one answer lists
MAX_AUDITED = 1000  # file names in one audit line; the job record has all of them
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


def _entries(found: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
    """{path: record entry} of what `Storage.job_files` found."""
    if found is None:
        return {}
    return {**{f["path"]: {"path": f["path"], "size": int(f["size"])} for f in found["files"]},
            **{p: {"path": p, "size": 0, "link": True} for p in found["links"]}}


def _bytes(entries: list[dict[str, Any]]) -> int:
    return sum(int(e["size"]) for e in entries)


def _listed(items: list[Any], name: str) -> dict[str, Any]:
    return {name: items[:MAX_SHOWN], **({f"{name}_not_shown": len(items) - MAX_SHOWN} if len(items) > MAX_SHOWN else {})}


def _unsettled(job: dict[str, Any]) -> bool:
    return "deleting" in (job.get("staging_cleanup") or {})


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

    # ---- media_staging_cleanup ----

    async def cleanup(self, job_id: str, *, caller: Caller, dry_run: bool = True) -> dict[str, Any]:
        job_id = validate_job_id(job_id)
        if dry_run:
            return await self._answer(self._task(self._look(job_id)), None, job_id)
        run = self._runs.get(job_id)
        if run is None:  # else: the same thing is being done already, and this call gets its answer too
            run = self._runs[job_id] = _Run(caller)
            run.task = self._task(self._delete(job_id, run))
            run.task.add_done_callback(lambda _: self._runs.pop(job_id, None))
        assert run.task is not None
        try:
            return await self._answer(run.task, run, job_id)
        except MediaMCPError as exc:
            self._audit.write(event="media_staging_cleanup", caller=caller.sub, caller_label=caller.label, job_id=job_id,
                              outcome="interrupted" if isinstance(exc, _Stopping) else "refused", reason=str(exc))
            raise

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
        """How many of the files organize placed are there now, and which are not. ConflictError when none is."""
        plan = job.get("organize_plan") or {}
        targets = [str(m["to"]) for m in plan.get("moves") or []]
        missing = [f"{plan['root']}/{to}" for to in targets if self._storage.file_size(plan["root"], to) is None]
        if len(missing) == len(targets):
            raise ConflictError(f"job {job['id']}: " + ("no file of it was put into the library" if not targets else
                                "none of the files it put into the library is there any more, e.g. " + missing[0])
                                + ". What is in its staging folder may be the only copy, so nothing was deleted. Tell the user")
        return {"files": len(targets) - len(missing), **(_listed(missing, "missing") if missing else {})}

    # ---- looking ----

    def _survey(self, job_id: str) -> tuple[dict[str, Any], dict[str, Any] | None, dict[str, Any]]:
        job = self._jobs.get(job_id)
        self._refuse(job)
        found = self._storage.job_files(*self._folder(job))
        return job, found, self._in_library(job) if found is not None else {}

    async def _look(self, job_id: str) -> dict[str, Any]:
        job, found, placed = await anyio.to_thread.run_sync(self._survey, job_id)
        if found is None:
            return self._nothing_left(job, dry_run=True)
        entries = list(_entries(found).values())
        files = [e for e in entries if not e.get("link")]
        out = {**self._head(job, dry_run=True), "result": "nothing_deleted_yet", "file_count": len(entries), "bytes": _bytes(entries),
               "human": human_bytes(_bytes(entries)), **_listed(files, "files")}
        if found["links"]:
            out.update(_listed(found["links"], "links"))  # deleted themselves; what they point to is not touched
        archives = self._archives(job, files)
        if archives:
            out.update(_listed(archives, "archives"))
        out.update(await self._library_facts(job, files))
        out["organized"] = placed
        out["next"] = ("nothing was deleted. media_staging_cleanup(job_id, dry_run=false) deletes everything listed here, for good. "
                       "You decide: when what the user asked for is in the library, go ahead; ask only when you cannot tell whether "
                       "they still want some of it")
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
                year=naming.get("year"), videos=videos, numbers=None if job["type"] == "movie" else self._numbers(job, videos))
        except Exception as exc:  # the facts are extra: what would be deleted is known without them
            log.exception("job %s: cannot compare what is left with the library", job["id"])
            return unknown(str(exc) if isinstance(exc, MediaMCPError) else type(exc).__name__)
        for entry in facts["files"]:
            if job["type"] != "movie" and entry.get("episode") is None:
                entry["note"] = "neither its name, its folder nor the organized files of the job tell its season and episode"
            if entry["in_library"] is None:
                entry["note"] = f"没查到: {entry.get('note', 'not known')}"
        return {**_listed(facts["files"], "videos"), "library": facts["library"]}

    # ---- deleting ----

    async def _delete(self, job_id: str, run: _Run) -> dict[str, Any]:
        # as it is when the call comes in: a call that arrives while the job is busy does not wait for it to become deletable
        self._refuse(await anyio.to_thread.run_sync(self._jobs.get, job_id))
        async with self._pipeline.job_lock(job_id):
            with self._claims.hold(job_id, CLAIM):
                return await anyio.to_thread.run_sync(self._delete_now, job_id, run)

    def _delete_now(self, job_id: str, run: _Run) -> dict[str, Any]:
        """Worker thread, under the job lock and the claim."""
        if _unsettled(self._jobs.get(job_id)):
            self._settle(job_id, CUT_OFF)
        job, found, placed = self._survey(job_id)
        if found is None:
            if (job.get("staging_cleanup") or {}).get("status") == "incomplete":
                job, _ = self._settle(job_id)  # what an earlier run left was organized or taken away since
            return self._nothing_left(job, dry_run=False)
        root, spath = self._folder(job)
        entries, before = _entries(found), job.get("staging_cleanup")
        old = before or {}
        size = human_bytes(_bytes(list(entries.values())))
        state = {"status": "deleting", "deleting": list(entries.values()), "files": old.get("files") or [],
                 "file_count": old.get("file_count") or 0, "bytes": old.get("bytes") or 0,
                 "by": run.caller.sub, "by_label": run.caller.label, "started_at": _now()}

        def put_back() -> None:  # nothing was deleted: the record must not say that something is going on
            if _unsettled(self._jobs.get(job_id)):
                self._jobs.update(job_id, staging_cleanup=before, note="staging cleanup not started, nothing was deleted")

        try:
            self._jobs.update(job_id, staging_cleanup=state,
                              note=f"{run.caller.label} deletes what is left in {root}/{spath}: {len(entries)} file(s), {size}")
        except OSError:
            self._until_written(put_back)  # an error does not say whether the NAS took the record
            raise
        if not run.begin():
            self._until_written(put_back)
            raise _TooLate("the call took too long; nothing was deleted")
        why, problems = "", {}
        try:
            problems = self._storage.delete_job_files(
                root, spath, {p: e["size"] for p, e in entries.items() if not e.get("link")},
                {p for p, e in entries.items() if e.get("link")}, self._stop.is_set)
        except (OSError, PathError) as exc:
            why = str(exc) if isinstance(exc, PathError) else f"the NAS reported an error ({type(exc).__name__})"
        except Exception as exc:
            log.exception("staging cleanup of job %s crashed", job_id)
            why = f"internal error ({type(exc).__name__})"
        if self._stop.is_set():
            why = why or CUT_OFF
        job, gone = self._until_written(lambda: self._settle(job_id, why, problems))
        return self._result(job, gone, placed)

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

    def _settle(self, job_id: str, why: str = "", problems: dict[str, str] | None = None,
                trigger: str = "call") -> tuple[dict[str, Any], list[dict[str, Any]]]:
        """Record what became of the files a run was deleting, from what is in the folder now: (job, the files that are gone).
        OSError when the NAS cannot tell; the record is unchanged then."""
        job = self._jobs.get(job_id)
        state, problems = dict(job["staging_cleanup"]), problems or {}
        root, spath = self._folder(job)
        try:
            found = self._storage.job_files(root, spath)
        except PathError as exc:  # e.g. somebody put a link there: nobody can say any more, `deleting` stays on the record
            state.update(status="incomplete", reason=f"what was deleted cannot be told: {exc}", finished_at=_now())
            return self._jobs.update(job_id, staging_cleanup=state, note=f"staging cleanup: {state['reason']}"), []
        there = _entries(found)
        planned = state.pop("deleting", [])
        gone = [e for e in planned if e["path"] not in there]
        files = list({e["path"]: e for e in [*state["files"], *gone]}.values())
        left = [{**e, **({"reason": problems[p]} if p in problems else {})} for p, e in there.items()]
        state.pop("reason", None)
        if found is not None:
            told = "; ".join(f"{p}: {reason}" for p, reason in list(problems.items())[:3])
            state["reason"] = why or told or "something new appeared in the folder"
        state.update(status="done" if found is None else "incomplete", files=files, file_count=len(files), bytes=_bytes(files),
                     left=left, finished_at=_now())
        fields: dict[str, Any] = {"staging_cleanup": state}
        if job.get("partial"):  # M-1029: what media_organize could still place
            fields["partial"] = {**job["partial"], "left": [p for p in job["partial"].get("left") or [] if p in there]}
        freed = _bytes(gone)
        job = self._jobs.update(
            job_id, **fields, note=f"staging cleanup by {state.get('by_label') or state.get('by')}: deleted {len(gone)} file(s), "
            f"{human_bytes(freed)}, from {root}/{spath}" + (f"; {len(left)} left: {state['reason']}" if found is not None else ""))
        self._audit.write(event="media_staging_cleanup", trigger=trigger, caller=state.get("by", ""),
                          caller_label=state.get("by_label", ""), job_id=job_id, job_caller=job.get("caller", ""),
                          outcome=state["status"], folder=f"{root}/{spath}", deleted_count=len(gone), deleted_bytes=freed,
                          deleted=[e["path"] for e in gone][:MAX_AUDITED], left_count=len(left),
                          **({"reason": state["reason"]} if state.get("reason") else {}))
        return job, gone

    # ---- answers ----

    def _head(self, job: dict[str, Any], *, dry_run: bool) -> dict[str, Any]:
        out = {"job_id": job["id"], "job_status": job.get("status"), "dry_run": dry_run, "folder": "/".join(self._folder(job))}
        if job.get("backend") == "quark":
            status = (job.get("quark_cleanup") or {}).get("status")
            out["quark_drive_copy"] = "deleted already" if status == "done" else (
                f"not deleted (quark_cleanup: {status or 'not tried'}); quark_drive_cleanup(job_id) deletes it, before or after this "
                "cleanup")
        return out

    def _nothing_left(self, job: dict[str, Any], *, dry_run: bool) -> dict[str, Any]:
        state = job.get("staging_cleanup") or {}
        earlier = {"deleted_before": {"file_count": state["file_count"], "bytes": state["bytes"],
                                      "human": human_bytes(state["bytes"])}} if state.get("file_count") else {}
        return {**self._head(job, dry_run=dry_run), "result": "nothing_left", "file_count": 0, "bytes": 0, **earlier,
                "next": "the job's staging folder is gone: nothing is left to delete, and this call deleted nothing"}

    def _result(self, job: dict[str, Any], gone: list[dict[str, Any]], placed: dict[str, Any]) -> dict[str, Any]:
        state = job["staging_cleanup"]
        done = state["status"] == "done"
        out = {**self._head(job, dry_run=False), "result": "deleted" if done else "incomplete", "file_count": len(gone),
               "bytes": _bytes(gone), "human": human_bytes(_bytes(gone)), **_listed([e["path"] for e in gone], "deleted"),
               "organized": placed}
        if not done:
            out.update(_listed(state.get("left") or [], "left"), reason=state.get("reason", ""))
        out["next"] = ("tell the user what was deleted and how much space that frees (the NAS may show it a little later)"
                       + ("" if done else "; and what is left and why. Calling this again goes on with the rest"))
        return out

    # ---- restart, shutdown ----

    def resume(self) -> None:
        """At startup: record how far the runs got that were cut off. Only looks, deletes nothing. In the background, and again
        until the NAS answers."""
        self._task(self._settle_cut_off())

    async def _settle_cut_off(self) -> None:
        attempt = 0
        while True:
            attempt += 1
            try:
                for job in await anyio.to_thread.run_sync(self._jobs.all):
                    if _unsettled(job):
                        async with self._pipeline.job_lock(job["id"]):
                            await anyio.to_thread.run_sync(self._settle_one, job["id"])
                return
            except OSError as exc:
                log.warning("cannot settle the interrupted staging cleanups yet (%s, attempt %d)", type(exc).__name__, attempt)
            await asyncio.sleep(min(RETRY * attempt, RETRY_MAX))

    def _settle_one(self, job_id: str) -> None:
        try:
            if _unsettled(self._jobs.get(job_id)):  # else a call settled it meanwhile
                self._settle(job_id, CUT_OFF, trigger="restart")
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
        tasks = list(self._tasks)
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=SHUTDOWN_WAIT)
            for task in pending:
                task.cancel()
