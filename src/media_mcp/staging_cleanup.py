"""Delete what a job left in its own staging dir once its content is in the library (M-1047, tool media_staging_cleanup).

After media_organize the staging dir may still hold archives, unpacked files nobody organized and other versions. The calling
agent decides when they go (Owner 2026-12-23) and nothing here does it by itself. The rules that do not depend on that decision:

- Only `<staging folder>/<job_id>` of the job, taken from its record and compared with what a job of its type must have; no path
  comes from the caller. Links are deleted, never followed; folders are opened one by one without following any (storage.py).
- Library files media_replace put into the job's folder (M-1050, `_replaced`) go with the rest: that ends the undo, so not while an
  exchange stopped half way (`unfinished_swaps`: the library may be without that episode), and not before media_ingest has
  confirmed the new files.
- Only a job that is `organized` or `done` with a file in the library: for movie / tv / anime one that Jellyfin showed
  (media_ingest) and that is still there, for the other types one that is where organize put it. Everything else is refused,
  saying why.
- Nothing else works on the job meanwhile: the job lock (organize, ingest, cancel, start of an unpacking) and `JobClaims`
  (unpacking, Quark drive cleanup). A delete Quark accepted and may still be carrying out counts as well, although no call waits
  for it any more. State, folder and files are read again under both, right before the first file goes. A NAS that cannot be
  read ends the call before anything is deleted.
- **A file counts as deleted only when the run that deleted it says so.** A run (`_delete_now`) records its list (`deleting`), moves
  the whole staging dir into `.cleaning` (`trees`: its inode, by which it is found again under whatever name), compares what is there
  with the list, records it (`taken`), and unlinks the files one by one where they are, with proof afterwards that it was this very file
  (storage.py, `_unlink_that`; that needs NFS, elsewhere only the look works), noting each on the record soon after (`deleted_now`, every
  RECORD_EVERY seconds and at the end). `_settle` turns that into `files`. A file that is in neither place and was not noted is
  `vanished`: somebody else moved or deleted it, or media-mcp was killed right after deleting it; nobody can say. Only `files`
  lets the Quark cleanup go on without the file (`jobs.cleaned_files`, quark_transfer.py), so for a vanished one the Quark copy
  is kept and the user is told.
- **Anything unexpected ends the work** (`stuck`): something in `.cleaning` that was not listed, a changed file, the job's folder not
  where it was. It is not moved, changed or deleted, its path is reported, and nothing more of this job is deleted until somebody
  took it away by hand. A rollback waits for that as well.
- **A deleted file the NAS has not removed yet is not unexpected** (`nfs_temporary`, M-1059): NFS keeps it under a `.nfs...` name for a
  moment, and storage.py waits for that to go, after an error too. When it is still there after that wait, or after a restart, it is known by its
  inode, size and time, never by the name alone. It ends the work in the same way and is not touched either, and the file does not count as deleted, but nobody has to do anything:
  once it is gone, the next call goes on, and the file is `vanished`.
- `status` on the record: `deleting`, then `done` or `incomplete` with what is left and why. A run that was cut off is settled by
  the next start or call; it is not carried on by itself, the next call does. Until it is settled there is no look either: the
  list would not be complete. With nothing left the answer says so; no error.
- The audit line of a run is on the record (`audit_due`) until it is on disk, so a restart in between does not lose it. It may
  then be there twice, with the same `run`.
- A call is answered in time like every other (callwatch.py, M-1035): late before the first file is moved = refused, and nothing is
  deleted later either; after that (`watch.commit`) the run goes on and media_job_status shows it. No answer waits for the audit log.

The look before (`dry_run`) shows the whole list that would be deleted, page by page, and what the library holds of the videos in it
(in_library.py). These are facts for the agent, never a rule: "not in the library" keeps nothing, and not known is never shown
as "not there".
"""

from __future__ import annotations

import asyncio
import errno
import logging
import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable, Coroutine

import anyio

from . import in_library
from .archives import is_archive
from .audit import AuditLog
from .auth import Caller
from .callwatch import CallerWatch
from .config import Settings
from .errors import BackendError, ConflictError, MediaMCPError, PathError
from .jellyfin import JellyfinClient
from .jobs import (
    STAGING,
    VIDEO_TYPES,
    JobClaims,
    JobStore,
    holds_replaced,
    refuse_while_extracting,
    replaced_dir,
    validate_job_id,
)
from .naming import episode_numbers, main_videos, parse_episode
from .pipeline import Pipeline, _staging_path
from .quark_transfer import drive_delete_open
from .storage import CLEANING_DIR, NOT_NFS, Storage, human_bytes, is_nfs_temporary, same_file

log = logging.getLogger("media_mcp.staging_cleanup")

CLAIM = "the cleanup of its staging folder"
PAGE = 500  # files one answer lists; `offset` shows the next ones
AUDIT_PART = 1000  # files in one audit line; a longer list goes on in the next line (part / parts)
RECORD_EVERY = 2.0  # seconds after which the files deleted so far are noted on the job record
RETRY = 5.0  # seconds before the outcome is looked at / written again, longer each time up to RETRY_MAX
RETRY_MAX = 60.0
SHUTDOWN_WAIT = 2.0  # seconds for audit lines that are being written, when media-mcp stops
UNEXPECTED = ("something media-mcp does not know is in its work folder (kept_as = where). It is not touched, and nothing of this job is "
              "deleted until somebody has moved it away by hand; tell the user, then call media_staging_cleanup again")
NFS_TEMPORARY = ("the NAS has not removed a file yet that was being deleted (nfs_temporary = where): until then NFS keeps it under a "
                 "temporary .nfs... name, which normally goes by itself. Leave it alone, and do not ask the user to move or delete it. "
                 "It does not count as deleted, and nothing more of this job is deleted before it is gone: call media_staging_cleanup again "
                 "in a few minutes. Only if it is still there the next day, tell the user that whoever runs media-mcp has to look into it")
CUT_OFF = "media-mcp stopped while it was deleting; nothing goes on by itself, call media_staging_cleanup again for the rest"

NOT_NOW = {
    "queued": "it is still being downloaded",
    "downloading": "it is still being downloaded",
    "organizing": "its files are being moved into the library right now; try again once media_job_status shows organized or done",
    "ingesting": "Jellyfin is still looking for its files; try again once media_job_status shows done or organized",
    "failed": "nothing is known to be in the library for certain; tell the user why it failed (error) and where its files are",
    "cancelled": "a cancelled job has no files in the library, and its staging folder was removed when it was cancelled",
}


class _Stopping(BackendError):
    pass


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _file(e: dict[str, Any], **more: Any) -> dict[str, Any]:
    """An entry as it is recorded and shown."""
    return {k: e[k] for k in ("path", "size", "link", "index", "replaced") if k in e} | more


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


def _key(e: dict[str, Any]) -> tuple[Any, str]:
    return e["tree"], e["path"]


def _match(state: dict[str, Any], entries: list[dict[str, Any]], work: list[dict[str, Any]],
           place: str) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """(those of the `entries` that are in the job's folders in `.cleaning`, everything else that is there: with `kept_as`, where
    it is, those that are not under their name any more but still under the one NFS gave them when they were deleted: with
    `nfs_temporary`, where). `work` = Storage.work_folders."""
    mine, folders = {_key(e): e for e in entries}, {(f["tree"], f["path"]) for f in state.get("folders") or []}
    taken, others, stuck, temporary = [], [], [], []
    for w in work:
        at = f"{place}/{w['dir']}"
        if w["tree"] not in (state.get("trees") or []):
            stuck.append({"path": w["dir"], "size": 0, "kept_as": at})
            continue
        for f in w["files"]:
            e = mine.get((w["tree"], f["path"]))
            if e is not None and same_file(f, e):
                taken.append(e)
            else:
                others.append((w["tree"], f, f"{at}/{f['path']}"))
        stuck += [{"path": d, "size": 0, "kept_as": f"{at}/{d}"} for d in w["folders"] if (w["tree"], d) not in folders]
    here = {_key(e) for e in taken}
    missing = [e for e in [*(state.get("nfs_temporary") or []), *entries] if _key(e) not in here]
    for tree, f, at in others:
        e = next((e for e in missing if e["tree"] == tree and is_nfs_temporary(f, e)), None)
        if e is None:
            stuck.append({**_file(f), "kept_as": at})
        else:
            missing.remove(e)
            temporary.append({**e, "nfs_temporary": at})
    return taken, stuck, temporary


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
        self._tasks: set[asyncio.Task[Any]] = set()  # `_catch_up`

    # ---- media_staging_cleanup ----

    async def cleanup(self, job_id: str, *, caller: Caller, dry_run: bool = True, offset: int = 0,
                      watch: CallerWatch | None = None) -> dict[str, Any]:
        """`watch` = the tool call, which this accepts right before the first file is moved."""
        job_id = validate_job_id(job_id)
        try:
            if dry_run:
                return await self._look(job_id, max(0, int(offset)))
            return await self._delete(job_id, caller, watch or CallerWatch())
        except OSError as exc:  # only before anything was deleted: from then on `_delete_now` deals with them
            error: MediaMCPError = BackendError(f"the NAS cannot be read now ({type(exc).__name__}: {exc.strerror or 'unknown'}); "
                                                "nothing was deleted, try again later")
            error.__cause__ = exc
        except MediaMCPError as exc:
            error = exc
        if not dry_run:
            self._audit.write(event="media_staging_cleanup", caller=caller.sub, caller_label=caller.label, job_id=job_id,
                              outcome="interrupted" if isinstance(error, _Stopping) else "refused", reason=str(error))
        raise error

    def _task(self, work: Coroutine[Any, Any, Any]) -> asyncio.Task[Any]:
        task = asyncio.get_running_loop().create_task(work)
        self._tasks.add(task)

        def ended(t: asyncio.Task[Any]) -> None:
            self._tasks.discard(t)
            if not t.cancelled() and t.exception() is not None:
                log.error("settling a staging cleanup failed", exc_info=t.exception())

        task.add_done_callback(ended)
        return task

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
        Pipeline._refuse_half_replaced(job)  # M-1050: the only copy of an episode may be in the folder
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

    def _place(self, job: dict[str, Any]) -> str:
        root, path = self._folder(job)
        return f"{root}/{path.rpartition('/')[0]}/{CLEANING_DIR}"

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
            if holds_replaced(job) and job.get("status") != "done":
                raise ConflictError(f"job {job['id']}: library files were exchanged for files of this job, and Jellyfin has not confirmed the "
                                    "new ones yet; the old ones are in the staging folder and cannot be put back once they are deleted. "
                                    "Nothing was deleted. Run media_ingest(job_id) and clean up once the job is done")
        return out

    def _shown_by_jellyfin(self, job: dict[str, Any]) -> set[str]:
        """The placed videos (below the storage root) media_ingest found in Jellyfin: all of a job that is done, those marked
        when a part was confirmed (M-1029), and those a scan found before it gave up on the others."""
        videos = [m for m in job["organize_plan"]["moves"] if m.get("kind") == "video"]
        base = f"{self._s.jellyfin_videostation_path}/"
        found = {str(p).removeprefix(base) for p in (job.get("ingest") or {}).get("found") or []}
        return {str(m["to"]) for m in videos if job.get("status") == "done" or m.get("in_jellyfin") or m["to"] in found}

    # ---- looking ----

    def _survey(self, job_id: str) -> tuple[dict[str, Any], dict[str, Any] | None, list[dict[str, Any]], list[dict[str, Any]],
                                           list[dict[str, Any]], dict[str, Any]]:
        """(job, what is in its staging dir: Storage.job_files, what earlier runs took and did not delete, what else is in `.cleaning`,
        what of that is only not removed by the NAS yet, what of the job is in the library), or a refusal."""
        job = self._jobs.get(job_id)
        self._refuse(job)
        state = job.get("staging_cleanup") or {}
        if _unsettled(job):
            raise ConflictError(f"job {job_id}: a cleanup of its staging folder is running or was cut off, and which files are left is not "
                                "settled yet" + (f" ({state['reason']})" if state.get("reason") else "") + ". Nothing was deleted by this call. "
                                "Look at staging_cleanup in media_job_status(job_id) in a minute and try again; if it stays like "
                                "this, tell the user")
        root, spath = self._folder(job)
        found = self._storage.job_files(root, spath)
        taken, stuck, temporary = _match(state, state.get("taken") or [], self._storage.work_folders(root, spath), self._place(job))
        return job, found, taken, stuck, temporary, self._in_library(job) if found is not None or taken or stuck or temporary else {}

    async def _look(self, job_id: str, offset: int) -> dict[str, Any]:
        try:
            job, found, taken, stuck, temporary, placed = await anyio.to_thread.run_sync(self._survey, job_id)
        except ConflictError:
            self._task(self._catch_up(job_id))  # if it was cut off and nobody is at it: settled for the next look
            raise
        if found is None and not taken and not stuck and not temporary:
            return self._nothing_left(job, dry_run=True, offset=offset)
        # an earlier run already took these out of the folder; the next one deletes them as well
        files = [*(_file(e) for e in self._listed(job, found)), *(_file(e, set_aside=True) for e in taken)]
        page = _page(files, "files", offset)
        shown = [f for f in page["files"] if not any(f.get(k) for k in ("link", "index", "replaced"))]
        replaced = sum(1 for f in files if f.get("replaced"))
        out = {**self._head(job, dry_run=True), "result": "nothing_deleted_yet", "file_count": len(files), "bytes": _bytes(files),
               "human": human_bytes(_bytes(files)), "offset": offset, **page}
        archives = self._archives(job, shown)
        if archives:
            out["archives"] = archives
        out.update(await self._library_facts(job, shown))
        out["organized"] = placed
        if temporary:
            out["nfs_temporary"] = [_file(e, nfs_temporary=e["nfs_temporary"]) for e in temporary]
            out["next"] = f"nothing was deleted by this call: {NFS_TEMPORARY}"
        if stuck:
            out["unexpected"] = [_file(e, kept_as=e["kept_as"]) for e in stuck[:PAGE]]
            out["next"] = f"nothing was deleted, and nothing will be: {UNEXPECTED}"
        if stuck or temporary:
            return out
        if replaced:
            out["replaced_count"] = replaced
        out["next"] = ("nothing was deleted. " + (f"This is not all of it: offset={page['next_offset']} lists the next files. "
                                                  if "next_offset" in page else "")
                       + "media_staging_cleanup(job_id, dry_run=false) deletes all file_count files, for good. You decide: when what "
                       "the user asked for is in the library, go ahead; ask only when you cannot tell whether they still want some of it"
                       + (f". {replaced} of them are library files media_replace exchanged (`replaced`): once they are deleted that cannot be "
                          "undone any more, let the user know" if replaced else ""))
        return out

    @staticmethod
    def _listed(job: dict[str, Any], found: dict[str, Any] | None) -> list[dict[str, Any]]:
        """The files of the staging dir as they are recorded: with the inode of the folder, and `replaced` for library files that were
        exchanged (M-1050)."""
        prefix = replaced_dir(job)
        return [{**e, "tree": found["tree"], **({"replaced": True} if prefix and e["path"].startswith(f"{prefix}/") else {})}
                for e in found["files"]] if found else []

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

    async def _delete(self, job_id: str, caller: Caller, watch: CallerWatch) -> dict[str, Any]:
        # as it is when the call comes in: a call that arrives while the job is busy does not wait for it to become deletable
        self._refuse(await anyio.to_thread.run_sync(self._jobs.get, job_id))
        async with self._pipeline.job_lock(job_id):
            with self._claims.hold(job_id, CLAIM):
                try:
                    return await anyio.to_thread.run_sync(self._delete_now, job_id, caller, watch)
                finally:
                    if not self._stop.is_set():  # else the next start does it
                        self._task(self._catch_up(job_id))  # its audit line, without the caller waiting for it

    def _delete_now(self, job_id: str, caller: Caller, watch: CallerWatch) -> dict[str, Any]:
        """Worker thread, under the job lock and the claim."""
        if _unsettled(self._jobs.get(job_id)):
            self._settle(job_id, CUT_OFF, trigger="cut_off")
        job, found, taken, stuck, temporary, placed = self._survey(job_id)
        before = job.get("staging_cleanup")
        old = before or {}
        if stuck or temporary:
            job, last = self._settle(job_id, UNEXPECTED if stuck else NFS_TEMPORARY, caller=caller)
            return self._result(job, last, placed)
        root, spath = self._folder(job)
        if (found is not None or taken) and not self._storage.can_delete(root, spath):
            raise ConflictError(f"job {job_id}: {NOT_NFS}. Nothing was deleted")
        if found is None and not taken:
            if old:  # what an earlier run left was organized or taken away since, or only empty folders are left of it
                self._step(job_id, lambda: self._tidy(root, spath, old))
                if old.get("status") != "done" or old.get("taken"):
                    job, _ = self._settle(job_id)
            return self._nothing_left(job, dry_run=False)
        plan = self._listed(job, found)
        todo = [*plan, *taken]
        state = {"files": [], "file_count": 0, "bytes": 0, **old, "status": "deleting", "deleting": plan, "runs": int(old.get("runs") or 0) + 1,
                 "by": caller.sub, "by_label": caller.label, "started_at": _now()}
        if found is not None:
            state["trees"] = [*(old.get("trees") or []), found["tree"]]
            state["folders"] = [*(old.get("folders") or []), *({"tree": found["tree"], "path": p} for p in found["folders"])]
        for key in ("finished_at", "left", "reason"):
            state.pop(key, None)

        def put_back() -> None:  # nothing was touched: the record must not say that something is going on
            if _unsettled(self._jobs.get(job_id)):
                self._jobs.update(job_id, staging_cleanup=before, note="staging cleanup not started, nothing was deleted")

        try:
            self._jobs.update(job_id, staging_cleanup=state, note=f"{caller.label} deletes what is left in {root}/{spath}: "
                                                                  f"{len(todo)} file(s), {human_bytes(_bytes(todo))}")
        except OSError:
            self._until_written(put_back)  # an error does not say whether the NAS took the record
            raise
        try:
            watch.commit(job_id)  # after every wait: only in time, and for a caller that is still there
        except Exception:
            self._until_written(put_back)
            raise
        why, problems = "", {}
        if found is not None:
            why, _ = self._step(job_id, lambda: self._storage.isolate(root, spath, found["tree"]) or {})
        # recorded before the first one is deleted
        job, _ = self._until_written(lambda: self._settle(job_id, why, final=False))
        state = job["staging_cleanup"]
        gone: list[dict[str, Any]] = []  # deleted by this run and not on the record yet
        if state.get("stuck"):
            why = UNEXPECTED
        elif state.get("nfs_temporary"):
            why = why or NFS_TEMPORARY
        elif not why and _unsettled(job) and "deleting" not in state and not self._stop.is_set():
            why, problems = self._step(job_id, lambda: self._storage.delete_isolated(
                root, spath, state.get("taken") or [], self._stop.is_set, self._noting(job_id, gone)))
            if not why and not self._stop.is_set():
                why, _ = self._step(job_id, lambda: self._tidy(root, spath, state))
        if self._stop.is_set():
            why = why or CUT_OFF
        job, last = self._until_written(lambda: self._settle(job_id, why, problems, gone=gone))
        return self._result(job, last, placed)

    def _tidy(self, root: str, spath: str, state: dict[str, Any]) -> dict[str, str]:
        """Remove the job's folders in `.cleaning` that are empty; what is not empty stays."""
        folders: dict[int, list[str]] = {tree: [] for tree in state.get("trees") or []}
        for f in state.get("folders") or []:
            folders.setdefault(f["tree"], []).append(f["path"])
        self._storage.remove_empty_work(root, spath, folders)
        return {}

    def _noting(self, job_id: str, gone: list[dict[str, Any]]) -> Callable[[dict[str, Any]], None]:
        """What `delete_aside` calls with every file it deleted: it goes on `gone`, and from there on the record now and then, so that
        being killed leaves few files of which nobody can say what became of them."""
        noted = time.monotonic()

        def deleted(e: dict[str, Any]) -> None:
            nonlocal noted
            gone.append(e)
            if time.monotonic() - noted < RECORD_EVERY:
                return
            noted = time.monotonic()
            try:
                self._jobs.update(job_id, staging_cleanup=self._with_deleted(self._jobs.get(job_id)["staging_cleanup"], gone))
            except OSError as exc:  # they stay on `gone` for the next time
                log.warning("job %s: the files deleted so far are not recorded yet (%s)", job_id, type(exc).__name__)
            else:
                gone.clear()

        return deleted

    @staticmethod
    def _with_deleted(state: dict[str, Any], gone: list[dict[str, Any]]) -> dict[str, Any]:
        keys = {_key(e) for e in gone}
        noted = [e for e in state.get("deleted_now") or [] if _key(e) not in keys]
        return {**state, "deleted_now": [*noted, *gone], "taken": [e for e in state.get("taken") or [] if _key(e) not in keys]}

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
                trigger: str = "call", gone: list[dict[str, Any]] | None = None, caller: Caller | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
        """Record what became of the files of a run, from what is in the staging dir and in `.cleaning` now: (job, what is new:
        its audit entry). `final=False`: only which files the run has in `.cleaning`, before it deletes them. `gone`: the files
        this very run deleted and did not note yet. OSError when the NAS cannot tell; the record is unchanged then."""
        job = self._jobs.get(job_id)
        state, problems = self._with_deleted(job.get("staging_cleanup") or {}, gone or []), problems or {}
        if caller is not None:
            state.update(by=caller.sub, by_label=caller.label)
        root, spath = self._folder(job)
        try:
            found, work = self._storage.job_files(root, spath), self._storage.work_folders(root, spath)
        except PathError as exc:  # e.g. somebody put a link there: nobody can say any more, the lists stay on the record
            state.update(status="incomplete", reason=f"what was deleted cannot be told: {exc}", finished_at=_now())
            job = self._jobs.update(job_id, staging_cleanup=state, note=f"staging cleanup: {state['reason']}")
            return job, {"deleted": [], "vanished": []}
        there = {e["path"]: e for e in self._listed(job, found)}
        mine = [*(state.get("taken") or []), *state.pop("deleting", [])]
        taken, stuck, temporary = _match(state, mine, work, self._place(job))
        mine += state.get("nfs_temporary") or []
        here = {_key(e) for e in [*taken, *temporary]}
        # nobody said that it was deleted, and it is not where it was: see the top of this module
        vanished = [*state.pop("vanished_now", []), *(_file(e) for e in mine if _key(e) not in here and e["path"] not in there)]
        state.update(taken=taken, stuck=stuck, nfs_temporary=temporary)
        if not final:
            return self._jobs.update(job_id, staging_cleanup={**state, "vanished_now": vanished}), {}
        deleted = [_file(e) for e in state.pop("deleted_now")]
        state["vanished"] = [*(state.get("vanished") or []), *vanished]
        files = [*(state.get("files") or []), *deleted]
        left = [_file(e, **({"reason": problems[p]} if p in problems else {})) for p, e in there.items()]
        left += [_file(e, set_aside=True, reason=problems.get(e["path"], "in the work folder, not deleted yet")) for e in taken]
        left += [_file(e, set_aside=True, kept_as=e["kept_as"], reason="not a file media-mcp put there; it is left alone, somebody has to "
                       "move it away by hand") for e in stuck]
        left += [_file(e, set_aside=True, nfs_temporary=e["nfs_temporary"], reason="being deleted, the NAS has not removed it yet; leave it alone, it "
                       "normally goes by itself") for e in temporary]
        done = found is None and not work and not why
        state.update(trees=[w["tree"] for w in work if w["tree"] in (state.get("trees") or [])])
        state["folders"] = [f for f in state.get("folders") or [] if f["tree"] in state["trees"]]
        state.pop("reason", None)
        if not done:
            told = "; ".join(f"{p}: {reason}" for p, reason in list(problems.items())[:3])
            if temporary and why != NFS_TEMPORARY:
                why = f"{why}; {NFS_TEMPORARY}" if why else NFS_TEMPORARY
            state["reason"] = UNEXPECTED if stuck else why or told or "its folder could not be removed"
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
            told += ("; `vanished` files are not there any more, but nothing shows that media-mcp deleted them. A Quark drive copy that "
                     "holds them is kept: they cannot be compared any more. Tell the user, who can look and delete that copy by hand")
        if not done:
            left = state.get("left") or []
            out.update(left=left[:PAGE], left_count=len(left), reason=state.get("reason", ""))
            told += "; and what is left and why. " + (
                "Do not call this again before somebody moved the unexpected file (kept_as in left) away" if state.get("stuck") else
                "Call this again in a few minutes; the .nfs... file (nfs_temporary in left) is nothing the user has to deal with"
                if state.get("nfs_temporary") else "Calling this again goes on with the rest")
        if len(gone) > PAGE:
            told += (f". `deleted` shows the first {PAGE} of file_count; once nothing is left, media_staging_cleanup(job_id, offset={PAGE}) "
                     "lists the others (deleted_before)")
        return {**out, "next": told}

    # ---- restart, shutdown ----

    async def resume(self) -> dict[str, int]:
        """At startup, before any tool changes a job: find the runs that were cut off and the audit lines still due, and deal with
        them in the background. Deletes no file. OSError when the NAS does not give the records: the caller tries again."""
        counts = {"cleanups": 0}
        for job in await anyio.to_thread.run_sync(self._jobs.all):
            state = job.get("staging_cleanup") or {}
            if _unsettled(job) or state.get("audit_due"):
                self._task(self._catch_up(job["id"]))
                counts["cleanups"] += 1
        log.info("resumed staging cleanups: %s", counts)
        return counts

    async def _catch_up(self, job_id: str) -> None:
        """Settle a run that was cut off and write its audit line: again until the NAS answers."""
        attempt = 0
        while True:
            attempt += 1
            try:
                async with self._pipeline.job_lock(job_id):  # a run holds it to its end
                    await anyio.to_thread.run_sync(self._catch_up_one, job_id)
                return
            except OSError as exc:
                log.warning("job %s: its staging cleanup is not settled yet (%s, attempt %d)", job_id, type(exc).__name__, attempt)
            await asyncio.sleep(min(RETRY * attempt, RETRY_MAX))

    def _catch_up_one(self, job_id: str) -> None:
        try:
            if _unsettled(self._jobs.get(job_id)):  # else a call settled it meanwhile
                self._settle(job_id, CUT_OFF, trigger="cut_off")
            self._write_audit(job_id)
        except MediaMCPError:  # this record cannot be used; the others still can
            log.exception("cannot settle the interrupted staging cleanup of job %s", job_id)

    async def wait_idle(self, timeout: float = 30.0) -> None:
        """Tests: wait until nothing runs in the background."""
        with anyio.fail_after(timeout):
            while self._tasks:
                await asyncio.gather(*list(self._tasks), return_exceptions=True)
                await asyncio.sleep(0)

    def stop(self) -> None:
        """Stop before the next file. What cannot be recorded in time is settled at the next start."""
        self._stop.set()

    async def shutdown(self) -> None:
        self.stop()
        tasks = list(self._tasks)
        if tasks:
            _, pending = await asyncio.wait(tasks, timeout=SHUTDOWN_WAIT)
            for task in pending:
                task.cancel()
