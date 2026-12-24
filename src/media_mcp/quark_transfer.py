"""Quark share link -> NAS job folder: `VideoStation/downloading/<job_id>`, games `share/.media-mcp/downloading/<job_id>`
(M-865, route B; M-1026).

Pipeline, one job per share link:

1. preflight (`start`): parse the link, get the share token, walk the share (file count, bytes),
   check NAS free space, create the job (status `queued`). Refusals are raised to the caller and no
   job is created.
2. `run`: save the share into the dedicated Quark folder `<QUARK_SAVE_DIR>/<job_id>` (status
   `downloading`), let OpenList copy that folder into `<OPENLIST_DOWNLOADING_DIR>/<job_id>`
   (= VideoStation/downloading/<job_id>; games: `<OPENLIST_SHARE_DOWNLOADING_DIR>/<job_id>`), wait until the NAS holds exactly the expected files and
   bytes, then mark the job `downloaded`. S4 (M-864) organizes and ingests from there.

Interface for S4: `QuarkTransfer.submit(...)` (= `start` + background `run`), or `start(...)` then
`run(job_id)`; the job record carries `backend="quark"`, `staging.local_path` (below `staging.root`)
and the expected `file_count` / `total_bytes`.

NAS capacity: VideoStation shares its volume with the cluster databases (S0), so a transfer needs
`size x 1.2 + reserve + outstanding`, where reserve = max(MEDIA_MCP_MIN_FREE_BYTES, MEDIA_MCP_MIN_FREE_PERCENT
of the volume) and outstanding = what other queued / running Quark jobs still have to write. The check
and the job creation happen under one lock, and the check is repeated right before the copy starts.
Once the copy request is sent, a failed job keeps its reservation (`nas_hold`) until OpenList confirms
the copy reached a terminal state; if the request itself got no answer, every requested name must show
a finished task (or an operator releases it). Holds are re-checked on every new transfer.

Never overwrites: the Quark job folder must not exist yet, OpenList copies with overwrite=false into a fresh
job folder. M-936: the official Quark API's mkdir reuses an existing folder (and its own drive listing only gives
encrypted fids, M-994), so "not there yet" is checked through OpenList (refreshed listing of
QUARK_OPENLIST_SAVE_DIR) before the job folder is made, and the new folder must then show up in that listing:
this also proves QUARK_OPENLIST_SAVE_DIR is the folder the authorized account saves into, before any save.
M-1024: OpenList may show a new folder only after a while, so `_shown` looks again for up to `openlist_show_timeout`
(also for the saved files, before the copy). Only the looking is repeated: the folder is made once and nothing is saved
before OpenList shows it. A share that was, or may have been, saved but never copied (media-mcp restarted, OpenList did
not show the files, the NAS was too full, a save without an answer ...) is not saved a second time (reviews R1, R2): Quark
is asked what the job's folder holds (`_drive_state`). Exactly what was saved -> `resume`, or transferring the share
again, goes on with that job; certainly nothing -> saved anew; anything else -> refused. Certain are only our own delete
of the folder with everything the job saved in it (`_deleted_for_good`), and an empty folder whose only save Quark refused
or reports failed. A folder that is not found is not certain: no answer of Quark is known to mean "it does not exist"
(review R4), so it may as well have been moved. In two of the uncertain cases -- a save without an answer, the folder moved
or deleted -- the user may decide to have the share saved again all the same (`give_up`, Owner 2026-12-22): for that one
call, recorded on both jobs; the next transfer asks about the earlier job as before. A copy whose files on the NAS do not
match the share one by one fails; it is never `downloaded`, and its share is not saved again by itself either (review R3).

M-994 (Owner 2026-12-21): once the NAS holds the copy, the transfer deletes its own Quark job folder, so the drive
does not fill up (the folder goes to Quark's recycle bin -- Owner checked in the App -- which does not count
against drive space). Every guard has to pass, else nothing is sent:
- the NAS copy matches the share file by file (`manifest`: every relative path and size, recorded at preflight;
  nothing missing, extra, of another size or not a regular file) -- right after the copy, and again for every
  delete, automatic or retry, under the cleanup lock on the latest job record, both before and after the drive
  checks (in the staging dir, or where organize put each file; while organizing it cannot be checked: left for a
  retry);
- the drive, asked by the plain fids `dir` returned when the transfer made its folders (`quark.folder_fids`,
  never a name lookup, never an encrypted `file/list` fid), shows each folder where it was made (`file/info`
  full path; the job folder = `<QUARK_SAVE_DIR>/<job_id>`) holding exactly the transfer's files and folders
  (`file/list` names and sizes), and these are the very entries saved: a folder is listed as soon as each
  save batch into it finished (before the next batch or folder is sent: exactly the files saved so far, earlier
  ones unchanged; when the finished task names the saved files by fid -- `save_as.save_as_top_fids`, not verified
  for the official API -- each is tied to the listing via `file/info`: in that folder, under that name, with the
  listed entry's created_at; else the listing alone, an accepted residual risk), and must list the same once all
  are saved (`quark.saved_fids` looked up again too; `quark.save_tasks` records each batch's task id and whether
  it named the files)
  (`quark.saved_listing`, with Quark's created_at / updated_at / content_hash) and again before the delete; else
  -- or without that record -- the folder is kept.
Only the job folder's fid is deleted. A delete Quark accepted is tracked by its task id: while its result is
unknown the cleanup is `unknown` (never "kept"), and a retry asks Quark about that task before anything else.
No second delete is sent while the first may still be carried out: only an explicit refusal (Quark's error
answer, or not authorized) or a task Quark reports failed (status 3 / 4) allows another; no answer, a success
answer without data or task id, an unknown task status keep it `unknown` (and the task id).
Nothing in the cleanup fails the job (it is `downloaded` already); `retry_cleanup(job_id)` (tool
quark_cleanup_retry) tries again. Every outcome is on the job (`quark_cleanup`) and in the audit log (event
`quark_cleanup`). QUARK_CLEANUP_ENABLED=false keeps the folders.

M-1003 (Owner 2026-12-22): `agent_cleanup(job_id)` (tool quark_drive_cleanup) lets the calling agent delete a job
folder the automatic cleanup kept, e.g. a transfer without the record of what its folders held right after the
save (job 20261221-101948-d202b6) or one that failed after making its folder. The same delete path
(`_cleanup`: one at a time under the cleanup lock, task tracking, never a second delete while one may still be
carried out, outcome on the job and in the audit log with trigger `agent`); only the check before the delete
differs (`_agent_check`): only a folder the job can show it made itself (`made_fid`: the fid `dir` returned
right after Quark's own listing of QUARK_SAVE_DIR showed no folder of that name -- OpenList's listing alone may be
stale; an older job with only `folder_fid`: Quark's created_at of the folder no earlier than the job record, a
finished save and every file in the folder checked on the NAS -- none of the branches below without the NAS check); without
it the job is refused read only -- nothing is looked up by name or made. With the record of the save
(`saved_listing`) exactly the automatic cleanup's check (without the NAS part when the transfer failed before any
copy); when that record was not made because something was seen not to match (`saved_listing_refuted`), kept; only
when the evidence was merely missing: every sub-folder must be one the transfer recorded, every file one of the
share's files with its size, a folder the transfer never finished saving into must be empty, and unless the transfer
failed before copying anything to the NAS every file must be on the NAS with that size (in the staging dir, or where
organize put it), checked twice around the drive walk. A job whose folder is deleted already gets "already
deleted" (decided under the cleanup lock) and nothing is sent.

M-1017 (Owner 2026-12-22): the copy onto the NAS has no time limit; it fails when nothing moved for `copy_stall_timeout`
(`_wait_copy`: files / bytes on the NAS and the progress of OpenList's tasks). After a restart `resume` watches it
again. A transfer that failed in that step although its files did arrive (OpenList goes on by itself) is taken back to
`downloaded` by `recheck(job_id)` (tool quark_transfer_recheck) after every file was compared with the share and
OpenList answered that nothing is unfinished; it never deletes the drive copy.

M-1047: media_staging_cleanup may have deleted files organize left in the staging dir before the drive copy is deleted. It noted
each with the size it had right before; the NAS check compares that size with the share's in place of the file's
(`_nas_problems`), so it gives the same answer in either order. The checks of the drive are the same as ever.

M-1021: archives of a transfer may be unpacked into its staging dir (extract.py). The NAS check before a cleanup still
compares everything there with the share, leaving out exactly the files the job recorded as unpacked by media-mcp
(`_without_extracted`); the archives themselves stay and are compared. A cleanup and an unpacking never run on one job
at the same time (`JobClaims`).

The passcode (from `passcode` or the URL's `?pwd=`) is kept in memory only, keyed by job id, until
the run picks it up; the job stores the share URL without it.

M-917: a share with an executable anywhere in its file list is refused (the preview lists them too);
the caller's daily limit (guards.DailyQuota, shared with downloads) and the same share files in a job that
did not fail or get cancelled (in progress or done; link or search candidate alike; a folder and its
sub-folder overlap, compared by share file id) are checked under the same lock as the NAS space; a candidate
is recorded on the job. Right before the save, the share is walked again: it must hold exactly the files
checked at preflight (same fingerprint: paths, sizes, file ids), still no executable, and the NAS space is checked again before
anything is written to the drive. The save then submits the file ids of that walk, folder by folder (the
folders are recreated in the job folder), never a folder id: a file the sharer adds later is not part of
any save request.

M-1025: a transfer may take only a part of the share: `folder_id` (the start folder, like a link into that folder)
and / or `select` (paths below it). The walk then covers just that part, and everything that rests on it does too:
file list, size, NAS space, executables, duplicates (share file ids), the comparison with the NAS and the cleanup. The
files keep their path below the start folder. The selection is on the job (`quark.pdir_fid`, `quark.select`) and is read
again by it before the save. Reading a share inside a tool call is bounded in time and stops when the caller is gone.

M-1084: `season` (tv / anime) = the season of these files, said by the caller when it saves them, as media_download has it: `quark.season` on
the job (`jobs.job_target`). With `folder_id` the names of the folders above are in no path of the job, so they are kept as well
(`quark.share_path`). Both tell media_replace which season a file without one belongs to; a job without them (older, or not given) is read as
before. What was said about the same files before stays when a failed job goes on: another season is refused, the title of another search result is added (`quark.titles`).

M-1026: type game. Its files arrive on the `share` export (`jobs.STAGING`), so that media_organize only renames them into the
games folder. OpenList needs a storage of its own for that (OPENLIST_SHARE_DOWNLOADING_DIR; not set = games are refused).
The games are compared with those on the NAS before a job is made (games.py). Before anything is saved into the drive,
OpenList makes the job folder and media-mcp must see it in its place: this proves the setting is the right folder.
"""

from __future__ import annotations

import asyncio
import logging
import posixpath
import re
import secrets
import threading
import time
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Coroutine

import anyio

from .archives import archive_summary
from .audit import AuditLog
from .callwatch import CallerWatch
from .capacity import CapacityGuard, extract_outstanding
from .config import Settings
from .errors import (
    BackendError,
    CapacityError,
    ConflictError,
    DisabledError,
    MediaMCPError,
    NoAnswerError,
    NotFoundError,
    QuarkLoginError,
    QuarkQuotaError,
    QuarkRefusedError,
    QuarkShareError,
    QuarkUnavailableError,
)
from .games import check_games, game_library
from .guards import DailyQuota, duplicate_refusal, executable_files, executable_refusal, live_duplicate, size_notice
from .jobs import (
    STAGING,
    VIDEO_TYPES,
    JobClaims,
    JobStore,
    cleaned_files,
    extracted_files,
    manifest_mismatch,
    new_job_id,
    refuse_while_extracting,
)
from .in_library import named_seasons
from .naming import check_season
from .openlist import TASK_CANCELED, TASK_FAILED, TASK_SUCCEEDED, OpenListClient
from .progress import marked
from .quark import PLAIN_FID_RE, QuarkClient, ShareRef, parse_share_url
from .quark_share import SHOW, Cursor, ShareTree, conflict_refusal, entries_from, parse_select, segment
from .storage import Storage, human_bytes, is_system_dir

log = logging.getLogger("media_mcp.quark_transfer")

SUPPORTED_TYPES = (*VIDEO_TYPES, "game")
IDLE_POLLS_BEFORE_FAIL = 3
CLAIM = "its Quark drive cleanup"
# M-1017: OpenList says it finished, but not every file shows on the NAS yet: the NFS client may serve an older listing
# for up to a minute, so only a difference that lasts this long (seconds) is a failure
COPY_SETTLE = 120.0
# what a job left in the drive leaves to do (`_drive_state`): nothing but to ask the user, or to wait for Quark
ASK, WAIT = "ask", "wait"
COMPARE_ATTEMPTS = 3  # looks at the NAS copy before "cannot be compared" fails the job
# M-1024: seconds for looking at what earlier jobs left in the drive before a transfer is accepted, less when the call has not
# that much left (callwatch.CALL_LIMIT); LAST_STEPS of it are kept for the locks and the checks before the job is written
EARLIER_CHECK = 30.0
LAST_STEPS = 3.0
STOPPED_BEFORE_RECORD = "media-mcp stopped before it recorded what the Quark folders held"
# a poll later than this after the interval was stuck (NAS, network): the excess says nothing about the copy
POLL_GRACE = 60.0
_URL_RE = re.compile(r"https?://\S+")
_TASK_NAME_RE = re.compile(r"^copy \[(?P<smp>[^\]]*)\]\((?P<sap>.*)\) to \[(?P<dmp>[^\]]*)\]\((?P<dap>[^()]*)\)$")


def _clean(text: str) -> str:
    return _URL_RE.sub("<url>", str(text or ""))[:300]


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _span(seconds: float) -> str:
    return f"{int(seconds // 60)} min" if seconds >= 60 else f"{int(seconds)}s"


def _staged(job: dict[str, Any]) -> tuple[str, str]:
    """(storage root, path below it) of the folder a job's files arrive in."""
    return job["staging"].get("root") or "VideoStation", job["staging"]["local_path"]


def _message(exc: BaseException) -> str:
    """An error for the job record: media-mcp's own messages (they never carry tokens), else only the type."""
    return str(exc) if isinstance(exc, MediaMCPError) else f"internal error ({type(exc).__name__})"


def _entry_views(entries: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Share entries for a preview: a folder with the `folder_id` to look into it (not a NAS index folder: it cannot be
    chosen, `not_saved`); an entry whose name does not tell it apart, with the `select` segment that does."""
    count: dict[str, int] = {}
    for e in entries:
        count[e["file_name"]] = count.get(e["file_name"], 0) + 1
    return [
        {
            "name": e["file_name"], "is_dir": bool(e["dir"]), "size": e["size"],
            **(({"not_saved": True} if is_system_dir(e["file_name"]) else {"folder_id": e["fid"]}) if e["dir"] else {}),
            **({"duplicate_name": True} if count[e["file_name"]] > 1 else {}),
            **({"select": own} if own != e["file_name"] else {}),
        }
        for e in entries
        for own in [segment(e["file_name"], e["fid"], count[e["file_name"]] == 1)]
    ]


def _why_stopped(stopped: str, seconds: float) -> str:
    return {"time": f"{int(seconds)} 秒内列不完", "requests": "目录太多",
            "entries": "文件和目录太多"}.get(stopped, f"有目录没读到：{stopped}")


# quark_cleanup.status (M-994):
# - pending: the NAS copy matched the share file by file, nothing sent yet;
# - deleting: about to send / sent the delete (task_id once Quark accepted it);
# - done: Quark finished the delete task (the folder is in the recycle bin);
# - unknown: the delete may have happened (no answer to the request, a success answer without data / task id,
#   or the task's result could not be read / is an unknown status): never reported as kept; a retry asks Quark
#   about the recorded task and never sends another delete until Quark reports that task failed (status 3 / 4;
#   without a task id: never); the reason only suggests a read-only look at the recycle bin;
# - failed: certainly not deleted by this attempt (Quark refused it, or nothing was sent because a check could not
#   be done now), or Quark reports the task failed; a retry checks everything again;
# - skipped: never deleted (the NAS copy did not match the share, or the folder in the drive is not exactly
#   this transfer's any more); not retried;
# - off: QUARK_CLEANUP_ENABLED was false (a retry deletes it once switched on, after all checks).
CLEANUP_RETRYABLE = ("pending", "deleting", "unknown", "failed", "off")
# M-1003: what the agent's own call may still act on: everything but done (no cleanup yet = None, e.g. a job that
# failed before its copy, or an automatic cleanup that kept the folder -- the agent's check decides again)
AGENT_CLEANUP_ALLOWED = (None, "", "skipped", *CLEANUP_RETRYABLE)
# job states in which the agent's call is refused before anything is looked up: the transfer still writes, or
# organize is moving the files (the NAS copy cannot be checked)
AGENT_CLEANUP_NOT_NOW = {
    "queued": "the transfer has not finished yet; once the NAS copy checks out the automatic cleanup deletes the folder",
    "downloading": "the transfer has not finished yet; once the NAS copy checks out the automatic cleanup deletes the folder",
    "organizing": "the files are being organized and cannot be checked now; try again once the job is organized",
}


def drive_delete_open(job: dict[str, Any]) -> str:
    """Why the job's Quark folder may be being deleted right now although no call works on it any more, or "" (M-1047). Only
    Quark's own answer about the delete settles it, never the time that has passed."""
    state = job.get("quark_cleanup") or {}
    if state.get("status") not in ("deleting", "unknown"):
        return ""
    why = f"Quark may have accepted a delete of its drive copy and has not confirmed how that ended (quark_cleanup: {state['status']})"
    if state.get("task_id"):
        return f"{why}. Call quark_drive_cleanup(job_id): it asks Quark about that delete; go on here once it says deleted or failed"
    return (f"{why}, and there is no task Quark could be asked about, so media-mcp cannot settle it. Tell the user that this job's "
            "staging folder is therefore kept")


class KeepFolder(MediaMCPError):
    """The folder must stay: what is in the drive or on the NAS is not (any more) exactly this transfer."""


class Unproven(KeepFolder):
    """The folder must stay because it cannot be shown either way (e.g. Quark lists no created_at), not because
    anything was seen not to match (M-1003 review R2 #3)."""


def saved_again_notice(job: dict[str, Any]) -> dict[str, Any]:
    """For the result of a transfer the user had saved again (M-1024): what to tell them; {} for any other."""
    old = (job.get("saved_again") or {}).get("instead_of") or []
    if not old or job.get("continued"):  # going on with such a job later saves nothing again
        return {}
    save_dir = posixpath.dirname(str((job.get("quark") or {}).get("drive_dir") or ""))
    folders = ", ".join(posixpath.join(save_dir, i) for i in old)
    return {"saved_again": {"instead_of": old, "notice": f"网盘里可能多出一份：旧任务的文件夹 {folders} 没有动（也可能已被移走或删掉），"
                                                         "请告诉用户，确认不要了由用户自己在夸克 App 里删"}}


def season_given(job: dict[str, Any]) -> dict[str, Any]:
    """{"season": the one the transfer was saved for}, {} without one (M-1084)."""
    season = (job.get("quark") or {}).get("season")
    return {} if season is None else {"season": season}


def _result_record(candidate: dict[str, Any], start: list[str], before: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """(the search result for the job record, every title about these files) (M-1084). The titles, also those of the result the job came from
    `before`, are kept one by one, for each may contradict the season. The one of the result also has the others and the folders of the share when
    they name a season: a version that does not know `quark.titles` and `quark.share_path` then finds several seasons and asks."""
    title = str(candidate.get("title") or "")
    kept = (before.get("quark") or {}).get("titles") or [str((before.get("candidate") or {}).get("title") or "")]
    titles = [x for x in dict.fromkeys([*kept, title, *map(str, candidate.get("titles") or [])]) if x]
    shown = [title, *(x for x in titles if x != title and named_seasons(x) is not None)]
    if any(named_seasons(folder) is not None for folder in start):
        shown += start
    return {**{k: v for k, v in candidate.items() if k != "titles"}, "title": " / ".join(shown)}, titles


def _refutes(exc: BaseException) -> bool:
    """Did the record of the save fail because something was seen NOT to match this transfer (True), or only because
    the evidence could not be collected (False)? Only these are missing evidence: Quark listed no created_at
    (Unproven), Quark's answer lacked or garbled a field quark.py needs (a plain BackendError "Quark: ..."), no usable
    answer at all (QuarkUnavailableError) or no authorization (QuarkLoginError). Everything else counts as seen --
    above all an explicit Quark answer such as "no such file" for a fid the save task named (QuarkRefusedError: the
    saved file is not there any more, M-1003 review R3 #2) -- and so does a crash (nothing to rely on)."""
    if isinstance(exc, KeepFolder):
        return not isinstance(exc, Unproven)
    if isinstance(exc, (QuarkUnavailableError, QuarkLoginError)):
        return False
    return not (type(exc) is BackendError and str(exc).startswith("Quark: "))


# M-1003 review R3 #2: records from before `saved_listing_refuted` carry only the error text; only these known
# "a field Quark sent could not be read" errors were missing evidence (the first one is job 20261221-101948-d202b6:
# production's full_path shape, read since #14); anything else -- an explicit Quark refusal too -- counts as seen
OLD_MISSING_EVIDENCE = (
    "Quark: file/info full_path holds an entry without",
    "Quark: file/info answer without filename / full_path",
    "Quark lists the saved entries without created_at",
)


# M-1003 review R2 #1: a folder Quark created at most this long before the job record was created (clock differences)
# still counts as made by the job; anything older existed before the job
MADE_SLACK_MS = 120_000


def manifest_of(walk: dict[str, Any]) -> list[dict[str, Any]]:
    """Every file a transfer saves: path relative to the job folder (= on the NAS) and size, sorted."""
    files = [
        {"path": posixpath.join(d["path"], f["name"]) if d["path"] else f["name"], "size": int(f["size"])}
        for d in walk.get("dirs") or []
        for f in d["files"]
    ]
    return sorted(files, key=lambda f: f["path"])


def expected_folders(manifest: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """The drive tree a transfer saved, from its manifest: relative folder path ("" = the job folder) ->
    {"files": {name: size}, "dirs": {child folder names}}. Folders without files below them are never made."""
    tree: dict[str, dict[str, Any]] = {"": {"files": {}, "dirs": set()}}
    for f in manifest:
        parts = str(f["path"]).split("/")
        for i in range(len(parts) - 1):
            parent, rel = "/".join(parts[:i]), "/".join(parts[: i + 1])
            tree.setdefault(rel, {"files": {}, "dirs": set()})
            tree[parent]["dirs"].add(parts[i])
        tree["/".join(parts[:-1])]["files"][parts[-1]] = int(f["size"])
    return tree


def _identity(entry: dict[str, Any]) -> tuple[Any, ...]:
    """What tells a listed entry from another one with the same name: for a file its size and Quark's created_at /
    updated_at / content_hash; for a folder its created_at (what it holds is compared folder by folder)."""
    if entry.get("is_dir"):
        return (entry.get("name"), True, entry.get("created_at"))
    return (entry.get("name"), False, entry.get("size"), entry.get("created_at"), entry.get("updated_at"),
            entry.get("content_hash"))


def _content_mismatch(entries: list[dict[str, Any]], want: dict[str, Any]) -> str:
    """Why a Quark folder listing is not exactly the expected files (name -> size) and folders, or ""."""
    names = [e["name"] for e in entries]
    dirs = {e["name"] for e in entries if e["is_dir"]}
    files = {e["name"]: e["size"] for e in entries if not e["is_dir"]}
    if len(names) == len(set(names)) and dirs == want["dirs"] and files == want["files"]:
        return ""
    extra = sorted((set(files) - set(want["files"])) | (dirs - want["dirs"]))
    missing = sorted((set(want["files"]) - set(files)) | (want["dirs"] - dirs))
    sized = sorted(n for n in set(files) & set(want["files"]) if files[n] != want["files"][n])
    return ("does not hold exactly this transfer's files"
            + (f"; not from it: {', '.join(extra[:3])}" if extra else "")
            + (f"; missing: {', '.join(missing[:3])}" if missing else "")
            + (f"; other size: {', '.join(sized[:3])}" if sized else "")
            + ("; a name twice" if len(names) != len(set(names)) else ""))


def _without_extracted(job: dict[str, Any], tree: dict[str, Any]) -> dict[str, Any]:
    """The staging tree without the files media-mcp unpacked itself (M-1021): exactly the recorded ones, with the
    recorded size, and never one the share has too. Anything else that is not the share's stays in and still counts."""
    own = extracted_files(job)
    shared = {str(f["path"]) for f in job.get("manifest") or []}
    return {**tree, "files": [f for f in tree["files"] if f["path"] in shared or own.get(f["path"]) != f["size"]]}


class QuarkTransfer:
    def __init__(
        self,
        settings: Settings,
        *,
        quark: QuarkClient,
        openlist: OpenListClient,
        storage: Storage,
        jobs: JobStore,
        capacity_lock: threading.Lock | None = None,
        quota: DailyQuota | None = None,
        audit: AuditLog | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
        claims: JobClaims | None = None,
    ) -> None:
        self._s = settings
        self._audit = audit
        self._claims = claims or JobClaims()  # shared with the unpacking (M-1021)
        self._clock = clock  # waiting for OpenList and the copy watch (M-1017, M-1024); tests inject both
        self._sleep = sleep
        self._recheck_lock = asyncio.Lock()  # one failed transfer taken back at a time (M-1017)
        self._cleanup_lock = asyncio.Lock()  # one Quark cleanup at a time (automatic or retry)
        self.quota = quota if quota is not None else DailyQuota(jobs, settings.daily_job_limit)
        self._quark = quark
        self._openlist = openlist
        self._storage = storage
        self._jobs = jobs
        self._capacity_lock = asyncio.Lock()
        # the NAS pool lock shared with the download capacity guard (CapacityGuard.lock, M-864)
        self._pool_lock = capacity_lock or threading.Lock()
        self._passcodes: dict[str, str] = {}  # job_id -> passcode, memory only
        self._background: set[asyncio.Task[Any]] = set()
        self._resumed: set[str] = set()  # jobs `resume` picked up

    async def _openlist_names(self, path: str) -> set[str]:
        """Every entry name in an OpenList folder, freshly listed (its parent refreshed first so a folder
        Quark just made is found). Incomplete or inconsistent listings are errors, never 'missing'."""
        await self._openlist.list(posixpath.dirname(path), per_page=1000, refresh=True)
        names: set[str] = set()
        page = 1
        while True:
            listing = await self._openlist.list(path, page=page, per_page=1000, refresh=page == 1)
            entries = listing["entries"]
            names.update(e["name"] for e in entries)
            total = listing["total"]
            if not isinstance(total, int) or isinstance(total, bool) or total < len(names):
                raise BackendError(f"OpenList listing of {path} is inconsistent; try again")
            if len(names) == total:
                return names
            if not entries or page >= 100:
                raise BackendError(f"OpenList listing of {path} ended early; cannot confirm its contents")
            page += 1

    async def _shown(self, job_id: str, what: str, look: Callable[[], Awaitable[bool]]) -> str:
        """Look (through OpenList) until `look` finds what Quark just made, for up to `openlist_show_timeout` (M-1024):
        "" once it does, else how long it was looked for and what the last look said. A look OpenList did not answer
        properly is repeated like one that found nothing."""
        limit, began, looks = self._s.openlist_show_timeout, self._clock(), 0
        while True:
            looks += 1
            try:
                if await look():
                    return ""
                last = "OpenList answered without it"
            except BackendError as exc:
                last = f"OpenList could not list it ({_clean(str(exc))})"
            waited = self._clock() - began
            if waited >= limit - 0.001:  # not a last sleep too short to move the clock
                return f"looked {looks} time(s) in {_span(waited)}, at last {last}"
            if looks == 1:
                await self._update(job_id, note=f"waiting up to {_span(limit)} for OpenList to show {what}")
            await self._sleep(min(self._s.copy_poll_interval, limit - waited))

    # ---- read-only ----

    async def status(self) -> dict[str, Any]:
        """Is the Quark authorization usable? Never returns tokens or account details.

        M-936: `authorized` = a token file from the Owner's `media-mcp-quark-auth login` is present (with its
        expiry times, Asia/Shanghai); `logged_in` = Quark accepted it just now; `error` says what to do
        (authorize, authorize again, or the API is unavailable)."""
        auth = await self._quark.auth_status()
        out: dict[str, Any] = {
            "auth": "quark-open",
            **auth,
            "save_dir": self._s.quark_save_dir,
            "logged_in": False,
        }
        if not auth.get("authorized"):
            return out
        try:
            await self._quark.account()
            out["logged_in"] = True
        except MediaMCPError as exc:
            out["error"] = str(exc)
            return out
        try:
            cap = await self._quark.capacity()
        except MediaMCPError:
            cap = None
        if cap:
            out["drive_free_bytes"] = cap["free_bytes"]
            out["drive_free_human"] = human_bytes(cap["free_bytes"])
        return out

    async def inspect(self, share_url: str, passcode: str = "", *, folder_id: str = "", cursor: str = "") -> dict[str, Any]:
        """Preview a share or one folder of it. Everything when it can be listed within the limits (`complete`), else
        the upper levels with how to go on (M-1025). `cursor` (a `next_cursor`): only the entries of the start folder from there."""
        ref = parse_share_url(share_url, passcode, folder_id)
        place = Cursor.parse(cursor, self._quark.page_size) if cursor.strip() else None
        out: dict[str, Any] = {"share": ref.public_url, "has_passcode": bool(ref.passcode)}
        if ref.pdir_fid != "0":
            out["folder_id"] = ref.pdir_fid
        if place is not None:
            return {**out, **await self._entries_from(ref, place)}
        limits = {"timeout": self._s.quark_preview_timeout, "max_requests": self._s.quark_preview_max_requests}
        tree, stopped = await self._quark.share_preview(ref, **limits)
        total = tree.total_bytes()
        more = len(tree.root.raw) > SHOW or tree.root.children is None
        out.update(
            complete=not stopped,
            file_count=len(tree.files),
            total_bytes=total,
            total_human=human_bytes(total),
            size_notice=size_notice(total),
            entries=_entry_views(tree.root.raw)[:SHOW],
            entries_truncated=more,
        )
        if more:
            out["next_cursor"] = str(tree.root.cursor_at(min(SHOW, len(tree.root.raw))))
        if tree.skipped:
            # NAS index folders that came along with the upload: not saved, not counted (M-996)
            out["not_saved"] = sorted(tree.skipped)[:50]
        refused = self._say_about_files(out, tree, "没列完，只算已看到的部分：" if stopped else "")
        same, listed = tree.same_path()
        if same:
            out["duplicates"] = listed
            out["duplicate_count"] = same
            conflicts = tree.conflicts()
            if conflicts:
                refused.append(conflict_refusal(conflicts))
        if refused:
            out["refused"] = "；".join(refused)
            out["next"] = ("整份转存会被拒绝；可以用 quark_share_save 的 folder_id / select 只选没有这些问题的子目录或文件")
        if stopped:
            why = _why_stopped(stopped, self._s.quark_preview_timeout)
            if tree.root.children is not None:
                out["folders_not_listed"] = len(tree.pending)
                rest = ""
            else:
                rest = f"这个目录本身也没列完，用 cursor={out['next_cursor']} 接着看它后面的内容。"
            out["size_notice"] = f"没列完，总大小还不知道；已看到的文件共 {human_bytes(total)}"
            out["next"] = (
                f"没列完（{why}），这里是上层目录；file_count / total_bytes / executables / duplicates / archives 只算已看到的部分。{rest}"
                "自己往下找用户要的：quark_share_info 带同一个分享和 folder_id=<entries 里目录的 folder_id> 看那个"
                "目录；看完要存的目录后 quark_share_save 用 folder_id / select 只转存需要的，不要整份转存。分不出用户要哪个时才问用户"
            )
        return out

    @staticmethod
    def _say_about_files(out: dict[str, Any], tree: ShareTree, scope: str) -> list[str]:
        """What has to be said about the files a preview saw, before anything is saved, put into `out`: `executables`
        and `archives` (M-1021; `scope` = what they cover when that is not everything). Returns why saving all of them
        would be refused. For every kind of preview answer, so none shows a file without it."""
        executables = executable_files(sorted(f.path for f in tree.files))
        out["executables"] = executables[:50]
        archives = archive_summary([{"path": f.path, "size": f.size} for f in tree.files])
        if archives:
            out["archives"] = {**archives, "notice": scope + archives["notice"]}
        return ([executable_refusal(executables, "分享")] if executables else []) + tree.problems[:5]

    async def _entries_from(self, ref: ShareRef, place: Cursor) -> dict[str, Any]:
        """The next entries of the start folder, not what is below them."""
        entries, follows, stopped = await entries_from(
            self._quark, ref, place, timeout=self._s.quark_preview_timeout,
            max_requests=self._s.quark_preview_max_requests)
        out: dict[str, Any] = {"entries": _entry_views(entries), "entries_truncated": follows is not None}
        page = ShareTree(self._quark, ref, max_entries=SHOW, lenient=True)
        page.take_listed(page.root, entries)
        refused = self._say_about_files(out, page, "只算这一段列出的文件，不含目录里面的：")
        if refused:
            out["refused"] = "；".join(refused)
        if follows is not None:
            out["next_cursor"] = str(follows)
        if stopped:
            out["next"] = (f"这一段没列完（{_why_stopped(stopped, self._s.quark_preview_timeout)}），"
                           f"用 cursor={follows} 接着看")
        return out

    # ---- task ----

    def _outstanding_bytes(self, exclude: str = "") -> int:
        """Bytes that other jobs may still write to the NAS: queued / running Quark jobs, failed Quark
        jobs whose OpenList copy has not been confirmed stopped (`nas_hold`), and the reservations of
        running downloads (M-864, same pool)."""
        pending = 0
        for job in self._jobs.all():
            if job.get("id") == exclude:
                continue
            if job.get("backend") == "quark":
                pending += extract_outstanding(job)  # M-1021 (for downloads outstanding_of counts it)
            if job.get("backend") != "quark":
                pending += CapacityGuard.outstanding_of(job)
                continue
            if job.get("status") not in ("queued", "downloading") and not job.get("nas_hold"):
                continue
            written = int((job.get("progress") or {}).get("bytes") or 0)
            if job.get("copy_started"):
                try:  # what is actually on disk now, if it is more than the last recorded progress
                    written = max(written, self._storage.tree_stats(*_staged(job))["bytes"])
                except (MediaMCPError, OSError, KeyError):
                    pass
            pending += max(0, int(int(job.get("total_bytes") or 0) * 1.2) - written)
        return pending

    async def _copy_task_names(self) -> tuple[list[str], list[str]] | None:
        """(unfinished, finished) OpenList copy task names (they contain the job id and source path);
        None if OpenList cannot be asked.

        Order matters: `done` is read first, `undone` second. A directory copy task enqueues its child
        tasks before it is itself marked finished (internal/fs/copy_move.go), so any parent seen in
        `done` already has its children enqueued when `undone` is read. Reading `undone` first could
        miss children enqueued in between and then see their finished parent."""
        try:
            done = await self._openlist.copy_tasks("done")
            undone = await self._openlist.copy_tasks("undone")
        except MediaMCPError:
            return None
        return [t["name"] for t in undone], [t["name"] for t in done]

    @staticmethod
    def _task_paths(name: str) -> tuple[str, str] | None:
        """(full source path, full path of the folder copied into) of an OpenList copy task, from its name
        `copy [<src mount>](<src actual path>) to [<dst mount>](<dst dir actual path>)`
        (internal/fs/copy_move.go GetName). None if the name does not have that shape."""
        m = _TASK_NAME_RE.match(name)
        if not m:
            return None
        return (posixpath.normpath(posixpath.join(m.group("smp"), m.group("sap").lstrip("/"))),
                posixpath.normpath(posixpath.join(m.group("dmp"), m.group("dap").lstrip("/"))))

    @classmethod
    def _goes_elsewhere(cls, job: dict[str, Any], name: str) -> bool:
        """A copy task that certainly writes somewhere else than the job's staging folder: somebody else's copy of the
        same Quark files. How it goes says nothing about this job (M-1017 review R2). A name that cannot be read is
        not certain."""
        paths = cls._task_paths(name)
        target = (job.get("staging") or {}).get("openlist_dir")
        if paths is None or not target:
            return False
        target = posixpath.normpath(target)
        return paths[1] != target and not paths[1].startswith(target + "/")

    @classmethod
    def _copy_terminal(cls, job: dict[str, Any], undone: list[str], done: list[str]) -> bool:
        """True when OpenList can no longer write for this job.

        - any unfinished task of the job -> not terminal;
        - copy request answered (tasks known to be enqueued) -> terminal once nothing is unfinished;
        - copy request outcome unknown (timeout / lost response: OpenList may still enqueue the copy
          later) -> terminal only once every requested name has a finished task from exactly the job's
          Quark folder into exactly its staging folder (a finished copy of the same files to another
          place is not that request, M-1017 review R2). Until then, or if OpenList never shows the
          tasks, the reservation stays until an operator releases it."""
        job_id = job["id"]
        if any(job_id in n for n in undone):  # substring on purpose: any doubt counts as still running
            return False
        if job.get("copy_submit_unknown"):
            names = job.get("copy_names") or []
            src_dir = (job.get("quark") or {}).get("openlist_dir")
            dst_dir = (job.get("staging") or {}).get("openlist_dir")
            if not names or not src_dir or not dst_dir:
                return False
            finished = {cls._task_paths(n) for n in done}
            target = posixpath.normpath(dst_dir)
            # exact full source path per requested name: "a.mkv.bak" finishing says nothing about "a.mkv"
            return all((posixpath.normpath(posixpath.join(src_dir, name)), target) in finished for name in names)
        return True

    async def _copy_stopped(self, job: dict[str, Any]) -> bool:
        names = await self._copy_task_names()
        return names is not None and self._copy_terminal(job, *names)

    async def release_holds(self) -> list[str]:
        """Release the NAS reservation of failed jobs once OpenList confirms their copy reached a
        terminal state (see `_copy_terminal`)."""
        held = await anyio.to_thread.run_sync(
            lambda: [j for j in self._jobs.all() if j.get("backend") == "quark" and j.get("nas_hold")]
        )
        if not held:
            return []
        names = await self._copy_task_names()
        if names is None:
            return []
        released = [job["id"] for job in held if self._copy_terminal(job, *names)]
        for job_id in released:
            await self._update(job_id, nas_hold=False, note="OpenList copy confirmed finished; NAS reservation released")
        return released

    def _check_nas(self, root: str, total_bytes: int, exclude: str = "") -> dict[str, Any]:
        # Order matters: sample what in-flight jobs already wrote *before* reading free space. Bytes
        # written between the two samples then still count as outstanding (conservative), instead of
        # being missing from both numbers.
        outstanding = self._outstanding_bytes(exclude)
        fs = self._storage.free_space(root)
        reserve = max(self._s.min_free_bytes, int(fs["total_bytes"] * self._s.min_free_percent / 100))
        needed = int(total_bytes * 1.2) + reserve + outstanding
        if fs["free_bytes"] < needed:
            raise CapacityError(
                f"not enough NAS space on {root}: free {human_bytes(fs['free_bytes'])}, "
                f"needed {human_bytes(needed)} (share {human_bytes(total_bytes)} x1.2 + reserve "
                f"{human_bytes(reserve)} + other transfers in flight {human_bytes(outstanding)})"
            )
        return fs

    def _check_nas_locked(self, root: str, total_bytes: int, exclude: str = "") -> dict[str, Any]:
        with self._pool_lock:
            return self._check_nas(root, total_bytes, exclude)

    def ensure_enabled(self) -> None:
        """The M-865 Quark switch."""
        if not self._s.quark_transfer_enabled:
            raise DisabledError("未启用：夸克转存开关关着。Quark transfers are disabled (QUARK_TRANSFER_ENABLED=false)")

    _ensure_enabled = ensure_enabled

    def _openlist_staging(self, type: str) -> str:
        """OpenList's path of the folder that holds the job folders of this type."""
        if type != "game":
            return self._s.openlist_downloading_dir
        if not self._s.openlist_share_downloading_dir:
            raise DisabledError(
                "未启用：游戏转存还没配置好（OpenList 还不能写 share 的暂存目录），其他类型不受影响。Quark transfers of type game are not "
                "set up: OPENLIST_SHARE_DOWNLOADING_DIR is empty. Do not retry; tell the user"
            )
        return self._s.openlist_share_downloading_dir

    async def _make_staging(self, job: dict[str, Any]) -> None:
        """Let OpenList make the job folder on the NAS and see that it is where media-mcp looks for the files (M-1026): only
        then OPENLIST_SHARE_DOWNLOADING_DIR is the right folder, and nothing is copied to a wrong place. The job folder may be
        there from before, made when OpenList still pointed there; so what has to appear is a folder in it with a new name
        every time (M-1024 review R9). It is removed again."""
        where, probe = job["staging"]["openlist_dir"], f".check-{secrets.token_hex(8)}"
        await self._openlist.mkdir(where)
        await self._openlist.mkdir(posixpath.join(where, probe))
        root, path = _staged(job)
        limit, waited = min(COPY_SETTLE, self._s.copy_stall_timeout), 0.0
        while not await anyio.to_thread.run_sync(self._storage.exists, root, f"{path}/{probe}"):
            if waited >= limit:
                raise BackendError(
                    f"what OpenList makes in {where} did not appear on the NAS in {root}/{path}: OPENLIST_SHARE_DOWNLOADING_DIR "
                    f"must be {posixpath.dirname(f'{root}/{path}')} as served by OpenList. Nothing was copied")
            await self._sleep(self._s.copy_poll_interval)
            waited += self._s.copy_poll_interval
        try:
            await anyio.to_thread.run_sync(self._storage.remove_empty_dir, root, path, probe)
        except (MediaMCPError, OSError) as exc:  # an empty folder: it counts nowhere and goes with the job folder
            log.warning("%s/%s/%s stays (%s)", root, path, probe, type(exc).__name__)

    # ---- a share that was saved but never copied (M-1024) ----

    @staticmethod
    def _deleted_for_good(job: dict[str, Any]) -> bool:
        """Our own delete of the job's folder finished, and what the job saved went with it: every byte of the share, or
        nothing had been saved for certain (`nothing_saved`, recorded by `_agent_check`). An empty folder alone does not
        show that: what a save without an answer brought may have been moved away since (review R5), as may the rest of a
        folder that held only a part."""
        state = job.get("quark_cleanup") or {}
        return state.get("status") == "done" and (
            int(state.get("bytes") or 0) >= int(job.get("total_bytes") or 0) or state.get("nothing_saved") is True)

    @classmethod
    def _may_be_saved(cls, job: dict[str, Any]) -> bool:
        """The job made its Quark folder and may have saved into it, and OpenList was never asked to copy it: its files
        may still be in the drive and nowhere else."""
        q = job.get("quark") or {}
        return (job.get("backend") == "quark" and not job.get("copy_started") and bool(q.get("folder_fid"))
                and not cls._deleted_for_good(job))

    @classmethod
    def _left_in_drive(cls, job: dict[str, Any]) -> bool:
        """A failed job whose share must not simply be saved again: its files may still be in the drive and either never
        got to the NAS or arrived there wrong (`copy_rejected`, review R3). Our own finished delete of the folder ends it."""
        return (job.get("status") == "failed"
                and (cls._may_be_saved(job)
                     or (job.get("backend") == "quark" and bool(job.get("copy_rejected"))
                         and not cls._deleted_for_good(job))))

    @staticmethod
    def _no_answer(job: dict[str, Any]) -> bool:
        """A save request of the job got neither an answer nor a task id to ask about."""
        q = job.get("quark") or {}
        request = (q.get("saving") or {}).get("open")
        return not q.get("save_tasks") and request is not None and not request.get("task_id")

    async def _drive_state(self, job: dict[str, Any]) -> tuple[str, str, str]:
        """(state, why, what now: ASK, WAIT or ""). What the Quark folder of such a job holds now, asked by the ids the job recorded
        (folders, save task), never by a name:
        - "complete": exactly the share's files, and as far as the job recorded how Quark listed them right after the
          save, these very entries (a file replaced by another one with the same name and size is not, review R3);
        - "none": certainly nothing of the share: the folder is there and empty, and the only save request was refused or
          its task failed;
        - "unclear" (with why): anything else -- moved, not found, a part, something else in it, a request without an
          answer. Then the share is neither copied nor saved again: the user has to look first. Not finding the folder is
          no proof (reviews R3, R4): a refused lookup may be any error, Quark has no known answer for "does not exist".
        The last value is about "unclear" only. WAIT: Quark is still at work. ASK: the user may have the share saved again all
        the same (Owner 2026-12-22), in two cases, both seen in this very look: the folder was moved or deleted; or it is there and empty and nobody can say
        what became of the save. A folder that holds a part of the files, or other ones, is neither, whatever the record of
        the save says (review R7).
        QuarkUnavailableError / QuarkLoginError are raised: nothing is known then."""
        q, want = job["quark"], expected_folders(job.get("manifest") or [])
        saving = q.get("saving") or {}
        try:
            folder = self._own_folder(job)
            save_dir = await self._quark.mkdir(posixpath.dirname(folder))
            listed = job["id"] in {e["name"] for e in await self._quark.list_folder(save_dir)}
            try:
                info = await self._quark.folder_info(q["folder_fid"])
            except QuarkRefusedError as exc:
                return "unclear", (f"Quark {'lists' if listed else 'does not list'} {folder} and refuses to look it up by the id "
                                   f"the job recorded; it may have been moved or deleted ({_clean(str(exc))})"), "" if listed else ASK
            if info["path"] != folder or not info["is_dir"]:
                return "unclear", f"the folder made as {folder} is now {info['path']}", ASK
            if not listed:
                return "unclear", f"Quark still knows {folder}, but does not list it in its place (it may be in the recycle bin)", ASK
            if (job.get("quark_cleanup") or {}).get("status") in ("deleting", "unknown"):
                return "unclear", f"a delete of {folder} was sent and its result is not known (quark_cleanup_retry(job_id) asks Quark)", WAIT
            if isinstance(q.get("saved_listing"), dict):
                await self._confirm_drive(job)  # KeepFolder says what is different
                return "complete", "", ""
            if q.get("saved_listing_refuted") or saving.get("refuted"):
                return "unclear", (f"right after the save {folder} was seen not to hold exactly the share's files "
                                   f"({q.get('saved_listing_error') or 'no details recorded'})"), ""
            fids = q.get("folder_fids") or saving.get("fids") or {"": q["folder_fid"]}
            seen = saving.get("listed") or {}
            problems, held = [], 0
            for rel in sorted(want):
                where = posixpath.join(folder, rel) if rel else folder
                if rel not in fids:
                    problems.append(f"{where}: not made, or not recorded")
                    continue
                info = await self._quark.folder_info(fids[rel])
                if info["path"] != where or not info["is_dir"]:
                    return "unclear", f"the folder made as {where} is now {info['path']}", ""
                entries = await self._quark.list_folder(fids[rel])
                held += sum(1 for e in entries if not e["is_dir"] or e["name"] not in want[rel]["dirs"])
                why = _content_mismatch(entries, want[rel])
                if why:
                    problems.append(f"{where} {why}")
                elif rel in seen and (sorted(map(_identity, seen[rel]))
                                      != sorted(_identity(e) for e in entries if not e["is_dir"])):
                    problems.append(f"{where} holds files that are not the ones saved (replaced or changed since)")
            if not problems:
                return "complete", "", ""
            if held:
                return "unclear", "; ".join(problems[:3]), ""
            return await self._nothing_saved(folder, q, saving)
        except (QuarkUnavailableError, QuarkLoginError):
            raise
        except MediaMCPError as exc:
            return "unclear", _clean(str(exc)), ""

    @classmethod
    def _cleanup_settles(cls, job: dict[str, Any]) -> bool:
        """Can deleting the job's folder still show that nothing of the share is left? Not once it was deleted without
        showing that, and not while a save request has neither an answer nor a task to ask about."""
        return (job.get("quark_cleanup") or {}).get("status") != "done" and not cls._no_answer(job)

    async def _nothing_saved(self, folder: str, q: dict[str, Any], saving: dict[str, Any]) -> tuple[str, str, str]:
        """An empty job folder: is it certain that nothing was, or still will be, saved into it? Our own timeout does not end
        a task on Quark's side: only a known refusal of the request or the task's own result does (review R3)."""
        if q.get("save_tasks") or saving.get("done") or "open" not in saving:
            return "unclear", f"{folder} is empty, although the share was saved into it or that was not recorded", ""
        request = saving["open"]
        if request is None:
            return "none", f"{folder} is empty and Quark accepted no save into it", ""
        if not request.get("task_id"):
            return "unclear", f"{folder} is empty, but a save request got no answer and may still be carried out", ASK
        try:
            state = await self._quark.task_state(request["task_id"], "save task")
        except (QuarkUnavailableError, QuarkLoginError):
            raise
        except MediaMCPError as exc:
            return "unclear", f"{folder} is empty and Quark does not say what became of the save ({_clean(str(exc))})", ASK
        if state == "failed":
            return "none", f"{folder} is empty and Quark says that the save failed", ""
        return "unclear", (f"{folder} is empty, but Quark says that the save "
                           + ("is still running" if state == "running" else "was carried out")), WAIT if state == "running" else ""

    @staticmethod
    def _confirmed(q: dict[str, Any]) -> dict[str, Any]:
        """The job's `quark` once Quark showed all its files although the end of the save was never recorded (stopped or
        failed in between). There is no record of what was listed right after the save, so the automatic cleanup keeps
        the folder; the agent's own one checks every file against the NAS."""
        if q.get("save_tasks"):
            return q
        fids = (q.get("saving") or {}).get("fids") or {"": q["folder_fid"]}
        return {**q, "folder_fids": fids,
                "save_tasks": [{"folder": "", "task_id": "", "files": None, "named_files": False, "confirmed_by_listing": True}],
                "saved_listing": None, "saved_fids": None, "saved_listing_error": STOPPED_BEFORE_RECORD,
                "saved_listing_refuted": bool((q.get("saving") or {}).get("refuted"))}

    def _earlier(self, ref: ShareRef, share_fids: list[str]) -> list[dict[str, Any]]:
        """Failed jobs that may have left files of this share in the drive (`_left_in_drive`), newest first: the same share
        with a common file (as guards.live_duplicate compares jobs in progress)."""
        wanted = set(share_fids)
        jobs = [j for j in self._jobs.all(("failed",))
                if self._left_in_drive(j) and j["quark"].get("pwd_id") == ref.pwd_id
                and (j.get("share_fids") is None or wanted & {str(f) for f in j["share_fids"]})]
        return sorted(jobs, key=lambda j: str(j.get("created_at")), reverse=True)

    async def _earlier_save(self, ref: ShareRef, walk: dict[str, Any], share_fids: list[str],
                            give_up: list[str], seconds: float) -> tuple[str, dict[str, Any], list[str]]:
        """(id of the failed job to go on with or "", all jobs looked at as they were, those the user decided about).
        ConflictError when files of this share are, or may be, in the drive and that job cannot simply go on: they are not saved a second
        time (review R2). `give_up`: ids of the jobs in whose place the user wants the share saved again all the same; it
        takes every job that is in the way, and only in the two cases `_drive_state` names. Nothing about it is kept for a
        later call."""
        jobs = await anyio.to_thread.run_sync(self._earlier, ref, share_fids)
        ids = {j["id"] for j in jobs}
        unknown = [i for i in give_up if i not in ids]
        if unknown:
            raise ConflictError(f"give_up_job_id: job {', '.join(unknown)} does not keep this share from being saved; call "
                                "this without it")
        blocked: list[tuple[str, str, str]] = []  # job id, what is the matter, what now
        looked_at = {j["id"]: self._left_as(j) for j in jobs}
        until = anyio.current_time() + seconds
        for job in jobs:
            state, why, now = "late", "looking at that folder takes too long for one call", WAIT
            with anyio.move_on_after(max(0.0, until - anyio.current_time())):
                state, why, now = await self._drive_state(job)
            same = (bool(walk.get("fingerprint")) and job.get("share_fingerprint") == walk["fingerprint"]
                    and job["quark"].get("pdir_fid") == ref.pdir_fid)
            # not looked at in time: going on is safe, `_copy_checked` looks first, in the background, and saves nothing; until
            # then nothing on the job says that the save was complete (review R7)
            if state in ("complete", "late") and same and self._may_be_saved(job):
                return job["id"], looked_at, []
            if state != "none":
                blocked.append((job["id"], self._in_the_way(job, state, why, now), now))
        if all(now == ASK and job_id in give_up for job_id, _, now in blocked):
            return "", looked_at, [job_id for job_id, _, _ in blocked]
        # what the user cannot decide comes first: agreeing to the others would not help
        text = " | ".join(what for _, what, _ in sorted(blocked, key=lambda b: b[2] == ASK)[:3])
        if all(now == ASK for _, _, now in blocked):
            text += (". Ask the user first: tell them what is known about the old folder and that there may then be a second copy in "
                     "the Quark drive (网盘里可能多出一份，要自己在夸克 App 里删). Only when they clearly said to save it again: call "
                     f"this with give_up_job_id=\"{','.join(job_id for job_id, _, _ in blocked)}\" (for this one call; the old "
                     "folder is left as it is). Otherwise use another source")
        elif give_up:
            text += ". give_up_job_id is not for this case"
        raise ConflictError(f"Not saving this share a second time: {text}")

    @classmethod
    def _in_the_way(cls, job: dict[str, Any], state: str, why: str, now: str) -> str:
        """Why a failed job keeps its share from being saved again, and what can be done about it. Never to delete the folder
        by hand: it may hold the only copy there is (review R8)."""
        job_id, folder = job["id"], job["quark"].get("drive_dir")
        if job.get("copy_rejected"):
            what = (f"job {job_id} was copied to the NAS, but not with exactly the share's files, and its Quark folder {folder} "
                    f"{'still holds them' if state == 'complete' else 'may still hold them: ' + why}. Try "
                    "quark_transfer_recheck(job_id) first; if that is refused tell the user why")
        elif state == "complete":
            what = (f"job {job_id} failed before the copy to the NAS and its Quark folder {folder} still holds files of this "
                    "share (from another link or selection, or an older state of it)")
        else:
            what = f"job {job_id} failed before the copy to the NAS and its Quark folder {folder} may hold files of this share: {why}"
            if now != WAIT:
                what += (". Tell the user to look at that folder in the Quark App; once it holds exactly the files that were "
                         "saved, in its place, calling this again goes on with that job")
        if now == ASK:
            return what
        if now == WAIT:
            return what + ". Wait and call this again later"
        if state != "complete":
            what += (". Until then use another source. Do not suggest deleting the folder: it may hold the only copy of files "
                     "that are not on the NAS")
        if cls._cleanup_settles(job):
            what += (". The share is saved anew after quark_drive_cleanup(job_id) deleted that folder with everything that was "
                     "saved, which it does when the folder is shown to be only this job's")
        return what

    def _note_saved_again(self, job: dict[str, Any]) -> None:
        """Audit log and a mark on each old job for a share the user had saved again. The new job's own `saved_again` is the
        record of it; this follows from it, only once that job is written, and can be repeated: `resume` does so when
        media-mcp stopped in between (review R8) or the audit log could not be written (`audited` false, review R9)."""
        again = job.get("saved_again") or {}
        for old_id in again.get("instead_of") or []:
            try:
                marks = self._jobs.get(old_id).get("saved_again_as") or []
            except NotFoundError:
                continue
            mark = next((m for m in marks if m.get("job_id") == job["id"]), None)
            if mark is not None and (mark.get("audited") or self._audit is None):
                continue
            audited = self._audit is not None and self._audit.record(
                event="quark_saved_again", caller=again.get("by", ""), job_id=job["id"], instead_of=old_id,
                decided_at=again.get("at"))
            if mark is not None:  # only the audit log was missing
                if audited:
                    self._jobs.update(old_id, saved_again_as=[{**m, "audited": True} if m is mark else m for m in marks])
                continue
            self._jobs.update(
                old_id, saved_again_as=[*marks, {"job_id": job["id"], "at": again.get("at"), "by": again.get("by", ""),
                                                 "audited": audited}],
                note=f"the user had the share saved again as job {job['id']} (by {again.get('by') or 'unknown'}); this job's Quark "
                     "folder is left as it is")

    def _mark_saved_again(self) -> None:
        for job in self._jobs.all():
            if job.get("saved_again"):
                self._note_saved_again(job)

    @staticmethod
    def _left_as(job: dict[str, Any]) -> tuple[Any, ...]:
        """What a decision about an earlier job rests on; when it changed until the new job is written, look again."""
        return job.get("quark"), job.get("quark_cleanup"), job.get("copy_rejected")

    async def _copy_checked(self, job_id: str, keep: str = "") -> dict[str, Any]:
        """`_copy_saved` for a job that was interrupted after its Quark folder was made: only once Quark shows that the
        folder holds exactly the share's files (review R2: something may have been renamed, added or not saved meanwhile).
        Looks for up to `openlist_show_timeout`: a save task may still be finishing."""
        limit, began = self._s.openlist_show_timeout, self._clock()
        while True:
            job = await anyio.to_thread.run_sync(self._jobs.get, job_id)
            try:
                state, why, _ = await self._drive_state(job)
            except QuarkUnavailableError as exc:
                state, why = "unclear", _clean(str(exc))
            if state == "complete":
                break
            if state == "none":
                raise BackendError(f"nothing of the share is saved in Quark ({why}) and nothing was copied to the NAS; "
                                   "transfer it again")
            waited = self._clock() - began
            if waited >= limit - 0.001:
                raise BackendError(f"not copied to the NAS: the job's Quark folder does not show exactly the share's files "
                                   f"({why}). They may be saved in part or changed: look at the folder before transferring "
                                   "the share again")
            await self._sleep(min(self._s.copy_poll_interval, limit - waited))
        await self._update(job_id, quark=self._confirmed(job["quark"]),
                           note=f"Quark {job['quark']['drive_dir']} holds exactly the share's files; going on with the copy")
        return await self._copy_saved(job_id, keep)

    async def _read_selection(self, ref: ShareRef, select: list[str]) -> dict[str, Any]:
        """The files to save, read completely within one tool call; else refused (M-1025)."""
        with anyio.move_on_after(self._s.quark_check_timeout):
            return await self._quark.share_walk(ref, await self._quark.share_token(ref), select=select)
        raise MediaMCPError(
            f"Quark: the {'selected part of the ' if select else ''}share cannot be checked completely within "
            f"{int(self._s.quark_check_timeout)}s (too many folders); nothing was saved. Save a smaller part: look at the "
            "folders with quark_share_info, then pass folder_id / select")

    async def start(self, share_url: str, type: str, *, passcode: str = "", caller: str = "",
                    candidate: dict[str, Any] | None = None, folder_id: str = "", select: list[str] | None = None,
                    give_up: str = "", watch: CallerWatch | None = None, season: int | None = None) -> dict[str, Any]:
        """Preflight + create the job. Raises (and creates nothing) when the transfer is refused. `watch` = the tool call,
        which this accepts right before the job is written: not when it is late or its caller gone by then. When a failed job
        already saved these files into the drive, that job is queued again instead (`continued` on it, M-1024). `give_up`: ids (comma separated) of earlier jobs the user decided about,
        see `_earlier_save`. The effective passcode is remembered in memory for `run`. `candidate` =
        the search candidate; `folder_id` / `select`: only that part of the share (M-1025); `season`: of files that state none (M-1084)."""
        self._ensure_enabled()
        if type not in SUPPORTED_TYPES:
            raise MediaMCPError(f"Quark transfer supports type {', '.join(SUPPORTED_TYPES)}")
        season = check_season(season)
        if season is not None and type not in ("tv", "anime"):
            raise MediaMCPError("season only applies to tv / anime")
        openlist_staging = self._openlist_staging(type)  # before anything is asked
        ref = parse_share_url(share_url, passcode, folder_id)
        if type == "game" and ref.pdir_fid == "0" and not parse_select(select):
            raise MediaMCPError(
                "type game: say which games to save, nothing was started. Pass select = the paths of the games the user named "
                "(as quark_share_info shows them), or folder_id = the folder of one game; a whole share is never saved by "
                "default, it may be a collection. If the user has not said which, show them the folders and ask")
        job = await self._check_and_create(ref, parse_select(select), type, caller, candidate, watch or CallerWatch(),
                                           openlist_staging, [i.strip() for i in give_up.split(",") if i.strip()], season)
        self._passcodes[job["id"]] = ref.passcode
        return job

    async def _check_and_create(self, ref: ShareRef, chosen: list[str], type: str, caller: str,
                                candidate: dict[str, Any] | None, watch: CallerWatch,
                                openlist_staging: str, give_up: list[str], season: int | None) -> dict[str, Any]:
        """The preflight behind `start`: read the selection, check it, write the job. Everything before the job is
        written may be cancelled (`watch`)."""
        walk = await self._read_selection(ref, chosen)
        if walk["file_count"] == 0:
            raise QuarkShareError(f"Quark: the {'selected part of the ' if chosen else ''}share contains no files")
        executables = executable_files(walk.get("files") or [])
        if executables:
            raise MediaMCPError(executable_refusal(executables, "分享"))
        await anyio.to_thread.run_sync(self.quota.check, caller)  # early; again under the pool lock
        manifest = manifest_of(walk)
        root, folder = STAGING[type]
        extra: dict[str, Any] = {}
        if type == "game":
            start = walk.get("start") or []
            if any("/" in n or "\\" in n or n in (".", "..") for n in start):
                raise QuarkShareError(f"Quark: the chosen folder is below a folder with an unusable name ({start!r})")
            base = "/".join(start)
            checked, games = await anyio.to_thread.run_sync(
                lambda: check_games(
                    manifest, watch.read(lambda s: game_library(self._storage, s), self._s.games_check_timeout), base))
            extra = {"target": {"games": checked, "base": base}, "games": games}
        else:
            archives = archive_summary(manifest)  # of a game they are not unpacked
            if archives:
                extra = {"archives": archives}
        # the share files this job saves: the duplicate key (a sub-folder of a saved folder collides)
        share_fids = sorted({str(f["fid"]) for d in walk.get("dirs") or [] for f in d["files"]})
        saved_id, looked_at, given_up = await self._earlier_save(
            ref, walk, share_fids, give_up, min(EARLIER_CHECK, max(0.0, watch.left() - LAST_STEPS)))

        def staging(job_id: str) -> dict[str, Any]:
            return {"root": root, "local_path": posixpath.join(folder, job_id),
                    "openlist_dir": posixpath.join(openlist_staging, job_id)}

        def create() -> dict[str, Any]:
            with self._pool_lock:  # check + create atomically against downloads too
                return _create()

        def _create() -> dict[str, Any]:
            self.quota.check(caller)
            self._check_nas(root, walk["total_bytes"])
            dup = live_duplicate(self._jobs, share=(ref.pwd_id, ref.pdir_fid), share_fids=share_fids)
            if dup:
                raise ConflictError(duplicate_refusal(dup, "分享"))
            earlier = {j["id"]: j for j in self._earlier(ref, share_fids)}
            if (any(looked_at.get(i) != self._left_as(j) for i, j in earlier.items())
                    or any(i not in earlier for i in (*given_up, *([saved_id] if saved_id else [])))):
                raise ConflictError("another transfer of this share changed meanwhile; nothing was started, try again")
            before = earlier.get(saved_id) or {}
            said = season_given(before).get("season")
            if season is not None and said not in (None, season):
                raise ConflictError(
                    f"job {saved_id} saved these files already, for season {said}; to go on with it does not make them season {season}. Nothing was "
                    f"started. Call this again without season to go on. If {said} was wrong, pass season={season} to media_organize later; "
                    "media_replace asks the user about such episodes")
            job_id = saved_id or new_job_id()
            result, titles = _result_record(candidate, walk.get("start") or [], before) if candidate else (None, [])
            about = {**({"season": season} if season is not None else {}), **({"titles": titles} if titles else {})}
            watch.commit(job_id)  # after every wait (pool lock, NAS): only in time, and for a caller that is still there
            if saved_id:
                return self._queue_again(
                    saved_id, status="queued", error="", type=type,
                    continued=int(before.get("continued") or 0) + 1,
                    note=f"transferred again by {caller or 'unknown'}: the files are still in the job's Quark folder, only "
                         "the copy to the NAS is left (once the folder was checked); nothing is saved again",
                    # the type may be another one this time: with it go the staging folder (nothing was copied yet) and what
                    # was found out about games / archives
                    staging=staging(saved_id), **{"target": None, "games": None, "archives": None, **extra},
                    **({"quark": {**before["quark"], **about}} if about else {}),
                    **({"candidate": result} if result else {}))
            # one write with everything on it: there is a complete job or none, never a queued one that nobody runs (review R8)
            fields: dict[str, Any] = dict(
                **({"candidate": result} if result else {}),
                **extra,
                # the user's decision: a record only, it lets no later call pass
                **({"saved_again": {"instead_of": given_up, "at": _now(), "by": caller}} if given_up else {}),
                backend="quark",
                quark={
                    "pwd_id": ref.pwd_id,
                    "pdir_fid": ref.pdir_fid,
                    **({"select": chosen} if chosen else {}),
                    **({"share_path": walk["start"]} if walk.get("start") else {}),
                    **about,
                    "has_passcode": bool(ref.passcode),
                    "drive_dir": posixpath.join(self._s.quark_save_dir, job_id),
                    "openlist_dir": posixpath.join(self._s.quark_openlist_save_dir, job_id),
                },
                staging=staging(job_id),
                file_count=walk["file_count"],
                total_bytes=walk["total_bytes"],
                manifest=manifest,
                share_fingerprint=walk.get("fingerprint", ""),
                share_fids=share_fids,
            )
            note = (f"saved again on the user's word although job {', '.join(given_up)} may have left it in the drive; "
                    if given_up else "") + (
                f"share checked: {walk['file_count']} file(s), {human_bytes(walk['total_bytes'])}"
                + (f"; only the {len(chosen)} selected: {', '.join(chosen)[:300]}" if chosen else ""))
            job = self._jobs.create(type=type, source=ref.public_url, caller=caller, job_id=job_id, extra=fields, note=note)
            try:
                self._note_saved_again(job)
            except Exception:  # the job is accepted and says it itself; `resume` makes up for the rest
                log.exception("job %s: the jobs it was saved instead of could not be marked", job_id)
            return job

        # check + create under one lock so concurrent preflights cannot spend the same free space
        await self.release_holds()
        async with self._capacity_lock:
            return await anyio.to_thread.run_sync(create)

    def _queue_again(self, job_id: str, **fields: Any) -> dict[str, Any]:
        try:
            return self._jobs.update(job_id, **fields)
        except OSError as exc:
            raise BackendError(f"job {job_id} could not be queued again, the NAS did not take the record ({type(exc).__name__}); "
                               "nothing was started") from exc

    async def submit(self, share_url: str, type: str, *, passcode: str = "", caller: str = "",
                     candidate: dict[str, Any] | None = None, folder_id: str = "", select: list[str] | None = None,
                     give_up: str = "", watch: CallerWatch | None = None, season: int | None = None) -> dict[str, Any]:
        """`start`, then `run` in the background. Returns the queued job."""
        job = await self.start(share_url, type, passcode=passcode, caller=caller, candidate=candidate,
                               folder_id=folder_id, select=select, give_up=give_up, watch=watch, season=season)
        self._spawn(self.run(job["id"]))
        return job

    async def run(self, job_id: str, passcode: str | None = None) -> dict[str, Any]:
        """Execute a started job to `downloaded` or `failed`. Never raises for transfer errors.
        `passcode` defaults to the one remembered by `start`."""
        remembered = self._passcodes.pop(job_id, "")

        async def work() -> dict[str, Any]:
            # the whole job on one Owner authorization: a new one meanwhile (maybe another account) stops it
            async with self._quark.pinned() as auth_id:
                return await self._run(job_id, remembered if passcode is None else passcode, auth_id)

        return await self._settle(job_id, work())

    async def _settle(self, job_id: str, work: Awaitable[dict[str, Any]]) -> dict[str, Any]:
        """The outcome of a transfer's work: its job, or the job marked failed with the reason."""
        try:
            return await work
        except MediaMCPError as exc:
            message = str(exc)
        except Exception as exc:  # keep the job record truthful even on a bug
            log.exception("quark transfer %s crashed", job_id)
            message = f"internal error ({type(exc).__name__})"
        return await self._fail(job_id, message)

    async def _fail(self, job_id: str, message: str) -> dict[str, Any]:
        """Mark failed. Once OpenList has accepted the copy, keep the NAS reservation (`nas_hold`)
        unless OpenList confirms that no copy task of this job is still running. The audit log gets what the
        decision rests on (event job_failed, M-1017)."""
        job = await anyio.to_thread.run_sync(self._jobs.get, job_id)
        hold = bool(job.get("copy_started")) and not await self._copy_stopped(job)
        note = message
        if hold:
            note += (
                "; OpenList may still be copying: the NAS reservation is kept until OpenList confirms "
                "the copy finished (checked on every new transfer)"
            )
            if job.get("copy_submit_unknown"):
                note += (
                    "; the copy request had no answer, so the reservation also stays if OpenList never "
                    "shows its tasks: an operator releases it after checking OpenList"
                )
        if job.get("copy_started"):
            note += ("; should the files arrive completely after all, quark_transfer_recheck(job_id) checks them and takes "
                     "the job back, without transferring the share again")
        failed = await self._update(job_id, status="failed", note=note, error=message, nas_hold=hold)
        if self._audit is not None:
            fields: dict[str, Any] = {"event": "job_failed", "job_id": job_id, "caller": job.get("caller", ""),
                                      "reason": message}
            if job.get("copy_started"):
                fields.update(step="copy to the NAS", progress=job.get("progress") or {}, nas_hold=hold,
                              file_count=job.get("file_count"), total_bytes=job.get("total_bytes"),
                              stall_timeout_seconds=int(self._s.copy_stall_timeout))
            await anyio.to_thread.run_sync(lambda: self._audit.write(**fields))
        return failed

    async def _update(self, job_id: str, **kwargs: Any) -> dict[str, Any]:
        return await anyio.to_thread.run_sync(lambda: self._jobs.update(job_id, **kwargs))

    async def _run(self, job_id: str, passcode: str, auth_id: str) -> dict[str, Any]:
        job = await anyio.to_thread.run_sync(self._jobs.get, job_id)
        if job.get("backend") != "quark" or job.get("status") != "queued":
            raise MediaMCPError(f"job {job_id} is not a queued Quark transfer")
        # which authorization the job runs on: a restarted media-mcp deletes the drive copy only on the same one
        q, staging = {**job["quark"], "auth_id": auth_id}, job["staging"]
        if self._may_be_saved(job):  # transferred again after it failed between the save and the copy
            await self._update(job_id, status="downloading", quark=q, note=f"already saved into Quark {q['drive_dir']}")
            return await self._copy_checked(job_id)
        ref = ShareRef(pwd_id=q["pwd_id"], passcode=passcode, pdir_fid=q["pdir_fid"])
        await self._update(job_id, status="downloading", quark=q, note=f"saving the share into Quark {q['drive_dir']}")

        # 1. Quark: share -> dedicated folder <save_dir>/<job_id> (must be new: never merge or overwrite).
        # The folder must be *confirmed* missing by a complete OpenList listing; any lookup error stops the
        # job before the first write.
        self._ensure_enabled()
        stoken = await self._quark.share_token(ref)
        # walk the share again: what is saved must be exactly what preflight checked (M-917 review R1)
        walk = await self._quark.share_walk(ref, stoken, select=q.get("select"))
        executables = executable_files(walk.get("files") or [])
        if executables:
            raise MediaMCPError(executable_refusal(executables, "分享"))
        checked = job.get("share_fingerprint")
        if checked and walk.get("fingerprint") != checked:
            raise QuarkShareError(
                f"Quark: the share changed after it was checked (now {walk['file_count']} file(s), "
                f"{human_bytes(walk['total_bytes'])}); nothing saved, check it again"
            )
        # NAS space before anything is written to the drive (a later failure cannot take the save back)
        await self.release_holds()
        async with self._capacity_lock:
            await anyio.to_thread.run_sync(self._check_nas_locked, staging["root"], int(job["total_bytes"]), job_id)
        if job["type"] == "game":
            await self._make_staging(job)
        # the API's mkdir reuses an existing folder and it cannot list the drive: check through OpenList that
        # the job folder is new, then that the folder just made is the one OpenList serves (M-936)
        mirror = posixpath.dirname(q["openlist_dir"])
        save_fid = await self._quark.mkdir(posixpath.dirname(q["drive_dir"]))
        if job_id in await self._openlist_names(mirror):
            raise MediaMCPError(f"Quark folder {q['drive_dir']} already exists; refusing to save into it")
        # M-1003 review R2 #1: Quark's own listing too (OpenList may serve a stale one), so the fid `dir` returns
        # below is certainly a folder it made now and not one that was there already
        if any(e["name"] == job_id for e in await self._quark.list_folder(save_fid)):
            raise MediaMCPError(f"Quark folder {q['drive_dir']} already exists; refusing to save into it")
        folder_fid = await self._quark.mkdir(q["drive_dir"])
        # M-1003: the job made this folder (Quark listed none of that name just before): recorded at once, so a job
        # that stops before `folder_fid` below can still prove the folder is its own (the agent's cleanup needs it)
        q = {**q, "made_fid": folder_fid}
        await self._update(job_id, quark=q)

        async def folder_shown() -> bool:
            return job_id in await self._openlist_names(mirror)

        missing = await self._shown(job_id, "the new Quark folder", folder_shown)
        if missing:
            raise BackendError(
                f"OpenList does not show the new Quark folder {q['drive_dir']} under {mirror} ({missing}). Nothing was "
                "saved (the empty job folder stays in the drive), so the share can be transferred again. If this happens "
                "every time: QUARK_OPENLIST_SAVE_DIR must be QUARK_SAVE_DIR of the authorized Quark account as served by "
                "OpenList"
            )
        # the folder this job made (confirmed new above): the only thing its cleanup may delete (M-994)
        q = {**q, "folder_fid": folder_fid}
        # `saving` until everything is saved (M-1024): which folders were made, the save request whose end is not known
        # (`open`: None, or its task id, "" while there is none), how many requests finished, and how Quark listed each
        # folder after its save. What an interrupted job left in the drive is judged by it (`_drive_state`).
        saving: dict[str, Any] = {"fids": {"": folder_fid}, "open": None, "done": 0, "listed": {}, "refuted": False}
        await self._update(job_id, quark={**q, "saving": saving})

        async def on_request(task_id: str) -> None:
            saving["open"] = {"task_id": task_id}
            await self._update(job_id, quark={**q, "saving": saving})

        # exactly the files checked above: their own ids, from their own folder (pdir_fid), into the same
        # relative folder; a folder id would let Quark save whatever the folder holds by then
        # Every folder of the saved tree is made explicitly, parents first, so the plain fid of each is known:
        # the cleanup (M-994) addresses them only by these fids (`quark.folder_fids`, relative path -> fid).
        folder_fids = {"": folder_fid}
        want = expected_folders(job.get("manifest") or [])
        saved_files: dict[str, list[dict[str, Any]]] = {}
        saved_fids: dict[str, dict[str, str]] = {}  # relative folder -> {file name: plain fid the save task named}
        save_tasks: list[dict[str, Any]] = []  # every save batch: folder, task id, file count, ids named or not
        snap: dict[str, Any] = {"error": "", "refuted": False}
        # per relative folder, not per share folder: two share folders with one path go into one (M-1025)
        folder_state: dict[str, tuple[dict[str, int], dict[str, dict[str, Any]], dict[str, str]]] = {}
        for folder in walk["dirs"]:
            if not folder["files"]:
                continue
            parts = folder["path"].split("/") if folder["path"] else []
            for i in range(1, len(parts) + 1):
                rel = "/".join(parts[:i])
                if rel not in folder_fids:
                    folder_fids[rel] = await self._quark.mkdir(posixpath.join(q["drive_dir"], rel))
            # M-994 review R3-R6: after each save batch, the folder is listed (exactly the files saved so far,
            # earlier ones unchanged). When the finished save task names the saved files by fid
            # (`save_as.save_as_top_fids`; not verified that the official API sends it), each is looked up too: it
            # must be one of this batch's files, in this folder, and the listed entry of that name must carry the
            # created_at / size Quark reports for that fid. Without them the batch listing alone is the record (the
            # residual risk of a same-name same-size swap before that listing is accepted, Owner 2026-12-21).
            rel, fid = folder["path"], folder_fids[folder["path"]]
            where = posixpath.join(q["drive_dir"], rel) if rel else q["drive_dir"]
            sent, known, tied = folder_state.setdefault(rel, ({}, {}, {}))

            async def after_batch(batch: list[dict[str, Any]], top_fids: list[str] | None, task_id: str,
                                  rel: str = rel, fid: str = fid, where: str = where, sent: dict[str, int] = sent,
                                  known: dict[str, dict[str, Any]] = known, tied: dict[str, str] = tied) -> None:
                sent.update({str(e["name"]): int(e["size"]) for e in batch})
                save_tasks.append({"folder": rel, "task_id": task_id, "files": len(batch),
                                   "named_files": top_fids is not None})
                saving.update(open=None, done=saving["done"] + 1)
                if snap["error"]:
                    return
                try:
                    files = await self._saved_files(fid, want.get(rel), rel, sent, known)
                    by_name = {e["name"]: e for e in files}
                    if top_fids is not None:
                        tied.update(await self._tie_files(top_fids, {str(e["name"]) for e in batch}, where, by_name))
                    known.clear()
                    known.update(by_name)
                except Exception as exc:
                    if not isinstance(exc, MediaMCPError):
                        log.exception("quark save listing %s crashed", job_id)
                    snap["error"] = _clean(_message(exc))
                    snap["refuted"] = saving["refuted"] = _refutes(exc)

            saving["fids"] = dict(folder_fids)
            try:
                await self._quark.save(ref, stoken, folder["files"], fid, pdir_fid=folder["pdir_fid"],
                                       after_batch=after_batch, on_request=on_request)
            except (QuarkQuotaError, QuarkShareError, QuarkLoginError):  # known refusals; any other error leaves it open
                if saving["open"] is not None and not saving["open"]["task_id"]:  # the request itself was refused
                    saving["open"] = None
                    await self._update(job_id, quark={**q, "saving": saving})
                raise
            if not snap["error"]:
                saved_files[rel] = sorted(known.values(), key=lambda e: e["name"])
                saved_fids[rel] = dict(tied)
                saving["listed"][rel] = saved_files[rel]
        snapshot_error = snap["error"]
        q = {**q, "folder_fids": folder_fids, "save_tasks": save_tasks}
        # all saved: from here on the job can go on after a restart. Until the record below is made, say why there is none
        # (a mismatch seen after a batch stays a mismatch for the cleanup).
        await self._update(job_id, quark={
            **q, "saving": saving, "saved_listing": None, "saved_fids": None, "saved_listing_refuted": bool(snap["refuted"]),
            "saved_listing_error": snapshot_error or STOPPED_BEFORE_RECORD})
        # what each folder holds once everything is saved (files as listed right after their own save, plus the
        # folders the transfer made), with Quark's created_at / updated_at / content_hash (M-994 review R2 / R3)
        q = {**q, **await self._drive_snapshot(job, folder_fids, saved_files, saved_fids, snapshot_error,
                                               bool(snap["refuted"]))}
        await self._update(job_id, quark=q, note=f"saved into Quark {q['drive_dir']}; copying to the NAS via OpenList")
        return await self._copy_saved(job_id)

    async def _copy_saved(self, job_id: str, keep: str = "") -> dict[str, Any]:
        """From a completely saved share to `downloaded`. Starts from the job record alone: a restarted media-mcp and a
        repeated transfer go on here after `_copy_checked` (M-1024). `keep`: see `_finish_copy`."""
        self._ensure_enabled()
        job = await anyio.to_thread.run_sync(self._jobs.get, job_id)
        staging, want = job["staging"], expected_folders(job.get("manifest") or [])
        # 2. OpenList: refresh its cache down to the job folder, then copy into downloading/<job_id>
        src = job["quark"]["openlist_dir"]
        save_dir = posixpath.dirname(src)
        # the names to copy; a job without a per-file list (from before M-994) takes what is listed, but never nothing
        expected = set(want[""]["files"]) | want[""]["dirs"]
        listing: dict[str, Any] = {"entries": [], "total": 0}

        def listed() -> set[str]:
            return {e["name"] for e in listing["entries"]}

        async def files_shown() -> bool:
            nonlocal listing
            for path in (posixpath.dirname(save_dir), save_dir, src):
                listing = await self._openlist.list(path, per_page=1000, refresh=True)
            return (bool(listed()) and expected <= listed()) or listing["total"] > len(listing["entries"])

        missing = await self._shown(job_id, "the saved files", files_shown)
        if missing:
            absent = sorted(expected - listed())
            raise BackendError(f"OpenList does not show all the saved files under {src}: missing {', '.join(absent[:3]) or 'all'} "
                               f"({missing}). Nothing was copied to the NAS. The saved files stay in the drive: "
                               "transferring the same share again goes on with them instead of saving them twice")
        if listing["total"] > len(listing["entries"]):
            raise BackendError(f"OpenList lists more than {len(listing['entries'])} entries under {src}; too many for one job")
        names = [e["name"] for e in listing["entries"] if not expected or e["name"] in expected]
        # re-check NAS space right before the copy, counting the other in-flight transfers
        await self.release_holds()
        async with self._capacity_lock:
            await anyio.to_thread.run_sync(self._check_nas_locked, staging["root"], int(job["total_bytes"]), job_id)
        dst = staging["openlist_dir"]
        if job["type"] == "game":  # checked before the save, but the job may go on much later, or was another type then
            await self._make_staging(job)
        else:
            await self._openlist.mkdir(dst)
        # from here on OpenList may be writing, even if the request below fails or times out
        await self._update(job_id, copy_started=True, copy_names=names, copy_submit_unknown=True)
        try:
            tasks = await self._openlist.copy(src, dst, names)
        except NoAnswerError:
            raise  # OpenList may still enqueue the copy later -> the outcome stays unknown
        except MediaMCPError:
            # OpenList answered (a refusal). It enqueues tasks before answering, so whatever it started
            # is already visible in its task lists: the normal "nothing unfinished" rule applies.
            await self._update(job_id, copy_submit_unknown=False)
            raise
        await self._update(job_id, copy_submit_unknown=False)
        await self._update(job_id, note=f"OpenList copy started: {len(names)} item(s), {len(tasks)} task(s)")

        return await self._finish_copy(job_id, keep)

    async def _go_on(self, job_id: str, step: Callable[..., Awaitable[dict[str, Any]]]) -> dict[str, Any]:
        """`step` (`_finish_copy` or `_copy_checked`) after a restart, on the authorization the job started with: copying
        and watching need none, but the automatic cleanup must not check and delete on another one (review R1 #3). A job that did not record it
        (started by an older version) keeps its drive copy; a retry or the agent may delete it."""
        auth_id = ((await anyio.to_thread.run_sync(self._jobs.get, job_id)).get("quark") or {}).get("auth_id")
        if not isinstance(auth_id, str) or not auth_id:
            return await step(job_id, keep="media-mcp restarted during the transfer and the job does not say "
                                           "which Quark authorization it started with")
        async with self._quark.pinned(auth_id):
            return await step(job_id)

    async def _finish_copy(self, job_id: str, keep: str = "") -> dict[str, Any]:
        """From a copy OpenList is making to `downloaded`: also where a restarted media-mcp goes on (`_go_on`),
        which is why it starts from the job record alone. `keep` = why the automatic cleanup must not run."""
        job = await anyio.to_thread.run_sync(self._jobs.get, job_id)
        staging = job["staging"]
        # 3. wait until the NAS holds exactly what the share announced
        stats = await self._wait_copy(job)
        # 4. M-994: file by file, before anything (organizing) can move the files away; the totals alone do not make it
        # `downloaded` (M-1024 review R2)
        try:
            cleanup = await self._check_copy(job)
        except BackendError:
            await self._update(job_id, copy_rejected=True)  # its share is not saved again by itself (`_left_in_drive`)
            raise
        if keep and cleanup["status"] == "pending":
            cleanup = {**cleanup, "status": "failed",
                       "reason": f"{keep}: nothing was sent, the Quark folder is kept (quark_cleanup_retry(job_id) checks again)"}
        with self._claims.hold(job_id, CLAIM):  # from before anyone can see the job `downloaded` (M-1021)
            done = await self._update(
                job_id,
                status="downloaded",
                note=f"copied to {staging['root']}/{staging['local_path']} ({stats['files']} file(s), {human_bytes(stats['bytes'])})",
                dest=staging["local_path"],
                progress={"files": stats["files"], "bytes": stats["bytes"]},
                quark_cleanup=cleanup,
            )
            # 5. delete the job's own Quark folder; nothing from here on fails the job (it is downloaded already)
            caller = str(done.get("caller") or "")
            try:
                if cleanup["status"] != "pending":
                    await self._record_cleanup(done, cleanup, trigger="auto", caller=caller)
                    return await anyio.to_thread.run_sync(self._jobs.get, job_id)
                return await self._cleanup(job_id, trigger="auto", caller=caller, allowed=("pending",))
            except Exception:
                log.exception("quark cleanup bookkeeping for %s failed; the job stays downloaded", job_id)
                return done

    # ---- Quark cleanup (M-994) ----

    async def _check_copy(self, job: dict[str, Any]) -> dict[str, Any]:
        """The cleanup state for a job whose copy just finished: pending (verified) or off; skipped for a job without a
        per-file list (from before M-994). BackendError when the NAS does not hold exactly the share's files, or they
        cannot be compared (tried a few times): then the job is not `downloaded`."""
        if not job.get("manifest"):
            return {"status": "skipped", "verified": False,
                    "reason": f"the Quark folder is kept: {manifest_mismatch(None, {})}"}
        for attempt in range(1, COMPARE_ATTEMPTS + 1):
            try:
                tree = await anyio.to_thread.run_sync(self._staged_tree, job)
                break
            except (MediaMCPError, OSError) as exc:
                if attempt == COMPARE_ATTEMPTS:
                    raise BackendError("the files on the NAS could not be compared with the share "
                                       f"({_clean(str(exc)) or type(exc).__name__})") from None
                await self._sleep(self._s.copy_poll_interval)
        why = manifest_mismatch(job["manifest"], tree)
        if why:
            raise BackendError(f"the NAS copy does not match the share file by file: {why}")
        if not self._s.quark_cleanup_enabled:
            return {"status": "off", "verified": True,
                    "reason": "QUARK_CLEANUP_ENABLED=false: the Quark folder is kept"}
        return {"status": "pending", "verified": True}

    def _staged_tree(self, job: dict[str, Any]) -> dict[str, Any]:
        """What the job's staging dir holds, to compare with the share. A folder that cannot be listed is an error: what
        is in it might not be the share's (M-1017 review R1 #1)."""
        return self._storage.tree(*_staged(job), strict=True)

    def _nas_still_complete(self, job: dict[str, Any]) -> None:
        """Before any cleanup (automatic or retry) deletes the drive copy, on the latest job record: the NAS must still hold every file of the share with its size
        -- in the staging dir while the job is downloaded, else where organize put it (organize_plan moves) or
        where it was left. Raises KeepFolder when a file is missing / of another size, MediaMCPError when it
        cannot be checked now (e.g. while organizing)."""
        manifest = job.get("manifest")
        if not isinstance(manifest, list) or not manifest:
            raise KeepFolder("the job has no per-file list of the share")
        status = job.get("status")
        if status == "downloaded":
            why = manifest_mismatch(manifest, _without_extracted(job, self._staged_tree(job)))
            if why:
                raise KeepFolder(f"the NAS copy is no longer complete: {why}")
            return
        if status not in ("organized", "ingesting", "done"):
            raise MediaMCPError(f"the job is {status}; the NAS copy cannot be checked now")
        problems = self._nas_problems(job, manifest, self._placement(job))
        if problems:
            raise KeepFolder(f"the NAS copy is no longer complete: {len(problems)} file(s), e.g. {'; '.join(problems[:3])}")

    @staticmethod
    def _placement(job: dict[str, Any]) -> dict[str, str]:
        """Where organize put the job's files: {staging path: library path} (below the job's storage root) from its
        organize plan; files not in it are still in the staging dir. Only for organized / ingesting / done jobs;
        MediaMCPError when the plan is not usable (the NAS copy cannot be checked then)."""
        plan = job.get("organize_plan") or {}
        if plan.get("root") != _staged(job)[0] or not isinstance(plan.get("moves"), list):
            raise MediaMCPError("the job has no usable organize plan; the NAS copy cannot be checked")
        return {str(m["from"]): str(m["to"]) for m in plan["moves"]}

    def _nas_problems(self, job: dict[str, Any], files: list[dict[str, Any]], placed: dict[str, str]) -> list[str]:
        """For each file of the transfer ({"path": relative to the job folder, "size"}): is the NAS holding it as a
        regular file of that size, in the staging dir or where organize put it (`placed`)? The problems, or [].
        A file media_staging_cleanup deleted (M-1047) is compared by the size it had right before, so the answer is the one it
        would have been then; the NAS must be readable all the same and still hold something this job organized."""
        root, spath = _staged(job)
        cleaned, relied = cleaned_files(job), False
        problems = []
        for f in files:
            staged = f"{spath}/{f['path']}"
            where = placed.get(staged, staged)
            size = self._storage.regular_file_size(root, where)
            if size is None and staged not in placed and f["path"] in cleaned and self._gone(root, staged):
                size, relied = cleaned[f["path"]], True
            if size != int(f["size"]):
                problems.append(f"{where}: " + ("missing" if size is None else f"{size} instead of {f['size']} bytes"))
        if relied and all(self._gone(root, to) for to in placed.values()):
            problems.append("none of the files this job put into the library is there any more")
        return problems

    def _gone(self, root: str, path: str) -> bool:
        """The NAS says that there is no such file; MediaMCPError when it cannot tell."""
        try:
            return self._storage.file_size(root, path) is None
        except OSError as exc:
            raise MediaMCPError(f"{root}/{path} on the NAS cannot be read now ({type(exc).__name__})") from None

    async def _saved_files(self, fid: str, want: dict[str, Any] | None, rel: str, sent: dict[str, int],
                           known: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
        """The files of one folder listed right after a save batch: exactly the files saved into it so far
        (`sent`: names, sizes; all of them the share's files of that folder), each with Quark's created_at, the ones
        listed after an earlier batch (`known`) unchanged; besides them only folders the transfer made. Else
        KeepFolder."""
        if want is None or any(want["files"].get(n) != s for n, s in sent.items()):
            raise KeepFolder(f"the folder {rel or '.'} does not match the share's file list")
        entries = await self._quark.list_folder(fid)
        files = [e for e in entries if not e["is_dir"]]
        why = _content_mismatch(files, {"files": sent, "dirs": set()})
        stray = sorted({e["name"] for e in entries if e["is_dir"]} - want["dirs"])
        if why or stray:
            raise KeepFolder(f"right after its save the Quark folder {rel or '.'} "
                             + (why or f"does not hold exactly this transfer's files; not from it: {', '.join(stray[:3])}"))
        if any(e.get("created_at") is None for e in files):
            raise Unproven("Quark lists the saved entries without created_at; they cannot be told apart later")
        changed = sorted(e["name"] for e in files if e["name"] in known and _identity(e) != _identity(known[e["name"]]))
        if changed:
            raise KeepFolder(f"a file in the Quark folder {rel or '.'} changed while the next save batch ran "
                             f"({', '.join(changed[:3])})")
        return sorted(files, key=lambda e: e["name"])

    async def _tie_files(self, top_fids: list[str], names: set[str], where: str,
                         listed: dict[str, dict[str, Any]]) -> dict[str, str]:
        """{file name: fid} for the files a save task named by fid (M-994 review R5): each fid, looked up with
        `file/info`, must be a file directly in the folder `where`, one of `names`, each name once, and the entry
        listed under that name must carry the created_at (and size / updated_at, when reported) Quark reports for
        that fid -- so a listed file with the same name and size but another origin is never taken for it. Else
        KeepFolder (an error of the lookup itself is raised as it is)."""
        tied: dict[str, str] = {}
        for f in top_fids:
            info = await self._quark.file_info(f)
            name = posixpath.basename(info["path"])
            if info["is_dir"] or posixpath.dirname(info["path"]) != where or name not in names or name in tied:
                raise KeepFolder(f"a file Quark's save task named is not one of the files saved into {where}")
            entry = listed.get(name)
            if (entry is None or info["created_at"] is None or entry.get("created_at") != info["created_at"]
                    or (info["size"] is not None and info["size"] != entry.get("size"))
                    or (info["updated_at"] is not None and entry.get("updated_at") is not None
                        and info["updated_at"] != entry["updated_at"])):
                raise KeepFolder(f"{where}/{name} in the folder is not the file Quark's save task saved")
            tied[name] = f
        if set(tied) != names:
            raise KeepFolder(f"Quark's save task did not name every file saved into {where}")
        return tied

    async def _drive_snapshot(self, job: dict[str, Any], folder_fids: dict[str, str],
                              saved_files: dict[str, list[dict[str, Any]]], saved_fids: dict[str, dict[str, str]],
                              snapshot_error: str, snapshot_refuted: bool = False) -> dict[str, Any]:
        """{"saved_listing": {relative folder: entries}} once everything is saved, when every folder shows exactly
        the transfer's files and folders, its files are the very ones listed right after their own save
        (`saved_files`, same created_at / updated_at / content_hash) and every entry carries Quark's created_at;
        else {"saved_listing": None, "saved_listing_error": why, "saved_listing_refuted": whether something was seen
        not to match (M-1003: then the agent's cleanup keeps the folder too) or the evidence was only missing}. Never
        fails the transfer (the cleanup keeps the folder without it)."""
        want = expected_folders(job.get("manifest") or [])
        try:
            if snapshot_error:
                raise KeepFolder(snapshot_error)
            if set(folder_fids) != set(want):
                raise KeepFolder("the folders made do not match the share")
            if set(saved_files) != {rel for rel in want if want[rel]["files"]} or any(
                    not set(saved_fids.get(rel, {})) <= set(want[rel]["files"]) for rel in want):
                raise KeepFolder("not every saved folder was listed right after its save")
            listing: dict[str, list[dict[str, Any]]] = {}
            for rel in sorted(want):
                entries = await self._quark.list_folder(folder_fids[rel])
                why = _content_mismatch(entries, want[rel])
                if why:
                    raise KeepFolder(f"after the save the Quark folder {rel or '.'} {why}")
                if any(e.get("created_at") is None for e in entries):
                    raise Unproven("Quark lists the saved entries without created_at; they cannot be told apart later")
                first = sorted(_identity(e) for e in saved_files.get(rel, []))
                if sorted(_identity(e) for e in entries if not e["is_dir"]) != first:
                    raise KeepFolder(f"a file in the Quark folder {rel or '.'} changed while the other folders were saved")
                listing[rel] = sorted(entries, key=lambda e: e["name"])
            return {"saved_listing": listing, "saved_fids": {rel: dict(saved_fids.get(rel, {})) for rel in want}}
        except Exception as exc:
            if not isinstance(exc, MediaMCPError):
                log.exception("quark drive snapshot %s crashed", job["id"])
            refuted = snapshot_refuted if snapshot_error else _refutes(exc)
            return {"saved_listing": None, "saved_fids": None, "saved_listing_error": _clean(_message(exc)),
                    "saved_listing_refuted": refuted}

    def _own_folder(self, job: dict[str, Any]) -> str:
        """The job's own Quark folder `<QUARK_SAVE_DIR>/<job_id>`, as the job record names it; KeepFolder when the
        record names anything else (checked before any request)."""
        folder = (job.get("quark") or {}).get("drive_dir")
        expected = posixpath.join(self._s.quark_save_dir, job["id"])
        if folder != expected or posixpath.dirname(expected) != self._s.quark_save_dir.rstrip("/"):
            raise KeepFolder(f"the job's Quark folder {folder!r} is not {expected!r} (QUARK_SAVE_DIR/<job_id>)")
        return expected

    async def _confirm_drive(self, job: dict[str, Any]) -> tuple[str, str]:
        """(job folder path, its plain fid), once the drive shows, by the fids recorded when the transfer made the
        folders, that each folder is still where the transfer made it (`file/info` full path; the job folder =
        `<QUARK_SAVE_DIR>/<job_id>`) and holds exactly the entries listed right after the save (`saved_listing`:
        name, size, folder or not, and Quark's created_at / updated_at / content_hash -- an entry replaced by another
        one with the same name and size differs there). KeepFolder when it does not; Quark / network errors are
        raised as they are (nothing is deleted then either)."""
        q = job.get("quark") or {}
        folder = self._own_folder(job)
        fids = q.get("folder_fids")
        want = expected_folders(job.get("manifest") or [])
        if (not isinstance(fids, dict) or set(fids) != set(want) or fids.get("") != q.get("folder_fid")
                or not all(isinstance(f, str) and PLAIN_FID_RE.match(f) for f in fids.values())):
            raise KeepFolder("the job has no recorded ids of the Quark folders it made")
        saved = q.get("saved_listing")
        files_of = q.get("saved_fids")
        if (not isinstance(saved, dict) or set(saved) != set(want) or not isinstance(files_of, dict)
                or set(files_of) != set(want)
                or any(not isinstance(files_of[r], dict) or not set(files_of[r]) <= set(want[r]["files"])
                       or not all(isinstance(f, str) and PLAIN_FID_RE.match(f) for f in files_of[r].values())
                       for r in want)):
            raise KeepFolder("there is no record of what the Quark folders held right after the save"
                             + (f" ({q['saved_listing_error']})" if q.get("saved_listing_error") else ""))
        for rel in sorted(want):
            fid = fids[rel]
            path = posixpath.join(folder, rel) if rel else folder
            info = await self._quark.folder_info(fid)
            if info["path"] != path or not info["is_dir"]:
                raise KeepFolder(f"the Quark folder made as {path} is now {info['path']}"
                                 + ("" if info["is_dir"] else " (not a folder)"))
            entries = await self._quark.list_folder(fid)
            why = _content_mismatch(entries, want[rel])
            if why:
                raise KeepFolder(f"the Quark folder {path} {why}")
            before = {e["name"]: _identity(e) for e in saved[rel]}
            changed = sorted(e["name"] for e in entries if before.get(e["name"]) != _identity(e))
            if changed:
                raise KeepFolder(f"the Quark folder {path} holds entries that are not the ones saved (replaced or changed "
                                 f"since the save: {', '.join(changed[:3])})")
            # and each file the save task named is still that one (its fid, looked up again)
            if files_of[rel]:
                by_name = {e["name"]: e for e in entries if not e["is_dir"]}
                if await self._tie_files(list(files_of[rel].values()), set(files_of[rel]), path, by_name) != files_of[rel]:
                    raise KeepFolder(f"the files in the Quark folder {path} are not the ones the save task named")
        return folder, fids[""]

    async def _check_before_delete(self, job: dict[str, Any]) -> dict[str, Any]:
        """The check of the automatic cleanup and its retry: the NAS holds the share file by file, the drive shows
        exactly what was saved (by the recorded fids and the record of the save), the NAS once more on the job record
        as it is then. {"folder", "fid", "bytes", "basis"}; KeepFolder / MediaMCPError when it must not be deleted."""
        await anyio.to_thread.run_sync(self._nas_still_complete, job)
        folder, fid = await self._confirm_drive(job)
        # the drive checks take a while (every folder, every page): the NAS once more, on the job record as it is
        # now, right before the request (M-994 review R3)
        job = await anyio.to_thread.run_sync(self._jobs.get, job["id"])
        await anyio.to_thread.run_sync(self._nas_still_complete, job)
        return {"folder": folder, "fid": fid, "bytes": sum(int(f["size"]) for f in job.get("manifest") or []),
                "basis": "the NAS copy and the record of the save match the folder file by file"}

    async def _cleanup(self, job_id: str, *, trigger: str, caller: str, caller_label: str = "",
                       allowed: tuple[str | None, ...] = CLEANUP_RETRYABLE,
                       check: Callable[[dict[str, Any]], Awaitable[dict[str, Any]]] | None = None,
                       report: dict[str, Any] | None = None) -> dict[str, Any]:
        """Delete the job's own Quark folder once. Never raises for Quark / network errors: the outcome is
        recorded on the job (`quark_cleanup`) and in the audit log, and the job is returned. Under the cleanup lock and
        on the latest job record it asks Quark about a delete already sent before anything else (and never sends
        another while that one may still be carried out), then runs `check` (default: the automatic cleanup's,
        only for a job whose NAS copy checked out; M-1003: the agent's own call passes `_agent_check`).
        `report["acted"]` says whether this call did anything (False: the latest record was not for it, e.g. another
        call finished the cleanup while this one waited for the lock)."""
        report = report if report is not None else {}
        report["acted"] = False
        # on one authorization from the check to the delete, whoever called (review R1 #3); never while the job's archives
        # are being unpacked (M-1021)
        with self._claims.hold(job_id, CLAIM):
            return await self._cleanup_claimed(job_id, trigger=trigger, caller=caller, caller_label=caller_label,
                                               allowed=allowed, check=check, report=report)

    async def _cleanup_claimed(self, job_id: str, *, trigger: str, caller: str, caller_label: str,
                               allowed: tuple[str | None, ...],
                               check: Callable[[dict[str, Any]], Awaitable[dict[str, Any]]] | None,
                               report: dict[str, Any]) -> dict[str, Any]:
        async with self._cleanup_lock, self._quark.one_authorization():
            job = await anyio.to_thread.run_sync(self._jobs.get, job_id)
            state = dict(job.get("quark_cleanup") or {})
            if (job.get("backend") != "quark" or state.get("status") not in allowed
                    or (check is None and not state.get("verified"))):
                return job
            report["acted"] = True
            check = check or self._check_before_delete
            state["attempts"] = int(state.get("attempts") or 0) + 1
            folder = (job.get("quark") or {}).get("drive_dir", "")
            # an earlier attempt may have sent a delete whose result is not known: never report "kept" then
            maybe_sent = state.get("status") in ("deleting", "unknown") or bool(state.get("failed_task_id"))

            async def finish(status: str, note: str, reason: str = "", **extra: Any) -> dict[str, Any]:
                state.update(status=status, trigger=trigger, **extra)
                if reason:
                    state["reason"] = _clean(reason)
                else:
                    state.pop("reason", None)
                done = await self._update(job_id, quark_cleanup=state, note=note + (f": {state['reason']}" if reason else ""))
                await self._record_cleanup(done, state, trigger=trigger, caller=caller, caller_label=caller_label)
                return done

            # 1. a delete Quark may have accepted: its own result decides, never a second request while unknown
            task_id = state.get("task_id")
            if not task_id and state.get("status") in ("deleting", "unknown"):
                # sent before, outcome unknown and no task to ask (no answer, or none in it): it may still be queued.
                # Never send another; only say whether the folder is still there.
                # Only a read-only hint: the NAS copy and the folder's content are not checked on this path, so
                # seeing the folder is no reason to delete it by hand (M-994 review R3).
                return await finish("unknown", "Quark cleanup result still unknown; not sending another delete",
                                    "an earlier delete request may have been accepted and there is no task to ask, so "
                                    "nothing is sent again. To see what happened, look (read only) in the Quark App's "
                                    "recycle bin for the job folder; the folder still being in the drive is no reason "
                                    "to delete it by hand (the NAS copy is not checked on this path)")
            if task_id and state.get("status") in ("deleting", "unknown"):
                try:
                    outcome = await self._quark.task_state(str(task_id))
                except Exception as exc:
                    return await finish("unknown", f"Quark cleanup result still unknown (task {task_id})",
                                        _message(exc) + "; the folder may already be in the recycle bin")
                if outcome == "done":
                    return await finish("done", f"Quark folder {folder} deleted (in the Quark recycle bin)")
                if outcome == "running":
                    return await finish("unknown", f"Quark cleanup still running (task {task_id})",
                                        "Quark has not finished the delete task yet; check again later")
                state["failed_task_id"] = task_id  # Quark reports it failed: check everything again below
                state.pop("task_id", None)

            # 2. + 3. the check (NAS, then the drive by recorded fids, then the NAS again) -- here, under the cleanup
            # lock, on the latest job record, for the automatic cleanup too (it may have waited for another job's
            # cleanup)
            try:
                target = await check(job)
                folder, fid = target["folder"], target["fid"]
            except Exception as exc:  # KeepFolder, or cannot check now: nothing is sent
                if not isinstance(exc, MediaMCPError):
                    log.exception("quark cleanup check %s crashed", job_id)
                if maybe_sent:
                    return await finish("unknown", "Quark cleanup result unknown, an earlier delete may have been carried out",
                                        f"not deleting again: {_message(exc)}")
                if isinstance(exc, KeepFolder):
                    return await finish("skipped", "Quark cleanup skipped, the folder is kept", str(exc))
                return await finish("failed", f"Quark cleanup not done, the folder {folder} is kept (quark_cleanup_retry(job_id) "
                                    "checks again)", f"could not confirm it is safe to delete: {_message(exc)}")

            # 4. delete exactly that fid
            state.update(status="deleting", trigger=trigger, folder=folder, fids=[fid], bytes=int(target["bytes"]),
                         basis=target["basis"], nothing_saved=target.get("nothing_saved") is True)
            state.pop("reason", None)
            await self._update(job_id, quark_cleanup=state)
            try:
                task_id = await self._quark.submit_delete(fid)
            except (QuarkRefusedError, QuarkLoginError) as exc:  # Quark refused it (error answer / not authorized)
                return await finish("failed", f"Quark cleanup failed, the folder {folder} is kept (the files are on the NAS; "
                                    "quark_cleanup_retry(job_id) tries again)", _message(exc))
            except Exception as exc:
                # anything else (no answer, a success answer without data, a crash) may have been carried out
                if not isinstance(exc, MediaMCPError):
                    log.exception("quark cleanup %s crashed", job_id)
                return await finish("unknown", "Quark cleanup result unknown, the folder may already be in the recycle bin",
                                    f"the delete request got no clear answer ({_message(exc)}); not sending another")
            if task_id is None:
                return await finish("unknown", "Quark cleanup result unknown, the folder may already be in the recycle bin",
                                    "Quark accepted the delete without a task id; not sending another")
            state["task_id"] = task_id
            await self._update(job_id, quark_cleanup=state)  # accepted: from here on the task id decides
            try:
                outcome = await self._quark.wait_delete(task_id)
            except Exception as exc:
                return await finish("unknown", f"Quark cleanup result unknown (task {task_id}), the folder may already be "
                                    "in the recycle bin", _message(exc))
            if outcome == "done":
                return await finish("done", f"Quark folder {folder} deleted (in the Quark recycle bin)")
            if outcome == "running":
                return await finish("unknown", f"Quark cleanup still running (task {task_id})",
                                    f"the delete task did not finish within {int(self._s.quark_task_timeout)}s")
            state["failed_task_id"] = task_id  # a retry treats this as "a delete may have been carried out"
            state.pop("task_id", None)
            return await finish("failed", f"Quark cleanup failed (task {task_id}); quark_cleanup_retry(job_id) checks again",
                                "Quark reports the delete task failed; the folder may be partly deleted")

    async def _record_cleanup(self, job: dict[str, Any], state: dict[str, Any], *, trigger: str, caller: str,
                              caller_label: str = "") -> None:
        if self._audit is None:
            return
        fields: dict[str, Any] = {
            "event": "quark_cleanup", "trigger": trigger, "caller": caller, "job_id": job["id"],
            "job_caller": job.get("caller", ""), "outcome": state.get("status"),
            "folder": state.get("folder") or (job.get("quark") or {}).get("drive_dir", ""),
            "fids": state.get("fids") or [],
        }
        if caller_label:
            fields["caller_label"] = caller_label
        # M-1003: how big the folder was and what the delete freed in the drive (0 unless Quark finished it)
        if isinstance(state.get("bytes"), int):
            fields["folder_bytes"] = state["bytes"]
            fields["freed_bytes"] = state["bytes"] if state.get("status") == "done" else 0
        for key in ("reason", "task_id", "failed_task_id", "basis"):
            if state.get(key):
                fields[key] = state[key]
        await anyio.to_thread.run_sync(lambda: self._audit.write(**fields))

    async def retry_cleanup(self, job_id: str, *, caller: str = "", caller_label: str = "") -> dict[str, Any]:
        """Try the Quark cleanup of one job again (tool quark_cleanup_retry). Refused for jobs whose NAS copy
        did not check out (nothing is deleted without that check) and for finished cleanups."""
        if not self._s.quark_cleanup_enabled:
            raise DisabledError("未启用：夸克转存清理开关关着。Quark cleanup is disabled (QUARK_CLEANUP_ENABLED=false)")
        job = await anyio.to_thread.run_sync(self._jobs.get, job_id)
        state = job.get("quark_cleanup") or {}
        if job.get("backend") != "quark":
            raise MediaMCPError(f"job {job_id} is not a Quark transfer")
        refuse_while_extracting(job)
        if not state:
            raise MediaMCPError(f"job {job_id} has no Quark cleanup (the transfer is not downloaded yet, or older than M-994)")
        if state.get("status") == "done":
            raise ConflictError(f"the Quark folder of job {job_id} is deleted already")
        if not state.get("verified") or state.get("status") not in CLEANUP_RETRYABLE:
            raise MediaMCPError(
                f"job {job_id}: the Quark folder is kept and is not deleted by a retry ({state.get('reason') or state.get('status')})"
            )
        job = await self._cleanup(job_id, trigger="retry", caller=caller, caller_label=caller_label)
        return {"job_id": job_id, "quark_cleanup": job.get("quark_cleanup")}

    # ---- the agent decides when (M-1003) ----

    async def agent_cleanup(self, job_id: str, *, caller: str = "", caller_label: str = "") -> dict[str, Any]:
        """Delete one transfer's own Quark job folder when the calling agent decides to (tool quark_drive_cleanup):
        the same delete as the automatic cleanup, after `_agent_check`. Refused (raised, nothing recorded on the job)
        for jobs that are not Quark transfers, whose record names another folder, or that are still transferring or
        being organized. A folder deleted already -> result "already_deleted", nothing sent. Otherwise the outcome
        is recorded on the job (`quark_cleanup`, the job's status is never changed) and in the audit log (trigger
        agent) and returned."""
        if not self._s.quark_cleanup_enabled:
            raise DisabledError("未启用：夸克转存清理开关关着。Quark cleanup is disabled (QUARK_CLEANUP_ENABLED=false)")
        job = await anyio.to_thread.run_sync(self._jobs.get, job_id)
        if job.get("backend") != "quark":
            raise MediaMCPError(f"job {job_id} is not a Quark transfer; only a Quark transfer's own folder is deleted")
        self._own_folder(job)
        if (job.get("quark_cleanup") or {}).get("status") == "done":
            return await self._already_deleted(job, caller, caller_label)
        why = AGENT_CLEANUP_NOT_NOW.get(str(job.get("status")))
        if why:
            raise ConflictError(f"job {job_id} is {job.get('status')}: {why}")
        refuse_while_extracting(job)
        self._made_fid(job)  # no proof that media-mcp made the folder: refused here, read only (review R1 #1)
        report: dict[str, Any] = {}
        job = await self._cleanup(job_id, trigger="agent", caller=caller, caller_label=caller_label,
                                  allowed=AGENT_CLEANUP_ALLOWED, check=self._agent_check, report=report)
        if not report["acted"]:
            # decided under the cleanup lock: another call finished the cleanup while this one waited (review R1 #4)
            return await self._already_deleted(job, caller, caller_label)
        return self._agent_result(job)

    async def _already_deleted(self, job: dict[str, Any], caller: str, caller_label: str) -> dict[str, Any]:
        state = job.get("quark_cleanup") or {}
        fields: dict[str, Any] = {"event": "quark_cleanup", "trigger": "agent", "caller": caller, "job_id": job["id"],
                                  "job_caller": job.get("caller", ""), "outcome": "already_deleted",
                                  "folder": state.get("folder") or (job.get("quark") or {}).get("drive_dir", ""),
                                  "fids": [], "freed_bytes": 0}
        if caller_label:
            fields["caller_label"] = caller_label
        if self._audit is not None:
            await anyio.to_thread.run_sync(lambda: self._audit.write(**fields))
        return {**self._agent_result(job), "result": "already_deleted", "freed_bytes": 0,
                "message": "已删除：这个任务的夸克网盘文件夹之前已经删到回收站了，这次没有再删。"
                           "The job's Quark folder was deleted already (into the recycle bin); nothing was sent."}

    @staticmethod
    def _agent_result(job: dict[str, Any]) -> dict[str, Any]:
        """What the agent tells the user: which folder, the result, what it freed or why it was kept."""
        state = job.get("quark_cleanup") or {}
        status = state.get("status")
        result = {"done": "deleted", "skipped": "refused"}.get(str(status), str(status))
        freed = int(state.get("bytes") or 0) if status == "done" else 0
        out: dict[str, Any] = {
            "job_id": job["id"],
            "job_status": job.get("status"),
            "folder": state.get("folder") or (job.get("quark") or {}).get("drive_dir", ""),
            "result": result,
            "freed_bytes": freed,
            "freed_human": human_bytes(freed),
            "quark_cleanup": state,
        }
        if state.get("reason"):
            out["reason"] = state["reason"]
        if state.get("basis") and status == "done":
            out["basis"] = state["basis"]
        return out

    @staticmethod
    def _made_fid(job: dict[str, Any]) -> str:
        """The plain fid `dir` returned when this job made its folder -- the proof that media-mcp made it: `folder_fid`
        (made, then confirmed served by OpenList) or `made_fid` (M-1003: recorded right after the `dir` call, so a job
        that stopped before `folder_fid` keeps it too). A job without it -- it stopped before making the folder (e.g.
        a folder of that name was there already), or it is older than `made_fid` -- cannot prove the folder is its
        own: KeepFolder, and nothing is looked up or made in the drive (review R1 #1)."""
        q = job.get("quark") or {}
        recorded = [q.get(k) for k in ("folder_fid", "made_fid") if q.get(k) is not None]
        if (recorded and all(isinstance(f, str) and PLAIN_FID_RE.match(f) for f in recorded)
                and len(set(recorded)) == 1):
            return recorded[0]
        raise KeepFolder("the job has no recorded id of a Quark folder it made itself, so it cannot be shown that "
                         f"{q.get('drive_dir')} is media-mcp's; it is kept")

    async def _drive_files(self, fid: str, folder: str, folder_fids: dict[str, Any]) -> tuple[list[dict[str, Any]], list[str]]:
        """Every file in the job folder ({"path": relative, "size"}) by listing it and its sub-folders, each sub-folder
        only by the plain fid the transfer recorded for it (`folder_fids`) and only where the transfer made it.
        Returns (files, sub-folders without a recorded fid: their content is not seen)."""
        files: list[dict[str, Any]] = []
        unseen: list[str] = []
        pending = [("", fid)]
        while pending:
            rel, current = pending.pop()
            entries = await self._quark.list_folder(current)
            names = [e["name"] for e in entries]
            if len(names) != len(set(names)):
                raise KeepFolder(f"the Quark folder {posixpath.join(folder, rel) if rel else folder} holds a name twice")
            for e in entries:
                child = f"{rel}/{e['name']}" if rel else e["name"]
                if not e["is_dir"]:
                    files.append({"path": child, "size": int(e["size"])})
                    continue
                sub = folder_fids.get(child)
                if not isinstance(sub, str) or not PLAIN_FID_RE.match(sub):
                    unseen.append(child)
                    continue
                info = await self._quark.folder_info(sub)
                path = posixpath.join(folder, child)
                if info["path"] != path or not info["is_dir"]:
                    raise KeepFolder(f"the Quark folder made as {path} is now {info['path']}"
                                     + ("" if info["is_dir"] else " (not a folder)"))
                pending.append((child, sub))
        return sorted(files, key=lambda f: f["path"]), sorted(unseen)

    @staticmethod
    def _share_problems(job: dict[str, Any], files: list[dict[str, Any]]) -> list[str]:
        """Each file in the Quark folder must be one of the share's files the job saves (its per-file list), with that
        size. The problems, or []; KeepFolder when the job has no such list."""
        manifest = job.get("manifest")
        if not isinstance(manifest, list) or not manifest:
            raise KeepFolder("the job has no per-file list of the share; the folder's files cannot be shown to be its own")
        listed = {str(f["path"]): int(f["size"]) for f in manifest}
        return [f"{f['path']}: " + ("not in the share's file list" if f["path"] not in listed
                                    else f"{f['size']} bytes in the drive, {listed[f['path']]} in the share")
                for f in files if listed.get(f["path"]) != f["size"]]

    def _nas_holds(self, job: dict[str, Any], files: list[dict[str, Any]]) -> None:
        """M-1003: every file in the Quark folder must be one of the job's files on the NAS, with its size (where organize
        put it, else in the staging dir), and, when the job has the share's per-file list, one of those with that
        size. KeepFolder naming what does not match; MediaMCPError when it cannot be checked now."""
        status = job.get("status")
        if job.get("nas_hold"):
            raise MediaMCPError("OpenList may still be copying from the Quark folder (the copy is not confirmed stopped)")
        if status in ("downloaded", "failed", "cancelled"):
            placed: dict[str, str] = {}
        elif status in ("organized", "ingesting", "done"):
            placed = self._placement(job)
        else:
            raise MediaMCPError(f"the job is {status}; the NAS copy cannot be checked now")
        self._storage.resolve(_staged(job)[0])  # the NAS must be mounted at all: else an error ("not mounted"), not "missing"
        problems = self._share_problems(job, files)
        listed = {str(f["path"]): int(f["size"]) for f in job["manifest"]}
        problems += self._nas_problems(job, [f for f in files if listed.get(f["path"]) == f["size"]], placed)
        if problems:
            raise KeepFolder(f"the Quark folder does not match the job's files on the NAS: {len(problems)} file(s), "
                             f"e.g. {'; '.join(problems[:3])}")

    async def _prove_made(self, job: dict[str, Any], fid: str) -> None:
        """That the job made the folder `fid` itself, not found one there (M-1003 review R2 #1): `made_fid` is recorded
        only after Quark's own listing of QUARK_SAVE_DIR showed no folder of that name right before `dir` made it.
        A job from before that record (only `folder_fid`, checked through OpenList's listing alone) needs Quark's
        created_at of the folder (`file/info`) to be no earlier than the job record (MADE_SLACK_MS for clock
        differences). Else KeepFolder (Unproven when Quark gives no created_at)."""
        if (job.get("quark") or {}).get("made_fid") == fid:
            return
        info = await self._quark.file_info(fid)
        created = info.get("created_at")
        if created is None:
            raise Unproven("Quark gives no creation time for the folder, so it cannot be shown that this job made it "
                           "rather than found it there")
        try:
            started = int(datetime.fromisoformat(str(job.get("created_at"))).timestamp() * 1000)
        except ValueError:
            raise Unproven("the job record has no usable creation time; the folder cannot be shown to be its own") from None
        if created < started - MADE_SLACK_MS:
            raise KeepFolder("Quark created the folder before this job started, so the job did not make it")

    @staticmethod
    def _save_refuted(q: dict[str, Any]) -> bool:
        """Was the record of the save not made because something was seen NOT to match (M-1003 review R2 #3)?
        `saved_listing_refuted` says so; older records only carry the error: only the known unreadable-field errors
        (OLD_MISSING_EVIDENCE) were missing evidence, anything else counts as seen (review R3 #2)."""
        if isinstance(q.get("saved_listing_refuted"), bool):
            return q["saved_listing_refuted"]
        return not str(q.get("saved_listing_error") or "").startswith(OLD_MISSING_EVIDENCE)

    async def _agent_check(self, job: dict[str, Any]) -> dict[str, Any]:
        """The check before the agent's delete (M-1003), on the latest job record, under the cleanup lock:
        - only a folder the job made itself: its recorded plain fid (`_made_fid`) at `<QUARK_SAVE_DIR>/<job_id>`,
          shown to be new (`_prove_made`) and still there (`file/info`); nothing is looked up by name or made;
        - with the record of what its folders held right after the save (`saved_listing`), exactly the automatic
          cleanup's check; when that record was not made because something was seen not to match, kept (review R1
          #3, R2 #3); only when the evidence was merely missing:
        - every sub-folder must be one the transfer recorded (`folder_fids`), every file one of the share's files with
          its size (review R1 #2); a folder the transfer never finished saving into must be empty (review R2 #2);
        - then: no files -> deleted; the transfer failed and never copied to the NAS -> deleted; else every file must
          be on the NAS with its size (`_nas_holds`), checked before and after the drive walk (organize may move files);
        - a job from before `made_fid` (only `folder_fid`) takes none of the branches without the NAS check: it needs
          the finished save, the folder's created_at and every file checked on the NAS (review R4 #1).
        {"folder", "fid", "bytes", "basis"}; KeepFolder / MediaMCPError (nothing is deleted) otherwise."""
        folder = self._own_folder(job)
        fid = self._made_fid(job)
        q = job.get("quark") or {}
        await self._prove_made(job, fid)
        saved = isinstance(q.get("save_tasks"), list) and bool(q["save_tasks"])
        copied = bool(job.get("copy_started")) or job.get("status") not in ("failed", "cancelled")
        older = q.get("made_fid") != fid
        if older:
            # A job from before `made_fid` (only `folder_fid`, e.g. 20261221-101948-d202b6) is tied to its folder only
            # by all three of: the save finished (review R3 #1), Quark's created_at of the folder fits (`_prove_made`
            # above), and every file in the folder checked on the NAS (2026-12-22 Owner decision; review R4 #1). So
            # none of the branches below that skip the NAS: no "failed before copying" (with or without the record of
            # the save) and no "the folder is empty" for it.
            if not saved:
                raise KeepFolder("the job recorded no proof that it made the folder and never finished saving into "
                                 "it; it is kept")
            if not copied:
                raise KeepFolder("the job is older than the record of the folder it made, so its folder is deleted "
                                 "only once each file in it is checked on the NAS; the transfer failed before copying "
                                 "anything to the NAS, so there is nothing to check against; it is kept")
        if isinstance(q.get("saved_listing"), dict):
            if not copied:  # the transfer failed after the save and before any copy: the record alone (no NAS copy)
                folder, fid = await self._confirm_drive(job)
                return {"folder": folder, "fid": fid, "bytes": sum(int(f["size"]) for f in job.get("manifest") or []),
                        "basis": "the transfer saved into it, then failed before copying anything to the NAS; the "
                                 "folder holds exactly what the record of the save says"}
            target = await self._check_before_delete(job)
            return {**target, "basis": "the record of the save and the NAS copy match the folder file by file"}
        if saved and self._save_refuted(q):
            raise KeepFolder("right after the save the folder was seen not to hold exactly this transfer's files "
                             f"({q.get('saved_listing_error') or 'no record of the save'}); it is kept")
        if copied:
            await anyio.to_thread.run_sync(self._nas_holds, job, [])  # the NAS is readable and the job checkable now
        info = await self._quark.folder_info(fid)
        if info["path"] != folder or not info["is_dir"]:
            raise KeepFolder(f"the Quark folder made as {folder} is now {info['path']}"
                             + ("" if info["is_dir"] else " (not a folder)"))
        fids = q.get("folder_fids") if isinstance(q.get("folder_fids"), dict) else {}
        files, unseen = await self._drive_files(fid, folder, fids)
        if unseen:
            raise KeepFolder(f"the Quark folder {folder} holds folder(s) the transfer did not record "
                             f"({', '.join(unseen[:3])}); they cannot be shown to be its own")
        size = sum(f["size"] for f in files)
        if not files:
            if older:
                raise KeepFolder(f"the job is older than the record of the folder it made, so its folder is deleted "
                                 f"only once each file in it is checked on the NAS; {folder} holds no file to check; "
                                 f"it is kept")
            saving = q.get("saving") or {}
            request = saving.get("open")
            # only then does deleting the empty folder let the share be saved anew (M-1024, `_deleted_for_good`)
            nothing_saved = not saved and "open" in saving and not saving.get("done") and request is None
            task_id = (request or {}).get("task_id")
            if task_id:  # M-1024: accepted, but the job never heard of its end
                state = await self._quark.task_state(task_id, "save task")
                if state == "running":
                    raise MediaMCPError(f"{folder} is empty, but Quark is still saving into it; try again later")
                if state == "done":
                    raise KeepFolder(f"{folder} is empty although Quark carried out the save into it: its files are somewhere "
                                     "else now")
                nothing_saved = not saved and not saving.get("done")  # it failed
            return {"folder": folder, "fid": fid, "bytes": 0, "basis": "the folder is empty", "nothing_saved": nothing_saved}
        if not saved:
            raise KeepFolder(f"the transfer never finished saving into {folder}, so only an empty folder is deleted; "
                             f"it holds {len(files)} file(s)")
        if not copied:
            problems = self._share_problems(job, files)
            if problems:
                raise KeepFolder(f"the Quark folder holds files that are not the share's: {len(problems)} file(s), "
                                 f"e.g. {'; '.join(problems[:3])}")
            return {"folder": folder, "fid": fid, "bytes": size,
                    "basis": f"the transfer saved into it, then failed before copying anything to the NAS; each of the "
                             f"{len(files)} file(s) in the folder is one of the share's"}
        await anyio.to_thread.run_sync(self._nas_holds, job, files)
        # the drive walk takes a while: the NAS once more, on the job record as it is now
        job = await anyio.to_thread.run_sync(self._jobs.get, job["id"])
        await anyio.to_thread.run_sync(self._nas_holds, job, files)
        return {"folder": folder, "fid": fid, "bytes": size,
                "basis": f"each of the {len(files)} file(s) in the folder is on the NAS with its size"}

    # ---- the copy onto the NAS: watched by progress (M-1017) ----

    async def _copy_sample(self, job_id: str, root: str, local_path: str) -> tuple[
            list[dict[str, Any]] | None, list[dict[str, Any]] | None, dict[str, Any] | None, str]:
        """One look at the copy: (finished OpenList tasks of the job, unfinished ones, file count / bytes on the NAS, why
        something could not be read). What could not be read is None: that says nothing about the copy, neither that
        it moves nor that it stopped. What was read counts even when the next query failed (review R1 #4)."""
        done, undone, stats, error = None, None, None, ""
        try:
            # done first, then undone (see _copy_task_names)
            done = [t for t in await self._openlist.copy_tasks("done") if job_id in t["name"]]
            undone = [t for t in await self._openlist.copy_tasks("undone") if job_id in t["name"]]
        except MediaMCPError as exc:
            error = _clean(str(exc))
        try:
            stats = await anyio.to_thread.run_sync(
                lambda: self._storage.tree_stats(root, local_path, strict=True))
        except (MediaMCPError, OSError) as exc:
            why = _clean(str(exc)) if isinstance(exc, MediaMCPError) else type(exc).__name__
            error = "; ".join(e for e in (error, f"the NAS could not be read ({why})") if e)
        return done, undone, stats, error

    @staticmethod
    def _task_progress(tasks: list[dict[str, Any]]) -> dict[str, tuple[bool, float]]:
        """OpenList task id -> (succeeded, progress in percent)."""
        out = {}
        for t in tasks:
            p = t["progress"]
            out[t["id"]] = (t["state"] == TASK_SUCCEEDED,
                            float(p) if isinstance(p, (int, float)) and not isinstance(p, bool) else 0.0)
        return out

    @staticmethod
    def _tasks_moved(before: dict[str, tuple[bool, float]], now: dict[str, tuple[bool, float]]) -> bool:
        """Did a task get further since the last answer: a higher percentage, or finished? A task merely showing up,
        disappearing or starting again from 0 (OpenList restarted) is not progress."""
        for task_id, (succeeded, percent) in now.items():
            was_succeeded, was_percent = before.get(task_id, (False, 0.0))
            if percent > was_percent or (succeeded and not was_succeeded):
                return True
        return False

    async def _wait_copy(self, job: dict[str, Any]) -> dict[str, Any]:
        """Wait until the NAS holds the announced file count and bytes and OpenList has nothing of the job left to do.
        However long that takes: it fails (BackendError) only when
        - OpenList reports a task of the job failed or cancelled (at once, as ever);
        - OpenList reports every requested item finished, but the files are not all there (after COPY_SETTLE);
        - nothing moved for `copy_stall_timeout`: neither the files / bytes on the NAS nor the progress of OpenList's
          tasks, looked at together (a big file moves both all the time; either one alone is enough);
        - nothing moved and the state could not be read for that long in total since the last progress.
        A look that failed is neither progress nor a standstill: it only counts towards the last case. Time in which
        media-mcp did not look (restarted, a poll stuck on the NAS) counts towards nothing. The standstill is kept on
        the job (`progress.stalled_seconds`, `last_progress_at`), so a restart does not start it over."""
        job_id, (root, local_path) = job["id"], _staged(job)
        files, total = int(job["file_count"]), int(job["total_bytes"])
        window, interval = self._s.copy_stall_timeout, self._s.copy_poll_interval
        progress = dict(job.get("progress") or {})
        pace = job.get("pace") or []  # for the `slow` notice of media_job_status (M-1024); decides nothing here
        on_nas = (int(progress.get("files") or 0), int(progress.get("bytes") or 0))
        tasks_before: dict[str, tuple[bool, float]] | None = None  # nothing to compare the first answer with
        progress.setdefault("last_progress_at", _now())
        stalled = float(progress.get("stalled_seconds") or 0)
        unknown = ended = 0.0
        ended_polls = poll_errors = 0
        polled = self._clock()
        while True:
            now = self._clock()
            step = min(max(0.0, now - polled), interval + POLL_GRACE)
            polled = now
            done, undone, stats, error = await self._copy_sample(job_id, root, local_path)
            moved = False
            if stats is not None:
                current = (stats["files"], stats["bytes"])
                moved = current != on_nas  # smaller too: OpenList started a file over
                on_nas = current
                progress.update(files=current[0], bytes=current[1])
                pace = marked(pace, current[1])
            # another copy of the same files to another place neither fails this one nor is its progress
            own_done = [t for t in done or [] if not self._goes_elsewhere(job, t["name"])]
            bad = self._bad_tasks(own_done)
            if done is not None:
                percent = self._task_progress(
                    [t for t in undone or [] if not self._goes_elsewhere(job, t["name"])] + own_done)
                moved = moved or (tasks_before is not None and self._tasks_moved(tasks_before, percent))
                if undone is not None:
                    tasks_before = percent
                elif tasks_before is not None:
                    tasks_before = {**tasks_before, **percent}
            # OpenList can no longer write for the job (a copy request without an answer needs a finished task for every
            # item: files that match do not show that it is not still queued, review R1 #2)
            names = None if done is None or undone is None else ([t["name"] for t in undone], [t["name"] for t in done])
            if undone is not None:
                progress["tasks_pending"] = len(undone)
            if (stats is not None and on_nas == (files, total) and names is not None and not bad
                    and self._copy_terminal(job, *names)):
                return stats
            if moved:
                stalled = unknown = 0.0
                progress["last_progress_at"] = _now()
            elif error:
                unknown += step
            else:
                stalled += step
            progress["stalled_seconds"] = int(stalled)
            if unknown:
                progress["status_unknown_seconds"] = int(unknown)
            else:
                progress.pop("status_unknown_seconds", None)
            note = ""
            if error:
                poll_errors += 1
                if poll_errors == 1 or poll_errors % 30 == 0:
                    note = f"status query failed ({poll_errors}x), still waiting: {error}"
            await self._update(job_id, progress=dict(progress), pace=pace, note=note)

            holds = f"{root}/{local_path} holds {on_nas[0]}/{files} file(s), {on_nas[1]}/{total} bytes"
            if bad:  # known, whatever else could not be read
                raise BackendError(f"OpenList copy failed: {_clean(bad[0]['error'] or bad[0]['name'])}")
            # every requested item has a finished task. An empty task list alone proves nothing: OpenList forgets its
            # copy tasks when it restarts, unless told to keep them.
            finished = not error and names is not None and self._copy_terminal({**job, "copy_submit_unknown": True}, *names)
            if finished and not moved:
                ended, ended_polls = ended + step, ended_polls + 1
                if ended_polls >= IDLE_POLLS_BEFORE_FAIL and ended >= min(COPY_SETTLE, window):
                    raise BackendError(f"OpenList copy tasks ended but {holds}")
            else:
                ended, ended_polls = 0.0, 0
            if stalled >= window:
                pending = int(progress.get("tasks_pending") or 0)
                shows = (f"OpenList still lists {pending} unfinished task(s)" if pending
                         else "OpenList lists no unfinished task")
                raise BackendError(f"OpenList copy made no progress for {_span(stalled)}: {shows}; {holds} "
                                   f"({human_bytes(on_nas[1])} of {human_bytes(total)})")
            if unknown >= window:
                raise BackendError(f"OpenList copy status unknown for {_span(unknown)} and no progress seen: "
                                   f"{error or 'queries kept failing'}; last seen: {holds} "
                                   f"({human_bytes(on_nas[1])} of {human_bytes(total)})")
            await self._sleep(interval)

    @staticmethod
    def _bad_tasks(done: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [t for t in done if t["state"] in (TASK_CANCELED, TASK_FAILED)]

    # ---- after a restart of media-mcp (M-1017) ----

    async def resume(self) -> dict[str, int]:
        """At startup, before any request is served: watch the copies again that OpenList was making when media-mcp
        stopped (OpenList goes on copying without it), and go on with a transfer that was saving or had saved, once Quark
        shows that its folder holds exactly the share's files (`_copy_checked`, M-1024). A transfer that had not got that far
        has nobody working on it any more, and its passcode was only in memory: failed, nothing was saved.
        Raises when the records could not be read or not every job could be picked up: then it has to be called again, before
        any call changes a job (server.py); what it did pick up is left alone."""
        counts = {"copies": 0, "failed": 0}
        broken: list[str] = []
        try:
            await anyio.to_thread.run_sync(self._mark_saved_again)
        except Exception:
            log.exception("marking the jobs whose share was saved again failed; continuing")
        for job in await anyio.to_thread.run_sync(self._jobs.all, ("queued", "downloading")):
            if job.get("backend") != "quark" or job["id"] in self._resumed:
                continue
            try:
                if job.get("copy_started"):
                    await self._update(job["id"], note="media-mcp restarted; watching the OpenList copy again")
                    self._spawn(self._settle(job["id"], self._go_on(job["id"], self._finish_copy)))
                    counts["copies"] += 1
                elif self._may_be_saved(job):
                    await self._update(job["id"], status="downloading",
                                       note="media-mcp restarted; checking what is saved in Quark before going on")
                    self._spawn(self._settle(job["id"], self._go_on(job["id"], self._copy_checked)))
                    counts["copies"] += 1
                else:
                    q = job.get("quark") or {}
                    at = (" (it was still waiting for OpenList to show the new Quark folder, nothing was saved into it)"
                          if q.get("made_fid") else "")
                    await self._fail(job["id"], f"media-mcp restarted before the copy to the NAS was started{at}; "
                                                "nothing was copied, start the transfer again")
                    counts["failed"] += 1
                self._resumed.add(job["id"])
            except Exception:  # one job that cannot be picked up does not keep the others from it
                log.exception("resuming quark transfer %s failed", job["id"])
                broken.append(job["id"])
        log.info("resumed quark transfers: %s", counts)
        if broken:
            raise BackendError(f"could not pick up Quark transfer(s) {', '.join(broken)}")
        return counts

    def _spawn(self, work: Coroutine[Any, Any, Any]) -> None:
        task = asyncio.create_task(work)
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    async def wait_idle(self, timeout: float = 30.0) -> None:
        """Tests: wait until every background transfer finished."""
        with anyio.fail_after(timeout):
            while self._background:
                await asyncio.gather(*list(self._background), return_exceptions=True)

    async def shutdown(self) -> None:
        """Stop watching; the jobs stay as they are and `resume` picks them up."""
        tasks = list(self._background)
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    # ---- take a failed transfer back whose files did arrive (M-1017) ----

    async def recheck(self, job_id: str, *, caller: str = "", caller_label: str = "") -> dict[str, Any]:
        """Turn a transfer that failed while OpenList copied it onto the NAS back into `downloaded`, when its files are
        all there after all (tool quark_transfer_recheck). Raises, changing nothing, when anything does not check out
        (`_check_arrived`). Nothing is sent to Quark: the drive copy stays until the agent decides (agent_cleanup).
        Every call is in the audit log (event quark_transfer_recheck)."""
        who = {"caller": caller, **({"caller_label": caller_label} if caller_label else {})}

        async def record(**fields: Any) -> None:
            if self._audit is not None:
                await anyio.to_thread.run_sync(
                    lambda: self._audit.write(event="quark_transfer_recheck", job_id=job_id, **who, **fields))

        try:
            async with self._recheck_lock:  # nothing else takes a job out of `failed`
                job = await anyio.to_thread.run_sync(self._jobs.get, job_id)
                await self._check_arrived(job)
                manifest = job["manifest"]
                size = sum(int(f["size"]) for f in manifest)
                staging = "/".join(_staged(job))
                checked = (f"{len(manifest)} file(s), {human_bytes(size)} in {staging} match the share by name and size; "
                           "OpenList has no unfinished copy task of this job")
                was = str(job.get("error") or "")
                await self._update(
                    job_id,
                    status="downloaded",
                    error="",
                    nas_hold=False,
                    copy_rejected=False,
                    dest=job["staging"]["local_path"],
                    progress={"files": len(manifest), "bytes": size},
                    recheck={"at": _now(), "by": caller, "previous_error": was, "checked": checked},
                    note=f"taken back after a failed copy by {caller_label or caller or 'unknown'}: {checked}; the Quark "
                         "folder is kept (quark_drive_cleanup decides)",
                )
        except MediaMCPError as exc:
            await record(outcome="refused", reason=str(exc))
            raise
        await record(outcome="downloaded", job_caller=job.get("caller", ""), checked=checked, previous_error=was,
                     files=len(manifest), bytes=size)
        return {
            "job_id": job_id,
            "status": "downloaded",
            "staging": staging,
            "file_count": len(manifest),
            "total_bytes": size,
            "total_human": human_bytes(size),
            "checked": checked,
            "previous_error": was,
            "next": "the job is downloaded: go on as after any finished transfer (media_organize, media_ingest). Its copy "
                    "in the Quark drive was kept; quark_drive_cleanup(job_id) deletes it when you decide to",
        }

    async def _check_arrived(self, job: dict[str, Any]) -> None:
        """Is this a transfer that failed during the copy onto the NAS, whose files are complete now and no longer
        written? Raises with what is wrong or missing. The files are compared one by one with the share (`manifest`:
        nothing missing, extra, of another size), twice with a pause, and OpenList must answer both before and after
        that it can no longer write for the job (`_copy_stopped_for_sure`)."""
        job_id, status = job["id"], job.get("status")
        if job.get("backend") != "quark":
            raise MediaMCPError(f"job {job_id} is not a Quark transfer")
        if status != "failed":
            raise ConflictError(f"job {job_id} is {status}; only a failed transfer can be taken back")
        if any(e.get("status") not in ("queued", "downloading", "failed") for e in job.get("events") or []):
            raise ConflictError(f"job {job_id} did not fail while it was copied to the NAS but later ({job.get('error')}); "
                                "its files may have been moved already, it is not taken back")
        if not job.get("copy_started"):
            raise ConflictError(f"job {job_id} failed before anything was copied to the NAS ({job.get('error')}); "
                                "start the transfer again")
        await self._copy_stopped_for_sure(job)
        await self._all_files_there(job)
        await self._sleep(self._s.copy_poll_interval)
        await self._all_files_there(job)
        await self._copy_stopped_for_sure(job)

    async def _copy_stopped_for_sure(self, job: dict[str, Any]) -> None:
        """OpenList has nothing unfinished for the job, and a copy request it never answered is not still queued: the same
        rule as for the NAS reservation (`_copy_terminal`). Files that match prove nothing about such a request; it
        counts as over once every item has a finished task, or once the reservation was released (`nas_hold` false:
        OpenList confirmed it before, or an operator checked)."""
        job_id = job["id"]
        names = await self._copy_task_names()
        if names is None:
            raise BackendError("OpenList cannot be asked now whether it is still copying; nothing changed, try again later")
        pending = sum(1 for n in names[0] if job_id in n)
        if pending:
            raise ConflictError(f"OpenList is still copying job {job_id} ({pending} unfinished task(s)); nothing changed, "
                                "try again once it is finished")
        if job.get("nas_hold") is not False and not self._copy_terminal(job, *names):
            raise ConflictError(f"OpenList never answered the copy request of job {job_id} and does not show a finished task "
                                "for every item, so the copy may still be queued; nothing changed and the NAS "
                                "reservation is kept until OpenList shows them or an operator releases it")

    async def _all_files_there(self, job: dict[str, Any]) -> None:
        where = "/".join(_staged(job))
        try:
            tree = await anyio.to_thread.run_sync(self._staged_tree, job)
        except (MediaMCPError, OSError) as exc:
            why = str(exc) if isinstance(exc, MediaMCPError) else type(exc).__name__
            raise BackendError(f"the files in {where} cannot be read ({why}); nothing changed") from None
        why = manifest_mismatch(job.get("manifest"), tree)
        if why:
            raise ConflictError(f"{where} does not hold exactly the share's files: {why}; nothing changed")
