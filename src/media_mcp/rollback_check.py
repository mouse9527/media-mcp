"""`python -m media_mcp.rollback_check`: is anything unfinished that an older image must not take over? Read only.

Run it in the running Pod right before going back. It is a look at one moment and keeps nothing out: exit 0 = nothing is unfinished
right now, which allows going back only when every way in (scheduled calls of agents too) was stopped before and stays stopped
until the older image runs, see README "Going back to an older image". 1 = not yet. 2 = it cannot be told (the records could
not be read, or the running media-mcp could not be asked): do not go back.

First it asks the running media-mcp for the tool calls that are changing something or still may (M-1035). A move is recorded before
its first file, but while the NAS hangs that record is not there yet, and the caller may have gone without an answer: only
media-mcp itself knows such a call. Then it reads the records. These unfinished jobs must not be handed to an older version:

- a torrent started with `episode_overrides` whose file list was not checked yet (no `target.episodes`): the older
  version does not know `target.overrides`, numbers the files by their names, and either refuses the torrent or lets it
  through with the wrong numbers recorded (Season 2/01.mkv as S01E01). Passing the numbers to media_organize cannot
  repair that: it refuses to renumber checked files.
- a Quark transfer OpenList was not asked to copy yet: the older version marks it failed, and transferring the share
  again saves it into the drive a second time.

- a job whose files are being moved into the library (`organizing`, any type). Going back cuts the move off, and an image from
  before M-1035 leaves a Quark transfer `organizing` for ever and never says where its files are.

- a game that is not in share/games yet: an image from before M-1026 looks for its files in the wrong place, or puts it into
  share/switch/games. `downloaded` is not enough, it has to be organized. An image with the first version of M-1026 would
  put it into a new folder share/Games. What to leave alone while such an image runs: README "Going back to an older image".

- a job whose staging folder is being cleaned up, or with anything left in the work folder of such a cleanup (M-1047; looked for in
  `.cleaning` itself, not only in the record): the older version does not know these files. While such a cleanup has not ended, only
  this version can tell which file is what, so nothing is to be moved by hand because of what lies there: it is called again first.

- library episodes being exchanged for files of a job, or stopped half way (M-1050): the older version does not know where the
  files are, and the library may be without that episode. Finish it or put it back with media_replace first.

With `--going-back` it also blocks while any tv / anime job has a file in its staging folder, or one still to come (M-1084). An image from before that
exchanges library episodes for such files without asking where this one sees something against it: a folder of the share, a special, a part, another
title. Whether it would for a certain file cannot be proven from here (an archive that is not unpacked, say), so none may be left. This is only about
going back, so the plain command says no more than that it has to be run.

The first three pass by themselves: metadata arrives or the job fails within MEDIA_MCP_METADATA_TIMEOUT (15 minutes); a transfer
starts its copy or fails; a move ends. Some more kinds do not stop the older version but somebody has to know about them; they are
listed as notes:

- jobs whose numbers were checked: the older media_organize needs them passed again;
- jobs organized in part (M-1029): the older media_organize refuses them, so the files left in the staging folder stay there; and
  the older media_ingest may never confirm files that went into several series folders;
- jobs whose leftover files were deleted (M-1047) while the Quark copy is still there: the older quark_drive_cleanup looks for
  these files on the NAS and keeps the Quark folder for ever;
- Quark transfers with a season or folders of the share on the job (M-1084) whose files are not all organized: the older version knows neither. Its
  media_organize would file them as season 1 unless the season is passed; its media_replace asks about every episode whose season nothing else
  states, but cannot say what speaks against it;
- jobs that keep replaced library files in their staging folder (M-1050): the older version cannot put them back. They end in
  `.old`, so its media_organize leaves them alone;
- failed Quark transfers whose files may still be in the drive although they never got to the NAS, or not as the share
  has them: the older version does not know them, so transferring the same share again would save it a second time.
"""

from __future__ import annotations

import os
import sys
from typing import Any

import httpx

from .capacity import INFLOW_STATUSES
from .config import Settings
from .errors import MediaMCPError
from .jobs import STAGING, JobStore, being_replaced, cleaned_files, holds_replaced, replaced_dir, unfinished_swaps, without_replaced
from .pipeline import _staging_path
from .quark_transfer import QuarkTransfer
from .server import UNFINISHED_PATH
from .storage import CLEANING_DIR, Storage


def _in_work_folder(paths: list[str]) -> str:
    return (f"the work folder of a cleanup holds file(s) nobody can place: {'; '.join(paths)}. The older version does not know them. "
            "Move each by hand to where the user wants it, or delete it when they do not, then call "
            "media_staging_cleanup(job_id, dry_run=false) again")


def _not_ended(paths: list[str]) -> str:
    return (f"a cleanup that has not ended still has these: {'; '.join(paths)}. Leave them where they are and keep this version running: after "
            "a restart it first records by itself how far the cleanup got. Then call media_staging_cleanup(job_id, dry_run=false) again; it "
            "goes on, and says so if there is a file somebody has to deal with")


def _left_in_work_folders(storage: Storage, jobs: list[dict[str, Any]]) -> list[str]:
    """Lines for what is in `.cleaning` right now, whatever the records say (M-1047). Raises when the NAS cannot tell."""
    lines = []
    cleanups = {j["id"]: j["staging_cleanup"] for j in jobs if (j.get("staging_cleanup") or {}).get("status") not in (None, "done")}
    told = {e[key] for c in cleanups.values() if c["status"] != "deleting"  # by `blocking`, with what to do about them
            for key, listed in (("kept_as", "stuck"), ("nfs_temporary", "nfs_temporary")) for e in c.get(listed) or []}
    for root, prefix in sorted(set(STAGING.values())):
        try:
            there = [p for p in storage.in_work_folder(root, prefix) if p not in told]
        except FileNotFoundError:  # no such staging folder: fine as long as no cleanup ever worked there
            if any(j.get("staging_cleanup") and j["staging"].get("root") == root for j in jobs):
                raise
            continue
        work = f"{root}/{prefix}/{CLEANING_DIR}/"
        unended = [p for p in there if p.removeprefix(work).split("/")[0].split(".")[0] in cleanups]
        found = [p for p in there if p not in unended]
        for paths, text in ((unended, _not_ended), (found, _in_work_folder)):
            if paths:
                lines.append(f"{root}/{prefix}: {text(paths[:20])}" + (f" ({len(paths)} in all)" if len(paths) > 20 else ""))
    return lines


def blocking(job: dict[str, Any]) -> str:
    """Why an older version must not take this job over now, or ""."""
    if being_replaced(job) or unfinished_swaps(job):
        return ("library episodes are being exchanged for its files or stopped half way; if it stays like this, finish it or put it back "
                "with media_replace")
    if job.get("status") == "organizing":
        return "its files are being moved into the library; wait until that has ended"
    if job.get("type") == "game" and job.get("status") in (*INFLOW_STATUSES, "downloaded"):
        return "game that is not in share/games yet; once it is downloaded, organize it"
    cleanup = job.get("staging_cleanup") or {}
    if cleanup.get("stuck") and cleanup.get("status") != "deleting":  # first: it names what somebody has to do
        return _in_work_folder([e["kept_as"] for e in cleanup["stuck"]])
    if cleanup.get("nfs_temporary") and cleanup.get("status") != "deleting":
        return (f"the NAS has not removed a file yet that was being deleted: {'; '.join(e['nfs_temporary'] for e in cleanup['nfs_temporary'])}. "
                "Leave it alone, it normally goes by itself, then call media_staging_cleanup(job_id, dry_run=false) again")
    if cleanup.get("status") == "deleting" or any(cleanup.get(k) for k in ("deleting", "taken", "audit_due")):
        return "its staging folder is being cleaned up; if it stays like this, call media_staging_cleanup(job_id, dry_run=false) again"
    if job.get("status") not in INFLOW_STATUSES:
        return ""
    target = job.get("target") or {}
    if target.get("overrides") and "episodes" not in target:
        return "torrent with episode_overrides, its file list is not checked yet"
    if job.get("backend") == "quark" and not job.get("copy_started"):
        return "Quark transfer, the copy to the NAS has not been started yet"
    return ""


def _unsettled(job: dict[str, Any], storage: Storage) -> str:
    """What of a tv / anime job an older media_replace could still get hold of (M-1084), or "". Not what is in the files or how that version would
    read their names: an archive does not say, and a guess is no proof. Exchanged files do not count, also when an undo would bring them back: they
    had no doubt, or the user's word. Raises when the NAS cannot tell."""
    status = job.get("status")
    if job.get("type") not in ("tv", "anime") or status == "cancelled" or (status == "failed" and job.get("backend") != "quark"):
        return ""  # media_replace refuses these, and nothing brings them back
    if status not in ("downloaded", "organized", "ingesting", "done", "failed"):
        return "its files are still to come"
    if QuarkTransfer._left_in_drive(job):
        return f"its files may still be in Quark {(job.get('quark') or {}).get('drive_dir')} and can be transferred again"
    root, folder = job["staging"]["root"], _staging_path(job["staging"])
    try:
        os.lstat(storage.resolve(root, folder)[1])
    except (FileNotFoundError, NotADirectoryError):
        return ""
    tree = without_replaced(job, storage.tree(root, folder, strict=True))
    left = [f["path"] for f in tree["files"]] + list(tree["other"])
    return f"{len(left)} file(s) in {root}/{folder}: {', '.join(left[:3])}" if left else ""


def unsettled(state_dir: str, storage: Storage) -> list[str]:
    """Lines for `--going-back`: the jobs that have to be settled before an image from before M-1084 runs. Raises as `check` does."""
    store = JobStore(state_dir)
    jobs = [store.get(name[: -len(".json")]) for name in sorted(os.listdir(os.path.join(state_dir, "jobs")))
            if name.endswith(".json") and not name.startswith(".")]
    return [f"{job['id']} ({job.get('status')}): {why}. The older media_replace does not know what speaks against exchanging library episodes for "
            "them. Place or exchange with this version what the user wants and delete the rest; if that is not possible, do not go back and tell "
            "whoever decides" for job in jobs if (why := _unsettled(job, storage))]


def _organized_in_part(job: dict[str, Any]) -> list[str]:
    """What the older version cannot do with a job organized in part (M-1029)."""
    out, left, plan = [], job["partial"].get("left"), job.get("organize_plan") or {}
    if left:
        out.append(f"organized in part: {len(left)} file(s) are left in its staging folder and the older version cannot organize "
                   "them; if they are wanted in the library, organize them before going back.")
    elsewhere = [m for m in plan.get("moves") or [] if m.get("kind") == "video" and not m["to"].startswith(f"{plan.get('dest')}/")]
    if elsewhere and job.get("type") != "movie" and job.get("status") != "done":
        out.append("its files went into several series folders and are not all confirmed in Jellyfin: the older media_ingest waits "
                   "for all of them but looks up merged versions only in the last folder, so it may time out every time. Run "
                   "media_ingest and let it finish before going back; else look in Jellyfin instead.")
    return out


def _cleaned_up(job: dict[str, Any]) -> list[str]:
    """What the older version cannot do with a job whose leftover files were deleted (M-1047)."""
    if job.get("backend") != "quark" or not cleaned_files(job) or (job.get("quark_cleanup") or {}).get("status") == "done":
        return []
    return [f"its leftover files were deleted from the NAS but its copy in Quark {(job.get('quark') or {}).get('drive_dir')} is still "
            "there: the older version would keep that folder for ever. Run quark_drive_cleanup on it before going back."]


def _saved_for(job: dict[str, Any]) -> list[str]:
    """What a Quark transfer says about its season that the older version does not know (M-1084)."""
    q, waiting = job.get("quark") or {}, job.get("status") in (*INFLOW_STATUSES, "downloaded")
    season, above = q.get("season"), "/".join(map(str, q.get("share_path") or []))
    if job.get("type") not in ("tv", "anime") or (season is None and not above) or not (waiting or (job.get("partial") or {}).get("left")):
        return []
    said = " and ".join(filter(None, [f"for season {season}" if season is not None else "", f"from the folder {above!r} of the share" if above else ""]))
    return [f"it was saved {said}, which the older version does not know: pass the right season to media_organize, else it files these episodes as "
            "season 1. What else has to be done first says `--going-back`."]


def note(job: dict[str, Any]) -> str:
    """What to do after going back for a job that is safe to take over, or ""."""
    if QuarkTransfer._left_in_drive(job):
        folder = job["quark"].get("drive_dir")
        what, first = (("copied to the NAS, but not with exactly the share's files", "try quark_transfer_recheck on it")
                       if job.get("copy_rejected") else
                       ("never copied to the NAS", "transfer it again with this version (it goes on with this job)"))
        return (f"its files may still be in Quark {folder}, {what}. Do NOT transfer this share again with the older version, it "
                "would save it a second time. "
                + (f"Before going back: {first}, or delete the folder with quark_drive_cleanup. If neither works, tell whoever "
                   "uses the older version" if QuarkTransfer._cleanup_settles(job) else
                   "What became of the files is not known: transfer it again with this version before going back and do what "
                   "it says (it may ask for the user's word), else tell whoever uses the older version"))
    notes = _cleaned_up(job) + _saved_for(job)
    if job.get("partial") and job.get("status") in ("organized", "ingesting", "done"):
        kept = [f"library files it replaced are kept in {replaced_dir(job)} of its staging folder, and the older version cannot put them back; "
                "if the user may want that, do it before going back."] if holds_replaced(job) and (job.get("staging_cleanup") or {}).get("status") != "done" else []
        notes += _organized_in_part(job) + kept
    if notes:
        return " Also ".join(notes)
    target = job.get("target") or {}
    if job.get("status") in (*INFLOW_STATUSES, "downloaded") and target.get("overrides") and "episodes" in target:
        return "pass its target.overrides to media_organize as episode_overrides"
    return ""


def check(state_dir: str, storage: Storage | None = None) -> tuple[list[str], list[str]]:
    """(blocking lines, note lines). With `storage` it also looks into the work folders of cleanups. Raises when any record, or
    such a folder, cannot be read: that is no "nothing found"."""
    store = JobStore(state_dir)
    stop, notes, jobs = [], [], []
    for name in sorted(os.listdir(os.path.join(state_dir, "jobs"))):
        if name.startswith(".") or not name.endswith(".json"):
            continue
        job = store.get(name[: -len(".json")])
        jobs.append(job)
        if blocking(job):
            stop.append(f"{job['id']} ({job.get('status')}): {blocking(job)}")
        elif note(job):
            notes.append(f"{job['id']} ({job.get('status')}): {note(job)}")
    if storage is not None:
        stop += _left_in_work_folders(storage, jobs)
    return stop, notes


def running_calls(settings: Settings) -> list[str]:
    """Lines for the calls the running media-mcp has not finished. Raises when it cannot be asked."""
    host = "127.0.0.1" if settings.host in ("", "0.0.0.0", "::") else settings.host
    answer = httpx.get(f"http://{host}:{settings.port}{UNFINISHED_PATH}", timeout=10, trust_env=False)
    answer.raise_for_status()
    return [f"{c['job_id'] or 'no job'}: {c['tool']} (since {c['since']}) is still being carried out" for c in answer.json()["calls"]]


BEFORE_M_1084 = ("going back to an image from before M-1084 also takes exit 0 of `python -m media_mcp.rollback_check --going-back`; putting in a newer "
                 "image does not")


def main(args: list[str] | None = None) -> int:
    """`--going-back`: also what an image from before M-1084 must not find. Not without it, for the same command is run before a newer image is put in,
    and files that just lie there are no reason against that."""
    args = args or []
    if args not in ([], ["--going-back"]):
        print(f"unknown arguments {args}; only --going-back is known. Do not go back")
        return 2
    try:
        settings = Settings.from_env()
        calls = running_calls(settings)  # before the records: once a call has ended they say how
    except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
        print(f"cannot ask the running media-mcp which calls it has not finished ({type(exc).__name__}: {exc}); do not go back")
        return 2
    try:
        storage = Storage(settings.storage_roots)
        stop, notes = check(settings.state_dir, storage)
        if args:
            stop += unsettled(settings.state_dir, storage)
        else:
            notes.append(BEFORE_M_1084)
    except (MediaMCPError, OSError, ValueError) as exc:
        print(f"cannot read the job records: {exc}; do not go back")
        return 2
    stop = calls + stop
    for line in stop:
        print("WAIT", line)
    for line in notes:
        print("NOTE", line)
    if stop:
        print(f"not yet: {len(stop)} call(s) / job(s) to wait for")
    else:
        print("ok: nothing is unfinished at this moment"
              + (f"; read the {len(notes)} NOTE line(s) first and pass them on" if notes else ""))
        print("This alone does not allow going back: a call that comes now can begin to move files. Go back only if every way in, "
              "scheduled calls of agents too, was stopped before this check and stays stopped until the older image runs. If "
              "you cannot confirm that, do not go back")
    return 1 if stop else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
