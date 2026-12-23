"""`python -m media_mcp.rollback_check`: may an image from before M-1024 take over the job records now? Read only.

Run it in the running Pod right before going back, while nobody starts downloads. Exit 0 = yes, 1 = not yet, 2 = the
records could not be read. These unfinished jobs must not be handed to an older version:

- a torrent started with `episode_overrides` whose file list was not checked yet (no `target.episodes`): the older
  version does not know `target.overrides`, numbers the files by their names, and either refuses the torrent or lets it
  through with the wrong numbers recorded (Season 2/01.mkv as S01E01). Passing the numbers to media_organize cannot
  repair that: it refuses to renumber checked files.
- a Quark transfer OpenList was not asked to copy yet: the older version marks it failed, and transferring the share
  again saves it into the drive a second time.

- a game that is not in share/games yet: an image from before M-1026 looks for its files in the wrong place, or puts it into
  share/switch/games. `downloaded` is not enough, it has to be organized. An image with the first version of M-1026 would
  put it into a new folder share/Games. What to leave alone while such an image runs: README "Going back to an older image".

- a job whose staging folder is being cleaned up, or with a file such a cleanup could not put back (M-1047): the older version
  does not know the files in `.cleaning`.

The first two pass by themselves: metadata arrives or the job fails within MEDIA_MCP_METADATA_TIMEOUT (15 minutes); a transfer
starts its copy or fails. Some more kinds do not stop the older version but somebody has to know about them; they are
listed as notes:

- jobs whose numbers were checked: the older media_organize needs them passed again;
- jobs organized in part (M-1029): the older media_organize refuses them, so the files left in the staging folder stay there; and
  the older media_ingest may never confirm files that went into several series folders;
- jobs whose leftover files were deleted (M-1047) while the Quark copy is still there: the older quark_drive_cleanup looks for
  these files on the NAS and keeps the Quark folder for ever;
- failed Quark transfers whose files may still be in the drive although they never got to the NAS, or not as the share
  has them: the older version does not know them, so transferring the same share again would save it a second time.
"""

from __future__ import annotations

import os
import sys
from typing import Any

from .capacity import INFLOW_STATUSES
from .config import Settings
from .errors import MediaMCPError
from .jobs import JobStore, cleaned_files
from .quark_transfer import QuarkTransfer


def blocking(job: dict[str, Any]) -> str:
    """Why an older version must not take this job over now, or ""."""
    if job.get("type") == "game" and job.get("status") in (*INFLOW_STATUSES, "downloaded", "organizing"):
        return "game that is not in share/games yet; once it is downloaded, organize it"
    cleanup = job.get("staging_cleanup") or {}
    if cleanup.get("status") == "deleting" or any(cleanup.get(k) for k in ("deleting", "taken", "audit_due")):
        return "its staging folder is being cleaned up; if it stays like this, call media_staging_cleanup(job_id, dry_run=false) again"
    if cleanup.get("stuck"):
        kept = "; ".join(f"{e['kept_as']} (was {e['path']} in the staging folder)" for e in cleanup["stuck"])
        return (f"file(s) a cleanup moved and could not put back: {kept}. The older version does not know them. Move each to where the user "
                "wants it, or delete it when they do not, then call media_staging_cleanup(job_id, dry_run=false) again")
    if job.get("status") not in INFLOW_STATUSES:
        return ""
    target = job.get("target") or {}
    if target.get("overrides") and "episodes" not in target:
        return "torrent with episode_overrides, its file list is not checked yet"
    if job.get("backend") == "quark" and not job.get("copy_started"):
        return "Quark transfer, the copy to the NAS has not been started yet"
    return ""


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
    notes = _cleaned_up(job)
    if job.get("partial") and job.get("status") in ("organized", "ingesting", "done"):
        notes += _organized_in_part(job)
    if notes:
        return " Also ".join(notes)
    target = job.get("target") or {}
    if job.get("status") in (*INFLOW_STATUSES, "downloaded") and target.get("overrides") and "episodes" in target:
        return "pass its target.overrides to media_organize as episode_overrides"
    return ""


def check(state_dir: str) -> tuple[list[str], list[str]]:
    """(blocking lines, note lines). Raises when any record cannot be read: that is no "nothing found"."""
    store = JobStore(state_dir)
    stop, notes = [], []
    for name in sorted(os.listdir(os.path.join(state_dir, "jobs"))):
        if name.startswith(".") or not name.endswith(".json"):
            continue
        job = store.get(name[: -len(".json")])
        if blocking(job):
            stop.append(f"{job['id']} ({job.get('status')}): {blocking(job)}")
        elif note(job):
            notes.append(f"{job['id']} ({job.get('status')}): {note(job)}")
    return stop, notes


def main() -> int:
    try:
        stop, notes = check(Settings.from_env().state_dir)
    except (MediaMCPError, OSError, ValueError) as exc:
        print(f"cannot read the job records: {exc}")
        return 2
    for line in stop:
        print("WAIT", line)
    for line in notes:
        print("NOTE", line)
    print(f"not yet: {len(stop)} job(s) to wait for" if stop else "ok: an older version can take over the job records"
          + (f"; read the {len(notes)} NOTE line(s) first and pass them on" if notes else ""))
    return 1 if stop else 0


if __name__ == "__main__":
    sys.exit(main())
