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

- library episodes being exchanged for files of a job, or stopped half way (M-1050): the older version does not know where the
  files are, and the library may be without that episode. Finish it or put it back with media_replace first.

The first three pass by themselves: metadata arrives or the job fails within MEDIA_MCP_METADATA_TIMEOUT (15 minutes); a transfer
starts its copy or fails; a move ends. Some more kinds do not stop the older version but somebody has to know about them; they are
listed as notes:

- jobs whose numbers were checked: the older media_organize needs them passed again;
- jobs organized in part (M-1029): the older media_organize refuses them, so the files left in the staging folder stay there; and
  the older media_ingest may never confirm files that went into several series folders;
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
from .jobs import JobStore, being_replaced, holds_replaced, replaced_dir, unfinished_swaps
from .quark_transfer import QuarkTransfer
from .server import UNFINISHED_PATH


def blocking(job: dict[str, Any]) -> str:
    """Why an older version must not take this job over now, or ""."""
    if being_replaced(job) or unfinished_swaps(job):
        return ("library episodes are being exchanged for its files or stopped half way; if it stays like this, finish it or put it back "
                "with media_replace")
    if job.get("status") == "organizing":
        return "its files are being moved into the library; wait until that has ended"
    if job.get("type") == "game" and job.get("status") in (*INFLOW_STATUSES, "downloaded"):
        return "game that is not in share/games yet; once it is downloaded, organize it"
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
    if job.get("partial") and job.get("status") in ("organized", "ingesting", "done"):
        kept = [f"library files it replaced are kept in {replaced_dir(job)} of its staging folder, and the older version cannot put them back; "
                "if the user may want that, do it before going back."] if holds_replaced(job) else []
        return " Also ".join(_organized_in_part(job) + kept)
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


def running_calls(settings: Settings) -> list[str]:
    """Lines for the calls the running media-mcp has not finished. Raises when it cannot be asked."""
    host = "127.0.0.1" if settings.host in ("", "0.0.0.0", "::") else settings.host
    answer = httpx.get(f"http://{host}:{settings.port}{UNFINISHED_PATH}", timeout=10, trust_env=False)
    answer.raise_for_status()
    return [f"{c['job_id'] or 'no job'}: {c['tool']} (since {c['since']}) is still being carried out" for c in answer.json()["calls"]]


def main() -> int:
    try:
        settings = Settings.from_env()
        calls = running_calls(settings)  # before the records: once a call has ended they say how
    except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
        print(f"cannot ask the running media-mcp which calls it has not finished ({type(exc).__name__}: {exc}); do not go back")
        return 2
    try:
        stop, notes = check(settings.state_dir)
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
    sys.exit(main())
