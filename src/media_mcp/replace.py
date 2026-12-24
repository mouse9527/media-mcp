"""Exchange library episodes for better files of a finished download (M-1050, tool media_replace).

Owner 2026-12-23: worse episodes in the library are exchanged for the ones of a new download, the old file is moved into that
download's staging dir and never deleted here. Once the user asked for it the caller goes ahead without showing the list first; only the
episodes with a doubt wait for the user's word on them; without having been asked nothing is exchanged (M-1071).

    Anime/Show/05.mkv                        -> downloading/<job_id>/_replaced/Anime/Show/05.mkv.old
    downloading/<job_id>/Season 1/05 4K.mp4  -> Anime/Show/Season 01/Show S01E05.mp4

- **Two calls.** The dry run lists old and new file of each episode (size, resolution, duration) and gives a `plan_id`. Only with
  that plan_id anything is moved, and only when the same look at the library and the job folder still gives exactly the same moves
  for the episodes it is about.
- **Who allows an episode** (`_allowed`). `user_asked=true`: the user asked for this exchange, the program cannot know that. It covers
  only episodes without `doubts` (`_doubts`: the new file is clearly shorter or cut off, its resolution is not higher, one of these was not
  measured, or `_only_said`: nothing that counts says which season or episode it is, or something speaks against it). Those with doubts are `held_back`, until user_approved_episodes
  names them one by one. Putting back takes user_confirmed=true, the yes to its list; for an exchange that one counts for nothing.
- **One episode does not keep another one back**: what can be exchanged is, the others come back with their reason, also a file that is
  not in the job's folder or a wrong number for one file. A file exchanged before is `already_exchanged`, so an old list can be used again.
- **One list, one try**: a plan_id is random and used up under the locks before the first move, together with every other list
  of the job. A second call with it, waiting or later, is refused, also when the first one failed and was put back.
- **Paths come from here**: the caller names files of the job (or nothing). The library file is the one that is certainly the same
  episode of the same series, by the rules of in_library.py. Anything not certain is refused: a library that could not be read, a
  file whose name and Jellyfin disagree, a file with several episodes, another series than the one the job was organized into. Nor may
  the caller's numbers contradict what the name or the folder of the new file says (`contradiction`), and any library video whose
  episode nobody can tell stops the exchange, since it may be another old copy.
- **Old out, then new in**, one episode after the other, each move without overwriting. What belongs to the old file by its name
  (subtitles, .nfo, thumbnail) leaves with it; subtitles named after the new file come with that one. When a step fails the
  episode is put back as it was, the ones before it stay exchanged, the ones after it are not started.
- **The record first**: the moves are written to the job (`replace`) before the first one, with size and modification time of each
  file. What became of them is always read from the disk (`_settle`), also after a restart: nothing goes on by itself then, but
  every episode has a state (done / back / half / lost), and another call finishes a half one or, with undo=true, puts it
  back. A lost one (a file is in neither place) is only reported: nothing is moved for it.
- The exchanged files go into `organize_plan.moves` like organized ones, so media_ingest, the check before a Quark cleanup and a
  later media_organize find them. A replaced file ends in `.old`: neither Jellyfin nor an older media-mcp takes it for a video.
- Calls are answered in time by callwatch.py (M-1035); `commit_here` right before the first record is the line between "refused, nothing was
  moved" and "it goes on".
- Nothing else works on the job meanwhile (organize lock, job lock, JobClaims; status `organizing`).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import posixpath
import re
import secrets
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

import anyio

from . import in_library
from .audit import AuditLog
from .auth import Caller
from .callwatch import CallerWatch, Stopped
from .config import Settings
from .errors import BackendError, ConflictError, MediaMCPError, NotFoundError, PathError
from .jellyfin import JellyfinClient
from .jobs import (
    NEXT_REPLACED,
    STAGING,
    JobClaims,
    JobStore,
    being_replaced,
    holds_replaced,
    job_target,
    refuse_while_extracting,
    replaced_dir,
    unfinished_swaps,
    validate_job_id,
    without_replaced,
)
from .mediainfo import measure
from .naming import (
    LIBRARIES,
    SUBTITLE_EXT,
    check_year,
    clean_name,
    episode_code,
    episode_numbers,
    episode_target,
    loosely_numbered,
    main_videos,
    names_several_episodes,
    parse_episode,
    parse_override,
    stated_episodes,
    subtitles_of,
    unknown_overrides,
    without_episode,
)
from .pipeline import Pipeline, _content_tree, _staging_path
from .storage import Storage

log = logging.getLogger("media_mcp.replace")

CLAIM = "replacing library files"
ROOT = "VideoStation"
FOLDER = "_replaced"
SUFFIX = ".old"
UNKNOWN = "没查到"
LOOK_TIMEOUT = 15.0  # seconds for listing the series folder, besides what in_library.look takes
JELLYFIN_TIMEOUT = 15.0  # ... for asking Jellyfin about durations
MEASURE_TIMEOUT = 20.0  # ... for reading the headers of the files; what was not reached by then is left for another list
RETRY, RETRY_MAX = 5.0, 60.0  # seconds before the outcome is written again
MAX_PLANS = 100
SHORTER = 0.95  # a new file below this share of the old one's duration, and SHORTER_SECONDS less, is clearly shorter
SHORTER_SECONDS = 30
LONGER = 1.5  # from this many times the old duration on a new file whose name is only `loosely_numbered` may hold several episodes
HIGHER = 1.1  # the new resolution is higher from this many times the old one on (_lines)
_SUBTITLES = "subtitle"

REFUSED_NEXT = ("Settle yourself what needs no user (no time to look at it; several files for one episode: name the better one; a missing or "
                "wrong number) with another list, files=[...]. Tell the user at the end which of the others could not be exchanged and why")

NOT_NOW = {
    "queued": "it is still being downloaded",
    "downloading": "it is still being downloaded",
    "organizing": "its files are being moved right now",
    "ingesting": "Jellyfin is still looking for its files; try again once media_job_status shows done or organized",
    "failed": "tell the user why it failed (error)",
    "cancelled": "it has no files any more",
}


@dataclass
class _Plan:
    """What a call would do: `swaps` = the records to carry out, `episodes` = what is shown for each file asked for."""
    undo: bool
    series: str = ""
    folder: str = ""  # the one for replaced files, in the staging dir
    naming: dict[str, Any] = field(default_factory=dict)
    swaps: list[dict[str, Any]] = field(default_factory=list)
    episodes: list[dict[str, Any]] = field(default_factory=list)
    facts: dict[str, Any] = field(default_factory=dict)
    listed: dict[str, dict[str, Any]] = field(default_factory=dict)  # what Jellyfin has of the series now

    @property
    def refused(self) -> list[dict[str, Any]]:
        return [{k: e[k] for k in ("episode", "file", "refused")} for e in self.episodes if e.get("refused")]


@dataclass
class _Shown:
    """A list that was returned and can be carried out: `codes` / `moves` = {file: its episode / a fingerprint of its moves},
    `held` = {file: what is shown of an episode with doubts}."""
    job_id: str
    caller: str
    request: dict[str, Any]
    undo: bool
    codes: dict[str, str]
    moves: dict[str, str]
    held: dict[str, dict[str, Any]]
    refused: list[dict[str, Any]]
    exchanged: list[dict[str, Any]]  # by an earlier call

    def not_listed(self, approved: list[str]) -> list[str]:
        """The approved episodes this list says nothing about."""
        known = {*self.codes.values(), *(e["episode"] for e in self.refused + self.exchanged)}
        return [code for code in approved if code not in known]


@dataclass
class _Word:
    """What the caller says the user said."""
    asked: bool
    confirmed: bool
    approved: list[str]

    @property
    def record(self) -> dict[str, Any]:
        return {"user_asked": self.asked, "user_confirmed": self.confirmed, "user_approved_episodes": self.approved}


class _Stopping(BackendError):
    pass


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _why(exc: BaseException) -> str:
    if isinstance(exc, MediaMCPError):
        return str(exc)
    if not isinstance(exc, OSError):
        return f"internal error ({type(exc).__name__})"
    return f"the NAS reported an error ({type(exc).__name__}: {exc.strerror or 'unknown'})"


def _back(moves: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [{**m, "from": m["to"], "to": m["from"]} for m in reversed(moves)]


def _clock(seconds: float) -> str:
    s = round(seconds)
    return f"{s // 3600}:{s // 60 % 60:02d}:{s % 60:02d}"


def _lines(quality: dict[str, Any]) -> float | None:
    """The height of a full 16:9 picture of this resolution, so that 3840x1600 is 2160 and 1440x1080 is 1080. None unless it was
    measured: what a name or a search result says is often wrong."""
    m = re.match(r"^(\d+)x(\d+)$", quality["resolution"])
    return max(int(m.group(2)), int(m.group(1)) * 9 / 16) if m else None


def _fingerprint(swap: dict[str, Any]) -> str:
    return hashlib.sha256(json.dumps([swap["file"], swap["episode"], swap["out"], swap["in"]], sort_keys=True).encode()).hexdigest()


def _names(name: str, path: str) -> bool:
    """Whether a name of `files` stands for this file: the file itself or a folder it is in."""
    return path == name or path.startswith(f"{name}/")


def _in_share(job: dict[str, Any], path: str) -> str:
    """The path of a file of the job with the folders of the share above it (M-1084). When `folder_id` saved "Season 2", no path in the job has
    that name. Jobs from before that was recorded have none."""
    above = (job.get("quark") or {}).get("share_path") or []
    return "/".join([*(str(name).replace("/", " ") for name in above), path])


def _name_parts(path: str) -> tuple[list[str], str]:
    """(the folders, the file name without its episode number when it certainly holds one, else the whole name)."""
    *folders, name = posixpath.splitext(path)[0].split("/")
    rest = without_episode(path)
    return folders, name if rest is None else rest


def _titles(job: dict[str, Any]) -> list[str]:
    """What search results said about these files, each by itself: put together, "Show S01" and "Show S02" would look like a range."""
    said = [*((job.get("quark") or {}).get("titles") or []), (job.get("candidate") or {}).get("title")]
    return [str(t) for t in dict.fromkeys(said) if t]


def _written_season(job: dict[str, Any], file: str) -> int | None:
    """The season that the folders, the file name and the titles of the search result state, each that states one the same (M-1084): the one to
    look for in the library when nobody gave any. None when they do not agree; then it is the default, and what speaks against that is found."""
    folders, rest = _name_parts(_in_share(job, file))
    found = {s for text in [*folders, rest, *_titles(job)] if (s := in_library.only_season(text)) is not None}
    return found.pop() if len(found) == 1 else None


def _only_said(job: dict[str, Any], file: str, number: in_library.Number) -> list[str]:
    """What of this number rests on nothing but the caller's word now, the default season 1 or one way to read an ambiguous name, and what speaks
    against it. The episode has to be stated by the file name (`without_episode`), and when that has no season, neither it nor its folder may say
    that numbers begin again there (`counts_apart`, also a title). The season by the name, a folder (also those of the share), the title of the search result it
    came from (`only_season`), or the one the download or transfer was started for. None of its titles may name only other seasons (`named_seasons`; a
    name or folder that does is refused, see `contradiction`, no word of the user changes that) nor any of them some that are not understood. The
    one the job was started for is the weakest: it was said by the caller, so nothing else may hint at another one (`sequel_number`)."""
    path = _in_share(job, file)
    code, out = episode_code(number), []
    stated, rest = stated_episodes(path), without_episode(path)
    if not stated:
        out.append(f"nothing in its name says which episode it is, {code} is only what the caller says")
    elif rest is None:
        out.append(f"its name can be read in more than one way, it may hold several episodes or seasons; {code} is only one of them")
    folders, last = _name_parts(path)
    texts, titles = [*folders, last], _titles(job)
    own = [in_library.only_season(f) for f in folders]
    if rest is not None:
        own += [in_library.only_season(rest), *(s for s, _ in stated)]
    in_job = own[len(folders) - file.count("/"):]  # without the folders of the share above: these are about every file, as the season of the job is
    target = job_target(job)
    started_for = target.get("season")
    written = number[0] in [*own, *map(in_library.only_season, titles)]
    if not written and number[0] != started_for:
        out.append(f"neither its name, its folder nor the job says which season it is, season {number[0]} is only assumed or what the caller says")
    if number[0] == 0 and 0 in own:  # a pack of season 1 brings its specials along
        return out
    if started_for not in (None, number[0]) and number[0] not in in_job and file not in (target.get("overrides") or {}):
        out.append(f"the job was started for season {started_for}, not {code}")
    if not written and number[0] == started_for:
        hint = next(((t, n) for t in [*texts, *titles] if (n := in_library.sequel_number(t)) not in (None, number[0])), None)
        if hint:
            out.append(f"only the season the job was started for says {code}, and {hint[0].strip()!r} may mean season {hint[1]}")
    if number[0] and stated and all(s is None for s, _ in stated):
        apart = in_library.counts_apart(folders, last, titles, number[0])
        if apart:
            out.append(f"its name, a folder or the search result it came from says {apart!r}, where numbers may begin again, so it need not be {code}")
    for what, text in [*(("its name or folder", t) for t in texts), *(("the search result it came from", t) for t in titles)]:
        seasons = in_library.named_seasons(text)
        if seasons is not None and number[0] not in seasons:
            out.append(f"{what} says {'season ' + ', '.join(map(str, sorted(seasons))) if seasons else 'several seasons'}, not {code}")
    return out


def contradiction(path: str, number: in_library.Number) -> str:
    """Why a file of the job cannot be this episode, going by its own name and folders, or "". Whatever the caller says about it,
    a library file is not exchanged against that."""
    stated, code = stated_episodes(path), episode_code(number)
    if names_several_episodes(path):
        return f"its name says that it holds several episodes, not only {code}; it is not exchanged as one"
    episodes = {e for _, e in stated} - {number[1]}
    if episodes:
        return f"its name says episode {min(episodes)}, not {code}; it is not exchanged against its name"
    # everything that states a season has to agree, name and every folder: one of them being right does not make it certain
    seasons = [{s} for s, _ in stated if s is not None] + in_library.stated_seasons(path)
    if number[0] or {0} not in seasons:  # the specials of a pack are in it, too
        seasons += [s for part in posixpath.splitext(path)[0].split("/") if (s := in_library.named_seasons(part))]  # also "第2-3季"
    other = sorted({s for some in seasons if number[0] not in some for s in some})
    if other:
        return (f"its name or folder says season {other[0]}, not {code}; it is not exchanged against that. When the number was only the "
                "default, pass the right season or episode_overrides")
    return ""


def older_version_takes(job: dict[str, Any], file: str) -> str:
    """The episode that a version from before M-1084 takes this file for without asking the user, and what speaks against it here; "" when it asks
    as well, or nothing does (rollback_check.py). That version knows `target.season`, the one title in `candidate`, and the name and folders in the
    job, but no `loosely_numbered` names, `counts_apart`, `sequel_number`, nor anything in `quark`. Which season it is asked for is not known: any
    that it would find stated."""
    parsed = parse_episode(file)
    if parsed is None or loosely_numbered(file) or without_episode(file) is None:
        return ""
    folders, rest = _name_parts(file)
    title = str((job.get("candidate") or {}).get("title") or "")
    named = in_library.named_seasons(title)
    stated = {parsed[0], *map(in_library.only_season, [*folders, rest, title]), (job.get("target") or {}).get("season")} - {None}
    for season in sorted(stated):
        number = (season, parsed[1])
        if contradiction(file, number) or (season and named is not None and season not in named):
            continue
        against = contradiction(_in_share(job, file), number) or "; ".join(_only_said(job, file, number))
        if against:
            return f"{file} for {episode_code(number)}, but {against}"
    return ""


def belongs_to(video: str, files: list[str]) -> list[str]:
    """The files that go with a library video by their name: `<name>.<anything>` and `<name>-thumb.<ext>` next to it, except
    videos and what belongs to a video with a longer name ("Show 1.5.nfo" is not of "Show 1.mkv")."""
    folder, stem = posixpath.dirname(video), posixpath.splitext(posixpath.basename(video))[0]
    here = [f for f in files if posixpath.dirname(f) == folder]
    stems = {posixpath.splitext(posixpath.basename(f))[0] for f in here if in_library.is_video(f)} | {stem}
    out = []
    for f in here:
        name = posixpath.basename(f)
        owners = [s for s in stems if name.startswith((f"{s}.", f"{s}-thumb."))]
        if not in_library.is_video(f) and owners and max(owners, key=len) == stem:
            out.append(f)
    return out


class Replacer:
    def __init__(self, settings: Settings, *, storage: Storage, jobs: JobStore, audit: AuditLog, pipeline: Pipeline,
                 jellyfin: JellyfinClient, claims: JobClaims) -> None:
        self._base = settings.jellyfin_videostation_path
        self._storage = storage
        self._jobs = jobs
        self._audit = audit
        self._pipeline = pipeline
        self._jellyfin = jellyfin
        self._claims = claims
        self._plans: OrderedDict[str, _Shown] = OrderedDict()  # in memory: after a restart the list is shown again
        self._stop = threading.Event()
        self._tasks: dict[str, asyncio.Task[Any]] = {}  # job_id -> looks how far its exchange got

    # ---- media_replace ----

    async def replace(self, job_id: str, *, caller: Caller, dry_run: bool = False, plan_id: str = "", user_asked: bool = False,
                      user_approved_episodes: list[str] | None = None, user_confirmed: bool = False,
                      watch: CallerWatch | None = None, **request: Any) -> dict[str, Any]:
        """`request`: files, title, year, season, episode_overrides, undo; only for the dry run, the real call takes them from the
        list it returned. `watch` = the tool call, which this accepts right before the first file is moved."""
        watch = watch or CallerWatch()
        job_id, plan_id = validate_job_id(job_id), (plan_id or "").strip()
        word = _Word(user_asked is True, user_confirmed is True, [str(c).strip().upper() for c in user_approved_episodes or []])
        if dry_run:
            try:
                return await self._preview(job_id, caller, request)
            except OSError as exc:
                raise BackendError(f"{_why(exc)}; nothing was moved, try again later") from exc
        try:
            if not plan_id:
                raise MediaMCPError(
                    "refused, nothing was moved: library files are only moved by the plan_id of a list. Call this with dry_run=true "
                    "first, `next` in its answer says how to go on")
            shown = self._plans.get(plan_id)
            if shown is None or (shown.job_id, shown.caller) != (job_id, caller.sub):
                raise NotFoundError(f"plan_id {plan_id!r} is not known for this job (used already, or from before a restart); nothing "
                                    "was moved. Make a new list with dry_run=true")
            files = self._allowed(shown, word)
            try:
                return await self._carry_out(job_id, caller, plan_id, shown, word, files, watch)
            except (MediaMCPError, Stopped):
                raise
            except Exception as exc:
                if not watch.accepted:
                    raise BackendError(f"{_why(exc)}; nothing was moved, try again later") from exc
                log.exception("job %s: the exchange broke off after files began to move", job_id)
                raise BackendError(f"the exchange broke off ({_why(exc)}). Do not repeat it: media-mcp looks where each file is and says so in "
                                   "`replace` (media_job_status) as soon as the NAS answers") from exc
        except MediaMCPError as exc:
            if watch.accepted and not self._stop.is_set():
                self._settle_later(job_id)  # should the record still say that it is running
            self._audit.write(event="media_replace", caller=caller.sub, caller_label=caller.label, job_id=job_id,
                              outcome="failed" if watch.accepted else "refused", plan_id=plan_id, **word.record, reason=str(exc))
            raise

    @staticmethod
    def _allowed(shown: _Shown, word: _Word) -> list[str]:
        """The files of the list that may be moved with what the user said. MediaMCPError when there is none."""
        if shown.undo:
            if not word.confirmed:
                raise MediaMCPError("refused, nothing was moved: episodes are only put back after the user agreed to this list. Show it to "
                                    "them, and when they said yes pass its plan_id and user_confirmed=true")
            return list(shown.codes)
        # an approved episode that is not there to exchange is reported (_carry_out) and keeps no other one back
        files = [f for f, code in shown.codes.items() if code in word.approved or (word.asked and f not in shown.held)]
        if files:
            return files
        if word.approved:
            why = {**{e["episode"]: "exchanged already" for e in shown.exchanged}, **{r["episode"]: r["refused"] for r in shown.refused}}
            raise MediaMCPError("refused, nothing was moved: none of user_approved_episodes can be exchanged with this list: "
                                + "; ".join(f"{code}: {why.get(code, 'not in it')}" for code in word.approved[:10])
                                + ". It has: " + ", ".join(list(shown.codes.values())[:20]))
        if not word.asked:
            raise MediaMCPError(
                "refused, nothing was moved: library files are only exchanged when the user asked for it. When they did ask to have this "
                "series or these episodes exchanged, pass user_asked=true with this plan_id, no other question is needed. When they did "
                "not, tell them what would get better and ask. user_confirmed is only for undo=true")
        raise MediaMCPError(
            "refused, nothing was moved: every episode of this list needs the user's own word: "
            + "; ".join(f"{h['episode']}: {', '.join(h['doubts'])}" for h in list(shown.held.values())[:10])
            + ". Show them these episodes with the reasons and ask. Pass the ones they said yes to in user_approved_episodes, with this plan_id")

    # ---- what must hold, whoever asks ----

    @staticmethod
    def _refuse(job: dict[str, Any]) -> None:
        job_id, status = job["id"], str(job.get("status"))
        if job.get("type") not in ("tv", "anime"):
            raise MediaMCPError(f"job {job_id} is of type {job.get('type')}: only episodes of a series (tv / anime) are exchanged")
        refuse_while_extracting(job)
        if status not in ("downloaded", "organized", "done"):
            raise ConflictError(f"job {job_id} is {status}: {NOT_NOW.get(status, 'not a finished download')}. Nothing was moved")

    @staticmethod
    def _staging(job: dict[str, Any]) -> str:
        """The job's staging dir below VideoStation, when the record names the one a job of this id and type has."""
        root, prefix = STAGING[job["type"]]
        path, staging = f"{prefix}/{job['id']}", job.get("staging") or {}
        if (staging.get("root"), _staging_path(staging)) != (root, path) or root != ROOT:
            raise ConflictError(f"job {job['id']} does not record {root}/{path} as its staging folder; nothing was moved")
        return path

    @staticmethod
    def _placed(job: dict[str, Any]) -> list[dict[str, Any]]:
        """The files of the job that are in the library; those of a `done` job were confirmed by Jellyfin."""
        if job.get("status") == "downloaded":  # a plan it has is only one of a dry run
            return []
        moves = list((job.get("organize_plan") or {}).get("moves") or [])
        if job.get("status") == "done":
            moves = [{**m, "in_jellyfin": True} if m.get("kind") == "video" else m for m in moves]
        return moves

    # ---- the dry run ----

    async def _preview(self, job_id: str, caller: Caller, request: dict[str, Any]) -> dict[str, Any]:
        job = await anyio.to_thread.run_sync(self._jobs.get, job_id)
        self._refuse(job)
        plan = await self._plan(job, request)
        if not plan.undo:
            await self._describe(plan)
        for e in plan.episodes:
            e.pop("_quality", None)
        held = {e["file"]: self._held_view(e) for e in plan.episodes if e.get("doubts")}
        out: dict[str, Any] = {
            "job_id": job_id, "dry_run": True, "undo": plan.undo, "series": f"{ROOT}/{plan.series}" if plan.series else None,
            "episodes": plan.episodes, "possible": len(plan.swaps), "refused_count": len(plan.refused), **plan.facts,
        }
        if not plan.undo:
            out["held_back"] = [h["episode"] for h in held.values()]
        if plan.refused:
            out["refused"] = f"{len(plan.refused)} of {len(plan.episodes)} file(s) cannot be exchanged (episodes[].refused says why)"
        if not plan.swaps or (plan.undo and plan.refused):
            out["next"] = ("nothing was moved, and there is no plan_id because "
                           + ("not every file asked for can be put back. Call the dry run again with files=[...] naming only those that can be"
                              if plan.undo else "none of these files can be exchanged"
                              + (", those in already_exchanged were before" if plan.facts.get("already_exchanged") else "")
                              + (". " + REFUSED_NEXT if plan.refused else "")))
            return out
        plan_id = f"r-{secrets.token_hex(6)}"
        self._plans[plan_id] = _Shown(
            job_id, caller.sub, dict(request), plan.undo, {s["file"]: s["episode"] for s in plan.swaps},
            {s["file"]: _fingerprint(s) for s in plan.swaps}, held, plan.refused, plan.facts.get("already_exchanged") or [])
        while len(self._plans) > MAX_PLANS:
            self._plans.popitem(last=False)
        out["plan_id"] = plan_id
        out["next"] = self._next(plan, len(held))
        return out

    @staticmethod
    def _next(plan: _Plan, held: int) -> str:
        """After the dry run: how to go on with its plan_id."""
        if plan.undo:
            return ("nothing was moved. Show the user every episode of this list that would be put back, and ask. Only when they said yes to it: "
                    "media_replace(job_id, plan_id=<this plan_id>, user_confirmed=true). Any other choice of episodes needs a new dry run")
        steps, sure = ["nothing was moved"], len(plan.swaps) - held
        if sure:
            steps.append(f"{sure} episode(s) can be exchanged right away: when the user asked to have this series or these episodes exchanged, do it "
                         "now without another question, media_replace(job_id, plan_id=<this plan_id>, user_asked=true). When they did not ask for "
                         "it, tell them what would get better and ask first")
        if held:
            steps.append(f"{held} episode(s) in held_back stay as they are, episodes[].doubts says why: " + (
                "exchange the others first, then ask about these, all at once" if sure else
                "show them to the user with the reasons and ask, all at once. For the ones they said yes to: media_replace(job_id, "
                "plan_id=<this plan_id>, user_approved_episodes=[\"S01E05\", ...])"))
        if plan.refused:
            steps.append(f"{len(plan.refused)} file(s) cannot be exchanged and keep no other one back. " + REFUSED_NEXT)
        return ". ".join(steps)

    @staticmethod
    def _held_view(entry: dict[str, Any]) -> dict[str, Any]:
        """An episode with doubts, as the user has to see it."""
        def short(f: dict[str, Any]) -> dict[str, Any]:
            return {k: f[k] for k in ("file", "size", "resolution", "duration") if k in f}

        return {"episode": entry["episode"], "file": entry["file"], "doubts": entry["doubts"], "old": [short(f) for f in entry["old"]],
                "new": short(entry["new"])}

    async def _plan(self, job: dict[str, Any], request: dict[str, Any]) -> _Plan:
        if request.get("undo"):
            return await anyio.to_thread.run_sync(self._plan_undo, job, request.get("files"))
        return await self._plan_replace(job, request)

    @staticmethod
    def _params(job: dict[str, Any], request: dict[str, Any]) -> dict[str, Any]:
        """The caller's title / year / season / numbers; without a title the one the job was organized under."""
        p = {k: request.get(k) for k in ("title", "year", "season", "episode_overrides")}
        naming = (job.get("organize_plan") or {}).get("naming") or {}
        if not p["title"] and not (job.get("target") or {}).get("title") and job.get("status") != "downloaded":
            p.update(title=naming.get("title"), year=p["year"] or naming.get("year"))
        return p

    def _candidates(self, job: dict[str, Any], chosen: list[str] | None) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
        """(every file in the job folder that belongs to the download, the videos asked for, what to say about names that stand for none:
        `refused` entries, `already_exchanged`, `in_the_folder`). A video whose exchange stopped half way counts as there, wherever it is."""
        spath = self._staging(job)
        if self._gone(spath):
            files: list[dict[str, Any]] = []
        else:
            tree = without_replaced(job, _content_tree(self._storage.tree(ROOT, spath, strict=True)))
            if tree["other"]:
                raise MediaMCPError(f"the download contains symlinks or special files ({', '.join(tree['other'][:5])}); refusing")
            files = tree["files"]
        if job.get("status") == "downloaded":  # once a part of it is in the library it cannot be unpacked any more
            Pipeline._check_archives(job, files, False)
        there = {f["path"] for f in files}
        files = files + [{"path": s["file"], "size": s["in"][0]["size"]} for s in unfinished_swaps(job) if s["file"] not in there]
        if chosen is None:
            if not files:
                raise ConflictError(f"job {job['id']}: no file of the download is left in its folder; nothing to exchange with")
            videos = main_videos(files)
            if not videos:
                raise MediaMCPError("there is no video file in the job's folder")
            return files, videos, {}
        names = list(dict.fromkeys(str(c).removeprefix(f"{ROOT}/{spath}/").rstrip("/") for c in chosen))
        if not names or not all(names):
            raise MediaMCPError("files names no file; leave it out to look at every video left, or name the files")
        videos = main_videos([f for f in files if any(_names(n, f["path"]) for n in names)])
        come_along = {s["path"] for v in videos for s in subtitles_of(v, files)}
        refused, exchanged = [], []
        for n in names:
            own = [f["path"] for f in files if _names(n, f["path"])]
            if any(_names(n, v["path"]) for v in videos) or (own and come_along.issuperset(own)):
                continue
            done = [s for s in (job.get("replace") or {}).get("swaps") or [] if s.get("state") == "done" and _names(n, s["file"])]
            placed = [m for m in self._placed(job) if _names(f"{spath}/{n}", m["from"])]
            if own:
                why = "there is no video to exchange in it: subtitles go with their video, samples are left out"
            elif done:
                exchanged += [{"episode": s["episode"], "file": s["file"]} for s in done]
                continue
            elif placed:
                why = f"it is not in the job's folder any more, media_organize placed it as {ROOT}/{placed[0]['to']}"
            else:
                why = "it is not in the job's folder (paths are relative to that folder, in_the_folder shows some)"
            refused.append({"file": n, "episode": None, "refused": why})
        apart: dict[str, Any] = {"refused": refused}
        if exchanged:
            apart["already_exchanged"] = exchanged
        if refused:
            apart["in_the_folder"] = [f["path"] for f in files[:10]]
        return files, videos, apart

    @staticmethod
    def _numbers_given(target: dict[str, Any], p: dict[str, Any]) -> tuple[int | None, dict[str, in_library.Number], dict[str, str]]:
        """(the default season, {file: the number given for it}, {file: why the one given is not possible})."""
        season, overrides = Pipeline._bound_episodes(target, {**p, "episode_overrides": {}})
        given, wrong = {path: number for path, v in overrides.items() if (number := parse_override(v))}, {}
        for path, value in (p["episode_overrides"] or {}).items():
            number = parse_override(value)
            try:
                Pipeline._bound_episodes(target, {**p, "episode_overrides": {path: value}})
            except ConflictError as exc:
                wrong[path] = str(exc)
                continue
            if number is None:
                wrong[path] = f"episode_overrides[{path!r}] must look like S01E02"
            else:
                given[path] = number
        return season, given, wrong

    def _gone(self, path: str) -> bool:
        try:
            return self._storage.plain_stat(ROOT, path) is None
        except PathError:
            return False

    async def _plan_replace(self, job: dict[str, Any], request: dict[str, Any]) -> _Plan:
        files, videos, apart = await anyio.to_thread.run_sync(self._candidates, job, request.get("files"))
        target, p = job_target(job), self._params(job, request)
        title, year = Pipeline._bound_title(target, p)
        title, year = clean_name(title), check_year(year)
        season, given, misnumbered = self._numbers_given(target, p)

        def season_of(path: str) -> int | None:  # the numbers of a checked download are fixed
            return season if season is not None or "episodes" in target else _written_season(job, path)

        half = {s["file"]: s for s in unfinished_swaps(job)}
        cannot = [{"file": v["path"], "episode": None, "refused": misnumbered[v["path"]]} for v in videos
                  if v["path"] in misnumbered and v["path"] not in half] + apart.pop("refused", [])
        videos = [v for v in videos if v["path"] not in misnumbered or v["path"] in half]
        for entry in cannot:  # which episode it would have been, for the user and for user_approved_episodes
            own = [given[entry["file"]]] if entry["file"] in given else episode_numbers(entry["file"], season_of(entry["file"]))
            if own and in_library.is_video(entry["file"]):
                entry["episode"] = episode_code(own[0])
        fresh = [v for v in videos if v["path"] not in half]
        numbers = {v["path"]: episode_numbers(v["path"], season_of(v["path"])) for v in fresh}
        numbers = {path: [given[path]] if path in given and len(own) < 2 else own for path, own in numbers.items()}
        library = LIBRARIES[job["type"]]
        look: dict[str, Any] = {"files": [], "library": {}}
        if fresh:
            look = await in_library.look(self._storage, self._jellyfin, self._base, library=library, title=title, year=year,
                                         videos=fresh, numbers=numbers)
        folders, listed, why = look["library"].get("folders") or [], {}, ""
        if len(folders) == 1:
            listed, why = await self._listed(folders[0].removeprefix(f"{ROOT}/"))
            why = why or look["library"].get("jellyfin_note", "")
        plan = await anyio.to_thread.run_sync(self._pair, job, files, videos, numbers, half, look, library, title, listed, why)
        for entry in plan.episodes:
            path = entry["file"]
            if "refused" not in entry and path not in half and (doubts := _only_said(job, path, numbers[path][0])):
                entry["doubts"] = doubts
        plan.episodes += cannot
        plan.facts.update(apart)
        plan.naming = {"title": title, "year": year, "tmdb_id": None, "season": season}
        plan.facts["library"] = look["library"]
        wrong = unknown_overrides(p["episode_overrides"] or {}, [f["path"] for f in files])
        if wrong:
            plan.facts["note"] = wrong.lstrip("; ")
        return plan

    def _pair(self, job: dict[str, Any], files: list[dict[str, Any]], videos: list[dict[str, Any]],
              numbers: dict[str, list[in_library.Number]], half: dict[str, dict[str, Any]], look: dict[str, Any], library: str,
              title: str, listed: dict[str, dict[str, Any]], not_listed: str) -> _Plan:
        """The library file(s) each video would replace and the moves for it, or why not (worker thread)."""
        spath, report = self._staging(job), look["library"]
        folders = [f.removeprefix(f"{ROOT}/") for f in report.get("folders") or []]
        plan = _Plan(undo=False, folder=self._folder_name(job, spath))
        problem, there = "", []
        placed = self._placed(job)
        own_series = {"/".join(m["to"].split("/")[:2]) for m in placed}
        if len(folders) > 1:
            problem = f"several library folders have this title ({', '.join(folders)}); pass the year"
        elif report and not report["checked"]:
            problem = report["reason"]
        elif folders and own_series and folders[0] not in own_series:
            problem = (f"this job was organized into {', '.join(sorted(own_series))}, not into {folders[0]}: that is not the same series")
        elif folders and not self._storage.is_plain_dir(ROOT, folders[0]):
            problem = f"{ROOT}/{folders[0]} is a link; links are not followed"
        elif folders:
            found, why = self._storage.find_files(ROOT, folders[0], lambda name: True, LOOK_TIMEOUT)
            there, problem = [f["path"] for f in found], f"{UNKNOWN}: {why}" if why else ""
            plan.listed = in_library.on_nas(listed, set(there))
            if not problem and (not_listed or not in_library.listed_codes(plan.listed)):
                problem = (f"{UNKNOWN}: Jellyfin does not say which episodes it has now ({not_listed or 'it lists none of this series'}), so "
                           "neither another old copy nor an episode missing afterwards would be noticed. Try again later, after "
                           "jellyfin_scan when the series is new")
        plan.series = folders[0] if len(folders) == 1 else ""
        facts: dict[str, list[dict[str, Any]]] = {}
        for entry in look["files"]:
            facts.setdefault(entry["file"], []).append(entry)
        wanted: dict[str, list[str]] = {}
        for path, own in numbers.items():
            for n in own:
                wanted.setdefault(episode_code(n), []).append(path)
        own_files = {m["to"] for m in placed}
        for v in videos:
            entry: dict[str, Any] = {"file": v["path"], "episode": None}
            plan.episodes.append(entry)
            if v["path"] in half:
                swap = {**half[v["path"]]}
                entry.update(episode=swap["episode"], unfinished="an earlier exchange of this episode stopped half way; this finishes it "
                             "(undo=true puts the old file back instead)", **self._files_view(swap))
                if self._state(swap) == "lost":
                    entry["refused"] = self._missing(swap)
                else:
                    plan.swaps.append(swap)
                continue
            own = numbers[v["path"]]
            code = entry["episode"] = episode_code(own[0]) if own else None
            why = (contradiction(_in_share(job, v["path"]), own[0]) if own else "") or problem or self._not_certain(code, own, facts.get(v["path"]) or [], wanted, own_files)
            swap = None
            if not why:
                try:
                    swap = self._swap(plan, v, files, own[0], facts[v["path"]][0], there, spath, library, title)
                except (MediaMCPError, OSError) as exc:
                    why = _why(exc)
            if swap is None:
                entry["refused"] = why
                held = (facts.get(v["path"]) or [{}])[0]
                entry.update({k: held[k] for k in ("in_library", "maybe_in_library") if held.get(k)})
                continue
            plan.swaps.append(swap)
            entry.update(self._files_view(swap))
            entry["_quality"] = facts[v["path"]][0]
        return plan

    @staticmethod
    def _not_certain(code: str | None, own: list[in_library.Number], facts: list[dict[str, Any]], wanted: dict[str, list[str]],
                     own_files: set[str]) -> str:
        """Why this video cannot be exchanged for a library file, or ""."""
        if code is None:
            return "its name gives no episode number; episode_overrides can give one"
        if len(own) > 1:
            return ("it holds several episodes (" + ", ".join(episode_code(n) for n in own) + "), but the library names a file after one; "
                    "it is not exchanged")
        if len(wanted[code]) > 1:
            return f"several of the files asked for are {code} ({', '.join(wanted[code][:5])}); name only one of them in files"
        held = facts[0] if facts else {}
        if held.get("note") or held.get("in_library") is None:  # a library video nobody can number, a dispute, a link ...
            return (f"{UNKNOWN}: which files of the library are {code} is not certain, so an old copy could stay behind: "
                    f"{held.get('note', 'not known')}")
        if not held["in_library"]:
            return f"the library does not hold {code}; media_organize places it"
        for old in held["in_library"]:
            why = contradiction(old["file"].split("/", 3)[-1], own[0])
            if why:
                return f"{UNKNOWN}: {old['file']}: {why}"
            more = sorted(set(old["by_name"] + old["by_jellyfin"]) - {code})
            if more:
                return f"{old['file']} also holds {', '.join(more)}, which would be missing afterwards"
            if old["file"].removeprefix(f"{ROOT}/") in own_files:
                return (f"{old['file']} was put there by this very job; it is not exchanged for another file of the same job (after an exchange "
                        "undo=true puts the earlier file back first)")
        return ""

    def _swap(self, plan: _Plan, video: dict[str, Any], files: list[dict[str, Any]], number: in_library.Number, held: dict[str, Any],
              there: list[str], spath: str, library: str, title: str) -> dict[str, Any]:
        """The record of one exchange: `out` = library files -> job folder, `in` = files of the job -> library."""
        out, incoming = [], []
        aside = f"{spath}/{plan.folder}"
        olds = [f["file"].removeprefix(f"{ROOT}/") for f in held["in_library"]]
        for old in olds:
            out.append(self._move(old, f"{aside}/{old}{SUFFIX}", "video"))
        for old in olds:
            for f in belongs_to(old, there):
                if all(f != m["from"] for m in out):
                    kind = _SUBTITLES if posixpath.splitext(f)[1].lower() in SUBTITLE_EXT else "attached"
                    out.append(self._move(f, f"{aside}/{f}{SUFFIX}", kind))
        to = episode_target(library, plan.series.split("/", 1)[1], title, number, video["path"])
        tmdb = re.search(r"\[tmdbid-(\d+)\]", plan.series)
        incoming.append({**self._move(f"{spath}/{video['path']}", to, "video"), "season": number[0], "episode": number[1],
                         "tmdb_id": int(tmdb.group(1)) if tmdb else 0})
        stem, name = posixpath.splitext(to)[0], posixpath.splitext(posixpath.basename(video["path"]))[0]
        for sub in subtitles_of(video, files):
            incoming.append(self._move(f"{spath}/{sub['path']}", stem + posixpath.basename(sub["path"])[len(name):], _SUBTITLES))
        leaving = {m["from"] for m in out}
        for m in incoming:
            if m["to"] not in leaving and self._storage.plain_stat(ROOT, m["to"]) is not None:
                raise ConflictError(f"{ROOT}/{m['to']} exists and is not one of the files that would be replaced")
        for m in out:
            if self._storage.plain_stat(ROOT, m["to"]) is not None:
                raise ConflictError(f"{ROOT}/{m['to']} exists already")
        return {"file": video["path"], "episode": episode_code(number), "out": out, "in": incoming}

    def _move(self, src: str, dst: str, kind: str) -> dict[str, Any]:
        st = self._storage.plain_stat(ROOT, src)
        if st is None:
            raise PathError(f"{ROOT}/{src} is not there any more")
        return {"from": src, "to": dst, "kind": kind, "size": st.st_size, "mtime": st.st_mtime_ns}

    def _folder_name(self, job: dict[str, Any], spath: str) -> str:
        """The folder for replaced files: the job's own, else a name the download does not use."""
        name, n = replaced_dir(job), 1
        while not name:
            candidate = FOLDER if n == 1 else f"{FOLDER}-{n}"
            if self._gone(f"{spath}/{candidate}"):
                name = candidate
            n += 1
        return name

    @staticmethod
    def _files_view(swap: dict[str, Any]) -> dict[str, Any]:
        new = swap["in"][0]
        videos = [m for m in swap["out"] if m["kind"] == "video"]
        others = [f"{ROOT}/{m['from']}" for m in swap["out"] if m["kind"] != "video"]
        return {
            "old": [{"file": f"{ROOT}/{m['from']}", "size": m["size"], "moves_to": f"{ROOT}/{m['to']}"} for m in videos],
            "new": {"size": new["size"], "moves_to": f"{ROOT}/{new['to']}", "subtitles": len(swap["in"]) - 1},
            **({"leaves_with_the_old_file": others} if others else {}),
        }

    # ---- better or not: resolution and duration ----

    async def _describe(self, plan: _Plan) -> None:
        """Add resolution, duration, `doubts` and `warnings` to the episodes. Those there was no time to look at are refused: that is no
        doubt the user could do anything about."""
        shown = [(e, s) for e in plan.episodes for s in plan.swaps if s["file"] == e["file"] and "_quality" in e]
        if not shown:
            return
        paths = [m["from"] for _, s in shown for m in [s["in"][0], *(o for o in s["out"] if o["kind"] == "video")]]
        measured = await anyio.to_thread.run_sync(self._measure_all, paths)
        for entry, swap in shown:
            if any(m["from"] not in measured for m in [swap["in"][0], *(o for o in swap["out"] if o["kind"] == "video")]):
                entry["refused"] = ("there was no time left in this call to look at its resolution and duration. Nothing to ask the user about: "
                                    "make another list with files=[...] naming the ones with this reason")
                entry.pop("doubts", None)
                plan.swaps.remove(swap)
                continue
            known = {f["file"].removeprefix(f"{ROOT}/"): f for f in entry["_quality"]["in_library"]}
            new = self._quality(measured.get(swap["in"][0]["from"]) or {}, entry["_quality"], None)
            entry["new"].update({k: v for k, v in new.items() if k != "_seconds"})
            warnings, doubts = list(entry.get("warnings") or []), list(entry.get("doubts") or [])
            if new.get("cut_off"):
                doubts.append("the new file is cut off: its own header states more data than it has")
            videos = [m for m in swap["out"] if m["kind"] == "video"]
            for view, m in zip(entry["old"], videos):
                old = self._quality(measured.get(m["from"]) or {}, known.get(m["from"]) or {}, (plan.listed.get(m["from"]) or {}).get("seconds"))
                view.update({k: v for k, v in old.items() if k != "_seconds"})
                doubts += self._doubts(old, new)
                if loosely_numbered(entry["file"]) and old["_seconds"] and (new["_seconds"] or 0) > old["_seconds"] * LONGER:
                    doubts.append(f"its name can be read in more than one way and the new file is much longer than the old one ({new['duration']} "
                                  f"instead of {old['duration']}); it may hold several episodes")
            if len(videos) > 1:
                warnings.append(f"the library holds {len(videos)} files of this episode; all of them would be moved out")
            subtitles = sum(m["kind"] == _SUBTITLES for m in swap["out"])
            if subtitles and not entry["new"]["subtitles"]:
                warnings.append(f"{subtitles} subtitle file(s) leave with the old file and the new one brings none of its own (whether it has "
                                "embedded ones was not looked at)")
            for key, texts in (("doubts", doubts), ("warnings", warnings)):
                if texts:
                    entry[key] = list(dict.fromkeys(texts))

    def _measure_all(self, paths: list[str]) -> dict[str, dict[str, Any]]:
        """{path: what its header says, {} when nothing}. A path that is missing here was not reached in time."""
        deadline = time.monotonic() + MEASURE_TIMEOUT
        out: dict[str, dict[str, Any]] = {}
        for path in paths:
            if time.monotonic() >= deadline or self._stop.is_set():
                break
            out[path] = {}
            try:
                st = self._storage.plain_stat(ROOT, path)
                if st is not None:
                    with self._storage.open_plain(ROOT, path) as f:
                        out[path] = measure(f, st.st_size)
            except (MediaMCPError, OSError) as exc:
                log.info("cannot measure %s (%s)", path, type(exc).__name__)
        return out

    async def _listed(self, series: str) -> tuple[dict[str, dict[str, Any]], str]:
        """What Jellyfin lists for the series, or why that is not known."""
        with anyio.move_on_after(JELLYFIN_TIMEOUT):
            try:
                return await in_library.series_files(self._jellyfin, self._base, *series.split("/", 1)), ""
            except MediaMCPError as exc:
                return {}, str(exc)
        return {}, f"Jellyfin did not answer within {JELLYFIN_TIMEOUT:g}s"

    @staticmethod
    def _quality(measured: dict[str, Any], known: dict[str, Any], seconds: float | None) -> dict[str, Any]:
        """As measured in the file itself, else what Jellyfin or the name says, else 没查到."""
        out: dict[str, Any] = {"resolution": known.get("resolution") or UNKNOWN}
        if known.get("resolution"):
            out["resolution_from"] = known["resolution_from"]
        if measured.get("width"):
            out.update(resolution=f"{measured['width']}x{measured['height']}", resolution_from="file")
        seconds = measured.get("seconds") or seconds
        out.update(duration=_clock(seconds) if seconds else UNKNOWN, _seconds=seconds)
        if measured.get("cut_off"):
            out["cut_off"] = True
        return out

    @staticmethod
    def _doubts(old: dict[str, Any], new: dict[str, Any]) -> list[str]:
        """Why this exchange may be none for the better; [] = the new file is certainly not shorter and has a higher resolution."""
        out = []
        both = (("old", old), ("new", new))
        unknown = [which for which, q in both if not q["_seconds"]]
        if unknown:
            out.append(f"{UNKNOWN}: the duration of the {' and the '.join(unknown)} file, so whether the new one is complete is not known")
        elif new["_seconds"] < old["_seconds"] * SHORTER and old["_seconds"] - new["_seconds"] > SHORTER_SECONDS:
            out.append(f"the new file is {_clock(old['_seconds'] - new['_seconds'])} shorter than the old one ({new['duration']} instead of "
                       f"{old['duration']}); it may be incomplete or another cut")
        a, b = _lines(old), _lines(new)
        if a is None or b is None:
            out.append(f"{UNKNOWN}: whether the resolution is higher, that of the "
                       + " and the ".join(which + " file" + ("" if q["resolution"] == UNKNOWN else f" ({q['resolution']} is only what a name says)")
                                          for which, q in both if _lines(q) is None) + " could not be measured")
        elif b < a * HIGHER:
            out.append(f"the new file has {'a lower' if b * HIGHER < a else 'no higher'} resolution ({new['resolution']}, the old one "
                       f"{old['resolution']})")
        return out

    # ---- putting files back ----

    def _plan_undo(self, job: dict[str, Any], chosen: list[str] | None) -> _Plan:
        spath = self._staging(job)
        swaps = [s for s in (job.get("replace") or {}).get("swaps") or [] if s.get("state") != "back"]
        if not swaps:
            raise ConflictError(f"job {job['id']} has no exchanged episode to put back")
        if chosen is not None:
            names = [str(c).removeprefix(f"{ROOT}/{spath}/").rstrip("/") for c in chosen]
            picked = [s for s in swaps if any(s["file"] == n or s["file"].startswith(f"{n}/") for n in names if n)]
            unknown = [n for n in names if not n or not any(s["file"] == n or s["file"].startswith(f"{n}/") for s in picked)]
            if unknown or not names:
                raise MediaMCPError(f"files: not exchanged by this job: {', '.join(unknown[:5]) or '(none named)'}; it exchanged: "
                                    + ", ".join(s["file"] for s in swaps[:10]))
            swaps = picked
        plan = _Plan(undo=True, folder=replaced_dir(job), series="/".join(swaps[0]["in"][0]["to"].split("/")[:2]))
        for s in swaps:
            vacated = {m["to"] for m in s["in"]}

            def taken(m: dict[str, Any]) -> bool:
                return m["from"] not in vacated and self._where(m) == "to" and not self._gone(m["from"])

            # e.g. Jellyfin wrote a new .nfo for the new file: that one stays, and so does the old one in the job folder
            stays = [m for m in s["out"] if m["kind"] != "video" and taken(m)]
            swap = {**s, "out": [m for m in s["out"] if m not in stays], "stays": [*(s.get("stays") or []), *stays]}
            entry: dict[str, Any] = {
                "file": s["file"], "episode": s["episode"],
                "back_in_the_library": [f"{ROOT}/{m['from']}" for m in swap["out"]],
                "back_in_the_job_folder": [f"{ROOT}/{m['from']}" for m in swap["in"]]}
            if swap["stays"]:
                entry["stays_in_the_job_folder"] = [f"{ROOT}/{m['to']}" for m in swap["stays"]]
            blocked = [m["from"] for m in swap["out"] if taken(m)]
            if self._state(swap) == "lost":
                entry["refused"] = f"it cannot be put back (cleaned up?): {self._missing(swap)}"
            elif blocked:
                entry["refused"] = f"{ROOT}/{blocked[0]} is another file now; nothing is overwritten"
            else:
                plan.swaps.append(swap)
            plan.episodes.append(entry)
        return plan

    # ---- where the files are ----

    def _where(self, move: dict[str, Any]) -> str:
        try:
            return self._storage.where_is(ROOT, move)
        except PathError:  # a link or a folder in its place
            return "neither"

    def _where_now(self, move: dict[str, Any]) -> str:
        try:
            return self._where(move)
        except OSError:
            return "not known, the NAS cannot be read"

    def _state(self, swap: dict[str, Any]) -> str:
        """done = exchanged, back = as before, half = stopped in between, lost = a file is in neither place, whichever
        one it is: then nobody but the user can say what is to become of the others."""
        at = {self._where(m) for m in swap["out"] + swap["in"]}
        return "lost" if "neither" in at else "done" if at == {"to"} else "back" if at == {"from"} else "half"

    def _missing(self, swap: dict[str, Any]) -> str:
        return ("a file of this exchange is missing or was changed (" + ", ".join(
            f"{ROOT}/{m['from']} or {ROOT}/{m['to']}" for m in swap["out"] + swap["in"] if self._where(m) == "neither")
            + "). Nothing is moved, what is still there stays where it is: tell the user. Once the file is back this can be tried again")

    # ---- carrying it out ----

    async def _carry_out(self, job_id: str, caller: Caller, plan_id: str, shown: _Shown, word: _Word, files: list[str],
                         watch: CallerWatch) -> dict[str, Any]:
        """`files` = the ones of the list that may be moved (`_allowed`)."""
        async with self._pipeline.organize_lock, self._pipeline.job_lock(job_id):
            with self._claims.hold(job_id, CLAIM):
                # again under the locks: another call may have used it up while this one waited
                if self._plans.get(plan_id) is not shown:
                    raise NotFoundError("this plan_id was used up meanwhile by another call; nothing was moved by this one. Look at `replace` in "
                                        "media_job_status(job_id), and make a new list with dry_run=true if something is left to do")
                job = await anyio.to_thread.run_sync(self._jobs.get, job_id)
                self._refuse(job)
                plan = await self._plan(job, shown.request)
                now = {s["file"]: s for s in plan.swaps}
                changed = [f for f in files if f not in now or _fingerprint(now[f]) != shown.moves[f]]
                if changed:
                    why = next((f" ({r['file']}: {r['refused']})" for r in plan.refused if r["file"] in changed), "")
                    raise ConflictError("the files in the library or in the job's folder are not the ones of that list any more ("
                                        + ", ".join(shown.codes[f] for f in changed[:10]) + "); nothing was moved. Make a new list with "
                                        "dry_run=true" + why)
                plan.swaps = [now[f] for f in files]
                record = word.record
                if not plan.undo:
                    for s in plan.swaps:  # one that stopped half way keeps what allowed it to begin
                        s.setdefault("allowed_by", "approved" if s["episode"] in word.approved else "asked")
                        if s["file"] in shown.held:
                            s["doubts"] = shown.held[s["file"]]["doubts"]
                    record.update(
                        held_back=[h for f, h in shown.held.items() if f not in files], refused=shown.refused,
                        already_exchanged=shown.exchanged, approved_not_in_list=shown.not_listed(word.approved),
                        not_asked_for=[code for f, code in shown.codes.items() if f not in files and f not in shown.held])
                await watch.commit_here(job_id)
                for other in [i for i, s in self._plans.items() if s.job_id == job_id]:
                    del self._plans[other]
                return await anyio.to_thread.run_sync(self._work, job, plan, caller, record)

    @staticmethod
    def _listed_before(job: dict[str, Any], plan: _Plan) -> dict[str, list[str]]:
        """{series: the episodes Jellyfin had before the exchange}, for the check after it (in_library.check_replaced). As long as an
        earlier exchange of the job was not confirmed, what was there before that one counts too."""
        rep = job.get("replace") or {}
        out = dict(rep.get("listed_before") or {})
        if plan.listed:
            pending = job.get("status") != "done" and any(s.get("state") != "back" for s in rep.get("swaps") or [])
            out[plan.series] = sorted(in_library.listed_codes(plan.listed) | set(out.get(plan.series, []) if pending else []))
        return out

    def _work(self, job: dict[str, Any], plan: _Plan, caller: Caller, said: dict[str, Any]) -> dict[str, Any]:
        """Worker thread, under the locks: record, move, record what became of it. `said` = what the user said, and what of the list
        is left out."""
        job_id, spath, library = job["id"], self._staging(job), LIBRARIES[job["type"]]
        for s in plan.swaps:  # whatever the record says: only between this library and this job's folder
            for m, src, dst in [(m, library, spath) for m in s["out"]] + [(m, spath, library) for m in s["in"]]:
                if not (m["from"].startswith(f"{src}/") and m["to"].startswith(f"{dst}/")):
                    raise PathError(f"refusing to move {ROOT}/{m['from']} to {ROOT}/{m['to']}")
        files = [s["file"] for s in plan.swaps]
        rep = job.get("replace") or {}
        record = {
            "status": "running", "undo": plan.undo, "dir": plan.folder, "running": files, "by": caller.sub, "by_label": caller.label,
            "started_at": _now(), "listed_before": self._listed_before(job, plan), **said,
            "swaps": [s for s in rep.get("swaps") or [] if s["file"] not in files] + plan.swaps,
        }
        first = {"root": ROOT, "library": library, "dest": plan.series, "left": [], "must_not_exist": [], "naming": plan.naming,
                 "planned_by": caller.sub, "planned_at": _now(), "dry_run": False, "conflicts": []}
        organize_plan = {**(first if job.get("status") == "downloaded" else job.get("organize_plan") or first), "moves": self._placed(job)}
        what = "putting back" if plan.undo else "exchanging"
        word = "agreed to" if plan.undo or not said["user_asked"] else "asked for"
        try:
            self._jobs.update(job_id, status="organizing", replace=record, organize_plan=organize_plan,
                              note=f"{what} {len(files)} episode(s), {word} by the user, requested by {caller.label}")
        except OSError as exc:  # an error does not say whether the NAS took the record
            self._until_written(lambda: self._settle(job_id, "the NAS did not take the record; nothing was moved"))
            raise BackendError(f"{_why(exc)}; nothing was moved, try again later") from exc
        why = ""
        for s in plan.swaps:
            if self._stop.is_set():
                why = "media-mcp was stopped before the rest"
                break
            moves = _back(s["out"] + s["in"]) if plan.undo else s["out"] + s["in"]
            try:
                self._carry(moves)
            except Exception as exc:
                if not isinstance(exc, (MediaMCPError, OSError)):
                    log.exception("job %s: exchanging %s crashed", job_id, s["episode"])
                why = f"{s['episode']}: {_why(exc)}"
                try:
                    self._carry(_back(moves))
                    why += "; this episode is as it was before"
                except Exception as again:
                    why += f"; it could not be brought back to where it was either: {_why(again)}"
                break
        job = self._until_written(lambda: self._settle(job_id, why))
        self._pipeline._prune_quietly(ROOT, spath)
        if job["status"] != "downloaded":  # it cannot be unpacked any more
            self._pipeline._drop_unpack_dir(ROOT, spath)
        self._report(job, files, caller.sub, caller.label)
        return self._result(job, files)

    def _carry(self, moves: list[dict[str, Any]]) -> None:
        for m in moves:
            self._storage.move_once(ROOT, m)

    def _until_written(self, step: Callable[[], dict[str, Any]]) -> dict[str, Any]:
        """Files were moved, so the job has to say where they are: again until the NAS answers and takes the record. When media-mcp stops
        first, the next start does it."""
        attempt = 0
        while True:
            try:
                return step()
            except (OSError, PathError) as exc:
                attempt += 1
                log.warning("media_replace: the outcome is not recorded yet (%s, attempt %d)", type(exc).__name__, attempt)
            if self._stop.wait(min(RETRY * attempt, RETRY_MAX)):
                raise _Stopping("media-mcp is stopping; `replace` in media_job_status says where each file is once it runs again")

    def _settle(self, job_id: str, why: str) -> dict[str, Any]:
        """Record where the files of a run are now. Only looks. OSError / PathError when the NAS cannot tell; the record is as before
        then."""
        job = self._jobs.get(job_id)
        rep = dict(job.get("replace") or {})
        if rep.get("status") != "running":
            return job
        running, spath, plan = set(rep.pop("running")), self._staging(job), job["organize_plan"]
        touched = [s for s in rep["swaps"] if s["file"] in running]
        for s in touched:
            s.update(state=self._state(s), by=rep["by"], at=_now())
        known = {m["from"]: m for m in plan["moves"]}
        incoming = [m for s in touched for m in s["in"]]
        moves = [m for m in plan["moves"] if m["from"] not in {i["from"] for i in incoming}]
        moves += [known.get(m["from"]) or {k: v for k, v in m.items() if k != "mtime"}
                  for m in incoming if self._where(m) in ("to", "both")]
        left = [] if self._gone(spath) else [
            f["path"] for f in without_replaced(job, _content_tree(self._storage.tree(ROOT, spath, strict=True)))["files"]]
        good = "back" if rep["undo"] else "done"
        ok = [s["episode"] for s in touched if s["state"] == good]
        rep.update(status="done" if len(ok) == len(touched) else "incomplete", finished_at=_now(), reason=why)
        # library files in the staging dir: never `downloaded`, which could be cancelled with everything in it
        kept = holds_replaced({"replace": rep})
        status = "organized"
        if not moves and not kept:
            status = "downloaded"
        elif unfinished_swaps({"replace": rep}):  # never `done` while the library may be without an episode
            status = "organized"
        elif moves and all(m.get("in_jellyfin") for m in moves if m.get("kind") == "video"):
            status = "done"
        changed = moves != plan["moves"]
        fields: dict[str, Any] = {
            "replace": rep, "organize_plan": {**plan, "moves": moves, "left": left} if status != "downloaded" else None,
            "partial": Pipeline._partial(ROOT, spath, moves, left) if status != "downloaded" else None,
            **({"ingest": None} if changed and job.get("ingest") else {}),
            **({"dest": f"{ROOT}/{plan['dest']}"} if moves and plan.get("dest") else {}),
        }
        others = [f"{s['episode']} {s['state']}" for s in touched if s["state"] != good]
        return self._jobs.update(
            job_id, status=status, **fields,
            note=f"{'put back' if rep['undo'] else 'exchanged'} {len(ok)} of {len(touched)} episode(s)"
            + (f"; the replaced files are in {ROOT}/{spath}/{rep['dir']}" if kept else "")
            + (f"; not: {', '.join(others[:10])}" if others else "") + (f"; {why}" if why else ""))

    # ---- answers ----

    @staticmethod
    def _touched(job: dict[str, Any], files: list[str]) -> list[dict[str, Any]]:
        return [s for s in (job.get("replace") or {}).get("swaps") or [] if s["file"] in files]

    def _report(self, job: dict[str, Any], files: list[str], sub: str, label: str, trigger: str = "call") -> None:
        rep = job["replace"]
        said = {k: rep[k] for k in ("user_asked", "user_confirmed", "user_approved_episodes") if k in rep}
        self._audit.write(
            event="media_replace", trigger=trigger, caller=sub, caller_label=label, job_id=job["id"], job_caller=job.get("caller", ""),
            outcome=rep["status"], undo=rep["undo"], **(said or {"user_confirmed": True}),  # one that a version before M-1071 began
            episodes=[{"episode": s["episode"], "state": s.get("state"), "new": s["in"][0]["to"],
                       "old": [m["from"] for m in s["out"]], "old_kept_as": [m["to"] for m in s["out"]],
                       **({} if rep["undo"] else {k: s[k] for k in ("allowed_by", "doubts") if k in s})}
                      for s in self._touched(job, files)],
            **({"held_back": [h["episode"] for h in rep["held_back"]]} if rep.get("held_back") else {}),
            **({"reason": rep["reason"]} if rep.get("reason") else {}))

    def _result(self, job: dict[str, Any], files: list[str]) -> dict[str, Any]:
        rep, touched = job["replace"], self._touched(job, files)
        good = "back" if rep["undo"] else "done"
        ok = [s for s in touched if s.get("state") == good]
        out: dict[str, Any] = {
            "job_id": job["id"], "status": job["status"], "undo": rep["undo"],
            "result": "done" if len(ok) == len(touched) else "incomplete" if ok else "failed",
            "put_back" if rep["undo"] else "exchanged": [
                {"episode": s["episode"], "library_file": [f"{ROOT}/{m['from']}" for m in s["out"]] if rep["undo"] else f"{ROOT}/{s['in'][0]['to']}"}
                for s in ok],
        }
        rest = [s for s in touched if s not in ok]
        if rest:
            untouched = "done" if rep["undo"] else "back"
            out["not_changed"] = [s["episode"] for s in rest if s["state"] == untouched]
            out["stopped_half_way"] = [{"episode": s["episode"], "state": s["state"], "files": [
                {"was": f"{ROOT}/{m['from']}", "goes_to": f"{ROOT}/{m['to']}", "is_at": self._where_now(m)} for m in s["out"] + s["in"]]}
                for s in rest if s["state"] != untouched]
            out["reason"] = rep["reason"]
        if not rep["undo"] and ok:
            out["old_files_in"] = f"{ROOT}/{self._staging(job)}/{rep['dir']}"
        out.update({k: rep[k] for k in ("held_back", "refused", "not_asked_for", "already_exchanged", "approved_not_in_list") if rep.get(k)})
        steps = []
        if rest:
            out["retry_files"] = [s["file"] for s in rest]
            steps.append("tell the user which episodes were not changed and why (reason); a new dry run with "
                         + ("undo=true and " if rep["undo"] else "") + "files=<retry_files> goes on with them"
                         + ("" if rep["undo"] else ", also with one that stopped half way, and with undo=true and only its file that one is put back"))
        if ok:
            steps.append(NEXT_REPLACED if not rep["undo"] else
                         "tell the user which episodes are back, and let Jellyfin look at the library again with "
                         f"jellyfin_scan(\"{LIBRARIES[job['type']]}\")")
        if rep.get("held_back"):
            steps.append("ask the user about the episodes in held_back, all at once and at the end: which they are, the old and the new file, and the "
                         "doubts. For the ones they say yes to make a new list with files=[...] naming only these, and when its doubts are "
                         "the ones they saw, pass its plan_id with user_approved_episodes=[...]. Do not clean up the job's folder before "
                         "they answered: the new files of these episodes are in it")
        if rep.get("refused"):
            steps.append("`refused` could not be exchanged. " + REFUSED_NEXT)
        if rep.get("not_asked_for"):
            steps.append("not_asked_for was left alone because user_asked was not given")
        if rep.get("approved_not_in_list"):
            steps.append("approved_not_in_list: the list had no such episode, so nothing was done for it. Look which file it is and make a list with it")
        out["next"] = "; ".join(steps)
        return out

    # ---- restart, shutdown ----

    async def resume(self) -> dict[str, int]:
        """At startup, before a tool may change anything: look, in the background, how far the runs got that were cut off. Raises when the
        records could not be read, then it has to be called again (server.py)."""
        running = [job["id"] for job in await anyio.to_thread.run_sync(self._jobs.all) if being_replaced(job)]
        for job_id in running:
            self._settle_later(job_id)
        return {"exchanges": len(running)}

    def _settle_later(self, job_id: str) -> None:
        if job_id not in self._tasks:
            task = self._tasks[job_id] = asyncio.get_running_loop().create_task(self._settle_cut_off(job_id))
            task.add_done_callback(lambda _: self._tasks.pop(job_id, None))

    async def _settle_cut_off(self, job_id: str) -> None:
        """Record how far this run got. Moves nothing. Again until the NAS answers; the job stays `organizing` until then."""
        attempt = 0
        while True:
            attempt += 1
            try:
                async with self._pipeline.job_lock(job_id):
                    await anyio.to_thread.run_sync(self._settle_one, job_id)
                return
            except NotFoundError:
                return
            except Exception:
                log.exception("job %s: cannot settle the interrupted exchange yet (attempt %d)", job_id, attempt)
            await asyncio.sleep(min(RETRY * attempt, RETRY_MAX))

    def _settle_one(self, job_id: str) -> None:
        job = self._jobs.get(job_id)
        if being_replaced(job):
            rep = job["replace"]
            job = self._settle(job_id, "media-mcp was restarted or the exchange broke off; nothing goes on by itself")
            self._report(job, list(rep["running"]), rep.get("by", ""), rep.get("by_label", ""), trigger="restart")

    async def wait_idle(self, timeout: float = 30.0) -> None:
        """Tests: wait until nothing runs in the background."""
        with anyio.fail_after(timeout):
            while self._tasks:
                await asyncio.gather(*list(self._tasks.values()), return_exceptions=True)
                await asyncio.sleep(0)

    def stop(self) -> None:
        """At shutdown: a run ends before its next episode (callwatch.finish waits for it)."""
        self._stop.set()
        for task in list(self._tasks.values()):
            task.cancel()
