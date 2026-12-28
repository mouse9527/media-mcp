"""MCP server: Streamable HTTP on /mcp (default port 8080).

Read-only tools (S1), the task tools (M-864): media_download / media_organize / media_ingest /
media_job_cancel, downloader_pause / downloader_resume, jellyfin_scan, and the Quark share transfer
(M-865): quark_status / quark_share_info / quark_share_save, resource search (M-916):
media_search / media_search_sources, and search candidates as download / transfer input (M-917):
media_download / quark_share_info / quark_share_save take `candidate_id`. Every /mcp request must come from a
whitelisted caller (auth.py); task tools record that caller on the job and in the audit log.
No tool deletes library files or overwrites anything (see pipeline.py / quark_transfer.py). The only deletion in
the Quark drive is a transfer's own job folder once the NAS copy checked out (M-994, quark_transfer.py);
quark_cleanup_retry repeats a failed one, quark_drive_cleanup lets the calling agent delete one the automatic cleanup
kept, after media-mcp checked it against the NAS again (M-1003). quark_transfer_recheck takes a transfer back that failed
while its files were still arriving on the NAS (M-1017); it only reads files and changes the job. media_extract unpacks
the zip files of a finished download inside its own staging dir, in the background (M-1021, extract.py). media_staging_cleanup
deletes what a job left in its own staging dir once its content is in the library (M-1047, staging_cleanup.py). media_replace
exchanges library episodes for better files of a download when the user asked for it (M-1050, M-1071, replace.py); the replaced files
go into that download's staging dir and are not deleted. jellyfin_fetch_skip_times has Jellyfin's TheIntroDB plugin fetch skip times
for what has none yet (skip_times.py); it never changes or deletes the ones that are there.
"""

from __future__ import annotations

import asyncio
import functools
import ipaddress
import logging
import os
from contextlib import asynccontextmanager
from contextvars import ContextVar
from typing import Any, Awaitable, Callable, Literal

import anyio
from mcp.server.fastmcp import Context, FastMCP
from mcp.types import ToolAnnotations
from starlette.requests import Request
from starlette.responses import JSONResponse

from . import __version__, callwatch
from .acquire import CandidateAcquirer
from .aria2 import Aria2Client
from .audit import AuditLog
from .auth import CallerAuthMiddleware, CallerResolver, caller_from_context
from .callwatch import CallerWatch
from .capacity import CapacityGuard
from .config import Settings
from .errors import AuthError, BackendError, CallerGoneError, CallTimeError, MediaMCPError, NotFoundError
from .extract import Extractor
from .guards import daily_limit_sentence, size_notice
from .introdb import IntroDBClient
from .jellyfin import JellyfinClient
from .jobs import NEXT_CHECK_EXTRACT, NEXT_CHECK_INGEST, NEXT_CHECK_LATER, JobClaims, JobStore
from .localtime import job_view, local_times, utc_now
from .openlist import OpenListClient
from .pipeline import Pipeline
from .quark import QuarkClient
from .quark_open import QuarkOpenAuth, TokenStore
from .quark_transfer import QuarkTransfer, saved_again_notice, season_given
from .replace import Replacer
from .search import SearchService
from .skip_times import SkipTimes
from .staging_cleanup import StagingCleaner
from .storage import Storage

log = logging.getLogger("media_mcp")

# M-991: where the daily-limit sentence goes; filled from settings.daily_job_limit (empty when it is effectively off)
DAILY_LIMIT_SLOT = "{DAILY_LIMIT}"

# M-995: how a caller follows a long-running job and what it does when the job is downloaded. Written for any
# agent platform: it names no client and no scheduling tool, the caller finds its own way to come back later
# (tests/test_server.py checks that no platform or tool name slips in).
FOLLOW_UP_SLOT = "{FOLLOW_UP}"
WHEN_DOWNLOADED_SLOT = "{WHEN_DOWNLOADED}"
FOLLOW_UP = """
Follow-up: downloads and transfers take a while, and an accepted job has not started yet: it may still fail while it
is prepared. Check media_job_status(job_id) after about a minute and tell the user the download has started only once
download_started is true (data is arriving on the NAS). While it is false, say it is accepted and being prepared
and check again in a few minutes.
Waiting: a few minutes fit inside this turn. When the next check (below) is further away, have your platform run you
again at that time, tell the user when you will be back, and end this turn: a long turn keeps the conversation busy,
shows the user nothing meanwhile and may be cut off without a word. Which of your platform's means you use is your
choice; if it has none, tell the user to ask you again later. Then check with media_job_status(job_id).
Times for the user: every time media-mcp returns is already Beijing time (+08:00, see time_zone; `now` = the
current time, progress.eta_at = the estimated finish); a time it cannot place keeps its value with a
<field>_time_zone note - do not tell that one as Beijing time. Tell the user those clock times or "in about N minutes";
convert a UTC time from elsewhere (a trailing Z or +00:00, e.g. from the platform) to Beijing time first.
The digits in a job_id are UTC and not a time to tell.
Next check in progress.remaining_minutes (while downloading), that is
(progress.total_bytes - progress.completed_bytes) / progress.speed_bps seconds, kept between
10 minutes and 2 hours; in 30 minutes when the speed is 0 or the total is not known yet (Quark transfers report
no speed). Still queued / downloading at a check -> arrange the next one the same way; failed / cancelled ->
tell the user why (error) and stop; downloaded -> see "When a job is downloaded".
`slow` in the status (more than a day still to go, or almost no speed for a long time): search again with media_search
using other wordings (original / English title, season, another resolution or release group, the other source type) and
give the user the sources you found, once per job. The user decides whether to switch: the job keeps running and is
cancelled only when the user says so.
Track one job with media_job_status(job_id); media_job_list is only for finding a job_id."""
# M-1049 (Owner 2026-12-23: the agent handles it by itself and asks when there is a problem): in the descriptions of the tools
# that find and start a download, because a gateway in between may replace the server's instructions with a line of its own.
# WHEN_DOWNLOADED says the same about what comes after the download.
ON_YOUR_OWN_SLOT = "{ON_YOUR_OWN}"
ON_YOUR_OWN = """
The user usually says one sentence ("is there X? download it"). Take it all the way into the library yourself:
- Choose the source yourself: trust high, really the thing asked for, complete, best resolution; it need not be the
  recommended one. When the library has part of a series, get what fills the gap; a full pack is fine when nothing smaller
  does. Start it, and say in one line what you chose and how big it is.
- Decide yourself which version to take, where films and specials go and whether episodes that are in the library
  already are needed.
- Ask only when the name fits several different works, no candidate that fits has trust high, a title, year or episode
  number stays unclear, a file in the library would have to be deleted, or replaced without the user having asked for that, or
  login, space or payment is in the way."""
AFTER_INGEST_SLOT = "{AFTER_INGEST}"
AFTER_INGEST = "\nAfter media_ingest: " + NEXT_CHECK_INGEST + "."
# M-1021: in the instructions and in media_job_status, before what to do with a downloaded job
ARCHIVES_SLOT = "{ARCHIVES}"
ARCHIVES = """
When a job is downloaded and holds archives (`archives` on the job): unpack them first with media_extract(job_id); it runs
in the background while the job stays downloaded. """ + NEXT_CHECK_EXTRACT[0].upper() + NEXT_CHECK_EXTRACT[1:] + "."
# M-1047: after a job is in the library, in the instructions and in the tools a caller uses last
CLEAN_UP_SLOT = "{CLEAN_UP}"
CLEAN_UP = """
Clean up afterwards: once what the user asked for is in the library (the job is done), delete what the job left in its own
staging folder yourself: archives, unpacked files that were not organized, other versions, and the library files media_replace
exchanged (`replaced`; once they are deleted the exchange cannot be undone, say so). media_staging_cleanup(job_id) lists it
and deletes nothing, media_staging_cleanup(job_id, dry_run=false) deletes it. For a Quark transfer whose drive copy is still there
(quark_cleanup is not done) also call quark_drive_cleanup(job_id), before or after, the order does not matter. This is your
decision and needs no question to the user; that the library does not hold some of these files is no reason to ask by itself. Ask
only when you cannot tell whether the user still wants them; files you left there because their season or episode is unclear are
such a case, settle these first. Then tell the user what was deleted and how much space it frees."""
WHEN_DOWNLOADED = """
When a job is downloaded: go on into the library without asking. The title and year (tv / anime: also the season)
must be known for sure - from the job's name (media_download fixes it there) or, for a job without a name (Quark
transfers), from what the user confirmed or the chosen search result states, or from the folder the library already
has for the same work. Pass the same title / year (tv / anime: season) to media_organize(job_id, ..., dry_run=true)
and then to media_organize(job_id, ...) itself, run media_ingest(job_id) for movie / tv / anime, and tell the user
what went into the library.
Place what is certain, whatever is unclear about the rest: when the dry run cannot place some files without a guess,
name the certain ones in files=[...], leave the others in the job's folder, and tell the user at the end which these are
and why. Only when the title, year or season of the whole job is unclear, move nothing and ask.
Which numbers can still be given with episode_overrides: in a Quark transfer those of any file. In a download only those of
files that have none yet (null in target.episodes of the job): the others were fixed before the download, and changing a
single one refuses the whole call, the certain files included. A file whose fixed number is wrong gets no override: leave it
out of files=[...] and report it. Films and specials of a series are season 0 (S00E01, ...), wherever a number can be given.
What the library already holds: the dry run of a movie / tv / anime job lists under `files` every video file in the
job's folder with its episode and, in in_library, the library files of the same episode (or movie) whatever their
extension, with size and, where known, resolution (resolution_from: jellyfin = measured, name = only what the name
says, search result = only what the title of the chosen result says). Compare resolutions by width: 3840x1600 is 2160p,
1920x800 is 1080p. Where yours and the one in the library differ, say so at the end; whether it is replaced is up to the user.
A file that holds several episodes has one entry for each (filed_as = the one it is named after): one being there
says nothing about the others. [] = none in library.folders; null = not known (`note`, library.reason), which does not
mean none. by_name / by_jellyfin = the episodes the file's name and Jellyfin state ([] = says nothing); where they
disagree about an episode it is not confirmed and the file is listed in maybe_in_library. library.unnumbered are library
videos whose episode cannot be told, library.other_year folders with the same title and another year that were not
looked into. `refused` = why the call would be refused as it is; nothing was moved. An episode that is there already
does not keep media_organize from placing yours next to it, only a file with the same name does. What to do is your
decision: files=[...] places only the files you name, the others stay in the job's folder and can be placed by a later
call.
An episode in the library that is worse than yours: media_replace compares and exchanges them. When the user asked to have this series
or these episodes exchanged for better ones, do it without another question; only episodes with a doubt wait for their word. When
they did not ask for it, exchange nothing: tell them what is better and ask.
A multi-season pack (files of several seasons, often with the same names in different folders): work out the season and
episode of every video file yourself from its folder and file name and pass them in episode_overrides (a download: to
media_download, see above); files where these leave a real doubt stay in the job's folder.
A game (type game) needs no title or year and no media_ingest: media_organize(job_id, dry_run=true) shows the names, then
media_organize(job_id) checks the files and puts them into share/games, and the job is done. A file whose own name does not
state its TitleID and version keeps its name; never make them up: pass title_id / version / title only when the user or the
source states them. Tell the user where each game is, which files kept their name and why (plan.games.kept_names), what may
have been there already (plan.games.maybe_there) and what was not placed (plan.left_in_staging).""" + AFTER_INGEST + CLEAN_UP

INSTRUCTIONS_TEMPLATE = """\
Home media pipeline.
Typical flow: media_download(source, type, name) or quark_share_save(...) -> come back later with
media_job_status(job_id) until `downloaded` -> media_organize(job_id, title, year, tmdb_id, ...) (moves the files
into the library; dry_run=true previews) -> media_ingest(job_id) for movie / tv / anime (Jellyfin scan; see
"After media_ingest") -> tell the user.{ON_YOUR_OWN}{FOLLOW_UP}{ARCHIVES}{WHEN_DOWNLOADED}
- media_download: http(s) direct links, magnet links, http(s) .torrent links. Checks NAS space
  (refuses when free space minus running downloads minus a keep-free reserve is below size x 1.2),
  existing targets, and at most 3 active downloads. Quark share links are not handled here.
- media_organize: movie -> Movie/<Title> (<Year>) [tmdbid-N]/; tv / anime -> TV|Anime/<Title> (<Year>) [tmdbid-N]/Season NN/<Title> SNNENN;
  game -> share/games/<Name> [TitleID][vN].nsp (see "When a job is downloaded"); other -> share/software/<kind>/ or share/os-images/<kind>/.
  Never overwrites: if a target exists nothing is moved. files=[...] places only a part of the job's files.
- media_replace: exchanges worse episodes in the library for the ones of a finished download. Always dry_run=true first, then with
  its plan_id: user_asked=true exchanges at once what is certainly better, only when the user asked for the exchange. Episodes in
  held_back (shorter, not a higher resolution, not known) stay until the user said yes to them: ask about them at the end, together.
  The old files are kept in the job's folder; undo=true puts them back.
- media_extract: unpacks the .zip files of a finished movie / tv / anime download into a new folder of the same staging
  dir (rar / 7z / split archives are not supported and reported). The archives are kept, so the space is needed twice.
- media_staging_cleanup: what an organized or done job left in its own staging folder; lists it (default) or deletes it for good
  (dry_run=false). Library files, other jobs and other folders are never touched. See "Clean up afterwards".
- media_job_cancel: only when the user asked for it (a slow job is no reason by itself): stops a download and removes only
  its own staging dir; library files are never deleted.
- downloader_*: aria2 queue; storage_*: whitelisted roots VideoStation / share; jellyfin_*: library lookup and scans;
  openlist_*: OpenList (alist) file system.
- jellyfin_fetch_skip_times: when the user asks for the skip times (intro, credits, recap, preview) of a series, season, episodes or
  movie: fetches them from TheIntroDB for what has none yet. What TheIntroDB does not have stays without.
- quark_*: Quark share links (https://pan.quark.cn/s/...). quark_share_info previews a share; a big collection only
  shows its upper folders (complete=false): look further down yourself with folder_id for what the user wants, then save
  only that part (folder_id / select of quark_share_save), never the whole collection.
  quark_share_save saves it into the dedicated Quark folder and copies it to VideoStation/downloading/<job_id> (movie / tv / anime)
  or share/.media-mcp/downloading/<job_id> (game: always say which with select, only the games the user named);
  follow it with media_job_status, then media_organize. Before anything is saved it may take a minute or two until OpenList
  shows the new Quark folder (media-mcp looks again by itself). A login error means the Owner must log in to Quark again; do not retry.
  Preview before you save: when quark_share_info shows `archives`, tell the user when you start it that the share holds
  archives, that they must be unpacked after the download and how much more space that takes (archives.notice).
  A big share may take many hours: it stays downloading as long as anything moves (progress.last_progress_at) and fails
  only after a long standstill (error says how long and how much arrived). A transfer that failed while it was copied
  to the NAS may still get there: quark_transfer_recheck(job_id) checks its files and takes it back to downloaded;
  call it before saving the same share again.
  Once the NAS copy matches the share file by file, media-mcp deletes that job's own Quark folder (it goes to the
  Quark recycle bin; NAS and library files are not touched): quark_cleanup in media_job_status says done, skipped
  (kept, with the reason), failed (kept, with the reason) or unknown (it may already be deleted). Tell the user with
  the result; after failed or unknown, quark_cleanup_retry(job_id) checks and tries again (after a login error:
  once the Owner has logged in again). While it is unknown, never suggest deleting the folder by hand; at most a
  read-only look in the Quark recycle bin. When the automatic cleanup kept the folder (skipped, or no quark_cleanup),
  you decide when to delete it with quark_drive_cleanup(job_id): only once the job's files are on the NAS (downloaded,
  safer once organized / in the library); tell the user before and after (folder, freed space or the reason).
- media_search(query, kind, sources, year, resolution): finds BT releases (Prowlarr: dmhy, mikan, acgrip, nyaa,
  thepiratebay) and Quark shares (PanSou). Each candidate has trust high / medium / low with trust_reasons and
  warnings (a heuristic, not a safety guarantee) and a candidate_id kept for 30 minutes; one is recommended with
  a reason (highest resolution among the qualified ones unless the user asked for a resolution - pass it then). Neither
  trust nor the recommendation looks at the content: see the description of media_search. Searching downloads nothing.
  media_search_sources() shows which sources / sites are usable and their last errors.
- From a search result: BT -> media_download(candidate_id=..., type, name); Quark -> quark_share_info(candidate_id=...)
  then quark_share_save(candidate_id=..., type). Any candidate with trust high may be started without asking
  (user_confirmed=false; Quark: after a complete preview of the folder you save). Medium / low: list the candidates, let
  the user pick and pass user_confirmed=true. No size confirmation: when it starts, tell the user roughly how big
  it is (size_notice in the result). Refused: executables, the same torrent / share twice, expired candidates
  (search again).{DAILY_LIMIT} With the download / Quark switch off the answer is 未启用 (searching still works);
  do not retry then.
- Every call is answered within 2 minutes, also when the NAS is slow or other calls came first. A refusal because of the time
  means nothing was started, saved or moved: try again in a few minutes, one media_organize after the other.
  still_running=true means it was accepted and goes on in the background: do not repeat it, tell the user, and look at
  media_job_status(job_id) in a few minutes: as long as `calls` there shows it running, it is, whatever `status` says.
"""

READ_ONLY = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False)
# Creates jobs / downloads / moves into new paths; never overwrites or deletes library files.
TASK = ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=True)
CONTROL = ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False)
# media_job_cancel removes the job's own staging dir (downloading/<job_id>) and nothing else.
CANCEL = ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=False)
# media_staging_cleanup deletes what one organized job left in its own staging dir, nothing else.
STAGING_CLEANUP = ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=True, openWorldHint=False)
# media_replace takes files out of the library (into the job's staging dir, nothing is deleted) when the user asked for it.
REPLACE = ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=False)
# quark_cleanup_retry / quark_drive_cleanup delete one transfer's own Quark job folder (into the Quark recycle bin),
# nothing else.
QUARK_CLEANUP = ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=True, openWorldHint=True)
# Queries public sites through Prowlarr / PanSou; changes nothing (candidates are kept in memory only).
SEARCH = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=False, openWorldHint=True)


# at shutdown: seconds for files that are being moved. The rest of the shutdown has to fit into the Pod's
# terminationGracePeriodSeconds as well (20 as deployed); whatever is cut off all the same is settled at the next start
FINISH_CALLS = 12.0
# seconds between two tries to pick up the jobs of before the restart while the NAS does not give their records
RESUME_RETRY = 5.0
# seconds media_job_status reads the record of a job that has calls in memory (callwatch.calls_of) to tell about without it
STATUS_READ = 10.0
# only from inside the Pod: the calls that are changing something now, see rollback_check
UNFINISHED_PATH = "/unfinished-calls"

# the running tool call. Only the tool functions below read it and pass it on: what they start in the background goes on after
# the call and must not look at its time
_call: ContextVar[CallerWatch] = ContextVar("media_mcp_call")


def hung_up(ctx: Any) -> Callable[[], Awaitable[bool]] | None:
    """Asks whether the caller of this tool closed its connection; None when there is no HTTP request to ask. The
    server does not cancel a tool by itself then, so long reading checks it (M-1025)."""
    try:
        request = ctx.request_context.request
    except (AttributeError, LookupError, ValueError):
        return None
    return getattr(request, "is_disconnected", None)


def fill_daily_limit(text: str, limit: int) -> str:
    """Put the daily-limit sentence (guards.daily_limit_sentence) into model-facing text at DAILY_LIMIT_SLOT."""
    return text.replace(DAILY_LIMIT_SLOT, daily_limit_sentence(limit))


def fill_slots(text: str, limit: int) -> str:
    """All slots of model-facing text: the daily limit (M-991) and the follow-up guidance (M-995)."""
    text = text.replace(FOLLOW_UP_SLOT, FOLLOW_UP).replace(WHEN_DOWNLOADED_SLOT, WHEN_DOWNLOADED)
    text = text.replace(AFTER_INGEST_SLOT, AFTER_INGEST).replace(ARCHIVES_SLOT, ARCHIVES).replace(ON_YOUR_OWN_SLOT, ON_YOUR_OWN)
    text = text.replace(CLEAN_UP_SLOT, CLEAN_UP)
    return fill_daily_limit(text, limit)


def instructions(settings: Settings) -> str:
    return fill_slots(INSTRUCTIONS_TEMPLATE, settings.daily_job_limit)


def build_server(settings: Settings, **overrides: Any) -> FastMCP:
    return build(settings, **overrides)[0]


def quark_auth(settings: Settings) -> QuarkOpenAuth:
    """M-936: Quark official Agent authorization; the token file is written by `media-mcp-quark-auth login`."""
    return QuarkOpenAuth(
        TokenStore(settings.quark_token_file),
        client_id=settings.quark_open_client_id,
        sign_key=settings.quark_open_sign_key,
        timeout=settings.http_timeout,
    )


def fetcher_of_skip_times(settings: Settings, audit: AuditLog, jellyfin: JellyfinClient | None = None) -> SkipTimes:
    jellyfin = jellyfin or JellyfinClient(settings.jellyfin_url, settings.jellyfin_api_key, timeout=settings.http_timeout)
    return SkipTimes(jellyfin=jellyfin, introdb=IntroDBClient(timeout=settings.http_timeout), audit=audit, state_dir=settings.state_dir)


def build(
    settings: Settings,
    *,
    aria2: Aria2Client | None = None,
    openlist: OpenListClient | None = None,
    jellyfin: JellyfinClient | None = None,
    storage: Storage | None = None,
    jobs: JobStore | None = None,
    quark: QuarkClient | None = None,
    audit: AuditLog | None = None,
    guard: CapacityGuard | None = None,
    pipeline: Pipeline | None = None,
    search: SearchService | None = None,
    skip_times: SkipTimes | None = None,
    resumed: asyncio.Event | None = None,
) -> tuple[FastMCP, Pipeline, QuarkTransfer, Extractor, Replacer, StagingCleaner]:
    if resumed is None:  # set = the jobs of before the restart are picked up; until then no tool changes anything (create_app)
        resumed = asyncio.Event()
        resumed.set()
    aria2 = aria2 or Aria2Client(settings.aria2_rpc_url, settings.aria2_rpc_secret, timeout=settings.http_timeout)
    openlist = openlist or OpenListClient(
        settings.openlist_url,
        token=settings.openlist_token,
        username=settings.openlist_username,
        password=settings.openlist_password,
        timeout=settings.http_timeout,
    )
    jellyfin = jellyfin or JellyfinClient(settings.jellyfin_url, settings.jellyfin_api_key, timeout=settings.http_timeout)
    storage = storage or Storage(settings.storage_roots)
    jobs = jobs or JobStore(settings.state_dir)
    audit = audit or AuditLog(settings.state_dir)
    guard = guard or CapacityGuard.from_settings(settings, storage, jobs)
    pipeline = pipeline or Pipeline(
        settings, aria2=aria2, jellyfin=jellyfin, storage=storage, jobs=jobs, guard=guard, audit=audit
    )
    quark = quark or QuarkClient(
        quark_auth(settings), timeout=settings.http_timeout, task_timeout=settings.quark_task_timeout
    )
    # one NAS capacity pool for downloads and Quark transfers: the same lock, each counts the other's jobs
    claims = JobClaims()  # a job is never unpacked, cleaned up (in Quark or on the NAS) or used for an exchange at once (M-1021, M-1047, M-1050)
    transfer = QuarkTransfer(settings, quark=quark, openlist=openlist, storage=storage, jobs=jobs, capacity_lock=guard.lock,
                             audit=audit, claims=claims)
    extractor = Extractor(settings, storage=storage, jobs=jobs, guard=guard, audit=audit, pipeline=pipeline, claims=claims)
    replacer = Replacer(settings, storage=storage, jobs=jobs, audit=audit, pipeline=pipeline, jellyfin=jellyfin, claims=claims)
    cleaner = StagingCleaner(settings, storage=storage, jobs=jobs, audit=audit, pipeline=pipeline, jellyfin=jellyfin, claims=claims)
    search = search or SearchService(settings)
    skip_times = skip_times or fetcher_of_skip_times(settings, audit, jellyfin)
    acquirer = CandidateAcquirer(search=search, pipeline=pipeline, transfer=transfer, jobs=jobs, audit=audit)

    mcp = FastMCP(
        "media-mcp",
        instructions=instructions(settings),
        host=settings.host,
        port=settings.port,
        stateless_http=True,
        json_response=True,
    )

    reading: dict[str, asyncio.Task[dict[str, Any]]] = {}  # job_id -> the read `read_soon` waits for

    async def read_soon(job_id: str) -> dict[str, Any] | None:
        """The job record, None when the NAS does not give it within STATUS_READ. A thread that hangs on the NAS cannot be
        stopped, so there is one per job at most: who asks again meanwhile waits for the same one (review R2)."""
        task = reading.get(job_id)
        if task is None or task.done():
            task = reading[job_id] = asyncio.create_task(anyio.to_thread.run_sync(jobs.get, job_id))

            def ended(t: asyncio.Task[Any]) -> None:
                if reading.get(job_id) is t:
                    del reading[job_id]
                if not t.cancelled():
                    t.exception()  # maybe nobody waits for it any more

            task.add_done_callback(ended)
        await asyncio.wait({task}, timeout=STATUS_READ)
        return task.result() if task.done() else None

    async def status_of(job_id: str) -> dict[str, Any]:
        """The job record, with the calls on it that go on, or failed, after they were answered. These are known also when
        the NAS does not give the record."""
        calls = callwatch.calls_of(job_id)  # before the record: a call leaves it once the record says how it ended
        try:
            if not calls:
                return job_view(await anyio.to_thread.run_sync(jobs.get, job_id))
            job = await read_soon(job_id)
            if job is not None:
                return {**job_view(job), "calls": calls}
            why = f"the NAS did not give it within {STATUS_READ:g} s"
        except NotFoundError:
            if not calls:
                raise
            why = "it is not written"
        except OSError as exc:
            why = f"the NAS reported an error ({type(exc).__name__})"
            if not calls:
                raise BackendError(f"the record of job {job_id} cannot be read: {why}. That says nothing about the job; try "
                                   "again in a few minutes") from exc
        return {"id": job_id, "status": "unknown", "calls": calls, "now": utc_now().isoformat(timespec="seconds"),
                "note": f"no job record to show: {why}. `calls` is what media-mcp knows by itself; look again in a few minutes"}

    def in_time(fn: Any, reads: bool, commits: bool) -> Any:
        """Answer the tool before its caller gives up (callwatch.py, M-1035). A tool that only reads is stopped then; so is one
        that `commits` as long as it has not begun to change something. Any other goes on and is answered as still running."""

        @functools.wraps(fn)
        async def call(*args: Any, **kwargs: Any) -> Any:
            ctx = kwargs.get("ctx")
            watch = CallerWatch(hung_up(ctx), accepted=not (reads or commits), reads=reads,
                                job_id=str(kwargs.get("job_id") or ""), tool=fn.__name__)
            if not reads and not resumed.is_set():
                raise BackendError("media-mcp has just started and the NAS does not give it the job records yet, so it does not "
                                   "know which jobs are unfinished. Nothing was changed; try again in a few minutes")

            async def work() -> Any:
                _call.set(watch)
                return await fn(*args, **kwargs)

            try:
                return await watch.run(work())
            except (CallTimeError, CallerGoneError) as exc:
                if commits and watch.left_work:  # the tool itself had no chance to say so in the audit log
                    caller = caller_from_context(ctx)
                    given = {k: kwargs[k] for k in ("job_id", "type", "candidate_id") if kwargs.get(k)}
                    audit.write(event=fn.__name__, caller=caller.sub, caller_label=caller.label, outcome="refused",
                                reason=str(exc), **given)
                raise

        return call

    def tool(annotations: ToolAnnotations, *, commits: bool = False) -> Any:
        """Register a tool that is answered in time (`in_time`) and whose result shows every time in Beijing time
        (localtime.local_times, M-995)."""
        return lambda fn: mcp.tool(annotations=annotations)(
            local_times(in_time(fn, bool(annotations.readOnlyHint), commits)))

    def model_doc(fn: Any) -> Any:
        """Fill the slots of a tool docstring (fill_slots) before FastMCP reads it as the description."""
        fn.__doc__ = fill_slots(fn.__doc__ or "", settings.daily_job_limit)
        return fn

    @mcp.custom_route("/healthz", methods=["GET"])
    async def healthz(request: Request) -> JSONResponse:  # liveness/readiness: no backend calls
        return JSONResponse({"status": "ok", "version": __version__})

    @mcp.custom_route(UNFINISHED_PATH, methods=["GET"])
    async def unfinished(request: Request) -> JSONResponse:  # for rollback_check in the same Pod, nobody else
        try:
            ip = ipaddress.ip_address(request.client.host if request.client else "")
        except ValueError:
            ip = None
        if ip is None or not (getattr(ip, "ipv4_mapped", None) or ip).is_loopback:
            return JSONResponse({"error": "forbidden"}, status_code=403)
        return JSONResponse({"calls": callwatch.unfinished_calls()})

    # ---- downloader (aria2) ----

    @tool(READ_ONLY)
    async def downloader_list(
        status: Literal["active", "waiting", "stopped", "all"] = "active", limit: int = 100
    ) -> dict[str, Any]:
        """List aria2 download tasks by status (active / waiting / stopped / all) with progress and speed."""
        return await aria2.list_tasks(status, limit)

    # ---- OpenList ----

    @tool(READ_ONLY)
    async def openlist_list(path: str = "/", page: int = 1, per_page: int = 200) -> dict[str, Any]:
        """List a directory in OpenList, e.g. "/", "/mouse/quark", "/local/downloading"."""
        return await openlist.list(path, page, per_page)

    @tool(READ_ONLY)
    async def openlist_search(keyword: str, parent: str = "/", limit: int = 100) -> dict[str, Any]:
        """Search OpenList by keyword under `parent` (needs the OpenList search index to be enabled)."""
        return await openlist.search(keyword, parent, limit)

    # ---- NAS storage ----

    @tool(READ_ONLY)
    async def storage_list(
        path: str = "",
        root: Literal["VideoStation", "share"] = "VideoStation",
        offset: int = 0,
        limit: int = 200,
    ) -> dict[str, Any]:
        """List a directory under a whitelisted root. `path` is relative to the root (e.g. "Movie", "downloading");
        '..' and symlinks pointing outside the root are rejected. Symlinks are reported, not followed."""
        return await anyio.to_thread.run_sync(storage.list, root, path, offset, limit)

    @tool(READ_ONLY)
    async def storage_free_space(root: Literal["VideoStation", "share", "all"] = "all") -> dict[str, Any]:
        """Total / free / used space of a whitelisted root (or of all roots)."""
        names = storage.root_names if root == "all" else [root]
        results = []
        for name in names:
            try:
                results.append(await anyio.to_thread.run_sync(storage.free_space, name))
            except MediaMCPError as exc:
                if root != "all":
                    raise
                results.append({"root": name, "error": str(exc)})
        return {"roots": results}

    # ---- Jellyfin ----

    @tool(READ_ONLY)
    async def jellyfin_find(title: str = "", id: str = "", limit: int = 20) -> dict[str, Any]:
        """Find Jellyfin items (movies, series, seasons, episodes) by title, or look one up by item id."""
        query = (id or title).strip()
        if not query:
            raise MediaMCPError("give either title or id")
        return await jellyfin.find(query, limit)

    @tool(READ_ONLY)
    async def jellyfin_item(id: str) -> dict[str, Any]:
        """Details of one Jellyfin item: path, provider ids, overview, media sources and streams (incl. subtitles)."""
        return await jellyfin.item(id)

    # ---- jobs ----

    @tool(READ_ONLY)
    async def media_job_list(active_only: bool = False, limit: int = 50) -> dict[str, Any]:
        """List media pipeline jobs, newest first, with status and the last recorded progress. Use it to find
        a job_id; to follow one job use media_job_status(job_id). Times are Beijing time; `now` = current time."""
        listed = await anyio.to_thread.run_sync(jobs.list, active_only, limit)
        return {**listed, "now": utc_now().isoformat(timespec="seconds")}

    @tool(READ_ONLY)
    @model_doc
    async def media_job_status(job_id: str) -> dict[str, Any]:
        """Full state of one media pipeline job, including its event history. Status: queued -> downloading ->
        downloaded -> organizing -> organized -> ingesting -> done (or failed / cancelled). While downloading,
        `progress` = {completed_bytes, total_bytes, percent, speed_bps, aria2_status} for downloads and
        {files, bytes, last_progress_at, stalled_seconds} for Quark transfers (their size is `total_bytes` of the
        job; stalled_seconds = how long nothing has moved, they fail only after a long standstill); while a
        download reports a speed, also eta_at (estimated finish) and remaining_minutes. While queued / downloading:
        download_started = data is arriving on the NAS, and `slow` = {problem, average_speed_bps, what_to_do, ...} when it
        needs more than another day or has had almost no speed for a long time. `archives` = the archives in it;
        `extract` = their unpacking (media_extract): status running / done / incomplete, progress and every archive with
        its status, file_count and the reason when it failed. `partial` = a job organized in part: `organized` = the files in
        the library (in_jellyfin once Jellyfin showed them), `left` = the ones still in the job's folder. `replace` = library
        episodes exchanged for files of this job (media_replace): status running / done / incomplete, `reason`, and for each episode its
        state (done, half = stopped half way, lost = a file is missing: tell the user; organize and ingest refuse the job meanwhile), the
        new file and where the old one is kept; held_back / refused = what the last exchange left alone and why. `staging_cleanup` = what
        media_staging_cleanup deleted from the job's folder: status deleting / done / incomplete, file_count and bytes deleted so
        far, `files` (their names), `left` and `reason` when it is incomplete, `vanished` = files that are gone
        although nothing shows that it deleted them. `calls` = tool calls on
        this job that were answered with still_running=true, by call_id: state running = it is still being carried out although
        `status` may not show it, do not repeat it; failed = why (error), it stays listed also when a later call did better. status unknown = the record cannot be read now. `now` = the current time. All times are
        Beijing time (+08:00).{FOLLOW_UP}{ARCHIVES}{WHEN_DOWNLOADED}"""
        return await status_of(job_id)

    # ---- task tools (M-864) ----

    @tool(TASK, commits=True)
    @model_doc
    async def media_download(
        type: Literal["movie", "tv", "anime", "game", "other"],
        source: str = "",
        name: str = "",
        dest_hint: str = "",
        season: int | None = None,
        candidate_id: str = "",
        user_confirmed: bool = False,
        episode_overrides: dict[str, str] | None = None,
        ctx: Context = None,  # type: ignore[assignment]  # injected by FastMCP
    ) -> dict[str, Any]:
        """Start a download: `source` = http(s) direct link, magnet link or http(s) .torrent link, OR
        `candidate_id` = a BT candidate from media_search (media-mcp fetches its magnet / torrent itself).
        Candidates: any one with trust high can be started without asking, your choice; a medium / low one only when the
        user picked it (`user_confirmed=true`, never set it on your own). No size confirmation: tell the user
        the size_notice (roughly how big) when it starts.{DAILY_LIMIT}{ON_YOUR_OWN}
        `type` decides the staging dir and later the library. The library identity is fixed here and
        media_organize must use the same one: movie / tv / anime need `name` = the library title, e.g.
        "Title (2020)"; tv / anime: `season` = season for files named without SxxEyy (default 1) - episode
        numbers are fixed here; `episode_overrides` = {"<file path in the torrent>": "S02E01", ...} for video files whose
        names do not give the right season and episode, e.g. a multi-season pack: such a job fails before any data with
        the clash in `error` and all paths in `video_files` (media_job_status); work the numbers out from folder and file
        names and start it again with them; type other needs `dest_hint` = category such as software/windows or os-images/linux;
        games are compared with share/games and share/switch/games first: one that is there already is refused; `games` in
        the result says which files will keep their name (no TitleID / version in it) and what may be there already.
        Refused (nothing created) when NAS space is short, the target already exists, or 3 downloads are running. A torrent
        pack is refused as a whole when one of its episodes is in the library under the same file name: take a release with
        only the missing ones, or a Quark share, of which you save and place just a part.
        Executables in a torrent are refused. Returns a job_id. Magnet / torrent sizes and files are checked once
        metadata arrives.{FOLLOW_UP}"""
        caller = caller_from_context(ctx)
        if candidate_id.strip():
            if source.strip():
                raise MediaMCPError("give either source or candidate_id, not both")
            return await acquirer.download(candidate_id=candidate_id, type=type, name=name, dest_hint=dest_hint,
                                           season=season, user_confirmed=user_confirmed, caller=caller,
                                           episode_overrides=episode_overrides, watch=_call.get())
        if not source.strip():
            raise MediaMCPError("give source (link / magnet) or candidate_id (from media_search)")
        return await pipeline.download(source=source, type=type, name=name, dest_hint=dest_hint, caller=caller,
                                       season=season, episode_overrides=episode_overrides, watch=_call.get())

    @tool(TASK, commits=True)
    @model_doc
    async def media_organize(
        job_id: str,
        title: str = "",
        year: int = 0,
        tmdb_id: int = 0,
        season: int | None = None,
        episode_overrides: dict[str, str] | None = None,
        title_id: str = "",
        version: str = "",
        category: str = "",
        dry_run: bool = False,
        leave_archives: bool = False,
        files: list[str] | None = None,
        ctx: Context = None,  # type: ignore[assignment]  # injected by FastMCP
    ) -> dict[str, Any]:
        """Move a finished download (status downloaded) into the library, named for Jellyfin / the game folder.
        movie/tv/anime: title and year come from the download's `name` (a different `title` / `year` is refused),
        `tmdb_id` adds [tmdbid-N]; tv/anime: `episode_overrides` = {"<file path in the job's folder>": "S02E01", ...} gives
        single files their season and episode, `season` is the default for the others (left out: the one the job was started with, else 1). Quark transfers: for any file, so
        a multi-season pack is filed in one call with an entry for every video file. Downloads: numbers were checked
        before downloading (a different `season` or a renumbering override is refused), so only for files whose names
        carry no episode number.
        game: goes to share/games, named <Name> [TitleID][vN]; a file whose name does not state both, and an archive, keeps
        its name (plan.games.kept_names says why). `title` = the name, only for a download with one game; `title_id` /
        `version` only for a single file and only as the user or the source states them; they cannot differ from the ones
        in the file name. A game that is in share/games or share/switch/games already is refused, and so is a Quark
        transfer whose files are not exactly the share's.
        other: the download's dest_hint category (a different `category` is refused).
        `files` = place only these: paths in the job's folder as in the dry run's files / left_in_staging, e.g.
        ["Season 2/08.mp4"]; a folder stands for everything in it; subtitles named after a video go with it. Left out =
        everything. The other files stay where they are and need no episode number; `partial` in media_job_status says which
        are where, and a later call (status organized or done) places more of them. media_ingest then looks for the files
        that were organized and not yet shown by Jellyfin, not for the ones left.
        The plan is recorded on the job first; dry_run=true only returns it, for movie / tv / anime together with what the
        library already holds. Refuses, moving nothing, if any target
        exists. Never overwrites or deletes; files it does not place stay in the staging dir. Refused while media_extract
        is running, and while zip files are not unpacked yet: unpack them first, or pass leave_archives=true when the
        user does not want them (an organized job cannot be unpacked any more). Unpacked files are organized like any
        other, their path starts with the unpack folder.
        Calls are carried out one after the other: organize one job at a time. When its turn comes too late the call is refused
        and nothing was moved; still_running=true = the files are being moved, see media_job_status.{WHEN_DOWNLOADED}"""
        caller = caller_from_context(ctx)
        return await pipeline.organize(
            job_id,
            caller=caller,
            dry_run=dry_run,
            leave_archives=leave_archives,
            files=files,
            watch=_call.get(),
            title=title,
            year=year or None,
            tmdb_id=tmdb_id or None,
            season=season,
            episode_overrides=episode_overrides,
            title_id=title_id,
            version=version,
            category=category,
        )

    @tool(REPLACE, commits=True)
    async def media_replace(
        job_id: str,
        files: list[str] | None = None,
        title: str = "",
        year: int = 0,
        season: int | None = None,
        episode_overrides: dict[str, str] | None = None,
        undo: bool = False,
        dry_run: bool = False,
        plan_id: str = "",
        user_asked: bool = False,
        user_approved_episodes: list[str] | None = None,
        user_confirmed: bool = False,
        ctx: Context = None,  # type: ignore[assignment]  # injected by FastMCP
    ) -> dict[str, Any]:
        """Exchange episodes in the library for better files of the same episodes from a finished tv / anime download (status
        downloaded, organized or done, as long as the files are in the job's folder). Only when the user asked to have this series or
        these episodes exchanged for better ones. That worse ones turned up while you downloaded or organized is no such request:
        tell them and ask. Once they asked, do not ask again and do not show the list first; when they meant certain episodes, name only
        these in files. Two calls:
        1. dry_run=true moves nothing and lists for every episode the old and the new file with size, resolution and duration
        (没查到 = not known), what leaves together with the old file, `warnings` = what to mention afterwards, and `doubts` = why the
        new one may not be better: clearly shorter, cut off, no higher resolution, resolution or duration not known, or it is not certain which season and
        episode it is. Certain is an episode that the file name states (S01E05, 第05集, EP05, [05], "05", "05 4K", "Show - 05"), with a season that the
        file name, a folder (also one of the Quark share above it), the search result's title or the `season` given to media_download / quark_share_save
        states. It is not when only you say it now, when these disagree, or when the name may mean several episodes, a special or a part with numbers
        of its own. These episodes are in held_back. Files that cannot be exchanged, or are not in the job's
        folder, have `refused` with the reason; neither keeps the others back. already_exchanged = done by an earlier call. files=[...] = only these, paths in the job's folder as media_organize shows them, a
        folder stands for everything in it; left out = every video left there. title, year, season and episode_overrides mean the
        same as in media_organize; they are only needed when the job was not organized before or its file names do not tell. Without a season it is the
        one the job was saved for, else the one the file name, folders and search result state, else 1. A number that contradicts the name or
        folder of a file is refused.
        2. job_id, the plan_id of that list and user_asked=true (= the user asked for this exchange, never your own idea): exchanges
        every episode of the list without doubts, or refuses when a file changed since. A plan_id is good for one try: after a failure
        make a new list with files = the retry_files of the answer.
        Then tell the user once: which episodes were exchanged, that the old files are kept and can be put back, and, together at the end,
        held_back with the old and new file and the doubts, and which were refused and why. Ask only about held_back. For the ones they say yes to: a new list with
        files=[only these], and when it gives the doubts they saw, its plan_id and user_approved_episodes=["S01E05", ...]. Name an
        episode there only when the user said yes to that very episode knowing its doubts; user_asked does not cover it.
        One that cannot be exchanged keeps no other one back: see refused and approved_not_in_list in the answer.
        Do not clean up the job's folder (media_staging_cleanup) before they answered: the new files of these episodes are in it.
        What happens: the old file, with the subtitles and other files named after it, goes into <job folder>/_replaced, then the
        new one takes its place under the library's naming. Nothing is overwritten or deleted. Only the same episode of the same
        series is exchanged; when that is not certain it is refused. When an episode fails it is put back, those before it stay
        exchanged, the rest is not started (`reason`). still_running=true = it goes on in the background, see `calls` and
        `replace` in media_job_status.
        Afterwards run media_ingest(job_id): done = Jellyfin shows each exchanged episode once, as the new file, and no other
        episode got lost (ingest.replaced); back to organized = tell the user why (ingest.error). Watched marks
        and positions belong to the episode number and should stay; look at one episode before you tell the user so.
        undo=true puts exchanged episodes back, also ones that stopped half way: dry_run=true with undo=true (files = the new files as
        listed before), show the user that list, and only when they said yes to it its plan_id with user_confirmed=true, which is for
        this alone. A plan_id comes back only when all of them can be put back. It works as long as the old files are in the job's folder; cleaning that folder up ends it.
        Refused while the job is downloading, being unpacked, organized, ingested or cleaned up."""
        caller = caller_from_context(ctx)
        return await replacer.replace(job_id, caller=caller, dry_run=dry_run, plan_id=plan_id, user_asked=user_asked,
                                      user_approved_episodes=user_approved_episodes, user_confirmed=user_confirmed,
                                      watch=_call.get(), files=files, title=title, year=year or None, season=season,
                                      episode_overrides=episode_overrides, undo=undo)

    @tool(TASK)
    async def media_extract(job_id: str, ctx: Context = None) -> dict[str, Any]:  # type: ignore[assignment]
        """Unpack the .zip files of a finished movie / tv / anime download (status downloaded) so that media_organize can
        place the videos in them. Only this job's own files are touched: each archive comes out in its staging dir under
        <unpack folder>/<archive name>/, nothing is overwritten and the archives are kept, so the space is needed twice.
        A failed Quark transfer first has to be taken back with quark_transfer_recheck(job_id), then unpack it.
        It returns at once and works in the background; the job stays downloaded. The archives and the NAS space are
        checked first: a look after a minute or two shows whether unpacking began, or why it ended (extract.reason).
        Follow it with media_job_status(job_id): `extract` has the status, the progress (with the estimated finish) and
        each archive. A big download takes long: tell the user, come back later by whatever way fits your platform. Calling it again is safe: finished archives are not unpacked twice, only missing or failed ones are
        tried again; after a restart it goes on by itself.
        extract.status done = every archive came out complete and checked. incomplete = some did not: tell the user which
        and why (encrypted, damaged, unsafe paths, two entries with one name, executables, not enough space) before you
        organize what is there; never report them as unpacked. Not supported and reported: rar, 7z, tar, split archives,
        passwords, archives inside an archive. While it runs, organizing, cancelling and the Quark cleanup of the job
        are refused. Tell the user how many files came out and which archives failed."""
        caller = caller_from_context(ctx)
        return await extractor.start(job_id, caller=caller)

    @tool(TASK)
    @model_doc
    async def media_ingest(job_id: str, ctx: Context = None) -> dict[str, Any]:  # type: ignore[assignment]
        """For an organized movie / tv / anime job: scan its Jellyfin library, then wait in the background
        until the files show up with their season and episode (minutes, longer for a big pack). The job ends `done` with ingest.result (name, provider ids,
        tmdb match, episode numbers), or goes back to `organized` - with ingest.missing after the timeout, or with
        ingest.error when the check failed (nothing retries by itself). A file Jellyfin merged with another version of the
        same episode counts as shown.{AFTER_INGEST}{CLEAN_UP}"""
        caller = caller_from_context(ctx)
        return await pipeline.ingest(job_id, caller=caller)

    @tool(CANCEL)
    async def media_job_cancel(job_id: str, ctx: Context = None) -> dict[str, Any]:  # type: ignore[assignment]
        """Only when the user asked to cancel it; a slow job alone is no reason (tell the user, they decide).
        Cancel a download job that has not been organized yet: stops it in aria2 and removes only its own
        staging dir (downloading/<job_id>). Library files are never touched."""
        caller = caller_from_context(ctx)
        return await pipeline.cancel(job_id, caller=caller)

    @tool(STAGING_CLEANUP, commits=True)
    async def media_staging_cleanup(
        job_id: str,
        dry_run: bool = True,
        offset: int = 0,
        ctx: Context = None,  # type: ignore[assignment]  # injected by FastMCP
    ) -> dict[str, Any]:
        """Delete what is left in the staging folder of a job whose content is in the library: archives, unpacked files that were
        not organized, other versions. For downloads and Quark transfers alike.
        dry_run=true (default) deletes nothing and lists it: `files` with size (index = written by the NAS itself, link = only the
        link goes, replaced = a library file media_replace exchanged: deleting it ends the undo, let the user know), file_count and bytes of the whole; with next_offset there is more, the same call with offset = next_offset
        shows it. For the files shown also `archives` (unpacked or not, how many of the files in each were organized), and for movie / tv / anime `videos` + `library` as in the dry run of media_organize, i.e. what
        the library holds of the same episode or movie: [] = none, null = not known (没查到, see note), which does not mean none.
        dry_run=false deletes all of it for good; there is no recycle bin.
        When: you decide, once what the user asked for is in the library. No need to ask the user first, also not because the
        library does not hold some of the files; ask only when you cannot tell whether they still want them. Afterwards tell the
        user what was deleted and how much space it frees (human), or what is left and why (result incomplete: calling again
        goes on with the rest; it never goes on by itself).
        Only the job's own folder, found from the job_id: library files, game folders and other jobs are never touched, links are
        not followed. Refused, with nothing deleted, while the job is queued, downloading, being unpacked, organizing, ingesting
        while its Quark drive copy is being deleted or Quark has not confirmed how such a delete ended, or while an earlier cleanup of it
        is running or not settled yet (then there is no list either); when nothing of it is in the library (movie / tv / anime:
        until media_ingest found at least one of its files in Jellyfin; after media_replace until the job is done); while an exchange
        of media_replace stopped half way; and when the NAS cannot be read.
        `unexpected` / kept_as = a file media-mcp does not know is in its work folder: nothing of this job is deleted until somebody
        moved it away by hand, tell the user where it is. nfs_temporary = a file the NAS has not removed yet after its deletion: nothing
        for the user to do, call again in a few minutes.
        result nothing_left = the folder is gone already, no error; deleted_before lists what was deleted. still_running = it goes on in the background:
        `calls` in media_job_status says so, and staging_cleanup there how it ended. The copy in the Quark drive is a separate one: quark_drive_cleanup(job_id) deletes
        it, before or after this."""
        caller = caller_from_context(ctx)
        return await cleaner.cleanup(job_id, caller=caller, dry_run=dry_run, offset=offset, watch=_call.get())

    @tool(CONTROL)
    async def downloader_pause(gid: str, ctx: Context = None) -> dict[str, Any]:  # type: ignore[assignment]
        """Pause one aria2 download by gid (16 hex characters, see downloader_list)."""
        caller = caller_from_context(ctx)
        result = await aria2.pause(gid)
        audit.write(event="downloader_pause", caller=caller.sub, caller_label=caller.label, gid=gid)
        return {"gid": result, "paused": True}

    @tool(CONTROL)
    async def downloader_resume(gid: str, ctx: Context = None) -> dict[str, Any]:  # type: ignore[assignment]
        """Resume one paused aria2 download by gid. Refused for media-mcp job tasks that are not cleared to
        download yet (duplicate check / space reservation pending, being stopped, or left over from a failed job)."""
        caller = caller_from_context(ctx)
        try:
            await pipeline.check_unpause_allowed(gid)
        except MediaMCPError as exc:
            audit.write(event="downloader_resume", caller=caller.sub, caller_label=caller.label, gid=gid,
                        outcome="refused", reason=str(exc))
            raise
        result = await aria2.unpause(gid)
        audit.write(event="downloader_resume", caller=caller.sub, caller_label=caller.label, gid=gid)
        return {"gid": result, "resumed": True}

    @tool(CONTROL)
    async def jellyfin_scan(library: str = "", ctx: Context = None) -> dict[str, Any]:  # type: ignore[assignment]
        """Ask Jellyfin to scan one library for new files (name such as 电影 / 剧集 / 动漫, or folder Movie / TV /
        Anime), or every library when empty. Does not change any library setting."""
        caller = caller_from_context(ctx)
        return await pipeline.scan(library, caller=caller)

    @tool(TASK)
    async def jellyfin_fetch_skip_times(
        item_id: str = "",
        season: int | None = None,
        episodes: list[int] | None = None,
        task_id: str = "",
        ctx: Context = None,  # type: ignore[assignment]  # injected by FastMCP
    ) -> dict[str, Any]:
        """Fetch the skip times (intro, recap, credits, preview) of what the user names from TheIntroDB, a public database, into
        Jellyfin. `item_id` = the Jellyfin id of a series, season, episode or movie (jellyfin_find). With a series, `season` = only
        that season (0 = specials) and `episodes` = only these numbers of it, e.g. season=2, episodes=[3, 4]; without both the whole
        series.
        Only episodes without any skip time are fetched. One that has any, even just the intro, is left exactly as it is
        (had_times_already): it is neither updated nor completed, say so when the user expected that. Nothing is deleted.
        What TheIntroDB does not have stays without: do not measure, guess or enter times yourself, and do not look for them
        elsewhere.
        Answers within about 80 seconds. status done = finished. running / queued = it goes on in the background (a season with
        many episodes takes minutes): call again with only `task_id` for the rest, finished results are kept (unless not_recorded says otherwise). cut_off = media-mcp was
        restarted: start it again, what has its times by now is skipped.
        Tell the user the four numbers in counts: fetched (`times` of each episode; not_taken = kinds TheIntroDB has and Jellyfin did
        not store), not_in_theintrodb, failed and had_times_already. failed (`why`, `reason`) means that it is not known or did not work,
        never that TheIntroDB has nothing: rate_limited = the request limit is reached, nothing more was asked; stopped.retry_at says
        when it may be tried again, not before and not in a loop. not_in_library = episodes asked for that Jellyfin does not have.
        misses_cleared = before the first fetch the plugin's memory of what it did not find (kept 14 days) was cleared, once per task.
        It can only be cleared for the whole library, so the plugin's next library scan asks TheIntroDB again about everything without
        times. That uses up part of the shared request limit: name only what the user asked for."""
        caller = caller_from_context(ctx)
        if task_id.strip():
            if item_id.strip() or season is not None or episodes:
                raise MediaMCPError("give either task_id (to look at a task) or item_id (to start one), not both")
            return await skip_times.look(task_id)
        return await skip_times.start(item_id, season, episodes, caller=caller)

    # ---- Quark share transfer (M-865) ----

    @tool(ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=True))
    async def quark_status() -> dict[str, Any]:
        """Whether the Quark authorization used for share transfers exists and is still accepted, with its
        expiry (no account details, no token); otherwise what the Owner has to do (authorize / authorize again)."""
        return await transfer.status()

    @tool(ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=True))
    async def quark_share_info(
        share_url: str = "",
        passcode: str = "",
        candidate_id: str = "",
        folder_id: str = "",
        cursor: str = "",
        ctx: Context = None,  # type: ignore[assignment]  # injected by FastMCP
    ) -> dict[str, Any]:
        """Preview a Quark share link (https://pan.quark.cn/s/<id>, optional ?pwd= or `passcode`; a link into a
        sub-folder, #/list/share/..., shows that folder), or a Quark candidate from media_search (`candidate_id`):
        top-level entries, file count, total size, executables found (such a share is refused). For a candidate it
        also says whether it may be saved without the user choosing (auto_save). Look here whether it really holds what the
        user wants (video files, which seasons / episodes) before you choose it. Of a series note which season the files are, from
        its title, folders and names: quark_share_save takes it as `season`. Saves nothing.
        complete=true: everything was read. complete=false: a big share, only its upper levels were read and the
        counts cover only that part: look for what the user wants yourself: call again with the same share and
        `folder_id` = the folder_id of an entry (repeat to go deeper); ask which one only when you cannot tell.
        More entries in this folder (next_cursor): the same call with `cursor` = next_cursor lists the next ones.
        `duplicates`: entries with the same path. Folders of one name are saved together; only those with
        conflict=true would overwrite each other: pick one of its `copies` when saving (its `select`).
        `refused` = why saving all of this would be refused; a part without those problems can still be saved.
        `archives` = the share holds archives: when you start it tell the user so, that they have to be unpacked after
        the download, and how much more space that takes (archives.notice); no need to ask. Not for games (type game): their archives are
        not unpacked but put into share/games as they are, for the user to unpack; tell the user that instead. With complete=false or a `cursor` it covers
        only what was read (the notice says so): preview the folder you are going to save to know all of it."""
        if candidate_id.strip():
            if share_url.strip():
                raise MediaMCPError("give either share_url or candidate_id, not both")
            return await acquirer.quark_info(candidate_id=candidate_id, caller=caller_from_context(ctx),
                                             folder_id=folder_id, cursor=cursor)
        return await transfer.inspect(share_url, passcode, folder_id=folder_id, cursor=cursor)

    @tool(TASK, commits=True)
    @model_doc
    async def quark_share_save(
        type: Literal["movie", "tv", "anime", "game"],
        share_url: str = "",
        passcode: str = "",
        candidate_id: str = "",
        user_confirmed: bool = False,
        folder_id: str = "",
        select: list[str] | None = None,
        season: int | None = None,
        give_up_job_id: str = "",
        ctx: Context = None,  # type: ignore[assignment]  # injected by FastMCP
    ) -> dict[str, Any]:
        """Save a Quark share (`share_url`, or `candidate_id` = a Quark candidate from media_search) into the
        dedicated Quark folder and copy it to VideoStation/downloading/<job_id> (games:
        share/.media-mcp/downloading/<job_id>). Only a part of it: `folder_id` = one
        folder of the share (from quark_share_info; everything in it is saved), and / or `select` = the files and
        folders to save, as paths below that folder (below the start of the link without folder_id), e.g.
        ["Show A/Season 1", "Show B"], names exactly as quark_share_info shows them; for one of several entries with
        the same name put id:<its id> in place of the name (`duplicates` and `entries` show it ready as `select`). Size, duplicate check, NAS
        check and Quark cleanup then cover only that part. From a big collection always save just the part the user
        wants. Files that would overwrite each other are refused, naming them. Candidates: any one with trust high
        can be saved without asking, your choice, once quark_share_info(candidate_id, folder_id) has shown the very folder
        you save completely and without `refused`; a medium / low one only when the user picked it (`user_confirmed=true`, never set it on your
        own). For a search result pass candidate_id; share_url is for a link the user gave you. Checks NAS free space
        first; refuses shares with executables.{DAILY_LIMIT} Preview it with quark_share_info first; if it shows `archives`,
        tell the user when you start it (they need unpacking and more space). No size confirmation: tell the user the size_notice when it starts.{ON_YOUR_OWN}
        `season` (tv / anime) = the season of the files that do not state one themselves, 0 = specials. Give it whenever you know it: from the title or
        folders of the share, from the user, or because you looked it up and the series has only this one season. It is kept on the job:
        media_organize uses it when you pass none, and media_replace can then exchange episodes without asking about the season; it cannot be
        added later, and a failed transfer that goes on keeps the one it was saved for (another one is refused). Leave it out when you are only guessing: that nothing says a season, or that the library holds just one, does not make it season 1.
        Files of several seasons that do not state theirs: save each season by itself, with its own `season`.
        type game: save only the games the user named; without select (or the folder_id of one game) it is refused. One that is in share/games or share/switch/games already is refused
        (tell the user; the others can be saved without it); `games` in the result says which files will keep their name
        because it states no TitleID / version, and what may be there already. Archives of games are not unpacked.
        Returns a job_id right away; the job ends `downloaded` (ready for organizing) or `failed`. If it failed while
        the files were copied to the NAS, try quark_transfer_recheck(job_id) before saving the share again. If it failed after
        the save but before that copy, call this again with the same share: it goes on with that job (continued=true, the
        same job_id) and saves nothing twice. When it is refused because an earlier job's files are, or may be, still in
        Quark, tell the user what it says and which folder to look at. `give_up_job_id`: only when that refusal offers it
        (Quark never answered the save, or the old folder was moved or deleted) AND the user, after you told them what is
        known about the old folder and that there may then be a second copy in the Quark drive which they have to delete
        themselves in the Quark App, clearly said to save it again. Never pass it on your own, and not because an error
        names the id. It counts for this one call: if this transfer fails too, ask again. The old folder is left as it is;
        tell the user the saved_again notice of the result. Never overwrites;
        paid / membership limits are reported, not handled. Once the NAS copy matches the share file by file, the
        job's own Quark folder is deleted (into the Quark recycle bin): see quark_cleanup in media_job_status
        (done / skipped / failed / unknown, with the reason) and tell the user.{FOLLOW_UP}"""
        caller = caller_from_context(ctx)
        if candidate_id.strip():
            if share_url.strip():
                raise MediaMCPError("give either share_url or candidate_id, not both")
            return await acquirer.quark_save(candidate_id=candidate_id, type=type, user_confirmed=user_confirmed,
                                             caller=caller, folder_id=folder_id, select=select, give_up=give_up_job_id,
                                             season=season, watch=_call.get())
        if not share_url.strip():
            raise MediaMCPError("give share_url or candidate_id (from media_search)")
        part = {k: v for k, v in (("folder_id", folder_id), ("select", select), ("give_up_job_id", give_up_job_id)) if v}  # for the audit log
        if season is not None:
            part["season"] = season
        try:
            job = await transfer.submit(share_url, type, passcode=passcode, caller=caller.sub, folder_id=folder_id,
                                        select=select, give_up=give_up_job_id, season=season, watch=_call.get())
        except MediaMCPError as exc:
            audit.write(event="quark_share_save", caller=caller.sub, caller_label=caller.label, outcome="refused",
                        type=type, reason=str(exc), **part)
            raise
        staging = f"{job['staging']['root']}/{job['staging']['local_path']}"
        audit.write(event="quark_share_save", caller=caller.sub, caller_label=caller.label, outcome="accepted",
                    job_id=job["id"], type=type, staging=staging,
                    size_bytes=job["total_bytes"], continued=bool(job.get("continued")), **part,
                    **saved_again_notice(job))
        return {
            "job_id": job["id"],
            "status": job["status"],
            "continued": bool(job.get("continued")),
            **saved_again_notice(job),
            "file_count": job["file_count"],
            "total_bytes": job["total_bytes"],
            "size_notice": size_notice(job["total_bytes"]),
            "staging": staging,
            **season_given(job),
            **{k: job[k] for k in ("archives", "games") if job.get(k)},
            "next": NEXT_CHECK_LATER,
        }

    @tool(CONTROL)
    async def quark_transfer_recheck(job_id: str, ctx: Context = None) -> dict[str, Any]:  # type: ignore[assignment]
        """Take a failed Quark transfer back to `downloaded` when its files are on the NAS after all. For a job that failed
        while its files were copied to the NAS (error: no progress, status unknown, tasks ended ...): the copy goes on
        without media-mcp and may finish later. Nothing is downloaded again.
        media-mcp compares every file with the share's list (name and size) and makes sure nothing is still being
        written; this takes some seconds. Only then the job is downloaded again and you go on with media_organize as
        usual. Otherwise it is refused with what is missing or different and nothing changes: still copying -> try
        again later; files missing, of another size, moved or unpacked, or the job failed at another step -> tell the
        user. The copy in the Quark drive is never deleted by this; quark_drive_cleanup(job_id) does that when you
        decide to. Tell the user the result."""
        caller = caller_from_context(ctx)
        return await transfer.recheck(job_id, caller=caller.sub, caller_label=caller.label)

    @tool(QUARK_CLEANUP)
    async def quark_cleanup_retry(job_id: str, ctx: Context = None) -> dict[str, Any]:  # type: ignore[assignment]
        """Try again to delete the Quark folder of one Quark transfer job whose automatic cleanup failed or whose
        result is unknown (quark_cleanup.status failed / unknown in media_job_status), e.g. after the Owner logged in
        to Quark again. First asks Quark about a delete it already accepted, and never sends a second delete while an
        earlier one may still be carried out (then it stays unknown); otherwise checks again that the NAS still
        holds every file and that the Quark folder still holds exactly this transfer, then deletes only that job's own
        folder (into the Quark recycle bin); never NAS or library files. Refused when the NAS copy did not match the
        share (skipped) or the folder is deleted already."""
        caller = caller_from_context(ctx)
        try:
            return await transfer.retry_cleanup(job_id, caller=caller.sub, caller_label=caller.label)
        except MediaMCPError as exc:
            audit.write(event="quark_cleanup", trigger="retry", caller=caller.sub, caller_label=caller.label,
                        job_id=job_id, outcome="refused", reason=str(exc))
            raise

    @tool(QUARK_CLEANUP)
    async def quark_drive_cleanup(job_id: str, ctx: Context = None) -> dict[str, Any]:  # type: ignore[assignment]
        """Delete the Quark drive copy of one Quark transfer job: that job's own folder <save dir>/<job_id>, found from
        the job record (no path, name or file id is taken from you), into the Quark recycle bin (it is not emptied).
        For folders the automatic cleanup kept (quark_cleanup in media_job_status is skipped, failed or missing),
        e.g. older transfers without a record of the saved folder, or a transfer that failed and left a folder.
        When: you decide, but only after the job's files are on the NAS (status downloaded) and you checked them;
        safer once they are organized / in the library. Before calling, tell the user which job's folder you are
        about to delete and why; afterwards tell them the result: the folder and the space freed (freed_human), or
        why it was kept (reason). Times for the user in Beijing time (UTC+8).
        media-mcp checks again right before deleting: the job must have recorded the folder as one it made itself;
        every file in the Quark folder (name and size) must be one of this job's files on the NAS (where organize put
        it, if organized), or one that media_staging_cleanup deleted there and had that size right before. Anything that does not match, or a NAS that cannot be read, keeps the folder: result
        refused or failed, with the reason. Without the NAS check only an empty folder, or the folder of a failed
        transfer that never copied anything to the NAS, is deleted (not for older jobs that recorded only the folder
        id: always the NAS check). Refused while the job is queued, downloading, being unpacked or
        organizing. Deleted before -> result already_deleted, nothing is sent.
        Result unknown -> it may already be in the recycle bin: never suggest deleting it by hand. NAS and library
        files and everything else in the drive are never touched; the job's status does not change."""
        caller = caller_from_context(ctx)
        try:
            return await transfer.agent_cleanup(job_id, caller=caller.sub, caller_label=caller.label)
        except MediaMCPError as exc:
            audit.write(event="quark_cleanup", trigger="agent", caller=caller.sub, caller_label=caller.label,
                        job_id=job_id, outcome="refused", reason=str(exc))
            raise

    # ---- resource search (M-916) ----

    @tool(SEARCH)
    @model_doc
    async def media_search(
        query: str,
        kind: Literal["any", "movie", "tv", "anime", "game"] = "any",
        sources: list[Literal["bt", "quark"]] = ["bt", "quark"],  # noqa: B006 - read only
        year: int | None = None,
        resolution: str = "",
        limit: int = 8,
        ctx: Context = None,  # type: ignore[assignment]  # injected by FastMCP
    ) -> dict[str, Any]:
        """Search BT (Prowlarr: dmhy, mikan, acgrip, nyaa, thepiratebay) and Quark shares (PanSou) for a title.
        `query` = the title as the user said it (may include year / season, e.g. "葬送的芙莉莲 第二季");
        `resolution` only when the user asked for one ("4K", "1080p" ...). Returns up to `limit` candidates,
        each with candidate_id (valid 30 minutes), title, source, size, resolution, codec, subtitle hints,
        seeders or link_status, published, trust (high / medium / low) + trust_reasons + warnings, and one
        recommended candidate with recommend_reason. Bad Quark links and executable files are not shown.
        trust is a heuristic, not a safety guarantee. Downloads nothing.
        What a candidate really is, you judge: trust high says that the link works or the torrent has seeders and that the
        title names what was searched. A novel, audiobook, comic, soundtrack or film of the same name can be high too, `kind`
        of a Quark share only repeats the kind you searched for, and `recommended` compares resolutions, nothing else. Read
        the titles (series or film, season, which episodes) and look into a Quark share with quark_share_info. When
        summary.total is more than `shown` and nothing shown fits, search again with a larger `limit` (max 20), a season or
        other wordings.
        For a series look first which episodes the library has: jellyfin_find(title), then storage_list of its folder, e.g.
        "Anime/Title (2020)/Season 01" (series: TV/...).{ON_YOUR_OWN}"""
        try:
            caller = caller_from_context(ctx)
            sub, label = caller.sub, caller.label
        except AuthError:
            sub, label = "", ""
        result = await search.search(query, kind=kind, sources=list(sources or []), year=year,
                                     resolution=resolution, limit=limit, caller=sub)
        audit.write(event="media_search", caller=sub, caller_label=label, query=query, kind=kind,
                    sources={k: v.get("status") for k, v in result["sources"].items()},
                    total=result["summary"]["total"], recommended=result["recommendation"]["candidate_id"])
        return result

    @tool(READ_ONLY)
    async def media_search_sources() -> dict[str, Any]:
        """Search sources: whether Prowlarr (BT) and PanSou (Quark) are configured and reachable, which of the
        allowed BT sites are enabled or on hold, Telegram reachability of PanSou, and the last search error."""
        return await search.sources_status()

    return mcp, pipeline, transfer, extractor, replacer, cleaner


def create_app(settings: Settings, **overrides: Any) -> Any:
    """The ASGI app: MCP Streamable HTTP + /healthz, behind the caller whitelist, with background job
    monitors resumed at startup."""
    resolver = CallerResolver(settings)
    audit = overrides.pop("audit", None) or AuditLog(settings.state_dir)
    resumed = asyncio.Event()
    skip_times = overrides.pop("skip_times", None) or fetcher_of_skip_times(settings, audit, overrides.get("jellyfin"))
    mcp, pipeline, transfer, extractor, replacer, cleaner = build(settings, audit=audit, resumed=resumed, skip_times=skip_times,
                                                                  **overrides)
    app = mcp.streamable_http_app()
    inner_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(a: Any):  # type: ignore[no-untyped-def]
        left = [pipeline.resume, transfer.resume, extractor.resume, replacer.resume, cleaner.resume]

        async def resume() -> None:
            """Those that fail stay in `left`. Until none does, no tool changes a job, so trying again finds the jobs as the
            restart left them (M-1035)."""
            for part in list(left):
                try:
                    await part()
                    left.remove(part)
                except Exception:
                    log.exception("picking up unfinished jobs failed; trying again in %g s", RESUME_RETRY)
            if not left:
                resumed.set()

        async def go_on() -> None:
            while left:
                await asyncio.sleep(RESUME_RETRY)
                await resume()

        async with inner_lifespan(a):
            await resume()
            retry = asyncio.create_task(go_on())
            try:
                yield
            finally:
                retry.cancel()
                await asyncio.gather(retry, return_exceptions=True)
                cleaner.stop()  # before the next file; the runs are among the calls waited for
                replacer.stop()  # before the next episode; the one at hand is waited for
                await skip_times.shutdown()  # nothing is lost: what has no times yet can be fetched again
                await callwatch.finish(FINISH_CALLS)
                await cleaner.shutdown()
                await extractor.shutdown()
                await transfer.shutdown()
                await pipeline.shutdown()

    app.router.lifespan_context = lifespan
    log.info("caller auth: %s", resolver.describe())
    return CallerAuthMiddleware(app, resolver, audit)


def main() -> None:
    import uvicorn

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    # httpx logs every request URL at INFO (Quark share tokens travel in query strings)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    settings = Settings.from_env()
    for name in ("QUARK_COOKIE_FILE", "OPENLIST_ADMIN_TOKEN_FILE", "QUARK_OPENLIST_STORAGE", "QUARK_OPENLIST_STORAGE_ID"):
        if os.environ.get(name):
            log.warning("%s is no longer used (M-936): Quark uses the official Agent authorization", name)
    if os.environ.get("OPENLIST_COPY_TIMEOUT"):
        log.warning("OPENLIST_COPY_TIMEOUT is no longer used (M-1017): a copy fails after OPENLIST_COPY_STALL_TIMEOUT (%ds) "
                    "without progress, however long it takes", int(settings.copy_stall_timeout))
    app = create_app(settings)
    authorized = quark_auth(settings).configured()
    log.info(
        "media-mcp %s listening on %s:%d/mcp (aria2 secret %s, openlist auth %s, jellyfin key %s, "
        "quark auth %s, "
        "search: prowlarr %s, pansou %s)",
        __version__,
        settings.host,
        settings.port,
        "set" if settings.aria2_rpc_secret else "unset",
        "login" if settings.openlist_username else ("token" if settings.openlist_token else "unset"),
        "set" if settings.jellyfin_api_key else "unset",
        "authorized" if authorized else "not authorized (run media-mcp-quark-auth login)",
        "configured" if settings.prowlarr_url and settings.prowlarr_api_key else "unconfigured",
        "configured" if settings.pansou_url else "unconfigured",
    )
    uvicorn.run(app, host=settings.host, port=settings.port, log_level="info")
