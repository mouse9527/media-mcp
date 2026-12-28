# media-mcp

MCP server for the home media pipeline: aria2 (downloader), OpenList (alist), Jellyfin and the NAS
storage roots. Streamable HTTP on `:8080/mcp`, health check on `/healthz`.

S1 (M-861) added the read-only tools; S4 (M-864) adds the task tools (download → organize →
Jellyfin), the caller whitelist and the audit trail; S5 (M-865) adds the Quark share transfer
(`quark_share_save` only creates new folders and copies into them); S11 (M-916) adds resource search
(`media_search`: BT via Prowlarr, Quark shares via PanSou; searching downloads nothing). No tool deletes
library files or overwrites anything. M-994: once a Quark transfer's NAS copy matches the share file by file,
media-mcp deletes that transfer's own job folder from the Quark drive (into Quark's recycle bin); nothing
else in the drive is deleted.

Part of mouse9527/k8s#730.

## Tools

| Tool | Backend | Notes |
|---|---|---|
| `downloader_list(status, limit)` | aria2 JSON-RPC | `status` = `active` / `waiting` / `stopped` / `all` |
| `openlist_list(path, page, per_page)` | OpenList `/api/fs/list` | e.g. `/mouse/quark`, `/local/downloading` |
| `openlist_search(keyword, parent, limit)` | OpenList `/api/fs/search` | needs the OpenList search index |
| `storage_list(path, root, offset, limit)` | NAS (local mount) | `root` ∈ `VideoStation`, `share`; `path` relative to the root |
| `storage_free_space(root)` | NAS (`statvfs`) | `root` ∈ `VideoStation`, `share`, `all` |
| `jellyfin_find(title \| id, limit)` | Jellyfin `/Items` | movies, series, seasons, episodes |
| `jellyfin_item(id)` | Jellyfin `/Items?ids=` | path, provider ids, media streams (incl. subtitles) |
| `media_job_list(active_only, limit)` | job state dir | newest first, with the last recorded `progress`; for finding a `job_id` |
| `media_job_status(job_id)` | job state dir | full job incl. events and `progress` (+ `eta_at`, `remaining_minutes`), `now`; times in Beijing time; the tool for following one job |
| `media_download(type, source? \| candidate_id?, name?, dest_hint?, season?, user_confirmed?)` | aria2 (+ Prowlarr) | http(s) link, magnet, http(s) `.torrent`, or a BT search candidate; returns a job |
| `media_organize(job_id, title, year, tmdb_id, season?, episode_overrides?, title_id?, version?, category?, files?, dry_run?)` | NAS | moves a `downloaded` job into the library, or only the `files` named; `dry_run` also shows what the library already holds (M-1029, see below) |
| `media_replace(job_id, files?, title?, year?, season?, episode_overrides?, undo?, dry_run?, plan_id?, user_asked?, user_approved_episodes?, user_confirmed?)` | NAS + Jellyfin | exchanges worse library episodes for the ones of a finished download when the user asked for it; episodes with a doubt only once the user approved them (M-1050, M-1071, see below); `undo` puts them back |
| `media_ingest(job_id)` | Jellyfin | scans the library, waits for the items, records what Jellyfin recognised |
| `media_job_cancel(job_id)` | aria2 + NAS | stops the download, removes only its own staging dir |
| `media_staging_cleanup(job_id, dry_run?, offset?)` | NAS (+ Jellyfin) | lists (default) or deletes what an `organized` / `done` job left in its own staging dir (M-1047, see below) |
| `downloader_pause(gid)` / `downloader_resume(gid)` | aria2 | |
| `jellyfin_scan(library?)` | Jellyfin | one library (name or `Movie`/`TV`/`Anime`) or all; no settings change |
| `jellyfin_fetch_skip_times(item_id, season?, episodes?)` / `(task_id)` | Jellyfin + TheIntroDB | fetches skip times for what has none yet, in the background; `task_id` shows a started task (see "Skip times from TheIntroDB") |
| `quark_status()` | Quark official API | authorized or not (token expiry, Asia/Shanghai), accepted by Quark, drive free space; what to do otherwise; no account details, no token |
| `quark_share_info(share_url, passcode \| candidate_id, folder_id?, cursor?)` | Quark official API | preview a share or one folder of it: entries, file count, size, executables, duplicate paths; a big share shows its upper folders (`complete=false`, M-1025, see below); saves nothing |
| `quark_share_save(type, share_url, passcode \| candidate_id, user_confirmed?, folder_id?, select?, season?, give_up_job_id?)` | Quark official API + OpenList | `type` ∈ `movie`, `tv`, `anime`, `game` (M-1026, see "Games"); `folder_id` / `select`: only that part of the share (M-1025); `season`: of files that do not state theirs (M-1084); returns a `job_id` |
| `media_search(query, kind, sources, year?, resolution?, limit)` | Prowlarr + PanSou | rated candidates + one recommendation; see below |
| `media_search_sources()` | Prowlarr + PanSou | which sources / BT sites are usable, PanSou health, last errors |
| `media_extract(job_id)` | NAS | unpacks the `.zip` files of a finished movie / tv / anime download inside its own staging dir, in the background (M-1021, see below); the archives are kept |
| `quark_transfer_recheck(job_id)` | OpenList + NAS | takes a transfer that failed while it was copied to the NAS back to `downloaded` once all its files are there (M-1017, see below); deletes nothing |
| `quark_cleanup_retry(job_id)` | Quark official API | deletes a transfer's own Quark job folder again after its automatic cleanup failed (M-994, see below) |
| `quark_drive_cleanup(job_id)` | Quark official API | the agent decides when to delete a transfer's own Quark job folder the automatic cleanup kept, after media-mcp checked it against the NAS again (M-1003, see below) |

### Task flow (M-864)

```
media_download ─► queued ─► downloading ─► downloaded ─► media_organize ─► organized ─► media_ingest ─► ingesting ─► done
                                                                       └─► done (game / other)
any step ─► failed;   queued / downloading / downloaded ─► cancelled (media_job_cancel)
```

### Following a job (M-995)

Downloads and Quark transfers take minutes to hours. The tool descriptions (`FOLLOW_UP` /
`WHEN_DOWNLOADED` in `server.py`) say that a wait of a few minutes may happen inside a turn, and that for anything
longer the calling agent has its platform run it again at the time of the next check and ends the turn (M-1024, Owner
2026-12-22: a long turn may be cut off without a word). Which means it uses is its choice; if its platform has none it
tells the user to ask again later. No way of waiting is forbidden (Owner, 2026-12-21). Times for the user
are told as the Beijing times media-mcp returns or as "in about N minutes", never as a UTC time.

**Started, and too slow** (`progress.py`, M-1024), in `media_job_status` while a job is queued / downloading:

- `download_started`: data has arrived on the NAS. An accepted job may still fail while the share is saved, OpenList is
  waited for or torrent metadata is fetched, so the agent checks after about a minute and says "started" only when this
  is true.
- `slow` = `{problem, average_speed_bps, measured_minutes, remaining_minutes?, what_to_do}`: more than a day still to go at
  the average speed of about the last hour (at least 10 minutes measured), or less than 10 KiB/s on average for at least
  30 minutes. Each is judged by itself; while nothing at all arrived there is no estimate, only the second one. The agent then searches again with other wordings and shows the user the sources it found. **Nothing is
  stopped, cancelled or replaced**: the user decides. The average comes from a few (time, bytes) marks on the job record
  (`pace`, one every 10 minutes, not shown); time a download is paused or waits for a slot does not count.

**Beijing time in results** (`localtime.py`, Owner 2026-12-22): job records, events and the audit log stay
UTC, but in every tool result the time fields (`at` / `*_at`, `since` / `until` / `*_until`, `*_time`, `now`,
`modified`, `published`, `date_created`, `last_failure`; `localtime.TIME_KEYS`)
whose zone is known - an ISO time with any offset, or Quark's epoch milliseconds - show the same instant in
Asia/Shanghai (`…+08:00`), and the result gets `time_zone: "Asia/Shanghai (Beijing time, UTC+08:00)"`. No other
field is touched (a file or folder named like a time keeps its name). A time without an offset is shown as
received with a `<field>_time_zone` note; search release times are normalized to UTC first (the way ranking
reads them), so they are shown in Beijing time too. `media_job_status` / `media_job_list` add `now`;
while a download reports a speed, `media_job_status` adds `progress.eta_at` and `progress.remaining_minutes`.
Job ids keep their UTC date-time prefix (they are ids, not times).
Interval: (total − completed) ÷ speed, clamped to
10 minutes … 2 hours; 30 minutes while the speed is 0 or the total is unknown. At `downloaded` it runs
`media_organize` + `media_ingest` without asking when the title, year and (tv / anime) season are certain - from the
job's name, or for Quark transfers (no name) from what the user confirmed / the chosen search result / the folder the
library already has - passing the same values to the dry run and the real organize; otherwise it moves nothing and asks.
Files it cannot place for sure stay in the staging dir and are reported at the end, the certain ones are organized
(`files=[…]`, M-1049). It gives new numbers only where they are not fixed yet: an override that changes the number a
download was checked with refuses the whole call, so such a file is left out instead. After `media_ingest`
it checks again only while the job is `ingesting`: `done` is reported as in the library; any return to
`organized` (timeout with `ingest.missing`, or a failed check with `ingest.error`) is reported as not confirmed
and checking stops. The text names no client and no scheduling tool, so any agent platform can
follow it; `tests/test_server.py` checks that.

**One sentence is enough** (`ON_YOUR_OWN`, M-1049, Owner 2026-12-23): the user says "is there X? download it" and the agent
takes it into the library: it chooses the source, the version, where films and specials go and what to do with episodes that are
there already. It asks only when the name fits several works, no fitting candidate has trust high, a title, year or episode
number stays unclear, a library file would have to be replaced or deleted, or login, space or payment is in the way. This is in the
descriptions of `media_search`, `media_download` and `quark_share_save` themselves: a gateway may replace the server's instructions.

- **Staging**: each job gets a new dir `VideoStation/downloading/<job_id>` (movie / tv / anime) or
  `share/.media-mcp/downloading/<job_id>` (game / other: same export as `share/games` and
  `share/software|os-images`, so organizing is a rename, never a copy). Every add call (`addMetalink`
  for direct links, `addUri` for magnets, `addTorrent` for `.torrent` links) gets that `dir` explicitly
  (aria2's default dir is not mounted) and `pause=true`; `getOption` must report the dir back before
  anything is unpaused, otherwise the task is removed and the job fails. Seeding is off (`seed-time=0`).
- **Submission** runs under the job's lock, taken before the job record exists and held until the
  gid is recorded, so a cancel (or the monitor) never sees a half-submitted job. If aria2's answer to
  the add call is lost, the job's tasks are found by their staging dir (`tellActive` / `tellWaiting` /
  `tellStopped`); they are paused, so they cannot write in the meantime.
- **Capacity** (`capacity.py`, one pool with the Quark transfer): a download is admitted only if
  `free − what running downloads and Quark transfers may still write − max(MEDIA_MCP_MIN_FREE_BYTES,
  MEDIA_MCP_MIN_FREE_PERCENT % of the volume) ≥ size × 1.2` (default reserve max(500 GiB, 5 %)), and at
  most 3 downloads run at once (Quark transfers are not capped). Downloads and Quark transfers check
  and reserve under the same lock. The reservation is taken under a lock *before* anything is written and is
  stored on the job (it survives restarts; bytes already written are subtracted). Direct links are
  sized with `HEAD` / `Range: bytes=0-0` (no size → refused) and handed to aria2 as a one-file Metalink
  carrying that size: aria2 aborts when the server sends another length (or none) and never writes past
  it (verified against a real aria2 in CI, `ci/aria2_contract.py`). Magnets are added with
  `pause-metadata=true`; `.torrent` files are fetched by media-mcp (public addresses only, 16 MiB cap)
  and added with `addTorrent`. Torrents are sized from the metadata, checked, reserved, and only then
  unpaused (or removed); their pieces cannot exceed that size. The monitor (polling every 0.5 s at first)
  still compares aria2's numbers, and on completion what is on disk, with the reservation: a bigger size
  is re-checked against the rule (counting what is already written), and a download that does not fit
  is stopped and its staging dir removed.
- **Stopping**: a job gives up its reservation and slot (`failed` / `cancelled`) only once aria2
  confirms that none of its tasks runs any more (removed / complete / error / unknown gid). Until then
  it stays `queued` / `downloading` with `stopping` recorded and the monitor keeps trying. An
  unexpected monitor error stops the job the same way, retrying until aria2 confirms the stop. The
  decision is written to the job (`stopping`) *before* any stop RPC, so a restart while aria2 is being
  asked resumes the stop and never the download; a cancel interrupted by a restart is finished the same
  way (stop, remove the staging dir, job `failed`).
- **Dir check before start**: every task is added paused; its gid is recorded with `dir_ok=false`
  first, and nothing unpauses it (submission, the monitor after a restart, `downloader_resume`) until
  aria2's `getOption` has reported the job's staging dir. A wrong dir removes the task.
  `downloader_resume` refuses tasks of media-mcp jobs that are not cleared to download (reservation
  pending, being stopped, or left over from a failed / cancelled job).
- **Duplicates**, always before any file data is fetched, against the library identity fixed by
  `media_download` (stored as `target` on the job): movie / tv / anime need `name` ("Title (Year)"),
  type other needs `dest_hint` (its category), games: see "Games" below. An existing
  movie folder for the same title (+ year), with or without `[tmdbid-N]`, an existing episode file
  (same names as organize would use), games that are in either games folder, and `other`
  top-level names already in the category folder are refused. Torrents are checked again on their real
  file list after the metadata arrives, before unpausing. `media_organize` uses the same identity: a
  different title / year / category / TitleID is refused rather than silently re-targeting. An existing
  series folder is reused for new episodes. tv / anime episode numbers come from one rule
  (`naming.episode_number`: the file name, `season` from `media_download` as default, else 1) and are
  recorded per file (`target.episodes`); `media_organize` refuses another `season` or an
  `episode_overrides` entry that renumbers such a file. A file whose name has no episode number is
  refused before download when the series folder already exists (it could not be checked), and two
  files with the same episode are refused too.
- **Multi-season packs** (M-1024): files such as `Season 1/01.mkv` and `Season 2/01.mkv` would become the same episode. The
  refusal says so and how to go on: `episode_overrides = {"<path>": "S02E01", ...}` for every video file. The agent works
  the numbers out from folder and file names and tells the user about files where these leave a doubt. A Quark
  transfer is numbered in `media_organize`; a torrent in `media_download`, because its numbers are fixed and checked for
  duplicates before any data: the refused job lists all paths in `video_files`, and the numbers given to the new
  `media_download` are used by `media_organize` without being passed again. Paths that are no video file of the download
  are named in the error. Two versions of one episode with the same extension cannot both be filed from one job.
- **Organize** (`naming.py`): movie → `Movie/<Title> (<Year>) [tmdbid-N]/<Title> (<Year>).<ext>`;
  tv / anime → `TV|Anime/<Title> (<Year>) [tmdbid-N]/Season NN/<Title> SNNENN.<ext>` (episode numbers from
  `SxxEyy`, `1x02`, `第N集`, `EPnn`, `- 05`, `[05]`, `05`, `05 4K`, fixed at download; `episode_overrides` only for
  files without a number); game →
  `share/games/[UPD] |[DLC] <Name> [<TitleID>][v<N>].<nsp|xci|nsz|xcz>` (see "Games"); other → `share/software/<kind>/…` or
  `share/os-images/<kind>/…`. Subtitle files named after a video move with it. The plan is stored on
  the job before anything moves; any existing target refuses the whole plan; each move is a hard link
  + unlink (fails atomically on an existing target) or, where hard links are refused,
  `renameat2(RENAME_NOREPLACE)`; if neither is available the move is refused (no check-then-rename).
  A failing move rolls back the moves already done. Files that are not placed stay
  in the staging dir. `dry_run=true` moves nothing.
- **What the library already holds** (M-1029, `in_library.py`): the dry run of a movie / tv / anime job returns, next to the
  plan, `files`: every video still in the job's folder with its `episode` (a file that holds several has one entry for each,
  `filed_as` = the one it is named after: one being there says nothing about the others) and `in_library`, the library files of the same
  episode **whatever their extension** (path, size, resolution when Jellyfin measured it or a name states it,
  `resolution_from`). For a downloaded file whose name and folders state no resolution it is the one in the title of the search
  result it came from (`search result`, M-1049), so a difference to the library shows; nothing is replaced because of it. A library file counts by its name and folder and by the numbers Jellyfin gave it; it shows
  both (`by_name`, `by_jellyfin`, `[]` = says nothing). Where they disagree neither is taken as confirmed: the file is listed in
  `maybe_in_library` of each episode one of them states. `[]` = looked and
  certainly none in `library.folders`; `null` = not known, which is never shown as "none": the library could not be read completely
  (`library.checked` false, `library.reason`), or it holds videos nobody can number (`library.unnumbered`: neither the name, the
  folder nor Jellyfin tells), files whose name and Jellyfin disagree, or links that are not followed (`library.not_followed`), any of which may be the episode.
  `library.other_year` = the same title with another year, not looked into. When the call would be refused (an existing target,
  a file without a number, a clash), the dry run returns the reason in `refused` together with these facts instead of an error; the
  real call raises it as before. **Only facts** (Owner 2026-12-22): an episode that is there already is no reason to refuse, skip or
  replace anything, and media-mcp asks nobody; the agent decides.
- **Organizing a part** (M-1029): `files=[…]` (paths in the job's folder, or folders) places only these, with the subtitles
  named after them; without it everything is placed as before. The others stay in the staging dir, need no episode number, and
  a later call places them while the job is `organized` or `done`. The job then has `partial`: `organized` (file, target,
  `in_jellyfin`) and `left`; `organize_plan.moves` holds every file placed so far, so the check before a Quark cleanup finds each file in the library
  or in the staging dir. `media_ingest` waits for the placed files Jellyfin has not shown yet: after a confirmed part only the ones added
  since, never the ones left; `done` means that these are in Jellyfin. A failed later call is rolled back to the state before it. Nothing is
  deleted: files nobody organizes stay in `downloading/<job_id>` until `media_staging_cleanup` is called, and `media_job_cancel` stays refused once a part is in the library. Archives
  cannot be unpacked any more after the first part.
- **Exchanging worse episodes in the library** (M-1050): `media_replace`, see "Exchanging library episodes".
- **Ingest**: `POST /Items/<library>/Refresh`, then polls the library's newest items until every placed
  video shows up (`done`, with name / provider ids / tmdb match / episode numbers) or the timeout
  passes (back to `organized`, files stay, run again). Jellyfin lists a new episode before it has read its season and number,
  minutes before for a big pack: while some have none the job stays `ingesting`, and at the timeout it ends `done` with
  `ingest.result.not_numbered_yet` = how many, their `numbers_match` being null, not false (M-1049). Jellyfin lists several files of one episode as one item under the
  path of one of them, so an episode file not seen there is looked up in its series (M-1024): by path, then among the
  files (`MediaSources`) of the episodes with the same season and episode number. Only a file Jellyfin names itself
  counts; an episode with the right number that does not hold the file stays missing.
- **Cancel** only before organize: stops the job's aria2 task(s) (the recorded gids plus anything in
  its staging dir) and deletes exactly `downloading/<job_id>` only once aria2 itself reports them
  stopped. An RPC error or timeout proves nothing: the job, its slot and its files are kept, try again.
- **Per-job lock**: submission, cancel, organize, ingest and the download monitor never act on the
  same job at once.
- **Restart**: monitors of running downloads and ingests are resumed at startup (a job without a gid
  yet is settled by looking up its staging dir). A job caught in the middle of organizing, a download or a Quark
  transfer, is marked failed; `error` and `organize_result` say where each file is (`at_target`, `in_staging`, `at_both`,
  `missing`). Nothing is moved again or tidied up (M-1035).
- **Sources**: only http(s) and magnet; URLs with user info, private / loopback / link-local IPs,
  `localhost`, `*.svc`, `*.cluster.local`, `*.local`, … (plus `MEDIA_MCP_BLOCKED_HOST_SUFFIXES`) are
  refused. The size probe connects through `netguard.py`: every host (each redirect hop too) is resolved
  by media-mcp, all addresses must be public, and the connection goes to the vetted IP (the same for
  fetching `.torrent` files). aria2 receives the vetted final URL. aria2 resolves and connects on its own (and BitTorrent peers can be anywhere),
  so **the downloader Pod needs an egress NetworkPolicy that blocks private / cluster ranges**; the
  deployment confirms it with `MEDIA_MCP_DOWNLOADER_EGRESS_ISOLATED=true`, otherwise `media_download`
  refuses everything. Quark links belong to the Quark transfer. Sources are stored redacted (no query
  string, no user info, magnet trackers dropped).

### Exchanging library episodes (M-1050)

`media_organize` never touches what the library holds, so a better file ends up next to the worse one. `media_replace`
(`replace.py`) exchanges them. A tool of its own, not an option of `media_organize`: that one is the agent's own decision, this one
needs the user's request, and it takes files out of the library, works on `done` jobs and can be undone.

- **Two calls.** `dry_run=true` moves nothing and lists for each episode the old and the new file: name, size, resolution, duration, what
  leaves with the old one, `warnings`, `doubts` or `refused`. The list has a `plan_id`. Only with it files are moved, for the caller who
  got the list, and only if a new look gives exactly the same moves (paths, sizes, modification times) for the episodes to be moved. It is
  random and used up under the locks before the first move, with every other list of that job: a second call, waiting or later, is
  refused, also when the first one failed and was put back.
- **What the user has to say** (Owner 2026-12-23, M-1071; before that every list needed a yes):

  | Parameter | Means | Moves |
  |---|---|---|
  | `user_asked=true` | the user asked to have this series or these episodes exchanged | every episode of the list without `doubts` |
  | `user_approved_episodes=["S01E05"]` | the user saw these episodes with their doubts and said yes | these episodes |
  | `user_confirmed=true` | the user said yes to this list of `undo=true` | what is put back; for an exchange it counts for nothing |

  That the user really asked or said yes rests on the tool text; what the caller stated is on the job (`replace`) and in the audit
  log, there for each episode `allowed_by` (`asked` / `approved`) and the `doubts` it had.
- **Doubts** are found here, not by the caller. The episode is `held_back` when the new file is clearly shorter (over 5 % and over 30 s) or cut off; when its
  resolution is not higher (less than 1.1 times the old one, as the height of a full 16:9 picture: 3840x1600 counts as 2160, 1440x1080
  as 1080); when the duration or the resolution of either file could not be measured (what a name or a search result says does not
  count); and when it is not certain which season and episode it is, see the next point.
- **Which season and episode** (`replace._only_said`, M-1071, M-1084). Whatever is not in here waits for the user's word; one source is enough only
  when none speaks against it.

  | Episode: the file name | |
  |---|---|
  | `S01E05`, `1x05`, `第05集`, `EP05`, `[05]`, `05` | counts, when no other number is left that is not known to be something else (resolution, codec, year, ...): not `EP05v2` (`naming.without_episode`) |
  | `05 4K`, `05[1080p][HEVC]` | counts, when nothing but such technical words is behind the number: not `05 final 4K`, `05 06 4K` (`release.only_technical`) |
  | `Show NF - 166 [4K]` | counts, when no number, numeral or season is in front of the dash: not `Show 01 - 03`, `Show Season 1 - 3`, `Show S2 - 05` |
  | the last two, and the new file is more than 1.5 times as long as the old one | does not count: it may hold several episodes |
  | a number without a season, where the file name, any folder above it or the title of the search result says `SP`, `OVA`, `Part 2`, `第二部`, `番外`, ... | does not count: numbers may begin again there (`in_library.counts_apart`). Also when it is only listed (`全集+番外`, `S01 + OVA`) and whatever states the season: the file may be of either part of the pack |

  | Season | |
  |---|---|
  | the file name, a folder in the job, or a folder of the Quark share above what was saved (`quark.share_path`) | counts, when it states exactly one: not `Season 1 - 3`, `S01 to 03`, `第1季至3季`, `Show 2 S01`, `S02(3)` (`in_library.only_season`) |
  | the title of the search result | the same |
  | the `season` that `media_download` / `quark_share_save` was called with (`target.season` / `quark.season`) | counts, but it is the caller's word: not when a folder, the title or the name looks like a sequel of another number (`Show 2`, `Show II`, `第二部`; `in_library.sequel_number`) |
  | the season or number passed to `media_replace`, the default season 1, the words of the search, the library holding only one season, the same episode numbers, a similar duration | does not count: a file of another season would look the same |

  When these disagree the episode is held back: the title against the file, or the season the job was started for against the one it is to be now or a folder of the share.
  Which season is looked for: the one passed, else the one the job was started for, else the one that name, folders and title state when they
  agree (not for a checked download, its numbers are fixed), else 1. A failed transfer that goes on keeps what was said about its files: another `season` is
  refused, and the titles of all search results, and of all notes about one share, are kept (`quark.titles`); each of them has to agree. A search result title that names seasons, but not certainly this one, is a doubt whatever
  the others say (`in_library.named_seasons`). A file name or folder that names other seasons, and a
  file name that says outright that it holds several episodes (`EP03-05`, `第03集至05集`, `naming.names_several_episodes`), is none: that file is
  `refused`, also when the user approved the episode. The same goes for such a file in the library: the other episodes in it would be lost.
  A season or number passed to `media_replace` is the caller's word.
- **No episode keeps another one back.** Those held back or `refused` stay as they are and come back with the reason, in the list and in the
  answer to the exchange, also a name in `files` that is not in the job's folder and a wrong `episode_overrides` for one file. What an earlier call
  exchanged is `already_exchanged`, and after a failure `retry_files` has just what is left. An approved episode that cannot be
  exchanged is in `refused`, one the list does not have in `approved_not_in_list`; the other approved ones are exchanged. So the user is asked once, at the end. The staging folder
  is not to be cleaned up before they answered (tool text): the new files of these episodes are in it. A file there was no time to measure is `refused`, not a doubt: another list settles it.
  An `undo` list still gets a `plan_id` only when every file asked for can be put back.
- **Resolution and duration** are read from the header of the file itself (`mediainfo.py`: MP4 / MOV, Matroska / WebM; a few small
  reads, no external program), because Jellyfin does not know files in a job folder. Else what Jellyfin, then the name says
  (`resolution_from`), else 没查到.
- **Which file is exchanged** is worked out here, the caller only names files of the job. It has to be certainly the same episode in
  the series folder with this title, by the rules of the organize dry run (`in_library.py`). Refused: not in the library, not
  certain (library not read completely, name and Jellyfin disagree), a file with several episodes on either side, two new files for
  one episode, another series than the one the job was organized into, a file this very job put there, links, a target that is taken by something else.
  Also refused: a number the caller gives (or the default season) that contradicts the name or any folder of the new file (every season and episode they state has to agree, one right one is not enough), or a
  library file whose own name and folders disagree; any library video
  of the series whose episode neither its name nor Jellyfin tells, since it may be another old copy; and a series of which Jellyfin does not say
  which episodes it has. A number or season only the caller or the default gives is a doubt (above).
  Several library files of the episode are all moved out, and the list says so. Movies are not exchanged.
- **Moves**, one episode after the other, each without overwriting: the old video and what belongs to it by name (`<name>.*`,
  `<name>-thumb.*`: subtitles, `.nfo`, thumbnail) to `downloading/<job_id>/_replaced/<path in the library>.old`, then the new video and
  the subtitles named after it to `Season NN/<Title> SNNENN.<ext>`. Old subtitles are not kept for the new file: its cut may differ. A
  `.trickplay` folder next to a video stays. `.old` keeps every version of media-mcp from taking these files for a part of the download.
- **When something fails** the episode is put back; the ones before it stay exchanged, the ones after it are not started. The moves are on the
  job (`replace.swaps`) before the first one. After a restart media-mcp only looks where each file is and records it: `done`, `back`
  (as before), `half` or `lost` (in neither place). Another dry run with its file finishes a `half` one, `undo=true` puts it back.
  While one is `half` or `lost`, `media_organize` and `media_ingest` refuse the job and it is never `done`: the library may be without that
  episode. A `lost` one is neither finished nor put back: nothing of it is moved, and the user has to be told which file is missing. Only when that
  file is back can it be finished or undone.
- **Undo** works while the old files are in the job folder. A subtitle, `.nfo` or thumbnail whose old place is taken by then stays there.
- **The job** is `organizing` meanwhile and `organized` afterwards (`downloaded` again if everything was put back). The new files are in
  `organize_plan.moves`, so the check before a Quark cleanup finds each file. Quark cleanup, unpacking and an exchange exclude each other
  (`JobClaims`). A job that keeps replaced files cannot be cancelled. **Whatever deletes the job folder deletes them for good; it must
  not do so while `jobs.unfinished_swaps(job)` holds any: the library may be without that episode.**
- **Checked afterwards**: `media_ingest` is `done` only when Jellyfin shows each exchanged episode once, as the new file (size
  included), no replaced file any more, and still every episode it had before (`replace.listed_before`). The NAS has to say the same: the
  new file is there with its size, an episode only Jellyfin still lists counts as missing, and a second copy Jellyfin has not numbered is found. `ingest.replaced` has the number of episodes before and after and those added
  meanwhile. Otherwise, also when something cannot be told (未验证), the job goes back to `organized` with the reason in `ingest.error`.
- **Watched marks and positions**: read in the source of Jellyfin 12.4, not tried. They hang on the series and the season / episode
  number (`Episode.GetUserDataKeys`), are kept for 90 days when a file disappears and are attached again to the new item with the same number
  (`ItemPersistenceService.ReattachUserDataAsync`). So they stay as long as Jellyfin gave the old file the same number; an old file
  without a number loses its mark. Undo within 90 days works the same way.
- **In time**: see the next section. Refused with nothing moved, now or later, or `still_running` once files are being moved.

### Every call is answered in time (M-1035)

Callers give a tool call up after 120 s. A call that waits for its turn, a lock, the NAS, Quark or OpenList could take longer:
the caller got no answer while files were still being moved. So `server.py` runs every tool through `callwatch.py`, which
answers after 115 s at the latest:

| The work by then | Answer | What happens to it |
|---|---|---|
| has not begun to change anything (`media_download`, `media_organize`, `media_replace`, `quark_share_save` before the job is written / the first file is moved; every tool that only reads) | an error: nothing was started, saved or moved, try again | it is stopped. A thread that waits for the NAS cannot be stopped; it keeps its locks until it returns and does nothing after that |
| has begun, or is one of the other tools that act on a job | `still_running: true` with the `job_id` | it goes on to its end, `media_job_status` shows how it ended |

- **One line between the two**: `CallerWatch.commit`, called under the locks right before the job record is written or the first
  file is moved. Late there = refused. Nothing is relaxed for it: the games folders are still read completely or the call is
  refused, and a move that has begun is never interrupted.
- **Several `media_organize` calls at once** are carried out one after the other, each with its own look through the games folders.
  Those whose turn comes too late are refused and can be called again.
- **What became of a call that was answered with `still_running`** is kept in memory as well, since the job record lies on the NAS
  that made the call late: while the first write hangs, or after it failed, the record still says what it said before (or there
  is none yet). `media_job_status` shows such calls as `calls`, by the `call_id` of the answer: `running` = still being carried out
  whatever `status` says, `failed` = why, and whether anything was done (it stays listed until a restart, also when another call
  on the job ends well; the last 1000 are kept); not listed = it has ended and `status` says how. For a job with `calls` the record is
  read for at most 10 s, by one thread per job however often it is asked; without it the answer has `status: unknown` and the `calls`. After a restart `calls` are gone, but a move is
  recorded before its first file: a job that still has the status from before the call was not touched, and a job that is not
  known was never started.
- **The outcome of a move that cannot be recorded** is settled like after a restart (below) as soon as the NAS answers.
- **Starting while the NAS does not give the job records**: picking up the unfinished jobs (downloads, moves, ingests, Quark
  transfers, unpacking) is tried again every 5 s. Until it is done every tool that changes something is refused, so that it
  finds the jobs as the restart left them; reading and searching work.
- **Stopping media-mcp** waits up to 12 s for moves that have begun; keep the Pod's `terminationGracePeriodSeconds` at 20 or more.
- **The audit log** is written by a thread of its own, since a NAS that hangs would hold up every answer. Up to 1000 lines wait;
  more are only in the Pod log.

No new tool, setting or permission. Job records only get new keys inside `organize_result`, which older images ignore.

### Games (M-1026)

Direct links, magnets, torrents and Quark shares (`quark_share_save(type="game", select=[…])`) follow the same rules
(`games.py`):

- **Where**: `share/games` (Owner 2026-12-22): the existing folder, lower case, which also holds emulators and collections;
  no second folder is made next to it. `share/switch/games`, used before, is only read. Nothing that is in either of them is moved,
  renamed, overwritten or deleted. Games arrive in `share/.media-mcp/downloading/<job_id>`, `media_organize` renames them into place and
  the job is `done`; Jellyfin is not involved.
- **Names**: `<Name> [<TitleID>][v<N>].<ext>`, `[UPD] ` / `[DLC] ` in front for updates and DLC, when the file's own name
  states exactly one TitleID and one `[vN]`. Nothing is guessed (a missing version is not `v0`): otherwise the file keeps
  its name and its whole path from the top of the share or torrent (`share/games/<collection>/<game>/base.nsp`), since
  `base.nsp` alone does not say which game it is; the same place whether the game was chosen by `select` or `folder_id`. Archives (zip, rar, 7z, split ones) are not unpacked and keep their names as well. `games.kept_names` lists
  these files with the reason. `title` names a download with one game; `title_id` / `version` are for a single file.
- **Which games**: a Quark transfer of games must say what to save (`select`, or `folder_id` / a link into a sub-folder);
  a share link alone is refused before anything is asked, it may be a whole collection.
- **There already?** Both folders are read, sub-folders included: the same TitleID and version, or a file in the very place
  the new one would get, is refused, before anything is downloaded or saved and again before anything is moved. A file name
  and a size prove nothing (`base.xci`; cartridge images come in a few sizes): that, and the same TitleID with an unknown
  version, is reported in `games.maybe_there`. When the folders cannot be read completely (an error, or longer than
  `GAMES_CHECK_TIMEOUT`), it is refused as well: not knowing is not "not there".
- **Checked file by file**: the files of a Quark transfer must be exactly the share's (paths and sizes) or nothing is moved
  into `share/games`. Everything else (texts, …) stays in the staging folder and is listed (`left_in_staging`).
- **Quark needs a deployment change**: OpenList copies the files, so it needs a Local storage on
  `share/.media-mcp/downloading` (mount only that folder, read-write, for the uid OpenList runs as; it has to exist first),
  the OpenList account of media-mcp must be allowed to write there, and `OPENLIST_SHARE_DOWNLOADING_DIR` names it. Until
  then `quark_share_save` refuses type `game` with 未启用; everything else works. The setting is checked by every transfer
  before anything is saved and again right before the copy: OpenList makes a folder with a new name in the job folder, and
  media-mcp has to see it there (then removes it). A job folder left from an earlier try does not show where OpenList
  writes now (M-1024). media-mcp itself needs nothing new
  (it has `share` mounted read-write).

**Going back** also to an image that has M-1026 but still writes `share/Games` (main before the lower case fix): see "Going
back to an older image". An image from before M-1026 reads these job records. It would look for a running Quark transfer of games under `VideoStation`, fail it
and keep the Quark folder. A game that is `downloaded` but not organized yet it would put into `share/switch/games`. So before
a rollback let the game jobs get to `done`: `downloaded` is not enough.

### Unpacking archives (M-1021)

Some shares are archives, which organize cannot place. `media_extract(job_id)` unpacks the zip files in the job's own
staging dir (`archives.py`: reading a zip safely; `extract.py`: the job side). The call only records the run and returns; checking
the archives and the space (`extract.phase` `checking`) and unpacking them (`unpacking`) happen in the background.
`media_job_status` shows `extract`: `status` (`running` / `done` / `incomplete`), `reason` when it could not start or go
on, `progress` (bytes, speed, estimated finish, archives, files) and every archive with its status and, if it failed, why.

- **When**: movie / tv / anime jobs that are `downloaded`. A `failed` Quark transfer is refused until
  `quark_transfer_recheck` took it back. There is no path argument.
- **Where**: `<staging>/_extracted/<archive name>/…`, one folder per archive, so files of two archives never meet
  (`_extracted-2` if the download has an `_extracted` of its own). An archive is written and checked (size, CRC, synced) in the job's
  work folder `downloading/.unpacking/<job_id>/`, outside of the staging dir, and appears under its name by one rename:
  nothing that lists the staging dir, an older version after a rollback included, sees half an archive. **The archives themselves are only read.**
- **Formats**: zip and zip64, entries stored or deflated; names marked as UTF-8, or read as UTF-8 / GB18030 (one encoding
  per archive). Not supported and reported by name: rar, 7z, tar…, split archives, passwords, and zip methods Deflate64
  (Windows Explorer uses it for files over 2 GB), bzip2, LZMA. An archive inside an archive comes out as a file
  and is reported (`nested_archives`). rar / 7z would need a non-free or memory-hungry decoder in the image.
- **Refused as a whole, before anything of it is written**: absolute paths, `..`, links, devices, the same path twice,
  a name that is a file and a folder, encrypted entries, executables (the rule for shares and torrents), more than
  10,000 entries, a directory over 4 MiB, over 20 times the archive's size (from 1 GiB on). macOS `__MACOSX/` and NAS index files are
  skipped. A bad archive does not stop the others; the run then ends `incomplete`. An entry whose data is not one complete
  stream of exactly the stated length, size and CRC is damaged (decoded here: Python's zip reader cuts the data at the
  stated size before it checks the CRC).
- **Space**: the stated sizes of what is still to unpack × 1.2 must fit above the keep-free reserve next to the running
  downloads and transfers (`capacity.py`, one lock, and it counts for them while it runs). A file may not grow past its
  stated size, and free space is checked again while writing: below the reserve the run stops. What an interrupted run left in the work folder
  is deleted before the space is checked (and looked at again for 2 minutes, some file systems free it late).
- **Again and restart**: what is on the NAS decides. A second call unpacks nothing twice and tries missing or failed
  archives again; a folder that holds something else is never overwritten. After a restart it goes on by itself, the
  half-unpacked archive is started over.
- **Meanwhile** organize, cancel and the Quark cleanups refuse the job (and it does not start during a cleanup). One job
  is unpacked at a time.
- **Organize** treats unpacked files like any other. While zip files are not unpacked yet it refuses the job (afterwards they
  could not be unpacked any more); `leave_archives=true` organizes without them.
- **Quark cleanup**: the NAS check still compares the staging dir with the share's list, archives included. It leaves out
  only the files the job recorded as unpacked (`extract.archives[].files`), with exactly their size; anything else extra
  still keeps the folder.
- **Before a transfer**: `quark_share_info` and `quark_share_save` return `archives` (count, size, estimated extra space,
  unsupported ones, a `notice` for the user).

An older image reads these job records (it ignores `extract` / `archives`); it would not go on unpacking, and keeps
the Quark folder of an unpacked job because of the extra files.

### Deleting what a job left behind (M-1047)

After `media_organize` the staging dir may still hold archives, unpacked files nobody organized and other versions.
`media_staging_cleanup(job_id)` lists them, `media_staging_cleanup(job_id, dry_run=false)` deletes them (`staging_cleanup.py`).
**The calling agent decides** (Owner 2026-12-23): the tool text says to clean up once what the user asked for is in the library, to
tell the user afterwards, and to ask only when it is unclear whether they still want the files. Nothing is deleted by a timer or by
media-mcp itself. Deleting is not the default of the call because it cannot be undone.

- **What it lists**: every file that would be deleted, with its size, 500 per answer (`offset` = `next_offset` shows the next ones);
  `file_count` and `bytes` are those of the whole list. `index` marks files the NAS itself wrote, `link` a link, which is deleted and not
  followed. For the files shown also `archives` (unpacked or not, how many of the files in each were organized), and for
  movie / tv / anime `videos` + `library`, the same facts as in the dry run of `media_organize`. A season that a file name does not state is
  taken from the organized files of the job if these all went into one. Not known is shown as `null` with 没查到, never as "none".
  None of this keeps a file from being deleted.
- **What it can delete**: only `<staging folder>/<job_id>`, from the job record and compared with what a job of this type must have; the
  caller gives no path. The staging dir is moved as a whole into `.cleaning` next to it, compared with the list there, and the listed files are deleted there.
  Only a folder is ever moved, and that never replaces a file: where something is in the way the NAS refuses and the run ends.
- **One file at a time**: for every single file all folders are looked up from the root again, without following a link, and the work folder gets a new random
  name, which fails when somebody moved it away. The file has to be the listed one (inode, size, modification time) under its listed path; it is deleted where it is. No file is moved, so none can
  replace another, and nothing is written into a file, so one that was moved away, one put in its place, and
  another name of it (hard link) keep their content. After a failure or a restart files are known by their path, never guessed by their inode.
- **Which file went is checked afterwards**: the file is held while it is deleted. An NFS client then has the server rename
  whatever carries the name to `.nfs…`, and the listing shows its inode, before it is removed. Only when that is the listed file, and the folder is still in its place, it counts as
  deleted. Else, also after any error of the NAS once the deletion was sent, the run ends, names the path, the file is `vanished`, and the Quark copy is kept. Only a plain refusal
  (no permission, read only, busy) lets it go on with the next file, since nothing was deleted then. **On anything but NFS nothing proves it** (a link count does not say who took a name away), so
  there the tool lists and refuses to delete.
- **The `.nfs…` file goes a moment later** (M-1059): the client has it removed on its own and does not wait for it. So the tool waits for that, up to 5 seconds, also when the
  NAS reported an error and the run ends anyway. When it is still there then, or after a restart, the answer says so (`nfs_temporary` = where, in `left` and in the look): the
  user has nothing to do, calling again later goes on once it is gone. Until then nothing more of the job is deleted, and the file never counts as deleted: it is
  `vanished` once it is gone, and the Quark copy is kept. It is recognised by being the listed file (inode, size, modification time, folder) under a `.nfs…` name made from
  that inode. Any other file with such a name is unexpected like everything else, see below. A `.nfs…` name that goes while a folder is being looked at proves nothing either:
  everything is looked at again from the start, for up to 5 seconds, so a file that was only moved is found under its new name. Should the client never remove it (the machine it ran on crashed, say), nothing here
  does: the text then says, from the next day on, that whoever runs media-mcp has to look.
- **As it is on the NAS, not as the NFS client remembers it**: a client may answer for up to a minute from what it knew, and with directory delegations (Linux 6.19 on) even
  longer. So before every look the server is asked (`statx` with `AT_STATX_FORCE_SYNC`), and whether something is still in its place is taken from the listing of the folder above it.
  The tests of this tool and the smoke test of the image run on a real NFS 4.1 mount (`ci/nfs.sh`), the former with files and folders changed on the server's side.

What cannot be ruled out, since no file system checks and deletes in one step. "The last moment" is the few milliseconds after the last look:

| Somebody else, on the NAS | At most lost | Does the run end? | Quark copy |
|---|---|---|---|
| moves the job's whole folder away in the last moment (into the library, say) | the one file being deleted | yes | kept, the file does not count as deleted |
| moves `.cleaning` or `downloading` away in the last moment | the one file being deleted | yes | kept |
| puts another file in the place of the one being deleted, in the last moment | that other file | yes | kept |
| puts another file in the place of the `.nfs…` one, between the look that says which file it is and its removal | that other file | no, it cannot be noticed | may go as well, although the listed file still is where it was moved |
| writes into the file being deleted in the last moment, or changed it earlier and set its modification time back | what was written | no, it cannot be noticed | may go as well: it holds the file as it was downloaded |
| has an empty folder under the random name the job's folder is about to get | nothing, the empty folder is replaced | no | not affected |
| media-mcp is killed in the middle | nothing that was not to be deleted | yes | kept for the files of the last 2 seconds: nobody can say that media-mcp deleted them |

Why the `.nfs…` one cannot be ruled out: the NFS client removes that file by its name, on its own, after the last holder let go. There is no call that removes "this file, if it
still is the one", none that keeps the file at hand past its removal, and the answer of the server does not say what was removed. More names or link counts only move the gap:
the last name of a file always has to be removed by name.

- **Refused, nothing deleted**: any status but `organized` / `done` (queued, downloading, unpacking, organizing, ingesting, failed,
  cancelled); a job without a file in the library now. For movie / tv / anime that means one Jellyfin has shown: `organized` alone only says that
  the files were moved, so `media_ingest` has to have found at least one of them. Also refused while its Quark drive copy is
  being deleted or Quark may have accepted a delete and has not confirmed how that ended (`quark_cleanup` `deleting` / `unknown`): `quark_drive_cleanup`
  asks Quark. Time alone never settles it; a delete without a task id cannot be asked about, then the staging folder is kept and the user is told.
  Refused too while an earlier cleanup of the job is running or was cut off and is not settled yet, the look included: its list would not be
  complete. And refused when the NAS
  cannot be read, which is never taken for an empty folder.
- **Deleted only when the tool did it itself**: each deleted file is noted on the job, at the latest every 2 seconds. A file that is not there any more and was
  not noted is `vanished`: somebody moved or deleted it, or media-mcp was killed (not stopped, that waits) in the seconds before it could note it. Nobody can say,
  so it does not count as deleted, the Quark copy is kept, and the user decides about it by hand.
- **Anything unexpected ends the work**: a file that is new or changed since it was listed, anything unknown under the job's name in `.cleaning`. It is not moved back, changed
  or deleted, every answer names its path (`kept_as`), and nothing more of this job is deleted until somebody moved it away by hand. `rollback_check` looks into
  `.cleaning` itself and does not allow going back while anything is in it. While a cleanup has not ended (cut off and not settled yet, or `incomplete`) it says to call
  the tool again first, never to move a file by hand that this version has not looked at.
- **Replaced library files** (`media_replace`, M-1050) are in the staging dir too. They are listed with `replaced`, go with the rest, and that ends the undo. Refused while
  an exchange stopped half way (`jobs.unfinished_swaps`), and until `media_ingest` confirmed the exchange (job `done`): before that the old file may be the only good one.
- **On the job**: `staging_cleanup` = `status`, `by`, `files` (every file deleted, with its size), `file_count`, `bytes`, `left`, `reason`, `vanished`.
  `done` = the folder is gone, `incomplete` = `left` says what stayed and why (`set_aside` = it is in `.cleaning`). A run cut off by a restart is recorded as
  `incomplete` at the next start, as soon as the NAS answers;
  it does not go on by itself. Calling again deletes the rest; with nothing left the answer is `nothing_left`, not an error, and lists what was
  deleted before. The job's status does not change, and `partial.left` shows what could still be organized.
- **Audit log**: one entry per run with every file deleted, from the same list as the job record (over 1000 files: several lines, `part` / `parts`). It stays on
  the record until it is on disk, so a restart does not lose it; it may then be there twice, with the same `run`.
- **In time**: like every call (M-1035). Late before the first file is moved: refused, and nothing is deleted later either. After that:
  `still_running`; `calls` in `media_job_status` says that it goes on, `staging_cleanup` how it ended. No answer waits for the audit log.
- **Together with the Quark drive copy**: either can be deleted first. The check before the drive copy goes compares every file in it with
  the NAS. For a file deleted here it compares the size noted right before the deletion, so it comes to the same answer as it would
  have then: a file that did not match keeps the drive copy in either order, and so does one that `vanished`. In addition the NAS must be readable and
  still hold a file this job organized. All checks of the drive itself are unchanged.
- **Not covered**: `failed` jobs, and Quark transfers of which nothing was organized. A file deleted here cannot be fetched again from the same share or torrent,
  because the job still counts as a duplicate.

### Caller authentication and whitelist

Every `/mcp` request needs a whitelisted caller, otherwise HTTP 403 before MCP sees it (`/healthz` is
open). The caller is the LiteLLM user id (`sub` of the JWT LiteLLM's `mcp-jwt-signer` signs per call,
verified by mcp-router, M-873 / M-874). Two modes, `MEDIA_MCP_AUTH_MODE`:

| mode | identity from | relies on | risk |
|---|---|---|---|
| `router-header` | `x-mcp-router-caller` (mcp-router writes it from the verified JWT and strips client-sent `x-mcp-router-*`) | the NetworkPolicy admitting only mcp-router to :8080 | anything else that can reach the Pod can claim any identity; a NetworkPolicy mistake = no auth |
| `jwt` | `Authorization: Bearer` JWT, verified here (RS256, JWKS file, issuer `litellm-mcp`, audience `mcp-router`, expiry) | mcp-router forwarding the token (`forward: true` in its `jwt_authn` provider) and the JWKS ConfigMap mounted | none of the above; a stolen token is usable for its TTL (300 s) |

Unset mode or an empty whitelist refuses everything (fail closed). Task tools record the caller
(`caller`, `caller_label`) on the job, and every task call, refusal and denial goes to the audit log.

### Audit log

`$MEDIA_MCP_STATE_DIR/audit.jsonl`, one JSON object per line (also logged by `media_mcp.audit`):
`media_download` (accepted / refused, source, staging, size), `downloaded`, `media_organize` (plan
targets, refused conflicts), `media_ingest`, `ingested`, `media_job_cancel`, `downloader_pause/resume`,
`jellyfin_scan`, `jellyfin_fetch_skip_times` (accepted / refused, then finished with the counts and the ids that got times), `quark_share_save` (accepted / refused), `quark_cleanup` (M-994: trigger, caller, job_id,
folder, fids, outcome, reason), `quark_transfer_recheck` (M-1017: caller, outcome, what was checked or why it was
refused), `media_extract` (M-1021: caller, accepted / refused, archives, size) and `extracted` (its outcome: every archive with
its result, files, bytes), `media_staging_cleanup` (M-1047: caller, outcome done / incomplete / refused, folder, the files deleted, their
bytes, what is left and why; not for a dry run),
`job_failed` (for a Quark copy also what it rests on: progress, standstill, files / bytes expected),
`media_replace` (M-1050: caller, what the user said (`user_asked`, `user_approved_episodes`, `user_confirmed`), refused with the reason, or every
episode with its state, what allowed it, its doubts, the new file, the old ones and where they are kept; `held_back` = the ones left alone),
`quark_saved_again` (M-1024: caller, the new job, the old one it was saved instead of), `denied` (caller, path, reason).
No credentials.

### Skip times from TheIntroDB

`jellyfin_fetch_skip_times` (`skip_times.py`, `introdb.py`; plan: mouse9527/k8s#1012) lets the agent have the skip times (intro,
recap, credits, preview) of a named series, season, episodes or movie fetched now, and says what came of it. Jellyfin's
[TheIntroDB plugin](https://github.com/TheIntroDB/jellyfin-plugin) does the fetching; it needs no setting, database access or permission
beyond the API key media-mcp already has (the refresh of an item is the endpoint `jellyfin_scan` uses).

- **Only what has no skip time at all.** An episode with any time, also just an intro and also in another version (file) of it, is
  skipped: corrected times look the same as fetched ones. That includes times Jellyfin stores but does not list because their provider
  is switched off (`HasSegments` of the media source); where Jellyfin cannot say it for sure, the episode is left alone. It is read again right before the refresh; what cannot be read is not touched
  and counts as failed. No endpoint that deletes skip times is ever called.
- **Steps**: read Jellyfin (`/MediaSegments/{id}` for every version) → ask TheIntroDB with the query the plugin would send → for the
  ones it has: `POST /Items/{id}/Refresh` with `MetadataRefreshMode=FullRefresh`, `ImageRefreshMode=None` and every replace flag false → read
  Jellyfin until the times are there. Checked in the sources of Jellyfin 12.4 and plugin 1.3.1.0: a FullRefresh is saved as
  a metadata download even when nothing was missing, and that event makes the plugin fetch this item. Without the replace flags only
  missing metadata is added; the file is probed again, as by "Search for missing metadata" in the web client.
- **The plugin's memory of misses** (14 days) is cleared before the first refresh, at most once per task, and not at all when
  TheIntroDB has nothing. It can only be cleared as a whole, so the plugin's next library scan (or the next playback) asks again about everything
  without times, which takes that many requests of the shared limit.
- **Results**: `fetched`, `not_in_theintrodb` (404 or no usable time), `failed` (`rate_limited`, `query_failed`, `cannot_be_asked`: no id, no
  number or an episode order TheIntroDB does not know, `not_readable`, `not_refreshed`, `not_confirmed`, `plugin`), `had_times_already`.
- **Limits**: 30 requests per 10 s and a daily budget, per public IP and shared with the plugin. media-mcp sends at most 8 per 10 s, waits when
  fewer than 12 of the window are left, stops when fewer than 200 of the day are left, and after a 429 sends nothing until the time given.
  Nothing is retried; a task also stops after 3 failures of the same kind in a row (no answer, Jellyfin not readable, nothing shown).
- **Tasks** run one after the other. A call waits up to 80 s and then answers with what there is; `task_id` shows the rest. Records:
  `$MEDIA_MCP_STATE_DIR/skip_times/<task_id>.json`, which older versions do not look at; results are written there before a call tells them (`not_recorded` when the NAS did not take
  them). After a restart an unfinished task is `cut_off`.

### Quark share transfer (M-865)

OpenList cannot save Quark share links (its QuarkTV driver is read-only and there is no Quark share
driver), so media-mcp calls the Quark official Agent API itself (M-936, see "Quark authorization" below):

1. **Preflight** (synchronous, nothing is written): parse `https://pan.quark.cn/s/<id>[?pwd=…]`, get the
   share token, walk the share (file count, bytes), check NAS free space on `VideoStation`:
   `free >= size × 1.2 + reserve + in-flight`, where reserve = max(`MEDIA_MCP_MIN_FREE_BYTES`,
   `MEDIA_MCP_MIN_FREE_PERCENT` of the volume) (S0: the volume also holds the cluster databases) and
   in-flight = what other queued / running Quark jobs and running downloads still have to write (one
   pool with `capacity.py`, under the same lock). Check and job creation run
   under that lock, so concurrent requests cannot spend the same space. A refusal is returned to the
   caller; no job is created.
2. **Save**: confirm `<QUARK_SAVE_DIR>/<job_id>` does not exist (a refreshed, complete OpenList listing of
   `QUARK_OPENLIST_SAVE_DIR`; any lookup error stops the job before the first write), create it, check
   OpenList now shows it, save the share's checked files into it, wait for Quark's save task. OpenList may show a new
   folder only after a while: it is asked again every `OPENLIST_COPY_POLL_INTERVAL` for up to `OPENLIST_SHOW_TIMEOUT` (2
   minutes), in the background, before the job fails with what the last look said (M-1024). Only the looking is repeated:
   the folder is made once, only a folder with the job's own name counts, and nothing is saved before it shows. If
   media-mcp restarts meanwhile the job is marked failed, saying that nothing was saved.
   **A share that is, or may be, saved but was never copied is not saved twice** (M-1024). After a restart (also in the
   middle of the save), and when a share is transferred again after a job failed at that point (OpenList did not show the
   files in time, not enough NAS space, a save without an answer ...), Quark is first asked what that job's folder holds,
   by the folder ids the job recorded:

   | Quark shows | After a restart | Transferring the share again |
   |---|---|---|
   | exactly the files that were saved: names and sizes, and, as far as the job recorded Quark's listing right after the save, these very entries (`created_at` ...; a file replaced by another one with the same name and size is not) | goes on with the copy | goes on with the failed job (`continued: true`, the same `job_id`) |
   | certainly nothing: the folder is there and empty, and Quark refused the save (drive full, share unusable, not authorized) or reports its task failed | failed, transfer it again | a new job saves the share |
   | anything else: the folder moved or not found, a part, something else in it, a request without an answer or with an unknown error, a task still running | looked at again for `OPENLIST_SHOW_TIMEOUT`, then failed, nothing copied | refused with the reason: the user looks at the folder in the Quark App |

   Not finding a folder and an own timeout prove nothing, so what is uncertain stays refused however long ago it was. No
   answer of Quark is known to mean "this folder does not exist": a folder deleted by hand cannot be told from a moved one.
   Two things end it:

   - `quark_drive_cleanup(job_id)`, once Quark reports that delete finished and everything that was saved went with it, or
     nothing had been saved for certain (the save was refused or its task failed). It deletes the folder only when it is
     shown to be the job's own (empty, or holding only its files after a finished save), and not while Quark is still
     saving into it.
   - **The user's word** (Owner 2026-12-22): `quark_share_save(..., give_up_job_id="<id>[,<id>]")` saves the share again although
     a second copy may then be in the drive. Only in two cases, as Quark shows the folder in that very
     call: it is empty and Quark never answered the save (or does not say what became of it), or it was moved or deleted. A
     folder that is there with a part of the files, changed files or something else in it stays refused, also when a save
     got no answer; so do a save still running and a folder that could not be looked at in time. It has to name every job in the way. That the user was
     asked first rests on the tool text and the refusal (accepted by the Owner); what media-mcp adds is the record: the
     new job says when and by whom (`saved_again`, written with the job in one step); only then the old jobs
     (`saved_again_as`) and the audit log (`quark_saved_again`) follow, made up for at the next start if media-mcp stopped in
     between or the audit log could not be written (`audited: false` on the mark). **It counts for that one call**: nothing
     is remembered, the next transfer of the share asks about the earlier jobs as before. The old folder is never deleted
     by it; the user deletes a copy they do not want in the Quark App.
   An earlier job counts only for the files it was to save (share file ids): another part of the share (`folder_id` /
   `select`, M-1025) is not held up by it, a selection with a common file is. Looking at what earlier jobs left may take 30 s
   of the call; when that is not enough, a job with the same files goes on (it is looked at in the background before anything
   is copied) and anything else is refused.
   The same holds for a job whose copy arrived on the NAS but not with exactly the share's files (`copy_rejected`): it does
   not go on, `quark_transfer_recheck` is tried first. After any other failure during the copy to the NAS the share can be
   transferred again as before.
3. **Copy**: refresh OpenList's cache down to `<QUARK_OPENLIST_SAVE_DIR>/<job_id>` until it shows every file and folder
   saved at the top level by name (same time limit; never copied in part), re-check NAS space, `mkdir`
   `<OPENLIST_DOWNLOADING_DIR>/<job_id>`, copy with `overwrite: false`.
4. **Verify**: poll OpenList copy tasks and the NAS until `VideoStation/downloading/<job_id>` holds exactly
   the announced file count and bytes, then compare them with the share one by one (`manifest`: path and size): only then
   the job becomes `downloaded` (organize / ingest: S4), else `failed` (M-1024).
   NAS index folders (`@eaDir`, written by Synology's media indexer next to every indexed file) are left out
   on both sides -- not saved from the share, not counted on the NAS, never moved by organize; any other
   extra file (including `.DS_Store`, `Thumbs.db`, a `#recycle` folder) still counts and fails the check (M-996).
   A share's `@eaDir` is only left out when every file in it is NAS index data by exact name and place
   (`@eaDir/<file>/SYNOINDEX_MEDIA_INFO`, `SYNOPHOTO_THUMB_*.jpg`, `SYNOFILE_THUMB_*.jpg`,
   `SYNOVIDEO_VIDEO_SCREENSHOT.jpg`; `@eaDir/<file>@SynoEAStream` / `@SynoResource`); anything else in it,
   e.g. a photo `SYNOLOGY_DS923.jpg`, refuses the share before a job exists.
   There is no limit on how long the copy takes; what makes it fail: see "How long a copy may take" below. Once the copy request is
   sent (`copy_started`), a failed job keeps its NAS reservation (`nas_hold: true`) until OpenList
   confirms the copy reached a terminal state: nothing of the job unfinished, and, if the copy request
   itself got no answer from OpenList (`copy_submit_unknown`: network error, timeout, or anything that
   is not OpenList's own HTTP 200 JSON envelope, e.g. a proxy's JSON 504), a finished task
   from exactly `<job folder>/<name>` into exactly `<OPENLIST_DOWNLOADING_DIR>/<job_id>` for every requested name (a copy
   of the same files to another place does not count). Task lists are read `done`
   first, then `undone`: a directory copy task enqueues its children before it is marked finished, so a
   finished parent's children are always visible in the later `undone` read. If OpenList
   never shows those tasks, an operator checks OpenList and sets `"nas_hold": false` in the job file.
   Holds are re-checked on every new transfer. The capacity check samples the in-flight jobs' bytes on
   disk *before* reading free space, so a write between the two samples is counted conservatively.
5. **Clean up the Quark drive** (M-994, Owner 2026-12-21): see "Quark cleanup" below. Never fails the job.

#### How long a copy may take (M-1017)

A copy is judged by its progress, not by its duration (Owner 2026-12-22): it stays `downloading` as long as
anything moves. Every `OPENLIST_COPY_POLL_INTERVAL` media-mcp looks at two things, and either one moving is progress:

- the **files and bytes on the NAS** (OpenList writes a file in place, so a big one grows all the time; a file
  started over counts too, it is being written);
- the **progress of OpenList's tasks** of this job: a higher percentage, or a task finished. A task that merely shows
  up, disappears or starts again from 0 is not progress, and neither is somebody else's copy of the same Quark files to
  another place (its failure does not fail the job either).

| What is seen | Outcome |
|---|---|
| OpenList reports a task of the job failed / cancelled | failed at once, even when the other queries fail |
| OpenList reports every requested item finished, the files are not all there | failed when that lasts 2 minutes (an NFS client may show an older listing for a while) |
| nothing moved for `OPENLIST_COPY_STALL_TIMEOUT` (1 hour) | failed: how long nothing moved, files and bytes that arrived |
| OpenList or the NAS cannot be read | neither progress nor standstill: keep waiting; failed ("status unknown") only once such looks add up to `OPENLIST_COPY_STALL_TIMEOUT` with no progress in between |
| OpenList's task list is empty and the files are incomplete (it restarted; it does not keep copy tasks by default) | the standstill rule |

Why 1 hour: a running copy moves at every look whatever its speed, and the pauses that do happen (the next file,
OpenList's retries, a restart of OpenList, the NAS or a node) take minutes. Failing too early costs a `recheck`,
failing late only a later message. `progress` on the job shows `last_progress_at`, `stalled_seconds` and, while
queries fail, `status_unknown_seconds`.

**Restart of media-mcp**: OpenList goes on copying by itself; at startup media-mcp watches the copies again
(`QuarkTransfer.resume`), the standstill counted so far stays, the time it was down does not count. A share that was
saved is copied now, once its Quark folder was checked. A transfer that had not got that far is marked failed (nobody works on it any more, and
its passcode was only in memory).
The automatic cleanup after such a restart only runs on the Quark authorization the job started with (`quark.auth_id`,
a digest of the login's id); after a new login, or for a job that did not record it, the drive copy is kept
(`quark_cleanup` `failed`; `quark_cleanup_retry` / `quark_drive_cleanup` check again).

**`OPENLIST_COPY_TIMEOUT` is not used any more** (it used to fail every copy after that many seconds, 6 hours by
default). A deployment that still sets it works unchanged, whatever the value; a warning at startup says so. Keep it
while a rollback to an older image is possible, then remove it.

**Taking a failed transfer back**: OpenList goes on after media-mcp gave up, so the files of a `failed` job may still
arrive. `quark_transfer_recheck(job_id)` makes it `downloaded` again, without transferring anything, when

- the job is a Quark transfer that failed during the copy to the NAS (not before it, and never `downloaded` before);
- `VideoStation/downloading/<job_id>` holds exactly the share's files, each path and size (`manifest`; `@eaDir` left
  out as above), compared twice, one poll interval apart: a missing file, another size, an extra file (e.g. an
  unpacked archive) or files moved away refuse it;
- OpenList answers, before and after that, that it has no unfinished task of the job. If it never answered the copy
  request (`copy_submit_unknown`), matching files are not enough: every item needs a finished task into the staging folder, or the NAS
  reservation must have been released (`nas_hold: false`), else the request may still be queued.

A folder in there that cannot be listed refuses it too (the same in the checks before a Quark cleanup).

Otherwise it is refused with what is wrong and the job stays as it is. It is a tool and not automatic: the agent
that takes the job back is the one that goes on organizing it, the call has a name in the audit log, and nothing
changes a job by itself long after its failure was reported. It **never deletes the Quark folder** (no automatic
cleanup afterwards either); `quark_drive_cleanup(job_id)` does, by its own checks, when the agent decides to.

#### Big shares: preview by level, save a part (M-1025)

Quark lists one folder, 50 entries, per request (about 0.3 s each), so a collection with hundreds of folders takes
minutes while callers give up after 120 s. `src/media_mcp/quark_share.py`:

- **Preview** reads level by level from the top, at most `QUARK_PREVIEW_TIMEOUT` (60 s) and `QUARK_PREVIEW_MAX_REQUESTS`
  (150) listing requests, 5000 entries. Listed completely → the same result as ever, `complete=true`. Otherwise
  `complete=false` with the entries of the start folder; the counts, `executables` and `duplicates` cover only what was
  read (`next` says so and how to go on). It stops as soon as the folders still to be listed cannot fit into the
  requests left, so a collection answers after its upper folders instead of using up the limits. A folder further down
  that cannot be read ends the preview the same way, and so does a later page of the start folder: the pages already read
  are the result and `next_cursor` goes on after them. Only when not even the first page came is it an error.
- **Going down**: every folder in `entries` has a `folder_id`; `quark_share_info(share_url, folder_id=…)` previews that
  folder. A link into a folder does the same: `https://pan.quark.cn/s/<id>#/list/share/<fid>-<name>/<fid>-<name>`, the last
  folder counts (checked on a public share, without login: its fid can be listed directly and stays the same between
  two share tokens; the save tokens do not, so they are read again right before a save). More than 200 entries in
  one folder: `cursor` = `next_cursor` lists the next ones, reading only those pages, within the same two limits. A
  cursor is `<page>.<place in the page>.<entries the pages before it really held>`: pages may come short although more
  follow, so the end is only reported once as many entries arrived as Quark's `_total` says. If the listing ends before
  that it is an error, never "that was all".
- **Said about files**: `archives` (M-1021) and `executables` cover every file the answer has seen: also the pages that did
  arrive of a folder that was not listed completely, and the files of a `cursor` page. `archives.notice` says when that
  is only a part.
- **Same path twice**: `duplicates` lists the paths several entries have and how to select each (`copies[].select`).
  Folders with the same name are saved into one folder, nothing is lost. Files that would overwrite each other
  (`conflict=true`; also a file where a folder has to be) refuse a save that holds both, naming them; the preview says
  so in `refused` instead of failing. An entry with an unusable name and a foreign file in an `@eaDir` folder are
  reported there too; saving them stays refused.
- **Saving a part**: `folder_id` = the start folder, `select` = paths below it (files or folders, at most 100). A name
  means every entry of that name; `id:<id>` in its place picks one entry. The two never mix: a name is not compared with
  ids, `id:…` not with names (an entry really named `id:…` is selected by its id; the preview shows that as `select`). Only that part is listed, and everything after it
  rests on that list: size, NAS space, executables, `share_fids` for the duplicate check, `manifest` for the comparison
  with the NAS and the cleanup of the job's own folder, whose checks are unchanged. The files keep their path below the
  start folder; the names from the top of the share down to it are kept in `quark.share_path` (M-1084). `quark.pdir_fid` and `quark.select` are on the job; right before the save the same part is listed again and
  must be identical. A part that cannot be listed completely within `QUARK_CHECK_TIMEOUT` (80 s) is refused: choose less.
- **NAS index folders** (`@eaDir`) cannot be chosen by any way in: `select`, `folder_id` or a link, the folder itself or
  one inside it. A start folder is only known by its id, so the first page of its listing also asks Quark for its place
  in the share (`ver=2&fetch_share_full_path=1` → `full_path`, names from the top of the share down; checked on a public
  share on the host used here). Should Quark not send it, saving by `folder_id` / a sub-folder link is refused; `select`
  from the top still works.
- **Caller gone**: during a preview and the whole check before a save, waiting for locks included, media-mcp looks every
  second whether the HTTP client is still connected and stops when it is not. Right before the job is written, with the
  pool lock held, it looks once more (`CallerWatch.commit`): no job for a caller that left. From then on the transfer is
  accepted and goes on in the background, as before. See "Every call is answered in time".
- **Automatic save of a search candidate** needs a complete preview of the very folder to be saved.

#### Quark cleanup (M-994)

Saved files would fill the Quark drive over time, so a transfer deletes its own Quark job folder once the NAS
holds the copy. Every guard has to pass, otherwise nothing is sent to Quark:

- **The NAS copy, file by file**: at preflight the job records `manifest`, every file of the share (path
  relative to the job folder, size). Right after the copy, `Storage.tree` of `VideoStation/downloading/<job_id>`
  must hold exactly those paths with those sizes and nothing else (NAS index folders `@eaDir` left out as
  above), checked before the job turns `downloaded`. Otherwise the job fails and the folder is kept (M-1024; before
  that it was `downloaded` with the cleanup skipped). **Checked
  again right before every delete** (the automatic one too, under the one-cleanup-at-a-time lock, on the latest
  job record, both before and after the drive checks below): in the staging dir while the job is `downloaded`, else each file where organize put it
  (`organize_plan.moves`) or where it was left (or the size `media_staging_cleanup` noted when it deleted it there, M-1047); any file missing or of another size → `skipped`; while the job
  is organizing (or anything else that cannot be checked) → not now (`failed`, retry later; organizing and
  ingest go on).
- **The drive, by the transfer's own fids**: every folder of the saved tree is made explicitly when saving, and
  the plain fid `dir` returned for each is recorded (`quark.folder_fids`, relative path → fid; the job folder
  only after OpenList showed it was new). Before a delete, for each of them `GET /open/v1/file/info?fid=…&fetch_full_path=1`
  must show it exactly where it was made (`"/" + ancestor names in full_path + filename`, as Quark's own Agent CLI
  checks a declared path; production answers carry each ancestor's name under `missing`, the CLI reads
  `file_name`: either is taken, both only when they agree, an entry without a usable name stops the cleanup;
  `full_path` null = directly below the root; the job folder = `<QUARK_SAVE_DIR>/<job_id>`) and `POST /open/v1/file/list` (all pages,
  `next_query_cursor`) must show exactly the transfer's files (names, sizes) and sub-folders, nothing more or
  less. **And they must be the very entries the transfer saved**: a folder is listed as soon as each save
  task into it finished (Quark saves at most 100 files per request), before the next batch or folder is sent:
  exactly the files saved into it so far, and the ones listed after an earlier batch unchanged. **Each listed
  file is tied to the save by its fid**: the finished save task names the plain fids of the files it saved
  (`save_as.save_as_top_fids`); each is looked up (`file/info`) and must be one of that batch's files, directly
  in that folder, and the entry listed under its name must carry the `created_at` (and size / `updated_at`)
  Quark reports for that fid -- so a file with the same name and size put there by anyone else (even before the
  first listing) is never taken for it. **Not verified that the official API's save task sends
  `save_as_top_fids`** (Quark's web save task does): when a task does not name exactly one plain fid per saved
  file, that batch's listing alone is the record -- the residual risk of a same-name same-size swap before that
  listing is accepted (Owner 2026-12-21). The job keeps what was named (`quark.saved_fids`, folder → file name →
  fid; looked up again the same way before a delete) and every save batch (`quark.save_tasks`: folder, task id,
  file count, `named_files`), so the first real transfer shows whether Quark names them. Once all are saved they must still list the same, and the job records
  how Quark lists each folder (`quark.saved_listing`: name, size, folder or not, and Quark's own `created_at` /
  `updated_at` / `content_hash`); before a delete every entry must list exactly the same, so a file replaced by
  another one with the same name and size (a new `created_at`) keeps the folder. No record (Quark listed no
  `created_at`, the listing did not match the share, a job from before) → nothing is deleted. Anything else →
  `skipped` (kept). Nothing is looked up by name; the encrypted fids `file/list` returns
  (different on every call) are never used, and a fid that is not 32 lowercase hex characters is refused before
  any request. If Quark cannot be asked (network, authorization) → `failed`, kept, retry later.
- **Only the job folder's fid is deleted**: `POST /open/v1/file/delete {action_type: 1, fid_list: [<fid>],
  exclude_fids: []}` returns a task; `task/query` status 2 = finished (`done`). Tried in production on an empty
  folder (M-994): the authorization may call it and the deleted folder showed up in the Quark App's recycle bin
  (Owner checked). Quark's help says the recycle bin does not count against drive space; media-mcp never empties it.
- **Accepted means tracked**: the task id is stored as soon as Quark accepts the delete. If its result cannot
  be read (network, timeout, still running) or the delete request itself got no clear answer, the status is
  `unknown` -- never reported as kept, and the task id is kept. A retry first asks Quark about that task (done →
  `done`; still running, an answer without a status or with a status not known to end a task → `unknown`).
  **No second delete while the first may still be carried out**: only an explicit refusal (Quark's error
  answer, or not authorized) leaves `failed` and lets a retry send one; a delete request without an answer, a
  success answer without data or without a task id stays `unknown` for good. The reason then only suggests a
  read-only look at the Quark App's recycle bin; the folder still being in the drive is no reason to delete it
  by hand (the NAS copy is not re-checked on that path). Only after Quark reports the task failed (status 3 / 4,
  where Quark's Agent CLI stops polling besides 2) does a retry check everything again and may send another; if
  the folder can no longer be confirmed it stays `unknown`.
- **Never fails the job**: whatever happens in the cleanup, the job stays `downloaded` (organize / ingest go
  on). The tool `quark_cleanup_retry(job_id)` tries `failed` / `unknown` (and `off`) cleanups again.
- **Recorded**: the job's `quark_cleanup` (`status` pending / deleting / done / unknown / failed / skipped / off,
  `reason`, `folder`, `fids`, `task_id`, `failed_task_id`, `attempts`) and one audit event `quark_cleanup` per
  attempt (trigger auto / retry, caller, job caller, job_id, folder, fids, outcome, reason, task id). Never a token.
- **Switch**: `QUARK_CLEANUP_ENABLED=false` keeps every folder (`status` `off`); switched on again, a retry
  cleans up a checked one.

#### The agent decides when (M-1003)

`quark_drive_cleanup(job_id)` (Owner 2026-12-22: "提供tool 让agent自主决定什么时候删") deletes a folder the
automatic cleanup kept -- e.g. a transfer without the record of what its folders held right after the save, or the
folder of a transfer that failed after making it. Same delete path as above (cleanup lock, task tracking, never
a second delete while one may still be carried out, recycle bin, outcome on the job's `quark_cleanup` and one audit
event `quark_cleanup` with trigger `agent`, plus `folder_bytes` / `freed_bytes`); only the check before it differs:

- **Only a folder the job made**: `<QUARK_SAVE_DIR>/<job_id>` from the job record, never a path, name or fid from
  the caller, and only by the plain fid `dir` returned when the transfer made it, confirmed with `file/info`. Proof
  that the job made it rather than found it: `made_fid`, recorded right after `dir` and only after Quark's own
  listing of QUARK_SAVE_DIR showed no folder of that name (OpenList's listing, checked too, may be stale); a job from
  before `made_fid` (only `folder_fid`): Quark's created_at of the folder no earlier than the job record (2 minutes
  for clock differences). A job without a recorded fid is refused read only: nothing is looked up by name, nothing
  is made.
- **With the record of the save** (`saved_listing`): exactly the automatic cleanup's check (without the NAS part
  when the transfer failed before any copy). When the record was not made because something was seen not to match
  (`saved_listing_refuted`; older records: any error but an unreadable Quark answer, `Quark: ...`), kept.
- **Only when that evidence was merely missing**: every sub-folder must be one the transfer recorded
  (`folder_fids`), every file (relative path, size) one of the share's files; a folder the transfer never finished
  saving into (`save_tasks`) must be empty; and unless the transfer failed before copying anything to the NAS,
  every file must be on the NAS with that size -- in the staging dir, or where organize put it -- checked before
  and after the drive walk. Anything else, or a NAS that cannot be read, keeps the folder with the reason.
- **Not now**: refused while the job is queued / downloading (the automatic cleanup runs once the copy checks out)
  or organizing. Deleted already (decided under the cleanup lock) -> `already_deleted`, nothing sent. The job's status never changes.

Errors are explicit and never retried by logging in:

| Situation | Error |
|---|---|
| no token file (never authorized) | `QuarkLoginError` 「请 Owner 授权夸克一次」 with the `login` command; nothing is sent |
| token file unreadable / malformed, refresh token expired, refresh refused, token refused again after a refresh (authorization revoked) | `QuarkLoginError` 「请 Owner 重新授权夸克」: the Owner runs the `login` command again; no automatic re-login |
| network error, timeout, HTTP 429 / 5xx, non-JSON, no API envelope, signature refused (errno 10001: 「签名被拒」, whatever the HTTP status) | `QuarkUnavailableError` "Quark API unavailable …" with the HTTP status and any known errno (not an authorization problem) |
| HTTP 4xx carrying the API envelope with an error (Quark answers refusals this way) | classified by its errno like a 200 answer (expired token → refresh, share, quota, else `BackendError` with the errno) |
| `QUARK_OPENLIST_SAVE_DIR` does not show the job folder just made within `OPENLIST_SHOW_TIMEOUT` (OpenList is late, or another folder / account) | `BackendError`, before anything is saved |
| drive capacity or membership limits ("capacity", "容量", "会员", …) | `QuarkQuotaError`: nothing is paid or upgraded |
| share expired / cancelled / wrong passcode | `QuarkShareError` |
| anything else, missing fields | `BackendError` "the API may have changed" |

Errors carry a fixed text per category plus the upstream errno / HTTP status only when it is one of the
locally known values (otherwise `other`); the upstream message is only used to pick the category and is
never copied into errors or job records (it could echo request data).

Tokens are read from the token file for every request, so a new authorization is used without a restart.
The access token only travels in the request's query string to `open-api-drive.quark.cn`: it is not in
`Settings`, job files, tool results, error messages or logs (`httpx` request logging is turned down to
WARNING; network errors are re-raised without the request URL). The
passcode (argument or `?pwd=` in the URL) is only kept in memory until the background run uses it; jobs
store the share URL without it. Saved files stay in the Quark folder until the NAS copy checked out; then
only that job folder is deleted (see "Quark cleanup"); that deletes nothing on the NAS.
A Pod restart in the middle of a transfer: see "How long a copy may take".

#### Quark authorization (M-936)

Owner 2026-12-16: OpenList keeps only its QuarkTV storage, untouched; the transfer uses the **Quark
official Agent authorization** (`open-api-drive.quark.cn`, `/open/v1`). The Owner authorizes once; the
token lives in media-mcp (token file on the state volume). No OpenList admin token, no web cookie.

**No Quark-supplied script is run.** Quark's own skill installer downloads an unsigned zip at install
time; media-mcp does not use it. `media-mcp-quark-auth` (`src/media_mcp/quark_open.py`, shipped in the
image) performs the Agent authorization-code flow itself, three signed HTTPS calls:

1. `POST /agent/v1/get_authorize_page_url` → an authorization page URL (+ `page_code`);
2. the Owner opens the URL in a browser, logs in with the Quark account to save into and approves;
   the command polls `GET /agent/v1/oauth/get_aac_by_pagecode` until Quark returns an `agent_auth_code`;
3. `GET /agent/v1/oauth/agent_auth_code` exchanges it for an access token and a refresh token (with
   their expiry times), stored in the token file. Nothing is printed except the URL and the expiry times.

**Owner steps.** The `login` command writes the token into the cluster, so it is a write: run it only
after it was approved, on the cluster's master node (writes go through master), with the cluster named
explicitly — never with a kubeconfig whose *current* context could be another cluster. On master the
cluster is `kubernetes-admin@kubernetes`; from a workstation use that cluster's own context name
(`--context <home cluster>`), never the default context. The token never passes through the shell, its
history or any log:

| When | Command |
|---|---|
| first authorization (after approval) | `ssh -t root@master kubectl --context kubernetes-admin@kubernetes -n media exec -it deploy/media-mcp -- media-mcp-quark-auth login` → open the printed URL, approve, wait for 「授权成功」 |
| check (read-only) | `ssh root@master kubectl --context kubernetes-admin@kubernetes -n media exec deploy/media-mcp -- media-mcp-quark-auth status` (authorized or not, expiry in Asia/Shanghai; never a token) — or the `quark_status` tool |
| authorization expired / revoked (`quark_status` / a transfer says 「请 Owner 重新授权夸克」) | the same `login` command again (same approval rule); the new token replaces the old one, no restart needed. A transfer that is running meanwhile stops before its next write (it stays on the authorization it started with) |
| the page shows an authorization code instead of completing the wait (not seen yet; fallback) | `login --code` reads that `agent_auth_code` with a hidden prompt (not echoed, not in shell history) |
| revoke / narrow the scope | 夸克网盘 App「我的 - 登录授权管理 - 其他AI助手授权」 |

**Signing.** Every open-api request carries `x-pan-client-id`, `x-pan-tm` (ms) and
`x-pan-token = sha256_hex("{METHOD}&{PATH}&{TM}&{SIGN_KEY}")`; logged-in calls add `access_token` and
`device_id` as query parameters and `Authorization: Bearer <access token>` (as Quark's CLI does). Reading a
share is the exception, see "Endpoints used". `client_id` / sign key default to the public constants built into Quark's
own Agent CLI (`third_party_agent`, "wild" mode: the same for every user, not a secret);
`QUARK_OPEN_CLIENT_ID` / `QUARK_OPEN_SIGN_KEY` override them if Quark changes them (errno 10001 =
signature refused → "Quark API unavailable … QUARK_OPEN_CLIENT_ID / QUARK_OPEN_SIGN_KEY").

**Rotation.** Before the access token expires (and when Quark answers "token expired", errno
11001 / 11017 / 12003 / 12004 / 31001), media-mcp calls `POST /agent/v1/oauth/access_token/rotate` once
with the refresh token, stores the new pair and repeats the request once. A refused refresh, an expired
refresh token or a token refused again after the refresh is 「请 Owner 重新授权夸克」 — no automatic
re-login, no retry loop. Rotation is serialised: an asyncio lock in the server plus an exclusive `flock`
on `<token file>.lock` (shared with the `login` command, which runs as another process in the same Pod);
under the lock the file is read again, and if it already holds another access token (someone rotated, or
the Owner authorized again) that one is used, so media-mcp never rotates away a token it was just given.
Every token-file and lock operation runs in a worker thread: the state volume is an NFS `hard` mount, and a
stalled NAS must stall only the request that refreshes, not the event loop (`/healthz`, unrelated tools).
The lock is taken with non-blocking attempts; attempt and close are serialised on one open lock file, so a
request cancelled while waiting always releases it. Once the lock is held, the whole refresh — read the
file, send the refresh token, store the answer, release the lock — runs in one dedicated non-daemon thread
with a blocking client: no cancellation (AnyIO's, or `Task.cancel()` when Uvicorn shuts down and
`asyncio.run` cancels every task) can split it, and the interpreter waits for that thread at exit. The lock
is therefore never released before the answer is stored, and an Owner login waiting for it always writes
after the refresh result. If that thread cannot be started (no thread available), the caller releases the lock
itself — in a worker or daemon thread, retried from an event-loop timer while no thread can start — and
reports "token refresh could not start"; nothing was sent, and the next refresh or login gets the lock.
An HTTP 401 on a
logged-in call counts as a refused token (rotate once, then 「请 Owner 重新授权夸克」); a 401 from the
refresh endpoint is 「请 Owner 重新授权夸克」 at once; gateway 5xx stays "Quark API unavailable".

**One authorization per job.** Each `login` writes a new authorization id (`grant`, kept through
rotations). A transfer job pins the id it started with; if the Owner authorized again meanwhile (maybe with
another account), the job's next Quark call fails ("the authorization changed while this job was running")
instead of writing part of the share into another drive. Every Quark cleanup (automatic, retry, agent) likewise runs
from its check to the delete on one authorization.

**Where the token is kept: the state volume, not a Secret.** Refresh issues a new token pair, so the
store must be writable by media-mcp:

| | token file on the state volume (chosen) | Kubernetes Secret written back by media-mcp |
|---|---|---|
| permissions | none beyond the volume media-mcp already writes jobs to | a Role with `get` / `update` on one Secret in `media` + a ServiceAccount token mounted into the Pod |
| new attack surface | none | the Pod gains a Kubernetes API credential and egress to the API server |
| after a rotation | the next read sees the new token at once (same file) | a mounted Secret reaches the Pod only after kubelet's sync (up to ~1 min), so the server would need to talk to the API for every read anyway |
| first authorization | `login` writes the file from inside the Pod | the Owner would create the Secret by hand — and that seed copy goes stale after the first rotation |

File handling: `QUARK_TOKEN_FILE` (default `<MEDIA_MCP_STATE_DIR>/quark-open/token.json`), directory
0700, file 0600, written to a temp file + `fsync` + atomic rename. Residual risk: anyone who can read the
NAS export behind the state volume can read the token (as with the job files); revoking in the Quark App
invalidates it.

**Endpoints used** (`src/media_mcp/quark.py`): `share/detail` (→ `stoken`), `share/page_detail` (share
folder listing, paged), both on the pan host as Quark's Agent CLI (quarkclouddrive 1.0.26) sends them:
`POST https://drive-pc.quark.cn/1/clouddrive/share/sharepage/v2/detail` and
`GET https://drive-pc.quark.cn/1/clouddrive/share/sharepage/detail`, same query (`req_id`, `access_token`,
`device_id`, plus `pr=ucpro&fr=third`), **no** x-pan signature headers, `Authorization: Bearer`; the pan
answer (`{status: <HTTP-like>, code, message, data, metadata}`) is converted to the envelope (code 0 = ok,
else errno = code). Signed to `open-api-drive.quark.cn/open/v1/share/detail` instead, Quark refuses them
(HTTP 400, errno 10001 「签名验证失败」, seen in production). On open-api, signed: `dir` (create folder by path; returns an existing one), `share/saveas` (file ids +
`share_fid_token`s into a folder), `task/query` (wait for the save / delete task), `file/info` / `file/list`
/ `file/delete` (M-994, the job folders only, by their recorded fids), `user/info`, `user/get_vip_info` (login check, free space). `dir` reuses an existing
folder, and the API's own drive listing (`POST /open/v1/file/list`, seen in production in M-994) returns
encrypted fids that change on every call, so "the job folder is new" is checked through OpenList: a refreshed, complete listing of
`QUARK_OPENLIST_SAVE_DIR` must not show `<job_id>` before the job folder is made and must show it right
after (this also proves `QUARK_OPENLIST_SAVE_DIR` is the folder the authorized account saves into); only
then is anything saved.

**Sources and what is not known.** The protocol comes from public sources, not an official spec: the
open-source mirror of Quark's Agent CLI bundle (`quark-clouddrive/quarkclouddrive_offical`, v1.0.12), the
CLI release Quark currently publishes (quarkclouddrive 1.0.26, read, never run: request routing, signing,
pan answer conversion) and `pa001024/dna-builder` (`apps/server/src/util/quark.ts`); no real account was
used while writing this.
Unknown until the first real authorization: the actual token lifetimes (taken from Quark's answer,
shown by `status`), whether the old refresh token stops working right after a rotation, whether a scope
narrowed in the App still allows saving into the save folder, and whether `share/page_detail` returns a
total (without one a listing ends at the first short page, as Quark's CLI does; repeated entries are
refused either way).

### Resource search (M-916)

`media_search(query, kind=any|movie|tv|anime|game, sources=[bt, quark], year?, resolution?, limit=8)` queries
both sources at once. A source without configuration is reported `unavailable`, a failing one `error`; the
other source still answers. Searches send only the title part of the query (year, season and resolution
words are used for matching, not sent).

- **BT**: Prowlarr `GET /api/v1/search` (header `X-Api-Key`), only on the indexers whose site is in
  `MEDIA_SEARCH_BT_SITES` (dmhy, mikan, acgrip, nyaa, thepiratebay; Owner 2026-12-15). Results from other
  indexers are dropped.
- **Quark**: PanSou `GET /api/search?cloud_types=quark&res=merge`, then `POST /api/check/links` for up to
  `MEDIA_SEARCH_QUARK_CHECK_LIMIT` links. `bad` links are not shown.
- **Merging**: the same info_hash (hex or base32, from Prowlarr or the magnet) or the same share link
  (`https://pan.quark.cn/s/<id>`, `?pwd=` / `#...` ignored) is one candidate with all its sources.
- **Executables**: titles / notes ending in `.exe .bat .cmd .scr .lnk .msi .apk .js .vbs .ps1 .sh` are not shown.

Each candidate: `candidate_id`, `type` (bt / quark), `title`, `source` (`prowlarr:<site>` / `pansou:<tg:channel |
plugin:name>`), `sources`, `kind`, `size_bytes` / `size_gib`, `resolution`, `codec`, `audio`, `subtitle_hint`,
`release_group`, `seeders` / `leechers` (BT) or `link_status`, `share_url`, `passcode` (Quark), `published`,
`info_hash` / `info_url` (BT, public page only), `trust`, `trust_reasons`, `warnings`, `recommended`
(+ `recommend_reason`). Never returned: the Prowlarr API key, Prowlarr download URLs (they point into the
cluster and carry the key) and magnet links; those stay in the server-side candidate store, in memory for
`MEDIA_SEARCH_CANDIDATE_TTL` seconds (30 min) for the download / transfer step (S12).

**Trust** (heuristic, not a safety guarantee; returned as `disclaimer`):

| Case | Rule |
|---|---|
| Matching (BT and Quark) | judged over every listing merged into the candidate; the shown title is the best match. A listing naming another year / season is a conflict; the name and an asked year / season must all be stated by one listing; listings naming different resolutions are a problem → each at most medium |
| BT, any site | title does not match the query (name, year, season), size clearly wrong for kind / resolution, suspicious words (`需安装播放器`, `解压密码`, …), or the site files it under another kind than `kind` (never recommended) → at most medium |
| BT, site with seeder counts (nyaa, thepiratebay) | ≥ 10 seeders and the checks above pass → high; 1–9 → medium; 0 → low |
| BT, site without seeder counts (`MEDIA_SEARCH_NO_SEEDER_SITES`: dmhy, mikan, acgrip) | at most medium ("该站不提供做种数"); high only with a whitelisted release group (`MEDIA_SEARCH_TRUSTED_GROUPS`), a parsed resolution, a plausible size (named by the no-seeder site's own listing) **and** the same info_hash on a site with seeder counts with ≥ 10 seeders (merged into the same candidate; both rules must agree) |
| Quark | link check `bad` → hidden; `locked` / `uncertain` / unsupported / unchecked → low; `ok` + note matches name / year / season + source not in `MEDIA_SEARCH_QUARK_AD_SOURCES` → high, otherwise medium. `quark_share_info` must still preview the files before a transfer |

Prowlarr's mikan and acgrip definitions hard-code `seeders: 1` (placeholders) and dmhy's counts are not
trusted yet (M-904), so these sites' counts are ignored. If Prowlarr turns out to return real counts for a
site (S9), remove it from `MEDIA_SEARCH_NO_SEEDER_SITES` and its counts are used by the seeder rule.

**Recommendation** (Owner 2026-12-15): qualified = the high candidates, or the medium ones when there is no
high one; low is never recommended. Without `resolution`: highest resolution first, then trust, seeders,
newest. With `resolution`: only that resolution, then seeders; candidates of that resolution also come
first in the list, so `limit` never drops one of them for another resolution. The reason is in `recommend_reason` and
`recommendation.reason`; when nothing qualifies, `recommendation.candidate_id` is null. The list is sorted
recommended first, then by trust, resolution and seeders, and cut to `limit` (max 20).

Neither trust nor the recommendation looks at the content: a novel or a film of the same name can be high, and be recommended.
There is no rule for that (M-1049): the title, `quark_share_info` (the files of a share) and `storage_list` (the episodes
the library has) tell it, and the description of `media_search` and `disclaimer` say so. The agent chooses.

### From a search candidate to a download / transfer (M-917)

`media_download(candidate_id=…, type, name, …)` takes a BT candidate, `quark_share_info(candidate_id=…)` /
`quark_share_save(candidate_id=…, type)` a Quark candidate (`src/media_mcp/acquire.py`). Rules (Owner 2026-12-15; who
chooses: 2026-12-23):

- **Switches**: with `MEDIA_MCP_DOWNLOADER_EGRESS_ISOLATED=false` (M-864) or `QUARK_TRANSFER_ENABLED=false`
  (M-865) searching works, downloads / transfers answer `未启用` before anything is fetched.
- **BT**: magnet first. A plain magnet from any merged listing; else Prowlarr's magnet proxy link (Prowlarr
  v3 wraps `magnetUrl` into `/<id>/download?apikey=…&link=…`, answered with a redirect to the magnet); else
  its `downloadUrl` (`.torrent`). Only the path and query of those links are used, joined to `PROWLARR_URL`,
  with `apikey` (and other credential fields) removed from the query: the key travels in `X-Api-Key` only,
  so a logged request URL holds no secret, and the internal URL never meets `media_download`'s public-host
  check. A redirect to an external http(s) link is fetched through the public-only client (16 MiB cap).
  The magnet's btih / the fetched `.torrent`'s info hash must equal the candidate's, and before a torrent
  is unpaused aria2's `infoHash` must still equal it (a mismatch stops the job before any data). Then the
  M-864 pipeline runs unchanged (capacity, duplicates, staging, organize).
- **Automatic start** (`user_confirmed=false`): any high candidate, however many the search found and whichever it
  recommends; the agent chooses (M-1049, before that only a single high one that was recommended). Quark additionally needs a
  complete `quark_share_info(candidate_id)` preview, without executables and without anything else in `refused`, of the very
  folder that is saved, also when only a `select` of it is saved: what is behind an unusable name was not read. Medium and low candidates are refused with the reason: list them,
  the user picks, call again with `user_confirmed=true`.
- **Executables** (`exe bat cmd scr lnk msi apk js vbs ps1 sh`): refused when any file of a torrent (after
  metadata, before any file data; any type, also given by link) or of the Quark share has one, and for the
  file of a direct link of type movie / tv / anime / game. Only a direct http(s) link of type `other` may
  be an installer. Quark shares are walked again right before the save: the file list must be exactly the
  one checked at preflight (fingerprint of paths + sizes), still without executables, and NAS space is
  checked again before anything is written to the drive. The save then sends only the file ids of that
  walk, folder by folder (each folder is recreated inside the job folder, the files are saved from their own
  share folder), never a folder id: a file the sharer adds to a folder later is in no save request. Empty
  folders are not recreated; files of the saved part that would overwrite each other are refused (M-1025).
- **Daily limit**: `MEDIA_MCP_DAILY_JOB_LIMIT` (10) downloads + transfers per caller `sub` per Asia/Shanghai
  calendar day, for every download / transfer (with or without a candidate). Counted from the job records
  (each job created that day counts, whatever became of it), checked again under the NAS pool lock right
  before a job is written. The server instructions and the `media_download` / `quark_share_save`
  descriptions state the configured value only while it is at most 100; above that (e.g. 1000000, i.e.
  effectively off) they do not mention a daily limit, so an agent does not stop early (M-991). The server
  enforces the limit either way.
- **Duplicates**: on top of the library checks, the same torrent / the same Quark share files in a job in
  progress (`queued` … `ingesting`) or `done` is refused (only `failed` / `cancelled` jobs may be tried
  again), whichever entry point started either job (link or candidate): every torrent job records its
  `info_hash` (candidate, magnet btih, or the fetched `.torrent`), every Quark job its share id, folder and
  the share file ids it saves (`share_fids`). Under the NAS pool lock, together with writing the job and
  before anything reaches the drive or the NAS, a Quark transfer collides with any job of the same share
  holding one of its files: a folder and its sub-folder (`A`, then `A/B`) collide, two sibling folders do
  not. Candidates are also checked early (Quark: same folder, or the whole share against a folder of it; a job
  that saved only a selection counts here only for its own folder and the whole share, M-1025).
- **Candidates**: belong to the caller whose search made them; expired → `run media_search again`.
- **Size**: no confirmation, however big (Owner: 「50GiB规则可以移除，最多提醒一下」). Results carry
  `size_bytes` / `size_gib` (BT before metadata: the search's size, `size_estimated=true`) and `size_notice`;
  the agent tells the user roughly how big it is when it starts.
- **Audit**: every attempt (`media_download` / `quark_share_save`, accepted or refused) records the caller and
  `candidate` = id, type, title, source(s), trust, `auto` (started without the user choosing), info_hash or
  share link; the job record keeps the same `candidate`.

### Storage guard rails

- Only two whitelisted roots, each configured separately (they are two different NFS exports).
- Any `..` segment is rejected; the target is resolved with `realpath` and must stay under the
  root's `realpath`, so symlinks pointing outside are rejected. Listings report symlinks without following them.

### Job state

One JSON file per job in `$MEDIA_MCP_STATE_DIR/jobs/<job_id>.json`, written atomically
(tmp + fsync + rename). JSON instead of SQLite because the state dir is on NFS. Single replica.

## Configuration (environment only)

| Variable | Default | Notes |
|---|---|---|
| `MEDIA_MCP_HOST` / `MEDIA_MCP_PORT` | `0.0.0.0` / `8080` | |
| `ARIA2_RPC_URL` | `http://downloader.media.svc:6800/jsonrpc` | |
| `ARIA2_RPC_SECRET` | empty | optional; when empty no `token:` param is sent (aria2 has no rpc-secret today) |
| `OPENLIST_URL` | `http://alist.media.svc` | |
| `OPENLIST_USERNAME` / `OPENLIST_PASSWORD` | empty | exchanged for a JWT at `/api/auth/login`; re-login once on 401 |
| `OPENLIST_TOKEN` | empty | static token alternative to username/password |
| `JELLYFIN_URL` | `http://jellyfin.media.svc:8096` | |
| `JELLYFIN_API_KEY` | empty | sent as `Authorization: MediaBrowser Token="…"` |
| `STORAGE_ROOT_VIDEOSTATION` | `/video-station` | mount of `nas:/volume2/VideoStation` (whole export, RW in S2) |
| `STORAGE_ROOT_SHARE` | `/share` | mount of `nas:/volume2/share` |
| `MEDIA_MCP_STATE_DIR` | `/state` | e.g. `nas:/volume2/k8s/media-mcp` |
| `MEDIA_MCP_HTTP_TIMEOUT` | `15` | seconds, per backend request |
| `MEDIA_MCP_AUTH_MODE` | empty | `router-header` or `jwt`; empty = every `/mcp` request refused |
| `MEDIA_MCP_ALLOWED_CALLERS` | empty | `sub=label,sub=label` (LiteLLM user ids; phase 1: mouse, sakura) |
| `MEDIA_MCP_CALLER_HEADER` | `x-mcp-router-caller` | |
| `MEDIA_MCP_JWKS_FILE` | empty | `jwt` mode: JWKS of the LiteLLM `mcp-jwt-signer` |
| `MEDIA_MCP_JWT_ISSUER` / `MEDIA_MCP_JWT_AUDIENCE` | `litellm-mcp` / `mcp-router` | |
| `ARIA2_ROOT_VIDEOSTATION` / `ARIA2_ROOT_SHARE` | `/video-station` / `/share` | the same exports as mounted in the aria2 container |
| `JELLYFIN_VIDEOSTATION_PATH` | `/media/videostation` | VideoStation as Jellyfin sees it |
| `MEDIA_MCP_SIZE_FACTOR` | `1.2` | free space needed per byte downloaded |
| `MEDIA_MCP_MAX_ACTIVE_DOWNLOADS` | `3` | |
| `MEDIA_MCP_BLOCKED_HOST_SUFFIXES` | empty | extra source hosts to refuse (e.g. the home domain) |
| `MEDIA_MCP_DOWNLOADER_EGRESS_ISOLATED` | `false` | set `true` only once the downloader's egress NetworkPolicy blocks private / cluster ranges; `false` = downloads refused |
| `MEDIA_MCP_POLL_INTERVAL` | `10` | seconds between aria2 / Jellyfin polls |
| `MEDIA_MCP_METADATA_TIMEOUT` | `900` | seconds to wait for torrent metadata |
| `MEDIA_MCP_INGEST_TIMEOUT` | `600` | seconds to wait for Jellyfin to show the items |
| `QUARK_TOKEN_FILE` | `<MEDIA_MCP_STATE_DIR>/quark-open/token.json` | Quark authorization token file, written by `media-mcp-quark-auth login` and rotated in place (M-936) |
| `QUARK_OPEN_CLIENT_ID` | `third_party_agent` | client id of Quark's Agent API (public constant of Quark's own CLI) |
| `QUARK_OPEN_SIGN_KEY` | public constant of Quark's own CLI | request signing key; override only if Quark changes it |
| `QUARK_SAVE_DIR` | `/media-mcp` | dedicated Quark folder; never the drive root, no `..` |
| `QUARK_OPENLIST_SAVE_DIR` | `/mouse/quark/media-mcp` | the same folder as seen in OpenList |
| `OPENLIST_DOWNLOADING_DIR` | `/local/downloading` | OpenList path of `VideoStation/downloading` |
| `OPENLIST_SHARE_DOWNLOADING_DIR` | empty | OpenList path of `share/.media-mcp/downloading`; empty = Quark transfers of type game are refused (M-1026) |
| `QUARK_TASK_TIMEOUT` | `120` | seconds to wait for Quark's save task |
| `QUARK_PREVIEW_TIMEOUT` | `60` | seconds a share preview may read, at most 100 (callers give up after 120 s); then it returns what it has (M-1025) |
| `QUARK_PREVIEW_MAX_REQUESTS` | `150` | listing requests a share preview may send |
| `QUARK_CHECK_TIMEOUT` | `80` | seconds the check before a transfer may read the share, at most 100; longer = refused, choose a smaller part |
| `GAMES_CHECK_TIMEOUT` | `25` | seconds the games folders may be read to tell what is there already, at most 100, and never more than what is left of the call (M-1035); longer = refused (M-1026) |
| `OPENLIST_COPY_STALL_TIMEOUT` | `3600` | seconds without any progress after which a copy to the NAS fails (M-1017) |
| `OPENLIST_COPY_POLL_INTERVAL` | `10` | seconds between two looks at a copy |
| `OPENLIST_SHOW_TIMEOUT` | `120` | seconds to wait for OpenList to show the new Quark folder and the saved files (M-1024) |
| `OPENLIST_COPY_TIMEOUT` | - | no longer used (M-1017): ignored with a warning at startup |
| `MEDIA_MCP_MIN_FREE_BYTES` | `536870912000` (500 GiB) | NAS reserve floor (S0) |
| `MEDIA_MCP_MIN_FREE_PERCENT` | `5` | reserve = max(floor, this % of the volume) (S0) |
| `QUARK_TRANSFER_ENABLED` | `true` | `false` = `quark_share_save` refuses new transfers (rollback switch) |
| `QUARK_CLEANUP_ENABLED` | `true` | `false` = transfers keep their Quark job folder (M-994 rollback switch) |
| `PROWLARR_URL` / `PROWLARR_API_KEY` | empty | BT search; either empty = BT reported unavailable |
| `PANSOU_URL` / `PANSOU_TOKEN` | empty | Quark share search; token only if PanSou auth is on (sent as Bearer) |
| `MEDIA_SEARCH_TIMEOUT` | `45` | seconds, per Prowlarr / PanSou request |
| `MEDIA_SEARCH_BT_SITES` | `dmhy,mikan,acgrip,nyaa,thepiratebay` | Prowlarr sites queried; others are ignored |
| `MEDIA_SEARCH_NO_SEEDER_SITES` | `dmhy,mikan,acgrip` | sites whose seeder counts are ignored; set empty to trust every site's counts |
| `MEDIA_SEARCH_TRUSTED_GROUPS` | `VCB-Studio,DBD-Raws,LoliHouse,Judas,GM-Team,桜都字幕组,喵萌奶茶屋` | release groups that may lift a no-seeder-site candidate to high |
| `MEDIA_SEARCH_QUARK_AD_SOURCES` | empty | PanSou sources (e.g. `tg:channel`) never rated high |
| `MEDIA_SEARCH_CANDIDATE_TTL` | `1800` | seconds a `candidate_id` stays valid (in memory, single replica) |
| `MEDIA_SEARCH_QUARK_CHECK_LIMIT` | `60` | Quark links checked through PanSou per search; the rest are `unchecked` (low) |
| `MEDIA_MCP_DAILY_JOB_LIMIT` | `10` | downloads + Quark transfers per caller per Asia/Shanghai day |

Credentials only come from a Kubernetes Secret at deploy time; error messages never include them.
The image runs as uid 1024 / gid 100.

## Going back to an older image

An older image reads the job records, but must not take over these unfinished jobs (the move: any image from before M-1035; the
others: from before M-1024):

| Job | What the older version does with it |
|---|---|
| torrent started with `episode_overrides`, file list not checked yet (`target.overrides` without `target.episodes`) | ignores the given numbers and uses the file names: refuses the torrent, or downloads it with wrong numbers recorded (`Season 2/01.mkv` as S01E01), which `media_organize` then refuses to correct |
| Quark transfer that has not started its copy (`copy_started` not set) | marks it failed; transferring the share again saves it into the drive a second time |
| job whose staging folder is being cleaned up (`staging_cleanup` `deleting`, files in `.cleaning`, or an audit line still due, M-1047) | does not know how far that got and never records it, nor the files in `.cleaning`; `rollback_check` names those somebody has to move by hand, and the `.nfs…` ones that go by themselves |
| job of any type whose files are being moved (`organizing`), also when the call was already answered with `still_running` | the change of images cuts the move off; an image from before M-1035 leaves a Quark transfer `organizing` for ever and never says where its files are |
| game that is not in `share/games` yet (type `game`, up to `downloaded`) | an image from before M-1026 looks for its files in the wrong place, or puts it into `share/switch/games` |

| tv / anime job with any file in its staging folder, or still to come (M-1084, image from before that; only `rollback_check --going-back` looks for it) | does not know the folders of the share, the other titles, specials and parts, so once a user asked for the series `media_replace` may exchange a library episode for the wrong file without asking; also for one out of an archive that is unpacked only then |

**The first version of M-1026** (main from `2457d54` up to and including `4c0fb9a`) runs these jobs, but it writes games into `share/Games` and
looks for games that are there already only in that folder and in `share/switch/games`, not in `share/games`. Whatever
`rollback_check` says, also when every game job is `done`, it would download a game again that is in `share/games` and make a
second folder. So **while such an image runs, nobody uses it for games**: no Quark transfer of type `game`, no
`media_download` of type `game` (direct link, magnet, torrent), no `media_organize` of a game job. Leaving
`OPENLIST_SHARE_DOWNLOADING_DIR` empty only stops the Quark transfers, not the other two. Go on with games once an image with the
fix runs again. Do not move or tidy up anything on the NAS because of it; if a folder `share/Games` was made, tell the user.
The same holds for a first deployment of such an image.

**Library episodes that are being exchanged or stopped half way** (M-1050, `replace`) must not be handed to an older version either: it does
not know where the files are, and the library may be without that episode. Finish them or put them back with `media_replace`.

`python -m media_mcp.rollback_check`, run in the running Pod (read only), says what is unfinished **at the moment it looks**. It asks
the running media-mcp for the tool calls that are not finished (`/unfinished-calls`, answered only inside the Pod), also those
whose caller never got an answer: while the NAS hangs a move that is about to begin is in no record. Then it reads the records.
It does not keep new calls out, so **exit 0 alone never allows going back**: a call that comes right after it can begin to move
files, and the change of images cuts that off.

1. **Clear up first**, while media-mcp is still in use: run `rollback_check` and deal with its lines. `WAIT` (exit 1) names
   unfinished calls and the jobs above. Torrent metadata arrives or the job fails within `MEDIA_MCP_METADATA_TIMEOUT` (15 minutes);
   a transfer starts its copy or fails; a move ends; a game that is `downloaded` has to be organized. If a job does not get past
   it, the user decides: cancel the download (`media_job_cancel`) and start it again after going back, one season at a time. For
   the `NOTE` lines see below.
   **To an image from before M-1084** run `rollback_check --going-back` here and in step 4. It does not pass while any tv / anime job has a file in its
   staging folder: place or exchange with this version what the user wants, then `media_staging_cleanup`. It does not try to tell which files are
   harmless. When something cannot be settled, **do not go back** and report it to the one who decides; passing the line on to users is not enough. What
   can be decided instead is to keep `media_replace` from every caller as long as the older image runs (off the tool list of the gateway, checked by
   listing the tools there). The plain command does not look for this: it is run before a newer image as well, and that one does not need it.
2. **Stop every way in** for `media_organize`, `media_replace`, `media_download`, `quark_share_save`, `media_staging_cleanup` and the other tools that change something, and
   confirm for each that it is stopped: people, every agent and client that has the tools, and above all **calls that are
   scheduled**. Agents arrange to come back for a running download and then organize it by themselves, without anybody
   asking; telling people to wait does not stop those. All of it **stays stopped until the older image runs and the old Pod is
   gone**. Whoever cannot confirm this does not go back, and reports to the one who decides.
3. Wait 2 minutes: calls that were waiting for their turn have been carried out or refused by then.
4. Run `rollback_check` again.
   - Exit 0: nothing is unfinished. Change the image now, provided step 2 still holds for every way in.
   - Exit 1: wait and go on from step 3; never go back during a move, also not when it takes long. When a `WAIT` line needs a
     call (step 1), only the one who is going back makes it.
   - Exit 2: the records could not be read or media-mcp could not be asked. Nobody can tell whether files are being moved: do
     not go back, report it.
   - Any call from somewhere else since step 2 (`audit.jsonl` and the Pod log show them), or a doubt about it: a way in is still
     open. Do not go back; start over at step 2.
5. Let the callers in again only once the older image runs.

The `NOTE` lines come with exit 0 as well. What they ask for is done in step 1; pass the rest on to whoever uses the older version:
   - **a failed Quark transfer whose files may still be in the drive**: the older version does not know them. **Do not
     transfer that share again there**, it would be saved a second time. Before going back, do what the line says: transfer
     it again with this version (it goes on with the job), or `quark_transfer_recheck` when it was copied wrong, or delete its folder with `quark_drive_cleanup`. If none of them works, tell whoever uses the older version;
   - a job whose episode numbers were checked and recorded: the older `media_organize` needs the job's `target.overrides`
     passed as `episode_overrides`; without them it refuses and moves nothing;
   - a Quark transfer whose leftover files were deleted (M-1047) while its drive copy is still there: the older `quark_drive_cleanup` looks for
     these files on the NAS and refuses for good. Run it with this version before going back;
   - a job organized in part (M-1029) with files left: the older version reads the record, knows where every file is and can still
     check its Quark folder, but refuses to organize the rest. Organize what is wanted before going back;
   - a Quark transfer with a **season or folders of the share** on the job (`quark.season`, `quark.share_path`, M-1084) that is not organized completely:
     the older version reads the record but knows neither. Its `media_organize` needs `season` passed, else it files the episodes as season 1. Its
     `media_replace` cannot take that season for certain (that is why it is not in `target.season`, and why a season in the folders is in the title of
     the search result, too), so it asks;
   - a job that keeps **replaced library files** (M-1050): the older version reads the record, checks its Quark folder correctly and leaves
     the `.old` files alone, but it cannot put them back and its `media_ingest` does not check that they are gone from Jellyfin;
   - a job whose parts went into **several series folders** and is not `done` yet, with or without files left: the older
     `media_ingest` waits for all placed files, but looks up versions Jellyfin merged only in the folder of the last part, so it may
     time out every time. Run `media_ingest` with this version and let it finish before going back.

## Build and test

Nothing is built or tested locally; GitHub Actions (`.github/workflows/image.yml`) runs:

1. unit tests against mocked backends (`tests/`); those of the staging cleanup on a real NFS 4.1 mount (`ci/nfs.sh`),
   the ones that depend on when NFS removes a deleted file 10 times, and every time has to pass,
2. image build (linux/amd64) and content audit (`ci/audit.sh`, artifact `media-mcp-audit`),
3. smoke test of the image over MCP Streamable HTTP against fake backends (`ci/smoke.sh`): whitelist
   (403 for unknown / missing callers), a zip unpacked, organized and cleaned up, magnet → download → organize → Jellyfin ingest, duplicate
   refused, capacity refused after metadata, private source refused, search sources reported unavailable,
   audit log written,
4. on `main` only: push `ghcr.io/mouse9527/media-mcp:sha-<short sha>`; the digest is in the job summary.
   Deploy by digest.
