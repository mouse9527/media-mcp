# media-mcp

MCP server for the home media pipeline: aria2 (downloader), OpenList (alist), Jellyfin and the NAS
storage roots. Streamable HTTP on `:8080/mcp`, health check on `/healthz`.

S1 (M-861) added the read-only tools; S4 (M-864) adds the task tools (download → organize →
Jellyfin), the caller whitelist and the audit trail; S5 (M-865) adds the Quark share transfer
(`quark_share_save` only creates new folders and copies into them). No tool deletes library files or
overwrites anything.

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
| `media_job_list(active_only, limit)` | job state dir | newest first |
| `media_job_status(job_id)` | job state dir | full job incl. events |
| `media_download(source, type, name?, dest_hint?, season?)` | aria2 | http(s) link, magnet, http(s) `.torrent`; returns a job |
| `media_organize(job_id, title, year, tmdb_id, season?, episode_overrides?, title_id?, version?, category?, dry_run?)` | NAS | moves a `downloaded` job into the library |
| `media_ingest(job_id)` | Jellyfin | scans the library, waits for the items, records what Jellyfin recognised |
| `media_job_cancel(job_id)` | aria2 + NAS | stops the download, removes only its own staging dir |
| `downloader_pause(gid)` / `downloader_resume(gid)` | aria2 | |
| `jellyfin_scan(library?)` | Jellyfin | one library (name or `Movie`/`TV`/`Anime`) or all; no settings change |
| `quark_status()` | Quark web API | cookie present / accepted, drive free space; no account details |
| `quark_share_info(share_url, passcode)` | Quark web API | preview a share: entries, file count, size; saves nothing |
| `quark_share_save(share_url, type, passcode)` | Quark web API + OpenList | `type` ∈ `movie`, `tv`, `anime`; returns a `job_id` |

### Task flow (M-864)

```
media_download ─► queued ─► downloading ─► downloaded ─► media_organize ─► organized ─► media_ingest ─► ingesting ─► done
                                                                       └─► done (game / other)
any step ─► failed;   queued / downloading / downloaded ─► cancelled (media_job_cancel)
```

- **Staging**: each job gets a new dir `VideoStation/downloading/<job_id>` (movie / tv / anime) or
  `share/.media-mcp/downloading/<job_id>` (game / other: same export as `share/switch/games` and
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
  type other needs `dest_hint` (its category), game files need a `[TitleID]` in their name. An existing
  movie folder for the same title (+ year), with or without `[tmdbid-N]`, an existing episode file
  (same names as organize would use), game files with the same name or `[TitleID][vN]`, and `other`
  top-level names already in the category folder are refused. Torrents are checked again on their real
  file list after the metadata arrives, before unpausing. `media_organize` uses the same identity: a
  different title / year / category / TitleID is refused rather than silently re-targeting. An existing
  series folder is reused for new episodes. tv / anime episode numbers come from one rule
  (`naming.episode_number`: the file name, `season` from `media_download` as default, else 1) and are
  recorded per file (`target.episodes`); `media_organize` refuses another `season` or an
  `episode_overrides` entry that renumbers such a file. A file whose name has no episode number is
  refused before download when the series folder already exists (it could not be checked), and two
  files with the same episode are refused too.
- **Organize** (`naming.py`): movie → `Movie/<Title> (<Year>) [tmdbid-N]/<Title> (<Year>).<ext>`;
  tv / anime → `TV|Anime/<Title> (<Year>) [tmdbid-N]/Season NN/<Title> SNNENN.<ext>` (episode numbers from
  `SxxEyy`, `1x02`, `第N集`, `EPnn`, `- 05`, `[05]`, fixed at download; `episode_overrides` only for
  files without a number); game →
  `share/switch/games/[UPD] |[DLC] <Name> [<TitleID>][v<N>].<nsp|xci>`; other → `share/software/<kind>/…` or
  `share/os-images/<kind>/…`. Subtitle files named after a video move with it. The plan is stored on
  the job before anything moves; any existing target refuses the whole plan; each move is a hard link
  + unlink (fails atomically on an existing target) or, where hard links are refused,
  `renameat2(RENAME_NOREPLACE)`; if neither is available the move is refused (no check-then-rename).
  A failing move rolls back the moves already done. Files that are not placed stay
  in the staging dir. `dry_run=true` only returns the plan.
- **Ingest**: `POST /Items/<library>/Refresh`, then polls the library's newest items until every placed
  video shows up (`done`, with name / provider ids / tmdb match / episode numbers) or the timeout
  passes (back to `organized`, files stay, run again).
- **Cancel** only before organize: stops the job's aria2 task(s) (the recorded gids plus anything in
  its staging dir) and deletes exactly `downloading/<job_id>` only once aria2 itself reports them
  stopped. An RPC error or timeout proves nothing: the job, its slot and its files are kept, try again.
- **Per-job lock**: submission, cancel, organize, ingest and the download monitor never act on the
  same job at once.
- **Restart**: monitors of running downloads and ingests are resumed at startup (a job without a gid
  yet is settled by looking up its staging dir); a job caught in the middle of organizing is marked
  failed with its plan kept for a human to look at.
- **Sources**: only http(s) and magnet; URLs with user info, private / loopback / link-local IPs,
  `localhost`, `*.svc`, `*.cluster.local`, `*.local`, … (plus `MEDIA_MCP_BLOCKED_HOST_SUFFIXES`) are
  refused. The size probe connects through `netguard.py`: every host (each redirect hop too) is resolved
  by media-mcp, all addresses must be public, and the connection goes to the vetted IP (the same for
  fetching `.torrent` files). aria2 receives the vetted final URL. aria2 resolves and connects on its own (and BitTorrent peers can be anywhere),
  so **the downloader Pod needs an egress NetworkPolicy that blocks private / cluster ranges**; the
  deployment confirms it with `MEDIA_MCP_DOWNLOADER_EGRESS_ISOLATED=true`, otherwise `media_download`
  refuses everything. Quark links belong to the Quark transfer. Sources are stored redacted (no query
  string, no user info, magnet trackers dropped).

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
`jellyfin_scan`, `quark_share_save` (accepted / refused), `job_failed`, `denied` (caller, path, reason).
No credentials.

### Quark share transfer (M-865)

OpenList cannot save Quark share links (its QuarkTV driver is read-only and there is no Quark share
driver), so media-mcp calls the Quark web API itself (the API pan.quark.cn uses; unofficial):

1. **Preflight** (synchronous, nothing is written): parse `https://pan.quark.cn/s/<id>[?pwd=…]`, get the
   share token, walk the share (file count, bytes), check NAS free space on `VideoStation`:
   `free >= size × 1.2 + reserve + in-flight`, where reserve = max(`MEDIA_MCP_MIN_FREE_BYTES`,
   `MEDIA_MCP_MIN_FREE_PERCENT` of the volume) (S0: the volume also holds the cluster databases) and
   in-flight = what other queued / running Quark jobs and running downloads still have to write (one
   pool with `capacity.py`, under the same lock). Check and job creation run
   under that lock, so concurrent requests cannot spend the same space. A refusal is returned to the
   caller; no job is created.
2. **Save**: confirm `<QUARK_SAVE_DIR>/<job_id>` does not exist (complete folder listings from the root:
   `_total` constant across pages, no repeated fid, exactly `_total` entries; anything else, or any lookup
   error, stops the job before the first write), create it, save the share into it, wait for Quark's save task.
3. **Copy**: refresh OpenList's cache down to `<QUARK_OPENLIST_SAVE_DIR>/<job_id>`, re-check NAS space, `mkdir`
   `<OPENLIST_DOWNLOADING_DIR>/<job_id>`, copy with `overwrite: false`.
4. **Verify**: poll OpenList copy tasks and the NAS until `VideoStation/downloading/<job_id>` holds exactly
   the announced file count and bytes; the job becomes `downloaded` (organize / ingest: S4) or `failed`.
   Failed status queries do not fail the job before `OPENLIST_COPY_TIMEOUT`. Once the copy request is
   sent (`copy_started`), a failed job keeps its NAS reservation (`nas_hold: true`) until OpenList
   confirms the copy reached a terminal state: nothing of the job unfinished, and, if the copy request
   itself got no answer from OpenList (`copy_submit_unknown`: network error, timeout, or anything that
   is not OpenList's own HTTP 200 JSON envelope, e.g. a proxy's JSON 504), a finished task whose full
   source path is exactly `<job folder>/<name>` for every requested name. Task lists are read `done`
   first, then `undone`: a directory copy task enqueues its children before it is marked finished, so a
   finished parent's children are always visible in the later `undone` read. If OpenList
   never shows those tasks, an operator checks OpenList and sets `"nas_hold": false` in the job file.
   Holds are re-checked on every new transfer. The capacity check samples the in-flight jobs' bytes on
   disk *before* reading free space, so a write between the two samples is counted conservatively.

Errors are explicit and never retried by logging in:

| Situation | Error |
|---|---|
| cookie missing / malformed / expired (HTTP 401/403, redirect, code 31001, "login") | `QuarkLoginError`: the Owner has to log in to pan.quark.cn again and update the Secret |
| drive capacity or membership limits ("capacity", "容量", "会员", …) | `QuarkQuotaError`: nothing is paid or upgraded |
| share expired / cancelled / wrong passcode | `QuarkShareError` |
| anything else, non-JSON, missing fields | `BackendError` "the web API may have changed" |

Errors carry a fixed text per category plus the upstream status / code only when it is one of the
locally known values (otherwise `other`); the upstream message is only used to pick the category and is
never copied into errors or job records (it could echo request data).

The cookie is read from `QUARK_COOKIE_FILE` (a Secret mounted as a file) on every call, so a renewed
Secret is used without a restart. It only travels in the `Cookie` header: it is not in `Settings`, job
files, tool results, error messages or logs (`httpx` request logging is turned down to WARNING). The
passcode (argument or `?pwd=` in the URL) is only kept in memory until the background run uses it; jobs
store the share URL without it. Saved files stay in the Quark folder; nothing is deleted on either side.
A Pod restart in the middle of a transfer leaves the job in `downloading` (S4 adds the job runner).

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
| `QUARK_COOKIE_FILE` | `/secrets/quark/cookie` | file from the Quark cookie Secret (Owner logs in, stores it) |
| `QUARK_SAVE_DIR` | `/media-mcp` | dedicated Quark folder; never the drive root, no `..` |
| `QUARK_OPENLIST_SAVE_DIR` | `/mouse/quark/media-mcp` | the same folder as seen in OpenList |
| `OPENLIST_DOWNLOADING_DIR` | `/local/downloading` | OpenList path of `VideoStation/downloading` |
| `QUARK_TASK_TIMEOUT` | `120` | seconds to wait for Quark's save task |
| `OPENLIST_COPY_TIMEOUT` / `OPENLIST_COPY_POLL_INTERVAL` | `21600` / `10` | seconds |
| `MEDIA_MCP_MIN_FREE_BYTES` | `536870912000` (500 GiB) | NAS reserve floor (S0) |
| `MEDIA_MCP_MIN_FREE_PERCENT` | `5` | reserve = max(floor, this % of the volume) (S0) |
| `QUARK_TRANSFER_ENABLED` | `true` | `false` = `quark_share_save` refuses new transfers (rollback switch) |

Credentials only come from a Kubernetes Secret at deploy time; error messages never include them.
The image runs as uid 1024 / gid 100.

## Build and test

Nothing is built or tested locally; GitHub Actions (`.github/workflows/image.yml`) runs:

1. unit tests against mocked backends (`tests/`),
2. image build (linux/amd64) and content audit (`ci/audit.sh`, artifact `media-mcp-audit`),
3. smoke test of the image over MCP Streamable HTTP against fake backends (`ci/smoke.sh`): whitelist
   (403 for unknown / missing callers), magnet → download → organize → Jellyfin ingest, duplicate
   refused, capacity refused after metadata, private source refused, audit log written,
4. on `main` only: push `ghcr.io/mouse9527/media-mcp:sha-<short sha>`; the digest is in the job summary.
   Deploy by digest.
