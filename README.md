# media-mcp

MCP server for the home media pipeline: aria2 (downloader), OpenList (alist), Jellyfin and the NAS
storage roots. Streamable HTTP on `:8080/mcp`, health check on `/healthz`.

S1 (M-861) added the read-only tools; S4 (M-864) adds the task tools (download → organize →
Jellyfin), the caller whitelist and the audit trail; S5 (M-865) adds the Quark share transfer
(`quark_share_save` only creates new folders and copies into them); S11 (M-916) adds resource search
(`media_search`: BT via Prowlarr, Quark shares via PanSou; searching downloads nothing). No tool deletes
library files or overwrites anything.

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
| `media_download(type, source? \| candidate_id?, name?, dest_hint?, season?, user_confirmed?)` | aria2 (+ Prowlarr) | http(s) link, magnet, http(s) `.torrent`, or a BT search candidate; returns a job |
| `media_organize(job_id, title, year, tmdb_id, season?, episode_overrides?, title_id?, version?, category?, dry_run?)` | NAS | moves a `downloaded` job into the library |
| `media_ingest(job_id)` | Jellyfin | scans the library, waits for the items, records what Jellyfin recognised |
| `media_job_cancel(job_id)` | aria2 + NAS | stops the download, removes only its own staging dir |
| `downloader_pause(gid)` / `downloader_resume(gid)` | aria2 | |
| `jellyfin_scan(library?)` | Jellyfin | one library (name or `Movie`/`TV`/`Anime`) or all; no settings change |
| `quark_status()` | OpenList admin API + Quark web API | cookie readable from the OpenList Quark storage / accepted by Quark, drive free space; the failing step otherwise; no account details |
| `quark_share_info(share_url, passcode \| candidate_id)` | Quark web API | preview a share: entries, file count, size, executables; saves nothing |
| `quark_share_save(type, share_url, passcode \| candidate_id, user_confirmed?)` | Quark web API + OpenList | `type` ∈ `movie`, `tv`, `anime`; returns a `job_id` |
| `media_search(query, kind, sources, year?, resolution?, limit)` | Prowlarr + PanSou | rated candidates + one recommendation; see below |
| `media_search_sources()` | Prowlarr + PanSou | which sources / BT sites are usable, PanSou health, last errors |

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
| OpenList unreachable (network error, timeout, not OpenList's own answer) | `OpenListAdminError` "OpenList unreachable …" |
| admin token missing / malformed / rejected / not the admin's | `OpenListAdminError` "OpenList admin login failed …" (nothing is sent as guest) |
| OpenList fails internally while reading the storage (code 500 other than "record not found", e.g. its database) | `OpenListAdminError` "OpenList failed … OpenList server error" (upstream text not shown) |
| Quark storage not configured / not found / disabled / wrong driver (e.g. still `QuarkTV`) / does not hold `QUARK_OPENLIST_SAVE_DIR` / OpenList routes the save dir to another storage | `QuarkStorageError` |
| cookie empty / malformed in OpenList, or expired (HTTP 401/403, redirect, code 31001, "login") | `QuarkLoginError` 「请在 OpenList 里重新登录夸克」: the Owner logs in to Quark again and updates the cookie of the OpenList Quark storage; no automatic re-login |
| drive capacity or membership limits ("capacity", "容量", "会员", …) | `QuarkQuotaError`: nothing is paid or upgraded |
| share expired / cancelled / wrong passcode | `QuarkShareError` |
| anything else, non-JSON, missing fields | `BackendError` "the web API may have changed" |

Errors carry a fixed text per category plus the upstream status / code only when it is one of the
locally known values (otherwise `other`); the upstream message is only used to pick the category and is
never copied into errors or job records (it could echo request data).

The cookie is fetched from OpenList before every Quark request (see "Quark cookie from OpenList" below),
so a cookie renewed in OpenList is used without a restart. It only travels in the `Cookie` header: it is
not in `Settings`, job files, tool results, error messages or logs (`httpx` request logging is turned down to WARNING). The
passcode (argument or `?pwd=` in the URL) is only kept in memory until the background run uses it; jobs
store the share URL without it. Saved files stay in the Quark folder; nothing is deleted on either side.
A Pod restart in the middle of a transfer leaves the job in `downloading` (S4 adds the job runner).

#### Quark cookie from OpenList (M-936)

Owner 2026-12-16: the Quark login is maintained in one place only, OpenList. media-mcp keeps no Quark
cookie (no cookie Secret, nothing on disk). Before every Quark API request it:

1. reads the OpenList admin token from `OPENLIST_ADMIN_TOKEN_FILE` (a Secret mounted as a file; read on
   every use, so a reset token is picked up without a restart);
2. reads the configured storage with `GET /api/admin/storage/get?id=…` (OpenList v4.2.10, admin only). The
   storage is chosen by `QUARK_OPENLIST_STORAGE` (mount path) and / or `QUARK_OPENLIST_STORAGE_ID`; with a
   mount path only, `GET /api/admin/storage/list` finds its id once (kept in memory; looked up again when the
   id disappears or moves to another mount). The cookie always comes from `storage/get`, never from a list
   row (list rows are read before OpenList refreshes storage details and can hold an older `__puus`).
   Nothing is guessed: unset = `QuarkStorageError`. Only OpenList's own "record not found" counts as a
   missing storage; any other OpenList failure is an `OpenListAdminError` (check OpenList, not the storage);
3. checks it is the cookie-based `Quark` driver (the TV driver `QuarkTV` has no web cookie and cannot save
   shares), enabled, and mounted above `QUARK_OPENLIST_SAVE_DIR`. Before a transfer writes anything (at
   preflight and again right before the first write to the drive) it also checks that OpenList *routes*
   `QUARK_OPENLIST_SAVE_DIR` to exactly this storage: OpenList picks the enabled storage with the longest
   matching mount path, and `.balance` twins share their base path round-robin, so a deeper mount (e.g. one
   at the save dir) or a balance twin would make OpenList copy from another drive. Such a setup is refused. OpenList reads a backslash as `/` (`utils.FixAndCleanPath`), so path settings refuse backslashes, the check compares paths the way OpenList cleans them, and the OpenList client sends paths in that same form;
4. takes `cookie` from the storage's `addition`, sends it in that one request's `Cookie` header, drops it.

Why the static admin token and not the admin's username / password: OpenList has exactly one admin (no
second admin account can be created), so a password would be the Owner's own login (possibly reused
elsewhere, and blocked by 2FA); the token is a machine credential that can be reset in OpenList (admin
settings → token) without touching the Owner's password. Either one is full OpenList admin; the token
is only sent to `OPENLIST_URL` in the `Authorization` header and never to Quark, never logged.

**`__puus` write-back: not done.** OpenList's own Quark driver saves a new `__puus` whenever Quark sends one
(`drivers/quark_uc/util.go`, `op.MustSaveDriverStorage`). media-mcp ignores the cookies Quark sets (its
httpx client lives for one request) and never writes to OpenList: writing back would need
`POST /api/admin/storage/update` with the whole storage, which re-initialises the storage in OpenList and
races with OpenList's own write-back (one of the two values lost). Since media-mcp reads OpenList's current
value before every request, it always follows OpenList's renewals. Whether the `__puus` Quark hands to
media-mcp invalidates the one stored in OpenList is **unknown** (Quark does not document it); community
transfer tools (e.g. quark-auto-save) use a static cookie and never store new `__puus` values, which
suggests it does not invalidate it at once. If OpenList's copy ever gets logged out by this,
`quark_status` / the transfer report 「请在 OpenList 里重新登录夸克」 and nothing is retried.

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

### From a search candidate to a download / transfer (M-917)

`media_download(candidate_id=…, type, name, …)` takes a BT candidate, `quark_share_info(candidate_id=…)` /
`quark_share_save(candidate_id=…, type)` a Quark candidate (`src/media_mcp/acquire.py`). Rules (Owner 2026-12-15):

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
- **Automatic start** (`user_confirmed=false`): only when the search found exactly one high candidate after
  merging, it is this one, and it is the search's recommendation (with a resolution asked, the recommendation
  may be another candidate); Quark additionally needs a `quark_share_info(candidate_id)` preview without
  executables first. Otherwise refused with the reason: list the candidates, the user picks, call again
  with `user_confirmed=true`. The recommendation (highest resolution) is still the user's choice when
  several candidates qualify.
- **Executables** (`exe bat cmd scr lnk msi apk js vbs ps1 sh`): refused when any file of a torrent (after
  metadata, before any file data; any type, also given by link) or of the Quark share has one, and for the
  file of a direct link of type movie / tv / anime / game. Only a direct http(s) link of type `other` may
  be an installer. Quark shares are walked again right before the save: the file list must be exactly the
  one checked at preflight (fingerprint of paths + sizes), still without executables, and NAS space is
  checked again before anything is written to the drive. The save then sends only the file ids of that
  walk, folder by folder (each folder is recreated inside the job folder, the files are saved from their own
  share folder), never a folder id: a file the sharer adds to a folder later is in no save request. Empty
  folders are not recreated; a share holding two entries with the same path is refused.
- **Daily limit**: `MEDIA_MCP_DAILY_JOB_LIMIT` (10) downloads + transfers per caller `sub` per Asia/Shanghai
  calendar day, for every download / transfer (with or without a candidate). Counted from the job records
  (each job created that day counts, whatever became of it), checked again under the NAS pool lock right
  before a job is written.
- **Duplicates**: on top of the library checks, the same torrent / the same Quark share files in a job in
  progress (`queued` … `ingesting`) or `done` is refused (only `failed` / `cancelled` jobs may be tried
  again), whichever entry point started either job (link or candidate): every torrent job records its
  `info_hash` (candidate, magnet btih, or the fetched `.torrent`), every Quark job its share id, folder and
  the share file ids it saves (`share_fids`). Under the NAS pool lock, together with writing the job and
  before anything reaches the drive or the NAS, a Quark transfer collides with any job of the same share
  holding one of its files: a folder and its sub-folder (`A`, then `A/B`) collide, two sibling folders do
  not. Candidates are also checked early (Quark: same folder, or the whole share against a folder of it).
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
| `OPENLIST_ADMIN_TOKEN_FILE` | `/secrets/openlist-admin/token` | file from the Secret holding the OpenList admin token (M-936) |
| `QUARK_OPENLIST_STORAGE` | empty | mount path of the OpenList Quark (cookie) storage, e.g. `/mouse/quark`; this or the id is required |
| `QUARK_OPENLIST_STORAGE_ID` | `0` (unset) | id of that storage; with both set they must match |
| `QUARK_SAVE_DIR` | `/media-mcp` | dedicated Quark folder; never the drive root, no `..` |
| `QUARK_OPENLIST_SAVE_DIR` | `/mouse/quark/media-mcp` | the same folder as seen in OpenList |
| `OPENLIST_DOWNLOADING_DIR` | `/local/downloading` | OpenList path of `VideoStation/downloading` |
| `QUARK_TASK_TIMEOUT` | `120` | seconds to wait for Quark's save task |
| `OPENLIST_COPY_TIMEOUT` / `OPENLIST_COPY_POLL_INTERVAL` | `21600` / `10` | seconds |
| `MEDIA_MCP_MIN_FREE_BYTES` | `536870912000` (500 GiB) | NAS reserve floor (S0) |
| `MEDIA_MCP_MIN_FREE_PERCENT` | `5` | reserve = max(floor, this % of the volume) (S0) |
| `QUARK_TRANSFER_ENABLED` | `true` | `false` = `quark_share_save` refuses new transfers (rollback switch) |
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

## Build and test

Nothing is built or tested locally; GitHub Actions (`.github/workflows/image.yml`) runs:

1. unit tests against mocked backends (`tests/`),
2. image build (linux/amd64) and content audit (`ci/audit.sh`, artifact `media-mcp-audit`),
3. smoke test of the image over MCP Streamable HTTP against fake backends (`ci/smoke.sh`): whitelist
   (403 for unknown / missing callers), magnet → download → organize → Jellyfin ingest, duplicate
   refused, capacity refused after metadata, private source refused, search sources reported unavailable,
   audit log written,
4. on `main` only: push `ghcr.io/mouse9527/media-mcp:sha-<short sha>`; the digest is in the job summary.
   Deploy by digest.
