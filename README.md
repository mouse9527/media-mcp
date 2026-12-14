# media-mcp

MCP server for the home media pipeline: aria2 (downloader), OpenList (alist), Jellyfin and the NAS
storage roots. Streamable HTTP on `:8080/mcp`, health check on `/healthz`.

S1 (M-861) added the read-only tools; S4 (M-864) adds the task tools (download → organize →
Jellyfin), the caller whitelist and the audit trail. Quark share transfer comes with S5.
No tool deletes library files or overwrites anything.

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
| `media_download(source, type, name?, dest_hint?)` | aria2 | http(s) link, magnet, http(s) `.torrent`; returns a job |
| `media_organize(job_id, title, year, tmdb_id, season?, episode_overrides?, title_id?, version?, category?, dry_run?)` | NAS | moves a `downloaded` job into the library |
| `media_ingest(job_id)` | Jellyfin | scans the library, waits for the items, records what Jellyfin recognised |
| `media_job_cancel(job_id)` | aria2 + NAS | stops the download, removes only its own staging dir |
| `downloader_pause(gid)` / `downloader_resume(gid)` | aria2 | |
| `jellyfin_scan(library?)` | Jellyfin | one library (name or `Movie`/`TV`/`Anime`) or all; no settings change |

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
- **Capacity** (`capacity.py`, shared with the Quark transfer): a download is admitted only if
  `free − reservations of running jobs − max(500 GiB, 5 % of the volume) ≥ size × 1.2`, and at most
  3 downloads run at once. The reservation is taken under a lock *before* anything is written and is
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
  it stays `queued` / `downloading` with `stopping` recorded and the monitor keeps trying.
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
  series folder is reused for new episodes.
- **Organize** (`naming.py`): movie → `Movie/<Title> (<Year>) [tmdbid-N]/<Title> (<Year>).<ext>`;
  tv / anime → `TV|Anime/<Title> (<Year>) [tmdbid-N]/Season NN/<Title> SNNENN.<ext>` (episode numbers from
  `SxxEyy`, `1x02`, `第N集`, `EPnn`, `- 05`, `[05]`; `episode_overrides` for the rest); game →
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
`jellyfin_scan`, `job_failed`, `denied` (caller, path, reason). No credentials.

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
| `MEDIA_MCP_RESERVE_MIN_BYTES` | `536870912000` (500 GiB) | keep-free reserve, lower bound |
| `MEDIA_MCP_RESERVE_PERCENT` | `5` | keep-free reserve, % of the volume (the larger one wins) |
| `MEDIA_MCP_SIZE_FACTOR` | `1.2` | free space needed per byte downloaded |
| `MEDIA_MCP_MAX_ACTIVE_DOWNLOADS` | `3` | |
| `MEDIA_MCP_BLOCKED_HOST_SUFFIXES` | empty | extra source hosts to refuse (e.g. the home domain) |
| `MEDIA_MCP_DOWNLOADER_EGRESS_ISOLATED` | `false` | set `true` only once the downloader's egress NetworkPolicy blocks private / cluster ranges; `false` = downloads refused |
| `MEDIA_MCP_POLL_INTERVAL` | `10` | seconds between aria2 / Jellyfin polls |
| `MEDIA_MCP_METADATA_TIMEOUT` | `900` | seconds to wait for torrent metadata |
| `MEDIA_MCP_INGEST_TIMEOUT` | `600` | seconds to wait for Jellyfin to show the items |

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
