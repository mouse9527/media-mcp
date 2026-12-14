# media-mcp

MCP server for the home media pipeline: aria2 (downloader), OpenList (alist), Jellyfin and the NAS
storage roots. Streamable HTTP on `:8080/mcp`, health check on `/healthz`.

No tool deletes, moves, renames or overwrites anything. Everything is read-only except
`quark_share_save` (M-865 / S5), which only creates new folders and copies into them.
Download / organize / ingest task tools come in S4 (M-864).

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
| `quark_status()` | Quark web API | cookie present / accepted, drive free space; no account details |
| `quark_share_info(share_url, passcode)` | Quark web API | preview a share: entries, file count, size; saves nothing |
| `quark_share_save(share_url, type, passcode)` | Quark web API + OpenList | `type` ∈ `movie`, `tv`, `anime`; returns a `job_id` |

### Quark share transfer (M-865)

OpenList cannot save Quark share links (its QuarkTV driver is read-only and there is no Quark share
driver), so media-mcp calls the Quark web API itself (the API pan.quark.cn uses; unofficial):

1. **Preflight** (synchronous, nothing is written): parse `https://pan.quark.cn/s/<id>[?pwd=…]`, get the
   share token, walk the share (file count, bytes), check NAS free space on `VideoStation`:
   `free >= size × 1.2 + reserve + in-flight`, where reserve = max(`MEDIA_MCP_MIN_FREE_BYTES`,
   `MEDIA_MCP_MIN_FREE_PERCENT` of the volume) (S0: the volume also holds the cluster databases) and
   in-flight = what other queued / running Quark jobs still have to write. Check and job creation run
   under one lock, so concurrent requests cannot spend the same space. A refusal is returned to the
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
3. smoke test of the image over MCP Streamable HTTP against fake backends (`ci/smoke.sh`),
4. on `main` only: push `ghcr.io/mouse9527/media-mcp:sha-<short sha>`; the digest is in the job summary.
   Deploy by digest.
