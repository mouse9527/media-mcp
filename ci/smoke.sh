#!/usr/bin/env bash
# Run the image against fake backends and drive it over MCP. Usage: ci/smoke.sh <image>
set -euo pipefail
image="$1"
work="$(mktemp -d)"
cleanup() {
  docker logs media-mcp-smoke >"$work/container.log" 2>&1 || true
  docker rm -f media-mcp-smoke >/dev/null 2>&1 || true
  kill "${fake_pid:-0}" 2>/dev/null || true
  echo "--- container log"; cat "$work/container.log" || true
}
trap cleanup EXIT

# runs as uid 1024 / gid 100, no shell needed
test "$(docker run --rm --entrypoint python "$image" -c 'import os; print(os.getuid(), os.getgid())')" = "1024 100"
# M-936: the Owner's authorization command is in the image; without a token file it reports "not authorized"
docker run --rm --network none --entrypoint media-mcp-quark-auth "$image" status | grep -q '"authorized": false'

mkdir -p "$work/vs/Movie/Smoke (2026)" "$work/vs/downloading" "$work/share/switch" "$work/outside" "$work/state/jobs"
ln -s /etc "$work/vs/escape"
cat >"$work/state/jobs/smoke-job.json" <<'JSON'
{"schema": 1, "id": "smoke-job", "type": "movie", "source": "https://example.org/smoke.mkv", "status": "downloading",
 "caller": "ci", "dest": "", "created_at": "2026-01-01T00:00:00+00:00", "updated_at": "2026-01-01T00:00:00+00:00",
 "error": "", "events": []}
JSON
# M-1021: a finished download that is a zip with Chinese file names
python - "$work" <<'PY'
import json, os, sys, zipfile
work = sys.argv[1]
staging = os.path.join(work, "vs", "downloading", "smoke-zip")
os.makedirs(staging)
with zipfile.ZipFile(os.path.join(staging, "第1季.zip"), "w", zipfile.ZIP_DEFLATED) as zf:
    zf.writestr("压缩包/第01集.mkv", b"v" * 5000)
at = "2026-01-01T00:00:00+00:00"
with open(os.path.join(work, "state", "jobs", "smoke-zip.json"), "w", encoding="utf-8") as f:
    json.dump({"schema": 1, "id": "smoke-zip", "type": "tv", "source": "https://pan.quark.cn/s/ci", "status": "downloaded",
               "caller": "ci", "dest": "", "created_at": at, "updated_at": at, "error": "", "events": [], "backend": "quark",
               "staging": {"root": "VideoStation", "local_path": "downloading/smoke-zip"}}, f)
PY
# M-1050 / M-1071: two episodes in the library and in a finished download, the second with headers that say it is better
PYTHONPATH=tests python - "$work" <<'PY'
import json, os, sys
from test_mediainfo import mkv, mp4
work = sys.argv[1]
os.makedirs(os.path.join(work, "vs", "TV", "换集 (2026)"))
os.makedirs(os.path.join(work, "vs", "downloading", "smoke-swap", "Season 1"))
with open(os.path.join(work, "vs", "TV", "换集 (2026)", "换集 S01E01.mkv"), "wb") as f:
    f.write(b"old")
with open(os.path.join(work, "vs", "downloading", "smoke-swap", "第01集 4K.mp4"), "wb") as f:
    f.write(b"new" * 100)
with open(os.path.join(work, "vs", "TV", "换集 (2026)", "换集 S01E02.mkv"), "wb") as f:
    f.write(mkv(seconds=1200))
with open(os.path.join(work, "vs", "downloading", "smoke-swap", "Season 1", "第02集 4K.mp4"), "wb") as f:
    f.write(mp4(seconds=1200))
at = "2026-01-01T00:00:00+00:00"
with open(os.path.join(work, "state", "jobs", "smoke-swap.json"), "w", encoding="utf-8") as f:
    json.dump({"schema": 1, "id": "smoke-swap", "type": "tv", "source": "https://pan.quark.cn/s/ci2", "status": "downloaded",
               "caller": "ci", "dest": "", "created_at": at, "updated_at": at, "error": "", "events": [], "backend": "quark",
               "staging": {"root": "VideoStation", "local_path": "downloading/smoke-swap"}}, f)
PY
chmod -R a+rwX "$work"

python ci/fake_backends.py 18080 "$work" &
fake_pid=$!

docker run -d --name media-mcp-smoke --network host \
  -e ARIA2_RPC_URL=http://127.0.0.1:18080/jsonrpc \
  -e OPENLIST_URL=http://127.0.0.1:18080 -e OPENLIST_USERNAME=media-mcp -e OPENLIST_PASSWORD=ci-openlist-pw \
  -e JELLYFIN_URL=http://127.0.0.1:18080 -e JELLYFIN_API_KEY=ci-jellyfin-key \
  -e MEDIA_MCP_AUTH_MODE=router-header -e MEDIA_MCP_ALLOWED_CALLERS=ci-mouse=mouse \
  -e MEDIA_MCP_DOWNLOADER_EGRESS_ISOLATED=true -e MEDIA_MCP_MIN_FREE_BYTES=1048576 -e MEDIA_MCP_POLL_INTERVAL=0.2 -e MEDIA_MCP_INGEST_TIMEOUT=20 \
  -v "$work/vs:/video-station" -v "$work/share:/share" -v "$work/state:/state" \
  "$image" >/dev/null

for _ in $(seq 1 30); do
  curl -fsS http://127.0.0.1:8080/healthz >/dev/null 2>&1 && break
  sleep 1
done
python ci/smoke.py http://127.0.0.1:8080

# audit trail: denied callers and every task call attributed to the whitelisted caller
cat "$work/state/audit.jsonl"
grep -q '"event": "denied".*"caller": "intruder"\|"caller": "intruder".*"event": "denied"' "$work/state/audit.jsonl"
grep -q '"caller": "ci-mouse"' "$work/state/audit.jsonl"
grep -q 'downloader.media.svc' "$work/state/audit.jsonl"  # refused private source is audited too
test -f "$work/vs/Movie/Smoke Movie (2026) [tmdbid-123]/Smoke Movie (2026).mkv"

# M-1021 / M-1047: unpacked, organized, then the archive and the staging folder deleted, the library file kept
test "$(stat -c %s "$work/vs/TV/压缩包 (2026)/Season 01/压缩包 S01E01.mkv")" = 5000
test ! -e "$work/vs/downloading/smoke-zip"
test ! -e "$work/vs/downloading/.cleaning"
grep -q '"event": "media_staging_cleanup".*"outcome": "done"' "$work/state/audit.jsonl"
grep -q '"event": "extracted"' "$work/state/audit.jsonl"

# M-1050: exchanged, the old file kept in the job folder
test "$(stat -c %s "$work/vs/TV/换集 (2026)/Season 01/换集 S01E01.mp4")" = 300
test "$(cat "$work/vs/downloading/smoke-swap/_replaced/TV/换集 (2026)/换集 S01E01.mkv.old")" = old
test ! -e "$work/vs/TV/换集 (2026)/换集 S01E01.mkv"
test -e "$work/vs/TV/换集 (2026)/Season 01/换集 S01E02.mp4"
test ! -e "$work/vs/TV/换集 (2026)/换集 S01E02.mkv"
grep -q '"allowed_by": "asked"' "$work/state/audit.jsonl"
grep -q '"allowed_by": "approved"' "$work/state/audit.jsonl"
grep -q '"event": "media_replace"' "$work/state/audit.jsonl"

# M-1035: rollback_check asks the running server inside the Pod and reads the records (0 or 1, 2 = it cannot tell)
code=0; docker exec media-mcp-smoke python -m media_mcp.rollback_check || code=$?
test "$code" -lt 2
test "$(curl -fsS http://127.0.0.1:8080/unfinished-calls)" = '{"calls":[]}'

# M-936: no Quark authorization in CI -> reported in the startup log, no token file created
docker logs media-mcp-smoke >"$work/run.log" 2>&1
grep -q 'quark auth not authorized (run media-mcp-quark-auth login)' "$work/run.log"
test ! -e "$work/state/quark-open/token.json"
