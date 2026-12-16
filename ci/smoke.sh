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

mkdir -p "$work/vs/Movie/Smoke (2026)" "$work/vs/downloading" "$work/share/switch" "$work/outside" "$work/state/jobs"
ln -s /etc "$work/vs/escape"
cat >"$work/state/jobs/smoke-job.json" <<'JSON'
{"schema": 1, "id": "smoke-job", "type": "movie", "source": "https://example.org/smoke.mkv", "status": "downloading",
 "caller": "ci", "dest": "", "created_at": "2026-01-01T00:00:00+00:00", "updated_at": "2026-01-01T00:00:00+00:00",
 "error": "", "events": []}
JSON
mkdir -p "$work/secrets/openlist-admin"
printf 'ci-openlist-admin-token\n' >"$work/secrets/openlist-admin/token"
chmod -R a+rwX "$work"

python ci/fake_backends.py 18080 "$work" &
fake_pid=$!

docker run -d --name media-mcp-smoke --network host \
  -e ARIA2_RPC_URL=http://127.0.0.1:18080/jsonrpc \
  -e OPENLIST_URL=http://127.0.0.1:18080 -e OPENLIST_USERNAME=media-mcp -e OPENLIST_PASSWORD=ci-openlist-pw \
  -e JELLYFIN_URL=http://127.0.0.1:18080 -e JELLYFIN_API_KEY=ci-jellyfin-key \
  -e MEDIA_MCP_AUTH_MODE=router-header -e MEDIA_MCP_ALLOWED_CALLERS=ci-mouse=mouse \
  -e QUARK_OPENLIST_STORAGE=/mouse/quark \
  -e MEDIA_MCP_DOWNLOADER_EGRESS_ISOLATED=true -e MEDIA_MCP_MIN_FREE_BYTES=1048576 -e MEDIA_MCP_POLL_INTERVAL=0.2 -e MEDIA_MCP_INGEST_TIMEOUT=20 \
  -v "$work/vs:/video-station" -v "$work/share:/share" -v "$work/state:/state" -v "$work/secrets:/secrets:ro" \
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

# M-936: neither the OpenList admin token nor anything from the Quark storage settings is in logs or jobs
docker logs media-mcp-smoke >"$work/run.log" 2>&1
grep -q 'quark cookie from OpenList (mount /mouse/quark; ready)' "$work/run.log"
if grep -rq 'ci-openlist-admin-token\|ci-tv-refresh-token' "$work/run.log" "$work/state"; then
  echo "secret from OpenList leaked into logs or job state" >&2
  exit 1
fi
