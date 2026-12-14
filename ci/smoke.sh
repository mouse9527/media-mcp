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
chmod -R a+rX "$work"

python ci/fake_backends.py 18080 &
fake_pid=$!

docker run -d --name media-mcp-smoke --network host \
  -e ARIA2_RPC_URL=http://127.0.0.1:18080/jsonrpc \
  -e OPENLIST_URL=http://127.0.0.1:18080 -e OPENLIST_USERNAME=media-mcp -e OPENLIST_PASSWORD=ci-openlist-pw \
  -e JELLYFIN_URL=http://127.0.0.1:18080 -e JELLYFIN_API_KEY=ci-jellyfin-key \
  -v "$work/vs:/video-station:ro" -v "$work/share:/share:ro" -v "$work/state:/state:ro" \
  "$image" >/dev/null

for _ in $(seq 1 30); do
  curl -fsS http://127.0.0.1:8080/healthz >/dev/null 2>&1 && break
  sleep 1
done
python ci/smoke.py http://127.0.0.1:8080
