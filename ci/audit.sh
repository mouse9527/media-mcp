#!/usr/bin/env bash
# Prove the image carries no credentials / .git / tests; keep the file list as evidence.
# Usage: ci/audit.sh <image> <out-dir>
set -euo pipefail
image="$1"; out="$2"
mkdir -p "$out"
rootfs="$(mktemp -d)"
docker history --no-trunc --format '{{.CreatedBy}}' "$image" >"$out/history.txt"
docker inspect "$image" --format '{{json .Config}}' >"$out/config.json"
cid="$(docker create "$image")"
docker export "$cid" | tar -x -C "$rootfs"
docker rm "$cid" >/dev/null
(cd "$rootfs" && find . -xdev -type f | sort) >"$out/files.txt"
wc -l <"$out/files.txt"
(cd "$rootfs" && find . -xdev \( -name '.git' -o -name '.env' -o -name '*.key' -o -name 'id_rsa*' -o -name '.netrc' \
  -o -name '.git-credentials' -o -path './src/tests*' -o -path './opt/venv/tests*' \) -print) >"$out/forbidden-files.txt"
grep -inE 'password|secret|token|api_?key' "$out/history.txt" "$out/config.json" >"$out/suspicious-config.txt" || true
# our own code, hashed
(cd "$rootfs" && find ./opt/venv/lib -path '*/site-packages/media_mcp/*.py' -exec sha256sum {} +) >"$out/media_mcp.sha256"
cp "$rootfs/opt/venv/requirements.lock" "$out/requirements.lock"
echo "--- forbidden:"; cat "$out/forbidden-files.txt"
echo "--- suspicious config:"; cat "$out/suspicious-config.txt"
echo "--- requirements.lock:"; cat "$out/requirements.lock"
test ! -s "$out/forbidden-files.txt"
test ! -s "$out/suspicious-config.txt"
test -s "$out/media_mcp.sha256"
echo "audit ok"
