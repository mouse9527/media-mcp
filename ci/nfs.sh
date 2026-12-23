#!/usr/bin/env bash
# M-1047: a real NFS mount, mounted like the NAS is in production (v4.1), for what only works or only goes wrong there. `mount_dir` is
# what media-mcp sees; tests change files in `export_dir`, on the server's side, as another machine does.
set -euo pipefail
export_dir=/srv/media-mcp-nfs
mount_dir=/mnt/media-mcp-nfs
sudo apt-get update -q
sudo apt-get install -y -q --no-install-recommends nfs-kernel-server
sudo mkdir -p "$export_dir" "$mount_dir" /etc/exports.d
sudo chown "$(id -u):$(id -g)" "$export_dir"
echo "$export_dir 127.0.0.1(rw,sync,no_subtree_check,no_root_squash,insecure,fsid=0)" | sudo tee /etc/exports.d/media-mcp.exports
sudo systemctl restart nfs-kernel-server
sudo exportfs -ra
sudo mount -t nfs4 -o vers=4.1,hard,proto=tcp,timeo=600,retrans=2 127.0.0.1:/ "$mount_dir"
grep " $mount_dir " /proc/mounts | grep "vers=4.1"
# media_organize moves files with hard links. In production all files belong to the user media-mcp runs as; in the smoke test the fake
# downloader writes them as the user of the runner, whose files another user may not link to by default
sudo sysctl -q -w fs.protected_hardlinks=0
