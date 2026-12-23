#!/usr/bin/env bash
# M-1047: the staging cleanup on a real NFS mount, mounted like the NAS is in production (v4.1). The tests change files on the server's
# side of the export, as another machine does, so what this client still remembers must not be taken for what is there.
set -euo pipefail
export_dir=/srv/media-mcp-nfs
mount_dir=/mnt/media-mcp-nfs
sudo apt-get install -y -q --no-install-recommends nfs-kernel-server
sudo mkdir -p "$export_dir" "$mount_dir" /etc/exports.d
sudo chown "$(id -u):$(id -g)" "$export_dir"
echo "$export_dir 127.0.0.1(rw,sync,no_subtree_check,no_root_squash,insecure,fsid=0)" | sudo tee /etc/exports.d/media-mcp.exports
sudo systemctl restart nfs-kernel-server
sudo exportfs -ra
sudo mount -t nfs4 -o vers=4.1,hard,proto=tcp,timeo=600,retrans=2 127.0.0.1:/ "$mount_dir"
trap 'sudo umount -l "$mount_dir"' EXIT
grep " $mount_dir " /proc/mounts | grep -q "vers=4.1"
MEDIA_MCP_TEST_NFS="$mount_dir=$export_dir" python -m pytest -q -p no:cacheprovider --basetemp="$mount_dir/t" tests/test_staging_cleanup.py
