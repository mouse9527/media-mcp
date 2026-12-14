"""Read-only access to the whitelisted NAS roots.

Every path is resolved with realpath and must stay under the realpath of its root:
`..` segments are rejected outright, and symlinks that point outside the root are rejected.
Synchronous on purpose (NFS calls can block); the server runs these in a worker thread.
"""

from __future__ import annotations

import os
import stat
from datetime import datetime, timezone
from typing import Any, Mapping

from .config import ROOT_NAMES
from .errors import PathError

MAX_LIST = 1000


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(timespec="seconds")


def human_bytes(n: int) -> str:
    value = float(n)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB", "PiB"):
        if abs(value) < 1024 or unit == "PiB":
            return f"{value:.1f} {unit}" if unit != "B" else f"{int(value)} B"
        value /= 1024
    return f"{n} B"  # unreachable


class Storage:
    def __init__(self, roots: Mapping[str, str]) -> None:
        unknown = set(roots) - set(ROOT_NAMES)
        if unknown:
            raise ValueError(f"unknown storage roots: {sorted(unknown)}")
        self._roots = dict(roots)

    @property
    def root_names(self) -> list[str]:
        return [name for name in ROOT_NAMES if name in self._roots]

    def _root_real(self, root: str) -> str:
        if root not in self._roots:
            raise PathError(f"root must be one of: {', '.join(self.root_names)}")
        base_real = os.path.realpath(self._roots[root])
        if not os.path.isdir(base_real):
            raise PathError(f"root {root} is not mounted")
        return base_real

    def resolve(self, root: str, path: str = "") -> tuple[str, str, str]:
        """Return (root_realpath, target_realpath, path_relative_to_root)."""
        base_real = self._root_real(root)
        path = path or ""
        if "\x00" in path:
            raise PathError("path contains a NUL byte")
        parts = [p for p in path.replace("\\", "/").split("/") if p not in ("", ".")]
        if any(p == ".." for p in parts):
            raise PathError("path must not contain '..'")
        real = os.path.realpath(os.path.join(base_real, *parts))
        if os.path.commonpath([base_real, real]) != base_real:
            raise PathError("path escapes the root (symlink)")
        rel = os.path.relpath(real, base_real)
        return base_real, real, "" if rel == "." else rel

    def list(self, root: str, path: str = "", offset: int = 0, limit: int = 200) -> dict[str, Any]:
        _, real, rel = self.resolve(root, path)
        offset = max(0, int(offset))
        limit = max(1, min(int(limit), MAX_LIST))
        try:
            st = os.stat(real)
        except FileNotFoundError as exc:
            raise PathError(f"{root}:/{rel} does not exist") from exc
        if not stat.S_ISDIR(st.st_mode):
            return {
                "root": root,
                "path": rel,
                "type": "file",
                "size": st.st_size,
                "modified": _iso(st.st_mtime),
            }
        entries: list[dict[str, Any]] = []
        with os.scandir(real) as it:
            for entry in it:
                try:
                    est = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                if stat.S_ISLNK(est.st_mode):
                    kind = "symlink"
                elif stat.S_ISDIR(est.st_mode):
                    kind = "dir"
                elif stat.S_ISREG(est.st_mode):
                    kind = "file"
                else:
                    kind = "other"
                item: dict[str, Any] = {"name": entry.name, "type": kind, "modified": _iso(est.st_mtime)}
                if kind == "file":
                    item["size"] = est.st_size
                entries.append(item)
        entries.sort(key=lambda e: (e["type"] != "dir", e["name"]))
        page = entries[offset : offset + limit]
        return {
            "root": root,
            "path": rel,
            "type": "dir",
            "total": len(entries),
            "offset": offset,
            "limit": limit,
            "entries": page,
        }

    def free_space(self, root: str) -> dict[str, Any]:
        base_real = self._root_real(root)
        vfs = os.statvfs(base_real)
        total = vfs.f_blocks * vfs.f_frsize
        free = vfs.f_bavail * vfs.f_frsize
        used = (vfs.f_blocks - vfs.f_bfree) * vfs.f_frsize
        return {
            "root": root,
            "total_bytes": total,
            "free_bytes": free,
            "used_bytes": used,
            "used_percent": round(used * 100 / total, 1) if total else 0.0,
            "total_human": human_bytes(total),
            "free_human": human_bytes(free),
        }

    def tree_stats(self, root: str, path: str, max_entries: int = 100_000) -> dict[str, Any]:
        """Recursive regular-file count and byte total under a path (symlinks are not followed).
        A missing path counts as empty."""
        _, real, rel = self.resolve(root, path)
        files = 0
        total = 0
        seen = 0
        if not os.path.isdir(real):
            return {"root": root, "path": rel, "exists": os.path.exists(real), "files": 0, "bytes": 0}
        for dirpath, dirnames, filenames in os.walk(real, followlinks=False):
            for name in filenames:
                seen += 1
                if seen > max_entries:
                    raise PathError(f"{root}:/{rel} has more than {max_entries} entries")
                try:
                    st = os.lstat(os.path.join(dirpath, name))
                except OSError:
                    continue
                if stat.S_ISREG(st.st_mode):
                    files += 1
                    total += st.st_size
        return {"root": root, "path": rel, "exists": True, "files": files, "bytes": total}
