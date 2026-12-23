"""Access to the whitelisted NAS roots.

Every path is resolved with realpath and must stay under the realpath of its root:
`..` segments are rejected outright, and symlinks that point outside the root are rejected.
Synchronous on purpose (NFS calls can block); the server runs these in a worker thread.

Write operations (M-864) are deliberately narrow:
- `make_new_dir`: create a directory that must not exist yet (job staging dirs);
- `ensure_dir`: create missing directories below a root (library folders), never touching files;
- `move_no_replace`: move one file within one root, refusing if the target exists. Only atomic
  primitives are used: hard link + unlink (link fails with EEXIST on an existing target), or, where
  hard links are not permitted, renameat2(RENAME_NOREPLACE). If neither is available the move is
  refused -- there is no check-then-rename fallback. Never crosses exports, never copies, never overwrites;
- `move_once` (M-1050): `move_no_replace` of one very file (size and modification time), which may be repeated after it was
  interrupted half way;
- `prune_empty_dirs`: rmdir directories that are empty (only inside a job staging dir);
- `remove_job_dir`: delete one job staging dir `<prefix>/<job_id>` (media_job_cancel only);
- `isolate` / `delete_isolated` / `remove_empty_work` (M-1047): move one job staging dir as a whole into `.cleaning` next to it and delete
  the listed files there, each only while it is still the listed one and the folder still the job's;
- `new_unpack_dir` / `publish_unpacked` / `remove_unpack_dir` (M-1021): the work folder `.unpacking/<job_id>` next to
  the job staging dirs an archive is unpacked into; moved as a whole into the job's staging dir, to a name that must
  not exist, or deleted.

Counting (`tree_stats`, `tree`) skips the NAS's own index folders (`SYSTEM_DIRS`, M-996): they are written by
the NAS next to the files it indexes, are not part of what was downloaded, and must never be moved into a
library. Nothing else is skipped -- an unexpected extra file still counts.
"""

from __future__ import annotations

import ctypes
import errno
import functools
import os
import re
import secrets
import shutil
import stat
import time
from collections import deque
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, BinaryIO, Callable, Iterator, Mapping

from .config import ROOT_NAMES
from .errors import ConflictError, PathError

MAX_LIST = 1000
DIR_MODE = 0o777  # S0: the NAS media directories are all 0777 (aria2 and media-mcp both run as 1024:100)
_LINK_FALLBACK_ERRNOS = {errno.EPERM, errno.EACCES, errno.ENOTSUP, errno.EOPNOTSUPP, errno.EMLINK}
_NOREPLACE_UNSUPPORTED = {errno.EINVAL, errno.ENOSYS, errno.ENOTSUP, errno.EOPNOTSUPP}
_AT_FDCWD = -100
_RENAME_NOREPLACE = 1


def _load_renameat2():
    try:
        fn = ctypes.CDLL(None, use_errno=True).renameat2
    except (OSError, AttributeError):
        return None
    fn.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    fn.restype = ctypes.c_int
    return fn


_renameat2 = _load_renameat2()


def rename_noreplace(src: str, dst: str) -> None:
    """Atomic rename that fails with EEXIST instead of replacing (Linux renameat2). Raises OSError."""
    if _renameat2 is None:
        raise OSError(errno.ENOSYS, "renameat2 is not available")
    if _renameat2(_AT_FDCWD, os.fsencode(src), _AT_FDCWD, os.fsencode(dst), _RENAME_NOREPLACE) != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))

# Folders the NAS writes on its own inside any indexed share (M-996). Synology's media indexer creates
# `@eaDir/<file name>/SYNOINDEX_MEDIA_INFO` (and thumbnails, `@SynoEAStream` files) next to every file it
# indexes, within seconds of the file appearing -- so a finished copy can hold more than was downloaded.
# Deliberately not skipped (named here so the choice is visible):
# - `#recycle`: the Synology recycle bin lives at the share root only, never inside a job dir; a folder
#   of that name inside a download is content.
# - `.DS_Store`, `Thumbs.db` and other dot files: written by a person's Finder / Explorer, not by the NAS,
#   and shares often carry them as real content; skipping them on one side only would make an honest
#   copy fail, and hiding them would mask real extra content.
SYSTEM_DIRS = frozenset({"@eaDir"})


def is_system_dir(name: str) -> bool:
    return name in SYSTEM_DIRS


# What Synology writes inside `@eaDir` (M-996), by exact name and place -- a name merely starting with
# "SYNO" (e.g. a photo `SYNOLOGY_DS923.jpg`) is not index data (review R2):
# - `@eaDir/<file name>/<one of _NAS_INDEX_NAMES>`: media index record, photo / file / video thumbnails;
# - `@eaDir/<file name>@SynoEAStream` / `@SynoResource`: extended attributes / resource fork of a file
#   written over SMB / AFP.
_NAS_INDEX_NAMES = frozenset(
    {"SYNOINDEX_MEDIA_INFO", "SYNOVIDEO_VIDEO_SCREENSHOT.jpg"}
    | {f"SYNOPHOTO_THUMB_{size}.jpg" for size in ("XL", "L", "B", "M", "SM", "S", "PREVIEW")}
    | {f"SYNOFILE_THUMB_{size}.jpg" for size in ("XL", "L", "M", "SM", "S")}
)
_NAS_EA_SUFFIXES = ("@SynoEAStream", "@SynoResource")


def is_nas_index_path(rel: str) -> bool:
    """Whether a file at `rel` (relative to a `SYSTEM_DIRS` folder, "/"-separated) is what the NAS writes
    there. Used where content found in such a folder must be confirmed to be index data before it is left
    out (Quark shares); anything else is treated as real content."""
    parts = rel.split("/")
    if len(parts) == 2 and parts[0]:
        return parts[1] in _NAS_INDEX_NAMES
    if len(parts) == 1:
        return any(rel.endswith(sfx) and len(rel) > len(sfx) for sfx in _NAS_EA_SUFFIXES)
    return False


def _is_index_file(rel: str) -> bool:
    """Whether `rel` (below a job staging dir) is something the NAS itself wrote into one of its index folders."""
    parts = rel.split("/")
    for i, part in enumerate(parts[:-1]):
        if is_system_dir(part):
            return is_nas_index_path("/".join(parts[i + 1:]))
    return False


MOVED = ("the job's folder, or the file that was being deleted, is not where it was any more: somebody moved it meanwhile. It does not "
         "count as deleted and nothing more was deleted; tell the user")
REPLACED = "another file is in its place"
NOT_SURE = ("the NAS does not show that it was this very file that was deleted, because of an error, because it is not removed yet or "
            "because another file was put in its place: it does not count as deleted, and nothing more was deleted; tell the user")
NOT_NFS = ("the staging folder is not on an NFS mount: only there media-mcp can tell which file it deleted, so it deletes nothing "
           "elsewhere")
REFUSED = frozenset({errno.EACCES, errno.EPERM, errno.EROFS, errno.EBUSY})  # the NAS said no: certainly nothing was deleted
GONE_WAIT = 5.0  # seconds for a file deleted on NFS to be gone from the folder, after an error as well
LOOK_WAIT = 5.0  # seconds a folder is looked at again when a `.nfs...` file in its listing is not there
_NFS_TEMPORARY_RE = re.compile(r"\.nfs([0-9a-f]{16})[0-9a-f]{8}")


def _refused(exc: OSError) -> str:
    return f"the NAS refused it ({errno.errorcode.get(exc.errno or 0, type(exc).__name__)})"


def _load_statx() -> Any:
    try:
        fn = ctypes.CDLL(None, use_errno=True).statx
    except (OSError, AttributeError):
        return None
    fn.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_uint, ctypes.c_void_p]
    fn.restype = ctypes.c_int
    return fn


_statx = _load_statx()
_AT_EMPTY_PATH, _AT_STATX_FORCE_SYNC, _STATX_BASIC_STATS = 0x1000, 0x2000, 0x7FF


def _ask_server(opened: int) -> None:
    """Have the attributes of an open file or folder read from the NAS now. An NFS client answers from what it knew up to a minute
    ago, also which file a name stands for; once it sees that a folder has changed it looks the names in it up again. So without
    this, what another machine moved or replaced a moment ago is not noticed."""
    if _statx is None:
        raise OSError(errno.ENOSYS, "statx is not available")
    if _statx(opened, b"", _AT_EMPTY_PATH | _AT_STATX_FORCE_SYNC, _STATX_BASIC_STATS, ctypes.create_string_buffer(512)) != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))


def _inodes(folder: int) -> dict[str, int]:
    """{name: inode} of an open folder, from its listing, as it is on the NAS now. Unlike a stat or an open, which an NFS client may
    answer from what it knew before, the listing of a folder that has changed comes from the server."""
    _ask_server(folder)
    with os.scandir(folder) as it:
        return {e.name: e.inode() for e in it}


def _open_folder(name: str, folder: int | None = None) -> int:
    """Open a folder (in the open `folder`) that is no link, as it is on the NAS now. That it is really there is taken from the listing
    of `folder`: an NFS client that holds a delegation of the inner folder opens it under its old name even after it was moved."""
    if folder is not None:
        _ask_server(folder)
    try:
        opened = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=folder)
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            raise PathError(f"{os.path.basename(name)} on the NAS is a symlink or not a folder") from exc
        raise
    try:
        if folder is not None and _inodes(folder).get(name) != os.fstat(opened).st_ino:
            raise FileNotFoundError(errno.ENOENT, "the folder is not there any more", name)
    except BaseException:
        os.close(opened)
        raise
    return opened


@contextmanager
def _folder_of(top: int, rel: str) -> Iterator[tuple[int, str]]:
    """(the open folder that holds `rel` below the open folder `top`, its name in there)."""
    *folders, name = rel.split("/")
    opened = [top]
    try:
        for part in folders:
            opened.append(_open_folder(part, opened[-1]))
        yield opened[-1], name
    finally:
        for fd in reversed(opened[1:]):
            os.close(fd)


def _entry(name: str, folder: int, where: str = "") -> dict[str, Any]:
    """What `name` in the open `folder` is."""
    st = os.stat(name, dir_fd=folder, follow_symlinks=False)
    regular, rel = stat.S_ISREG(st.st_mode), where + name
    return {"path": rel, "size": st.st_size if regular else 0, "ino": st.st_ino, "mtime": st.st_mtime_ns, **({} if regular else {"link": True}),
            **({"index": True} if regular and _is_index_file(rel) else {}),
            **({"folder": True} if stat.S_ISDIR(st.st_mode) else {})}


def _entry_now(name: str, folder: int) -> dict[str, Any]:
    """`_entry`, as it is on the NAS now."""
    _ask_server(folder)
    held = os.open(name, os.O_PATH | os.O_NOFOLLOW, dir_fd=folder)
    try:
        _ask_server(held)
        return _entry(name, folder)
    finally:
        os.close(held)


def same_file(a: dict[str, Any], b: dict[str, Any]) -> bool:
    return not a.get("folder") and all(a.get(k) == b.get(k) for k in ("size", "ino", "mtime", "link"))


def _scan(folder: int, where: str = "") -> Iterator[dict[str, Any]]:
    """Every entry below an open folder, the folders (`folder`) included. A name that is gone when it is looked at raises, see `_look_again`."""
    _ask_server(folder)
    for name in os.listdir(folder):
        entry = _entry(name, folder, where)
        try:
            entry["path"].encode()
        except UnicodeEncodeError:
            raise PathError(f"a file name in the folder is not valid UTF-8 ({ascii(entry['path'])}) and cannot be recorded") from None
        yield entry
        if entry.get("folder"):
            sub = _open_folder(name, folder)
            try:
                yield from _scan(sub, f"{entry['path']}/")
            finally:
                os.close(sub)


def _listing(folder: int) -> dict[str, Any]:
    """{"tree": the inode of an open folder, "files": all that is no folder, "folders": the paths of all folders in it}."""
    entries = sorted(_scan(folder), key=lambda e: e["path"])
    return {"tree": os.fstat(folder).st_ino, "files": [e for e in entries if not e.get("folder")],
            "folders": [e["path"] for e in entries if e.get("folder")]}


def _look_again(look: Callable[..., Any]) -> Callable[..., Any]:
    """For a method that lists folders of a job: when a `.nfs...` name went between the listing and the look at it, everything is looked at
    again from the start. Most likely NFS removed a deleted file, but the name proves nothing: it may be any file, moved to another name, and
    then the next look finds it there. The listing may still have the name for a moment, so this goes on for up to LOOK_WAIT; OSError
    after that. Any other name that goes is an error at once."""
    @functools.wraps(look)
    def whole(*args: Any, **kwargs: Any) -> Any:
        deadline = time.monotonic() + LOOK_WAIT
        while True:
            try:
                return look(*args, **kwargs)
            except FileNotFoundError as exc:
                if not _NFS_TEMPORARY_RE.fullmatch(os.path.basename(str(exc.filename or ""))):
                    raise
                if time.monotonic() >= deadline:
                    raise OSError(errno.ESTALE, "the folder keeps changing") from exc
            time.sleep(0.05)

    return whole


def _on_nfs(opened: int) -> bool:
    """Is this open folder on an NFS mount (/proc/self/mountinfo: "id parent major:minor root mount options ... - type source ...")?"""
    dev = os.fstat(opened).st_dev
    with open("/proc/self/mountinfo", encoding="utf-8") as f:
        types = {line.partition(" - ")[2].split(" ")[0] for line in f if line.split(" ")[2] == f"{os.major(dev)}:{os.minor(dev)}"}
    return bool(types) and types <= {"nfs", "nfs4"}


def is_nfs_temporary(f: dict[str, Any], e: dict[str, Any]) -> bool:
    """Is `f` (of `_listing`) the listed file `e` under the name an NFS client gives a deleted file until it is removed: `.nfs`, its own
    inode, a counter, in the same folder? The name alone says nothing: with any other inode, size or time it is another file."""
    where, _, name = f["path"].rpartition("/")
    found = _NFS_TEMPORARY_RE.fullmatch(name)
    return found is not None and int(found[1], 16) == f["ino"] and where == e["path"].rpartition("/")[0] and same_file(f, e)


def _wait_gone(folder: int, known: set[str], names: set[str] | None) -> bool:
    """Wait up to GONE_WAIT until these `.nfs...` names, or without `names` all that are not `known`, are gone from the open `folder`: the
    client has them removed on its own and does not wait for it. True only when they are, and the NAS reported no error meanwhile."""
    deadline, sure = time.monotonic() + GONE_WAIT, True
    while True:
        try:
            now = _inodes(folder).keys()
            if not (now & names if names is not None else {n for n in now - known if n.startswith(".nfs")}):
                return sure
        except OSError:
            sure = False
        if time.monotonic() >= deadline:
            return False
        time.sleep(0.02)


def _unlink_that(name: str, folder: int, ino: int) -> bool:
    """Unlink `name` in the open `folder`, on NFS, and tell whether what went is the file with this inode. The file is held meanwhile:
    an NFS client does not remove a file that is held but has the server rename whatever carries the name to .nfs..., and removes that
    once nobody holds it. In between the listing says which file it is. Anything else is a no, an error after the deletion too;
    there is no other proof, a link count for one does not say who took a name away. After an error it still waits for the .nfs... file
    to go (M-1059), so that whoever looks into the folder next does not find it; the answer stays no. OSError only when nothing was
    deleted."""
    known = set(_inodes(folder))
    held = os.open(name, os.O_PATH | os.O_NOFOLLOW, dir_fd=folder)
    new: dict[str, int] | None = None  # None: an error, nobody knows
    try:
        try:
            os.unlink(name, dir_fd=folder)
        except OSError as exc:
            if exc.errno in REFUSED or exc.errno == errno.ENOENT:
                raise
            # else it may have been carried out all the same
        else:
            try:
                new = {n: i for n, i in _inodes(folder).items() if n not in known and n.startswith(".nfs")}
            except OSError:
                pass
    finally:
        os.close(held)
    gone = _wait_gone(folder, known, None if new is None else set(new))
    return gone and new is not None and list(new.values()) == [ino]


def _rmdir_if_empty(name: str, folder: int, opened: int) -> None:
    """rmdir `name` in the open `folder` while it is still the folder that is open as `opened`. `name` is a single name: rmdir
    does not follow it when it is a link, and nothing before it is looked up again."""
    try:
        if os.path.samestat(os.stat(name, dir_fd=folder, follow_symlinks=False), os.fstat(opened)):
            os.rmdir(name, dir_fd=folder)
    except OSError as exc:
        if exc.errno not in (errno.ENOTEMPTY, errno.EEXIST, errno.ENOENT):
            raise


def _without_system_dirs(dirpath: str, dirnames: list[str]) -> list[str]:
    """os.walk dirnames minus the NAS index folders; a symlink with such a name is kept (the NAS never
    makes one, so it is reported like any other symlink)."""
    return [d for d in dirnames if not (is_system_dir(d) and not os.path.islink(os.path.join(dirpath, d)))]


CLEANING_DIR = ".cleaning"  # M-1047: files a cleanup took out of a staging dir, about to be deleted (never a job id)
UNPACK_DIR = ".unpacking"  # M-1021: half-unpacked archives, next to the job staging dirs (never a job id)
STAGING_DIR_RE = re.compile(r"^(downloading|\.media-mcp/downloading)/[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")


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

    def tree_stats(self, root: str, path: str, max_entries: int = 100_000, *, strict: bool = False) -> dict[str, Any]:
        """Recursive regular-file count and byte total under a path (symlinks are not followed).
        A missing path counts as empty. NAS index folders (`SYSTEM_DIRS`) are not entered.
        `strict` (M-1017): anything that cannot be read raises OSError instead of being left out, so a read error
        never looks like files changing; only what is really gone counts as missing."""
        _, real, rel = self.resolve(root, path)
        files = 0
        total = 0
        seen = 0

        def unreadable(exc: OSError) -> None:
            if strict and not isinstance(exc, FileNotFoundError):
                raise exc

        if strict:
            try:
                os.stat(real)  # isdir() below also says False when the path cannot be read
            except OSError as exc:
                unreadable(exc)
        if not os.path.isdir(real):
            return {"root": root, "path": rel, "exists": os.path.exists(real), "files": 0, "bytes": 0}
        for dirpath, dirnames, filenames in os.walk(real, followlinks=False, onerror=unreadable):
            dirnames[:] = _without_system_dirs(dirpath, dirnames)
            for name in filenames:
                seen += 1
                if seen > max_entries:
                    raise PathError(f"{root}:/{rel} has more than {max_entries} entries")
                try:
                    st = os.lstat(os.path.join(dirpath, name))
                except OSError as exc:
                    unreadable(exc)
                    continue
                if stat.S_ISREG(st.st_mode):
                    files += 1
                    total += st.st_size
        return {"root": root, "path": rel, "exists": True, "files": files, "bytes": total}

    def folder_names(self, root: str, path: str) -> list[str]:
        """The folders directly in `path`, all of them. Unlike `list` nothing is left out silently: whatever cannot be read
        raises OSError / PathError, so that "not there" is never said of a folder nobody could look into (M-1029)."""
        _, real, _ = self.resolve(root, path)
        with os.scandir(real) as it:
            return sorted(e.name for e in it if e.is_dir() and not is_system_dir(e.name))

    def find_files(self, root: str, path: str, wanted: Callable[[str], bool], timeout: float,
                   links: list[str] | None = None) -> tuple[list[dict[str, Any]], str]:
        """The regular files below `path` whose name is `wanted` ({"path" below the root, "size"}), and "" when that is all of
        them, else why not: a folder could not be read, or it took longer than `timeout` seconds (M-1026). Only a `path`
        the NAS says does not exist holds none; any other error on the way to it (permission, stale NFS handle, a symlink that
        leads nowhere) does not mean that. NAS index folders and symlinks below it are not followed; the symlinks are added to
        `links`."""
        base_real, real, rel = self.resolve(root, path)
        found: list[dict[str, Any]] = []
        try:
            os.lstat(real)  # not os.path.lexists(): it says False for every error
        except OSError as exc:
            if isinstance(exc, FileNotFoundError) and real == os.path.join(base_real, *self._parts(path)):
                return found, ""
            return found, f"{root}/{path} could not be read ({errno.errorcode.get(exc.errno or 0, type(exc).__name__)})"
        deadline = time.monotonic() + timeout
        folders = deque([(real, rel)])
        while folders:
            folder, where = folders.popleft()
            try:
                with os.scandir(folder) as it:
                    for entry in it:
                        if time.monotonic() >= deadline:
                            return found, f"{root}/{path} could not be read completely within {timeout:g}s"
                        below = f"{where}/{entry.name}"
                        if entry.is_dir(follow_symlinks=False):
                            if not is_system_dir(entry.name):
                                folders.append((entry.path, below))
                        elif links is not None and entry.is_symlink():
                            links.append(below)
                        elif wanted(entry.name) and entry.is_file(follow_symlinks=False):
                            found.append({"path": below, "size": entry.stat(follow_symlinks=False).st_size})
            except OSError as exc:
                return found, f"{root}/{where} could not be read ({errno.errorcode.get(exc.errno or 0, type(exc).__name__)})"
        return found, ""

    # ---- write helpers (M-864) ----

    def _parts(self, path: str) -> list[str]:
        if "\x00" in (path or ""):
            raise PathError("path contains a NUL byte")
        parts = [p for p in (path or "").replace("\\", "/").split("/") if p not in ("", ".")]
        if any(p == ".." for p in parts):
            raise PathError("path must not contain '..'")
        return parts

    def regular_file_size(self, root: str, path: str) -> int | None:
        """Size of the regular file at `path` below the root, None when it is missing, not a regular file, or
        reached through a symlink (M-994: is a transferred file still on the NAS?)."""
        base_real = self._root_real(root)
        parts = self._parts(path)
        if not parts:
            return None
        full = os.path.join(base_real, *parts)
        try:
            if os.path.realpath(full) != full:
                return None
            st = os.lstat(full)
        except OSError:
            return None
        return st.st_size if stat.S_ISREG(st.st_mode) else None

    def exists(self, root: str, path: str) -> bool:
        base_real = self._root_real(root)
        return os.path.lexists(os.path.join(base_real, *self._parts(path)))

    def is_there(self, root: str, path: str) -> bool:
        """`exists` that raises OSError when the NAS cannot tell, instead of saying no (M-1035)."""
        try:
            os.lstat(os.path.join(self._root_real(root), *self._parts(path)))
        except (FileNotFoundError, NotADirectoryError):
            return False
        return True

    def ensure_dir(self, root: str, path: str) -> str:
        """mkdir -p below the root, one level at a time, refusing symlinks and non-directories."""
        base_real = self._root_real(root)
        current = base_real
        for part in self._parts(path):
            current = os.path.join(current, part)
            try:
                os.mkdir(current, DIR_MODE)
                os.chmod(current, DIR_MODE)
            except FileExistsError:
                st = os.lstat(current)
                if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
                    raise PathError(f"{root}:/{os.path.relpath(current, base_real)} exists and is not a directory")
        return current

    def make_new_dir(self, root: str, path: str) -> str:
        """Create `path` (parents as needed); the last component must not exist yet."""
        parts = self._parts(path)
        if not parts:
            raise PathError("refusing to create the root itself")
        parent = self.ensure_dir(root, "/".join(parts[:-1]))
        target = os.path.join(parent, parts[-1])
        try:
            os.mkdir(target, DIR_MODE)
        except FileExistsError as exc:
            raise ConflictError(f"{root}:/{'/'.join(parts)} already exists") from exc
        os.chmod(target, DIR_MODE)
        return target

    def tree(self, root: str, path: str, *, strict: bool = False) -> dict[str, Any]:
        """Regular files below `path` (relative to it, sorted), plus anything that is not a regular file.
        NAS index folders (`SYSTEM_DIRS`) are left out: never counted, never planned for a move.
        `strict` (M-1017): a folder that cannot be listed raises PathError instead of being left out silently, for
        checks that nothing but the expected files is there."""
        _, real, rel = self.resolve(root, path)
        if not os.path.isdir(real):
            raise PathError(f"{root}:/{rel} is not a directory")
        files: list[dict[str, Any]] = []
        odd: list[str] = []

        def unreadable(exc: OSError) -> None:
            if strict:
                where = os.path.relpath(exc.filename, real) if exc.filename else "."
                raise PathError(f"{root}:/{rel}: folder {where} cannot be read "
                                f"({errno.errorcode.get(exc.errno or 0, type(exc).__name__)})") from exc

        for dirpath, dirnames, filenames in os.walk(real, followlinks=False, onerror=unreadable):
            dirnames[:] = _without_system_dirs(dirpath, dirnames)
            for d in list(dirnames):
                if os.path.islink(os.path.join(dirpath, d)):
                    odd.append(os.path.relpath(os.path.join(dirpath, d), real))
                    dirnames.remove(d)
            for name in filenames:
                full = os.path.join(dirpath, name)
                st = os.lstat(full)
                relf = os.path.relpath(full, real)
                if stat.S_ISREG(st.st_mode):
                    files.append({"path": relf.replace(os.sep, "/"), "size": st.st_size})
                else:
                    odd.append(relf)
        files.sort(key=lambda f: f["path"])
        return {"files": files, "other": sorted(odd), "bytes": sum(f["size"] for f in files)}

    def move_no_replace(self, root: str, src: str, dst: str) -> None:
        """Move one regular file inside one root. Raises ConflictError if `dst` exists."""
        base_real = self._root_real(root)
        src_parts, dst_parts = self._parts(src), self._parts(dst)
        if not src_parts or not dst_parts:
            raise PathError("source and target must be files below the root")
        src_full = os.path.join(base_real, *src_parts)
        # the source itself must not be a symlink; its directory must resolve inside the root
        _, src_parent_real, _ = self.resolve(root, "/".join(src_parts[:-1]))
        if os.path.join(src_parent_real, src_parts[-1]) != os.path.realpath(src_full) or os.path.islink(src_full):
            raise PathError(f"{root}:/{src} is a symlink or escapes the root")
        if not stat.S_ISREG(os.lstat(src_full).st_mode):
            raise PathError(f"{root}:/{src} is not a regular file")
        dst_parent = self.ensure_dir(root, "/".join(dst_parts[:-1]))
        dst_full = os.path.join(dst_parent, dst_parts[-1])
        try:
            os.link(src_full, dst_full, follow_symlinks=False)
        except FileExistsError as exc:
            raise ConflictError(f"{root}:/{dst} already exists") from exc
        except OSError as exc:
            if exc.errno == errno.EXDEV:
                raise PathError(f"{root}:/{src} and {root}:/{dst} are on different file systems") from exc
            if exc.errno not in _LINK_FALLBACK_ERRNOS:
                raise
            # hard links not permitted here (e.g. fs.protected_hardlinks): only an atomic no-replace
            # rename is acceptable; a check-then-rename could overwrite a file created in between
            try:
                rename_noreplace(src_full, dst_full)
            except OSError as rexc:
                if rexc.errno == errno.EEXIST:
                    raise ConflictError(f"{root}:/{dst} already exists") from rexc
                if rexc.errno == errno.EXDEV:
                    raise PathError(f"{root}:/{src} and {root}:/{dst} are on different file systems") from rexc
                if rexc.errno in _NOREPLACE_UNSUPPORTED:
                    raise PathError(
                        f"cannot move {root}:/{src} without risking an overwrite: hard links are refused "
                        f"({errno.errorcode.get(exc.errno, exc.errno)}) and no-replace rename is unsupported here"
                    ) from rexc
                raise
            return
        os.unlink(src_full)

    # ---- exchanging a library file for one of a job (M-1050) ----

    def plain_stat(self, root: str, path: str) -> os.stat_result | None:
        """lstat of the regular file at `path`, None when there is nothing. PathError when it is something else or is reached
        through a symlink; OSError when the NAS cannot tell, which never looks like "not there"."""
        parts = self._parts(path)
        full = os.path.join(self._root_real(root), *parts)
        try:
            st = os.lstat(full)
        except (FileNotFoundError, NotADirectoryError):
            return None
        if not parts or not stat.S_ISREG(st.st_mode) or os.path.realpath(full) != full:
            raise PathError(f"{root}:/{path} is not a regular file, or is reached through a symlink")
        return st

    def is_plain_dir(self, root: str, path: str) -> bool:
        """Whether `path` is a folder that is not reached through a symlink."""
        full = os.path.join(self._root_real(root), *self._parts(path))
        return os.path.realpath(full) == full and os.path.isdir(full)

    def open_plain(self, root: str, path: str) -> BinaryIO:
        """The regular file at `path`, opened to read."""
        if self.plain_stat(root, path) is None:
            raise PathError(f"{root}:/{path} does not exist")
        full = os.path.join(self._root_real(root), *self._parts(path))
        return os.fdopen(os.open(full, os.O_RDONLY | os.O_NOFOLLOW), "rb")

    @staticmethod
    def is_that_file(st: os.stat_result | None, move: Mapping[str, Any]) -> bool:
        """Whether `st` is the file of this move, told by its size and modification time: a move keeps both."""
        return st is not None and (st.st_size, st.st_mtime_ns) == (move["size"], move["mtime"])

    def where_is(self, root: str, move: Mapping[str, Any]) -> str:
        """Where the file of a move is now: "from", "to", "both" (one file under two names: the move was cut off half way) or
        "neither"."""
        here, there = self.plain_stat(root, move["from"]), self.plain_stat(root, move["to"])
        at = (self.is_that_file(here, move), self.is_that_file(there, move))
        return {(True, False): "from", (False, True): "to", (True, True): "both"}.get(at, "neither")

    def move_once(self, root: str, move: Mapping[str, Any]) -> None:
        """Carry out a move ({"from", "to", "size", "mtime"}) or what is left of it; nothing to do when it was carried out
        before. Refuses another file than the one meant, and like `move_no_replace` never overwrites."""
        where = self.where_is(root, move)
        if where == "to":
            return
        if where == "neither":
            raise PathError(f"{root}:/{move['from']} is missing or was changed")
        if where == "both":
            src, dst = (os.path.join(self._root_real(root), *self._parts(move[k])) for k in ("from", "to"))
            if not os.path.samestat(os.lstat(src), os.lstat(dst)):
                raise ConflictError(f"{root}:/{move['to']} already exists")
            os.unlink(src)  # its other name stays
            return
        self.move_no_replace(root, move["from"], move["to"])

    def prune_empty_dirs(self, root: str, path: str) -> list[str]:
        """rmdir every empty directory below a job staging dir (and the dir itself if empty)."""
        _, real, rel = self.resolve(root, path)
        if not STAGING_DIR_RE.match(rel.replace(os.sep, "/")):
            raise PathError(f"refusing to prune outside a job staging dir: {root}:/{rel}")
        removed: list[str] = []
        for dirpath, _dirnames, _files in os.walk(real, topdown=False, followlinks=False):
            try:
                os.rmdir(dirpath)
                removed.append(os.path.relpath(dirpath, real))
            except OSError:
                pass
        return removed

    def remove_job_dir(self, root: str, path: str) -> bool:
        """Delete exactly one job staging dir (`downloading/<job_id>` or `.media-mcp/downloading/<job_id>`)."""
        base_real = self._root_real(root)
        parts = self._parts(path)
        rel = "/".join(parts)
        if not STAGING_DIR_RE.match(rel):
            raise PathError(f"refusing to delete anything but a job staging dir: {root}:/{rel}")
        full = os.path.join(base_real, *parts)
        if not os.path.lexists(full):
            return False
        if os.path.islink(full) or os.path.realpath(full) != full:
            raise PathError(f"{root}:/{rel} is a symlink or escapes the root")
        shutil.rmtree(full)
        return True

    # ---- deleting what a job left in its staging dir (M-1047) ----
    #
    # The staging dir is first moved as a whole to `.cleaning/<job_id>.<random>` next to the staging dirs, and only what is found there
    # and was listed before is deleted. Only a folder is ever moved, and a folder never replaces a file: where something is in the
    # way the NAS refuses. Folders are opened one after the other from the root on, never through a link, and anew for every single
    # file: before each deletion the work folder gets another name, which fails when somebody moved it away, and afterwards it has to
    # be still there, else the file does not count as deleted. A file is deleted where it is: none is moved, written into or put back.
    # Errors of the NAS raise OSError; a folder that is a link, or not the one it was, raises PathError and ends the work.

    @contextmanager
    def _job_folder(self, root: str, path: str) -> Iterator[tuple[int, int | None]]:
        """(the open folder the staging dirs are in, the job's own one or None when the NAS says that it does not exist)."""
        parts = self._parts(path)
        if not STAGING_DIR_RE.match("/".join(parts)):
            raise PathError(f"not a job staging dir: {root}:/{'/'.join(parts)}")
        if root not in self._roots:
            raise PathError(f"root must be one of: {', '.join(self.root_names)}")
        opened: list[int] = []
        try:
            opened.append(_open_folder(os.path.realpath(self._roots[root])))
            for part in parts[:-1]:  # one that is missing raises: a mount that is not there shows an empty folder
                opened.append(_open_folder(part, opened[-1]))
            parent, job = opened[-1], None
            try:
                job = _open_folder(parts[-1], parent)
                opened.append(job)
            except FileNotFoundError:
                pass
            yield parent, job
        finally:
            for fd in reversed(opened):
                os.close(fd)

    @contextmanager
    def _work(self, root: str, path: str, *, make: bool = False) -> Iterator[int | None]:
        """The open `.cleaning` next to this job's staging dir, None when there is none."""
        with self._job_folder(root, path) as (parent, _):
            if make:
                try:
                    os.mkdir(CLEANING_DIR, DIR_MODE, dir_fd=parent)
                except FileExistsError:
                    pass
            try:
                cleaning = _open_folder(CLEANING_DIR, parent)
            except FileNotFoundError:
                if make:
                    raise
                cleaning = None
            try:
                yield cleaning
            finally:
                if cleaning is not None:
                    os.close(cleaning)

    def _new_name(self, path: str) -> str:
        return f"{self._parts(path)[-1]}.{secrets.token_hex(8)}"

    @_look_again
    def job_files(self, root: str, path: str) -> dict[str, Any] | None:
        """Everything in one job staging dir, None when it does not exist: {"tree": its inode, "folders": [paths], "files": [{"path",
        "size", "ino"}]}, a file with `link` for a symlink or whatever else is no regular file (size 0, never followed) and `index` for
        what the NAS itself wrote there. Nothing is left out silently."""
        with self._job_folder(root, path) as (_, job):
            return None if job is None else _listing(job)

    def can_delete(self, root: str, path: str) -> bool:
        """Whether files of this job's staging dir can be deleted with proof (`_unlink_that`)."""
        with self._job_folder(root, path) as (parent, _):
            return _on_nfs(parent)

    def isolate(self, root: str, path: str, tree: int) -> None:
        """Move the staging dir (while it is still the folder with the inode `tree`) into `.cleaning`."""
        job_id = self._parts(path)[-1]
        with self._job_folder(root, path) as (parent, job), self._work(root, path, make=True) as cleaning:
            if job is None or os.fstat(job).st_ino != tree:
                raise PathError(MOVED)
            if not _on_nfs(job):
                raise PathError(NOT_NFS)
            try:  # with the slash it moves a folder or nothing
                os.rename(f"{job_id}/", self._new_name(path), src_dir_fd=parent, dst_dir_fd=cleaning)
            except OSError as exc:
                if exc.errno in (errno.ENOTEMPTY, errno.EEXIST, errno.ENOTDIR, errno.EISDIR, errno.ENOENT):
                    raise PathError("the job's folder could not be moved into the work folder: something else is in the way or in its "
                                    "place. Nothing was deleted; tell the user") from exc
                raise

    @_look_again
    def work_folders(self, root: str, path: str) -> list[dict[str, Any]]:
        """What is in `.cleaning` under this job's name: for each entry {"dir": its name, ...} and what `job_files` says; `tree` is None
        for something that is no folder."""
        job_id, out = self._parts(path)[-1], []
        with self._work(root, path) as cleaning:
            for name in sorted(os.listdir(cleaning)) if cleaning is not None else []:
                if name.split(".")[0] != job_id:
                    continue
                if not _entry(name, cleaning).get("folder"):
                    out.append({"dir": name, "tree": None, "files": [], "folders": []})
                    continue
                folder = _open_folder(name, cleaning)
                try:
                    out.append({"dir": name, **_listing(folder)})
                finally:
                    os.close(folder)
        return out

    @_look_again
    def in_work_folder(self, root: str, prefix: str) -> list[str]:
        """The paths of all that is in `.cleaning` of these staging dirs, whichever job it is of; a folder without files by itself."""
        out: list[str] = []
        with self._work(root, f"{prefix}/x") as cleaning:
            for name in sorted(os.listdir(cleaning)) if cleaning is not None else []:
                files = []
                if _entry(name, cleaning).get("folder"):
                    folder = _open_folder(name, cleaning)
                    try:
                        files = [f"{name}/{e['path']}" for e in _listing(folder)["files"]]
                    finally:
                        os.close(folder)
                out += [f"{root}/{prefix}/{CLEANING_DIR}/{p}" for p in files or [name]]
        return out

    def delete_isolated(self, root: str, path: str, entries: list[dict[str, Any]], stopped: Callable[[], bool],
                        deleted: Callable[[dict[str, Any]], None]) -> dict[str, str]:
        """Delete these `entries` (`job_files`, with the `tree` each was in) in `.cleaning` and call `deleted` with each once it is certain
        that this very file was deleted, from the job's own folder. {path: why not} for files the NAS refused to delete. Everything else
        that is not as expected ends it with a PathError that names the file, above all any doubt after a deletion."""
        names = {w["tree"]: w["dir"] for w in self.work_folders(root, path)}
        problems: dict[str, str] = {}
        for e in entries:
            if stopped():
                break
            if e["tree"] not in names:
                raise PathError(MOVED)
            new, there, tried = self._new_name(path), False, False
            where = f"{root}/{path.rpartition('/')[0]}/{CLEANING_DIR}/{new}/{e['path']}"
            try:
                with self._isolated(root, path, e["tree"], names[e["tree"]], new) as tree:
                    names[e["tree"]] = new
                    if not _on_nfs(tree):
                        raise PathError(NOT_NFS)
                    try:
                        with _folder_of(tree, e["path"]) as (folder, name):
                            if not same_file(_entry_now(name, folder), e) or _inodes(folder).get(name) != e["ino"]:
                                problems[e["path"]] = REPLACED
                                break
                            there, was = True, os.fstat(folder)
                            if not self._still_there(root, path, new, e, was):
                                raise PathError(f"{where}: {MOVED}")
                            sure = _unlink_that(name, folder, e["ino"])
                            tried = True
                    except FileNotFoundError:
                        if there:  # it was there a moment ago
                            raise
                        continue  # somebody took it: not deleted here
                if not self._still_there(root, path, new, e, was):
                    raise PathError(f"{where}: {MOVED}")
                if not sure:
                    raise PathError(f"{where}: {NOT_SURE}")
            except FileNotFoundError as exc:  # it, or a folder on the way to it, went in the last moment
                raise PathError(f"{where}: {MOVED}") from exc
            except OSError as exc:
                if tried or exc.errno not in REFUSED:
                    raise PathError(f"{where}: {NOT_SURE} ({_refused(exc)})") from exc
                problems[e["path"]] = _refused(exc)
                continue
            deleted(e)
        return problems

    @contextmanager
    def _isolated(self, root: str, path: str, tree: int, name: str, new: str) -> Iterator[int]:
        """The job's folder in `.cleaning`, looked up from the root again and renamed from `name` to `new`, open. PathError when it is
        not there any more, or another folder was."""
        with self._work(root, path) as cleaning:
            try:
                if cleaning is None:
                    raise PathError(MOVED)
                os.rename(f"{name}/", new, src_dir_fd=cleaning, dst_dir_fd=cleaning)
                folder = _open_folder(new, cleaning)
            except OSError as exc:
                if exc.errno in (errno.ENOENT, errno.ENOTDIR, errno.ENOTEMPTY, errno.EEXIST):  # moved away, or something in the way
                    raise PathError(MOVED) from exc
                raise
            try:
                if os.fstat(folder).st_ino != tree:
                    raise PathError(MOVED)
                yield folder
            finally:
                os.close(folder)

    def _still_there(self, root: str, path: str, name: str, entry: dict[str, Any], was: os.stat_result) -> bool:
        """Is the open folder a file is deleted from (`was`) in the job's folder `name` in `.cleaning`, all looked up from the root again?"""
        try:
            with self._work(root, path) as cleaning:
                if cleaning is None:
                    return False
                top = _open_folder(name, cleaning)
                try:
                    with _folder_of(top, entry["path"]) as (folder, _):
                        return os.fstat(top).st_ino == entry["tree"] and os.path.samestat(os.fstat(folder), was)
                finally:
                    os.close(top)
        except (FileNotFoundError, PathError):
            return False

    def remove_empty_work(self, root: str, path: str, folders: Mapping[int, list[str]]) -> None:
        """rmdir what is empty of the job's folders in `.cleaning` ({inode: the paths of the folders it had}), then `.cleaning` itself."""
        names = {w["tree"]: w["dir"] for w in self.work_folders(root, path)}
        with self._work(root, path) as cleaning:
            if cleaning is None:
                return
            for tree, inner in folders.items():
                if tree not in names:
                    continue
                top = _open_folder(names[tree], cleaning)
                try:
                    if os.fstat(top).st_ino != tree:
                        raise PathError(MOVED)
                    for rel in sorted(inner, key=lambda p: p.count("/"), reverse=True):
                        try:
                            with _folder_of(top, rel) as (folder, name):
                                sub = _open_folder(name, folder)
                                try:
                                    _rmdir_if_empty(name, folder, sub)
                                finally:
                                    os.close(sub)
                        except FileNotFoundError:
                            continue
                    _rmdir_if_empty(names[tree], cleaning, top)
                finally:
                    os.close(top)
            with self._job_folder(root, path) as (parent, _):
                _rmdir_if_empty(CLEANING_DIR, parent, cleaning)

    def file_size(self, root: str, path: str) -> int | None:
        """Size of a regular file below the root, None when there is none. Unlike `regular_file_size` an error of the NAS raises
        OSError instead of looking like a missing file."""
        full = os.path.join(self._root_real(root), *self._parts(path))
        try:
            folder = os.open(os.path.dirname(full), os.O_RDONLY | os.O_DIRECTORY)
            try:  # as it is on the NAS now, not as this client remembers it
                if os.path.basename(full) not in _inodes(folder):
                    return None
            finally:
                os.close(folder)
            st = os.lstat(full)
        except (FileNotFoundError, NotADirectoryError):
            return None
        return st.st_size if stat.S_ISREG(st.st_mode) else None

    # ---- unpacking inside a job staging dir (M-1021) ----

    def staging_path(self, root: str, staging: str, rel: str) -> str:
        """Host path of `rel` inside one job staging dir (it need not exist). PathError when `staging` is not a job
        staging dir or a symlink on the way would lead somewhere else."""
        base_real = self._root_real(root)
        staging_parts, parts = self._parts(staging), self._parts(rel)
        if not STAGING_DIR_RE.match("/".join(staging_parts)) or not parts:
            raise PathError(f"not inside a job staging dir: {root}:/{staging}/{rel}")
        full = os.path.join(base_real, *staging_parts, *parts)
        parent = os.path.dirname(full)
        if os.path.realpath(parent) != parent:
            raise PathError(f"{root}:/{staging}/{rel} is reached through a symlink")
        return full

    def remove_empty_dir(self, root: str, staging: str, name: str) -> None:
        """rmdir one folder directly in a job staging dir (M-1024: the folder that showed where OpenList writes)."""
        os.rmdir(self.staging_path(root, staging, name))

    def _unpack_rel(self, staging: str) -> str:
        """The work folder of a job, `<prefix>/.unpacking/<job_id>`: on the same export as its staging dir but outside of
        it, so nothing that lists the staging dir -- an older media-mcp after a rollback too -- sees half an archive."""
        rel = "/".join(self._parts(staging))
        if not STAGING_DIR_RE.match(rel):
            raise PathError(f"not a job staging dir: {staging}")
        prefix, job_id = rel.rsplit("/", 1)
        return f"{prefix}/{UNPACK_DIR}/{job_id}"

    def new_unpack_dir(self, root: str, staging: str) -> str:
        """The job's work folder, empty (what an interrupted run left in it is deleted)."""
        self.remove_unpack_dir(root, staging)
        return self.make_new_dir(root, self._unpack_rel(staging))

    def remove_unpack_dir(self, root: str, staging: str) -> bool:
        """Delete the job's work folder; False when there was none."""
        rel = self._unpack_rel(staging)
        full = os.path.join(self._root_real(root), *rel.split("/"))
        if not os.path.lexists(full):
            return False
        if os.path.realpath(full) != full:
            raise PathError(f"{root}:/{rel} is a symlink or escapes the root")
        shutil.rmtree(full)
        return True

    def publish_unpacked(self, root: str, staging: str, folder: str, parts: list[tuple[str, str]], target: str) -> None:
        """Put the checked files of one archive ([(file in the work folder, relative path)]) in place: arranged as a
        tree inside the work folder, which is then moved to `<staging>/<folder>/<target>` by one rename, so the staging
        dir only ever shows a complete archive. ConflictError if it exists (renaming a folder never replaces files)."""
        final = self.staging_path(root, staging, f"{folder}/{target}")
        tree_rel = f"{self._unpack_rel(staging)}/tree"
        tree = self.make_new_dir(root, tree_rel)
        made = {""}
        for part, rel in parts:
            parent = os.path.dirname(rel)
            if parent not in made:
                self.ensure_dir(root, f"{tree_rel}/{parent}")
                made.add(parent)
            os.rename(part, os.path.join(tree, rel))  # the tree is new and the paths are unique
        self.ensure_dir(root, os.path.dirname(f"{staging}/{folder}/{target}"))
        if os.path.lexists(final):
            raise ConflictError(f"{root}:/{staging}/{folder}/{target} already exists")
        try:
            os.rename(tree, final)
        except OSError as exc:
            if exc.errno in (errno.EEXIST, errno.ENOTEMPTY, errno.ENOTDIR):
                raise ConflictError(f"{root}:/{staging}/{folder}/{target} already exists") from exc
            raise
