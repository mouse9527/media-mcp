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
- `prune_empty_dirs`: rmdir directories that are empty (only inside a job staging dir);
- `remove_job_dir`: delete one job staging dir `<prefix>/<job_id>` (media_job_cancel only);
- `set_aside` / `delete_aside` / `sweep_aside` / `remove_empty_job_dir` (M-1047): move the listed files of one job staging dir, each only while it
  is still the listed one, into the work folder `.cleaning/<job_id>` next to it, and delete them there;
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
import os
import re
import secrets
import shutil
import stat
import time
from collections import deque
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Callable, Iterator, Mapping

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


CHANGED = "it is new or changed since it was listed"
HARD_LINK = ("the same file has another name on the NAS (hard link), maybe in the library: deleting its content would delete it there "
             "too. media-mcp leaves it; tell the user")


def _refused(exc: OSError) -> str:
    return f"the NAS refused it ({errno.errorcode.get(exc.errno or 0, type(exc).__name__)})"


def _open_folder(name: str, folder: int | None = None) -> int:
    """Open a folder (in the open `folder`) that is no link."""
    try:
        return os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=folder)
    except OSError as exc:
        if exc.errno in (errno.ELOOP, errno.ENOTDIR):
            raise PathError(f"{os.path.basename(name)} on the NAS is a symlink or not a folder") from exc
        raise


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
    return {"path": rel, "size": st.st_size if regular else 0, "ino": st.st_ino, **({} if regular else {"link": True}),
            **({"index": True} if regular and _is_index_file(rel) else {}),
            **({"hard_link": True} if regular and st.st_nlink > 1 else {}), **({"folder": True} if stat.S_ISDIR(st.st_mode) else {})}


def same_file(a: dict[str, Any], b: dict[str, Any]) -> bool:
    return not a.get("folder") and all(a.get(k) == b.get(k) for k in ("size", "ino", "link"))


def _scan(folder: int, where: str = "") -> Iterator[dict[str, Any]]:
    """Every entry below an open folder that is no folder itself."""
    for name in os.listdir(folder):
        entry = _entry(name, folder, where)
        try:
            entry["path"].encode()
        except UnicodeEncodeError:
            raise PathError(f"a file name in the folder is not valid UTF-8 ({ascii(entry['path'])}) and cannot be recorded") from None
        if not entry.get("folder"):
            yield entry
            continue
        sub = _open_folder(name, folder)
        try:
            yield from _scan(sub, f"{entry['path']}/")
        finally:
            os.close(sub)


def _rmdir_if_empty(name: str, folder: int, opened: int) -> None:
    """rmdir `name` in the open `folder` while it is still the folder that is open as `opened`. `name` is a single name: rmdir
    does not follow it when it is a link, and nothing before it is looked up again."""
    try:
        if os.path.samestat(os.stat(name, dir_fd=folder, follow_symlinks=False), os.fstat(opened)):
            os.rmdir(name, dir_fd=folder)
    except OSError as exc:
        if exc.errno not in (errno.ENOTEMPTY, errno.EEXIST, errno.ENOENT):
            raise


MARKER = "deleted by media-mcp: {job_id} {name}\n"


def _marker_of(folder: int, entry: dict[str, Any], job_id: str) -> str:
    """The name (`as`) of the deleted file whose marker this is, by its content; "" when it is no marker."""
    if entry.get("link") or entry["size"] > 200 or "/" in entry["path"]:
        return ""
    try:
        fd = os.open(entry["path"], os.O_RDONLY | os.O_NOFOLLOW, dir_fd=folder)
    except PermissionError:
        return ""  # nobody can say so, then it is not proven
    try:
        text = os.read(fd, 201).decode("utf-8", "replace")
    finally:
        os.close(fd)
    name = text.rsplit(" ", 1)[-1].strip()
    return name if name and text == MARKER.format(job_id=job_id, name=name) else ""


def _empty(folder: int, entry: dict[str, Any], job_id: str) -> str:
    """Delete the content of a file and leave a marker in it: "" or why not. The file is opened once, checked, and written to as the
    open file, so whatever is put in its place meanwhile is neither touched nor taken for it. Its inode stays the proof that
    it was this file."""
    fd = os.open(entry["as"], os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=folder)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or (st.st_ino, st.st_size) != (entry["ino"], entry["size"]):
            return CHANGED
        if st.st_nlink != 1:
            return HARD_LINK
        marker = MARKER.format(job_id=job_id, name=entry["as"].split(".")[0]).encode()
        if os.pwrite(fd, marker, 0) != len(marker):
            return "the NAS did not take the marker"
        os.ftruncate(fd, len(marker))  # cut off before this it still has its size, and the next run starts over
        os.fsync(fd)
        return ""
    finally:
        os.close(fd)


def _unlink_known(name: str, folder: int, known: Callable[[dict[str, Any]], bool]) -> bool:
    """Remove `name` from `.cleaning/<job_id>` if it is `known` (given its `_entry`). It first gets a name nobody else can know, so
    that something put under its name meanwhile is not what gets removed: False then, and it is back under its name or, when
    the NAS does not allow that, still there under the new one."""
    own = f"{name.split('.')[0]}.{secrets.token_hex(8)}"
    os.rename(name, own, src_dir_fd=folder, dst_dir_fd=folder)
    if known(_entry(own, folder)):
        os.unlink(own, dir_fd=folder)
        return True
    os.link(own, name, src_dir_fd=folder, dst_dir_fd=folder, follow_symlinks=False)
    os.unlink(own, dir_fd=folder)
    return False


def _prune(folder: int) -> None:
    """rmdir every folder below an open one that is empty (then)."""
    for name in os.listdir(folder):
        if not _entry(name, folder).get("folder"):
            continue
        sub = _open_folder(name, folder)
        try:
            _prune(sub)
            _rmdir_if_empty(name, folder, sub)
        finally:
            os.close(sub)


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
    # Folders are opened one after the other from the root on, never through a link, and everything below works on the open
    # folders: whatever is put in their place meanwhile is not touched. Files are not deleted where they are. Each is first
    # moved into the job's own `.cleaning/<job_id>` next to the staging dirs, and only what is found there is deleted: opened,
    # checked, and emptied as the open file, with a marker as its only content until the job says so. So it is always known which
    # files media-mcp deleted, also after a crash: those whose own inode holds the marker. A file that is just not there any more,
    # or another one in its place, is never taken for one.
    # Errors of the NAS raise OSError, a folder that is a link raises PathError.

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
    def _aside(self, parent: int, path: str, *, make: bool = False) -> Iterator[int | None]:
        """The open `.cleaning/<job_id>` next to the staging dirs, None when there is none."""
        opened = [parent]
        try:
            for part in (CLEANING_DIR, self._parts(path)[-1]):
                if make:
                    try:
                        os.mkdir(part, DIR_MODE, dir_fd=opened[-1])
                    except FileExistsError:
                        pass
                try:
                    opened.append(_open_folder(part, opened[-1]))
                except FileNotFoundError:
                    if make:
                        raise
                    yield None
                    return
            yield opened[-1]
        finally:
            for fd in reversed(opened[1:]):
                os.close(fd)

    def job_files(self, root: str, path: str) -> list[dict[str, Any]] | None:
        """Everything in one job staging dir that is no folder, None when the staging dir does not exist: {"path", "size", "ino"},
        with `link` for a symlink or whatever else is no regular file (size 0, never followed), `index` for what the NAS
        itself wrote there and `hard_link` for a file that has another name as well. Nothing is left out silently."""
        with self._job_folder(root, path) as (_, job):
            return None if job is None else sorted(_scan(job), key=lambda e: e["path"])

    def set_aside(self, root: str, path: str, entries: list[dict[str, Any]], stopped: Callable[[], bool]) -> dict[str, str]:
        """Move the `entries` (of `job_files`, each with the name it gets in `as`) out of the staging dir into `.cleaning/<job_id>`,
        each only while it is still the listed file. Returns {path: why not}; which ones are there now is for `aside_files` to
        say. `stopped` ends it before the next file."""
        problems: dict[str, str] = {}
        with self._job_folder(root, path) as (parent, job):
            if job is None or not entries:
                return problems
            with self._aside(parent, path, make=True) as aside:
                for e in entries:
                    if stopped():
                        break
                    if e.get("hard_link"):
                        problems[e["path"]] = HARD_LINK
                        continue
                    try:
                        with _folder_of(job, e["path"]) as (folder, name):
                            if not same_file(_entry(name, folder), e):
                                problems[e["path"]] = CHANGED
                                continue
                            os.rename(name, e["as"], src_dir_fd=folder, dst_dir_fd=aside)
                            if not same_file(_entry(e["as"], aside), e):  # replaced in this very moment: back with it
                                problems[e["path"]] = CHANGED
                                back = _entry(e["as"], aside)
                                os.link(e["as"], name, src_dir_fd=aside, dst_dir_fd=folder, follow_symlinks=False)
                                _unlink_known(e["as"], aside, lambda now, back=back: same_file(now, back))
                    except FileNotFoundError:
                        continue
                    except PathError:
                        problems[e["path"]] = CHANGED
                    except OSError as exc:
                        problems.setdefault(e["path"], _refused(exc))
        return problems

    def aside_files(self, root: str, path: str) -> dict[str, dict[str, Any]]:
        """What is in `.cleaning/<job_id>`: {the name it was given: {"size", "ino", "link"?, "as": its name now}}, with `deleted` when it
        is a file `delete_aside` emptied (its inode is still the file's own)."""
        job_id = self._parts(path)[-1]
        out: dict[str, dict[str, Any]] = {}
        with self._job_folder(root, path) as (parent, _), self._aside(parent, path) as aside:
            for e in sorted(_scan(aside), key=lambda e: e["path"], reverse=True) if aside is not None else []:
                given = e["path"].split(".")[0]  # `_unlink_known` may have been cut off; the plain name comes last and wins
                out[given] = {**e, "as": e["path"], **({"deleted": True} if _marker_of(aside, e, job_id) == given else {})}
        return out

    def delete_aside(self, root: str, path: str, entries: list[dict[str, Any]], stopped: Callable[[], bool],
                     links: set[str]) -> dict[str, str]:
        """Delete these `entries` (by their `as`) in `.cleaning/<job_id>`: files are emptied and say so themselves (`_empty`). Links have
        no content that could say so; the ones removed are added to `links`. {path: why not}."""
        problems: dict[str, str] = {}
        job_id = self._parts(path)[-1]
        with self._job_folder(root, path) as (parent, _), self._aside(parent, path) as aside:
            for e in entries if aside is not None else []:
                if stopped():
                    break
                try:
                    if not e.get("link"):
                        why = _empty(aside, e, job_id)
                    elif _unlink_known(e["as"], aside, lambda now, e=e: same_file(now, e)):
                        why = ""
                        links.add(e["as"])
                    else:
                        why = CHANGED
                    if why:
                        problems[e["path"]] = why
                except FileNotFoundError:
                    continue
                except OSError as exc:
                    problems[e["path"]] = CHANGED if exc.errno == errno.ELOOP else _refused(exc)
        return problems

    def sweep_aside(self, root: str, path: str) -> None:
        """Remove the markers of deleted files, once the job says that they are deleted, and `.cleaning/<job_id>` and `.cleaning`
        when they are empty. Anything else in there stays."""
        job_id = self._parts(path)[-1]
        with self._job_folder(root, path) as (parent, _):
            try:
                cleaning = _open_folder(CLEANING_DIR, parent)
            except FileNotFoundError:
                return
            try:
                try:
                    aside = _open_folder(job_id, cleaning)
                except FileNotFoundError:
                    aside = None
                if aside is not None:
                    try:
                        for e in list(_scan(aside)):
                            if _marker_of(aside, e, job_id):
                                _unlink_known(e["path"], aside, lambda now: bool(_marker_of(aside, now, job_id)))
                        _rmdir_if_empty(job_id, cleaning, aside)
                    finally:
                        os.close(aside)
                _rmdir_if_empty(CLEANING_DIR, parent, cleaning)
            finally:
                os.close(cleaning)

    def remove_empty_job_dir(self, root: str, path: str) -> None:
        """rmdir the empty folders in one job staging dir, and the staging dir itself when nothing is left in it."""
        with self._job_folder(root, path) as (parent, job):
            if job is None:
                return
            _prune(job)
            _rmdir_if_empty(self._parts(path)[-1], parent, job)

    def file_size(self, root: str, path: str) -> int | None:
        """Size of a regular file below the root, None when there is none. Unlike `regular_file_size` an error of the NAS raises
        OSError instead of looking like a missing file."""
        try:
            st = os.lstat(os.path.join(self._root_real(root), *self._parts(path)))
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
