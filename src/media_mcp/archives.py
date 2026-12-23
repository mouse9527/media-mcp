"""Archives inside a download (M-1021): which files are archives, what a zip holds, unpacking one safely.

Archives come from strangers' shares, so nothing they say is trusted:
- only plain files are ever written, under a temporary name in a directory the caller just made; where they end up
  is the entry's cleaned relative path. An archive with an absolute path, `..`, a link, a device or any other
  special entry, the same path twice, an encrypted entry or an executable is refused as a whole, by reading its
  directory, before anything is written;
- the directory of the archive is read with a size cap (MAX_DIRECTORY) and an entry cap, so a crafted one cannot fill
  the memory; entry data is read and written in CHUNK pieces;
- an entry may not write more than the size the space check counted. Its data is decoded here, not by zipfile, which
  silently cuts it at the stated size before it checks the CRC: the compressed data must end exactly where the archive says,
  and the size and CRC are those of everything it holds. The file is synced before it counts.

Format: zip only (incl. zip64), entries stored or deflated. Not unpacked, and reported by name: rar / 7z / tar ...,
split archives, and zip entries with another method (Deflate64, which Windows Explorer uses for files over 2 GB, bzip2,
LZMA, AES): Python's reader does not know them, or hands out unbounded amounts of memory for a small input.

Everything here is synchronous (NFS); extract.py runs it in a worker thread and owns the job side.
"""

from __future__ import annotations

import copy
import errno
import io
import os
import posixpath
import re
import stat
import zipfile
import zlib
from dataclasses import dataclass, field
from typing import Any, BinaryIO, Callable, Iterator

from .config import GiB
from .errors import MediaMCPError
from .guards import executable_files
from .storage import human_bytes, is_nas_index_path, is_system_dir

CHUNK = 1024 * 1024
SYNC_EVERY = 64 * 1024 * 1024  # written data is flushed to the NAS this often, so it does not pile up in memory
MAX_DIRECTORY = 4 * 1024 * 1024  # bytes of a zip's central directory (about 28,000 entries)
MAX_ENTRIES = 10_000  # per archive
MAX_COMPONENT = 255  # bytes of one path component on the NAS
MAX_PATH = 1024
# video does not compress: more than this, on more than MAX_RATIO_FROM bytes, is a zip bomb
MAX_RATIO = 20
MAX_RATIO_FROM = GiB

_METHODS = {8: "deflate", 9: "deflate64", 12: "bzip2", 14: "lzma", 93: "zstd", 95: "xz", 98: "ppmd", 99: "AES encryption"}
_OTHER_ARCHIVE = re.compile(r"\.(rar|7z|tar|tgz|tbz2?|txz|gz|bz2|xz|zst|r\d{2}|z\d{2}|0\d{2}|(zip|7z|rar)\.\d{3})$", re.IGNORECASE)
_SPLIT = re.compile(r"\.(r\d{2}|z\d{2}|0\d{2}|part\d+\.rar|(zip|7z|rar)\.\d{3})$", re.IGNORECASE)
_DRIVE = re.compile(r"^[A-Za-z]:(/|$)")


class ArchiveError(MediaMCPError):
    """This one archive cannot be unpacked (the message says why); the others are not affected."""


# ---- which files are archives ----


def is_zip(path: str) -> bool:
    return path.lower().endswith(".zip")


def is_archive(path: str) -> bool:
    return is_zip(path) or bool(_OTHER_ARCHIVE.search(path))


def split_archives(files: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """(zip files, archives that cannot be unpacked here with the `reason`) of a file list ({path, size})."""
    paths = {f["path"].lower() for f in files}
    zips, others = [], []
    for f in files:
        path = f["path"]
        if is_zip(path):
            if path[:-4].lower() + ".z01" in paths:
                others.append({**f, "reason": "part of a split archive, not supported"})
            else:
                zips.append(f)
        elif _OTHER_ARCHIVE.search(path):
            kind = "part of a split archive" if _SPLIT.search(path) else f"{posixpath.splitext(path)[1].lower()} archive"
            others.append({**f, "reason": f"{kind}, not supported (only .zip is)"})
    return zips, others


def archive_summary(files: list[dict[str, Any]]) -> dict[str, Any] | None:
    """What a share / download holds in archives, for the agent to tell the user when it starts; None without any."""
    zips, others = split_archives(files)
    if not zips and not others:
        return None
    zip_bytes = sum(int(f["size"]) for f in zips)
    total = zip_bytes + sum(int(f["size"]) for f in others)
    notice = f"里面有 {len(zips) + len(others)} 个压缩包（共约 {human_bytes(total)}），开始时告诉用户，不需要用户确认"
    if zips:
        notice += (f"：{len(zips)} 个 zip 下完后要先用 media_extract 解压才能整理入库，要花时间；原压缩包会保留，"
                   f"解压后预计至少再多占 {human_bytes(zip_bytes)}")
    if others:
        notice += f"；{len(others)} 个不是普通 zip（rar / 7z / 分卷等），media_extract 解不了"
    return {
        "count": len(zips) + len(others),
        "total_bytes": total,
        "total_human": human_bytes(total),
        "zip_count": len(zips),
        "extra_bytes_estimate": zip_bytes,
        "not_supported": [f["path"] for f in others][:50],
        "notice": notice,
    }


# ---- what a zip holds ----


@dataclass(frozen=True)
class Member:
    index: int  # position in the archive's directory
    path: str  # cleaned relative path
    size: int


@dataclass(frozen=True)
class Contents:
    members: list[Member]
    skipped: list[str] = field(default_factory=list)  # NAS index files, macOS metadata: never unpacked
    encoding: str = "utf-8"  # how the entry names were read

    @property
    def bytes(self) -> int:
        return sum(m.size for m in self.members)

    @property
    def files(self) -> list[dict[str, Any]]:
        return [{"path": m.path, "size": m.size} for m in self.members]


class _Capped(io.BufferedReader):
    """The archive file as zipfile reads it: it loads the central directory in one read of the size the archive
    states, so one read is capped."""

    def read(self, size: int | None = -1) -> bytes:
        if size is None or size < 0:
            size = MAX_DIRECTORY + 1
        if size > MAX_DIRECTORY + 1:
            raise ArchiveError(f"its directory is larger than {human_bytes(MAX_DIRECTORY)}; refusing")
        data = super().read(size)
        if len(data) > MAX_DIRECTORY:
            raise ArchiveError(f"its directory is larger than {human_bytes(MAX_DIRECTORY)}; refusing")
        return data


# what zipfile raises on a damaged or crafted archive (UnicodeDecodeError is a ValueError)
_DAMAGED = (zipfile.BadZipFile, NotImplementedError, zlib.error, EOFError, ValueError, OverflowError, RuntimeError,
            LookupError)


class _damaged_as_archive_error:
    """Turns what zipfile raises on bad content into ArchiveError. Errors of the NAS (OSError) pass, except the
    EINVAL of seeking to an impossible offset the archive gave."""

    def __enter__(self) -> None:
        return None

    def __exit__(self, kind: Any, exc: BaseException | None, tb: Any) -> bool:
        if isinstance(exc, MediaMCPError) or exc is None:
            return False
        if isinstance(exc, _DAMAGED) or (isinstance(exc, OSError) and exc.errno == errno.EINVAL):
            raise ArchiveError(f"damaged or not a complete zip file ({str(exc)[:150] or type(exc).__name__})") from exc
        return False


def _open(path: str) -> tuple[BinaryIO, zipfile.ZipFile]:
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    fp = _Capped(io.FileIO(fd, "rb"))
    try:
        with _damaged_as_archive_error():
            return fp, zipfile.ZipFile(fp)
    except BaseException:
        fp.close()
        raise


def _names(infos: list[zipfile.ZipInfo]) -> tuple[list[str], str]:
    """The entry names. A zip either marks a name as UTF-8 (flag, or the Unicode Path field zipfile applies), or it is
    raw bytes in the packer's local encoding, which zipfile shows as cp437: for those one encoding is chosen that
    fits every such name of the archive -- UTF-8 (macOS, Linux tools forget the flag), else GB18030 (Chinese Windows)."""
    names = [i.filename for i in infos]
    unmarked = [n for n, i in enumerate(infos) if not i.flag_bits & 0x800 and i.filename == i.orig_filename]
    raw = [infos[n].orig_filename.encode("cp437") for n in unmarked]
    for encoding in ("utf-8", "gb18030"):
        try:
            decoded = [r.decode(encoding) for r in raw]
        except UnicodeDecodeError:
            continue
        for n, name in zip(unmarked, decoded):
            names[n] = name
        return names, encoding
    return names, "cp437"


def _clean_path(name: str) -> str:
    """The relative path of an entry; ArchiveError when it could lead outside of the target directory or cannot be a
    file name on the NAS. A backslash separates folders (some Windows packers write it)."""
    shown = repr(name[:120])
    if any(ord(c) < 32 or ord(c) == 127 for c in name):
        raise ArchiveError(f"an entry name holds control characters ({shown}); refusing the archive")
    path = name.replace("\\", "/")
    if path.startswith("/") or _DRIVE.match(path):
        raise ArchiveError(f"an entry has an absolute path ({shown}); refusing the archive")
    parts = [p for p in path.split("/") if p not in ("", ".")]
    if ".." in parts:
        raise ArchiveError(f"an entry path contains '..' ({shown}); refusing the archive")
    if not parts:
        raise ArchiveError(f"an entry has no usable name ({shown}); refusing the archive")
    try:
        sizes = [len(p.encode("utf-8")) for p in parts]
    except UnicodeEncodeError:
        raise ArchiveError(f"an entry name cannot be written as UTF-8 ({shown})") from None
    if max(sizes) > MAX_COMPONENT or sum(sizes) + len(sizes) > MAX_PATH:
        raise ArchiveError(f"an entry name is too long for the NAS ({shown})")
    return "/".join(parts)


def _is_metadata(path: str) -> bool:
    """macOS Archive Utility's `__MACOSX/` tree: resource forks named like the real files (`._01.mkv`)."""
    return path.split("/", 1)[0] == "__MACOSX"


def _contents(infos: list[zipfile.ZipInfo], archive_size: int) -> Contents:
    if len(infos) > MAX_ENTRIES:
        raise ArchiveError(f"it holds {len(infos)} entries, more than {MAX_ENTRIES}; refusing")
    names, encoding = _names(infos)
    members: list[Member] = []
    skipped: list[str] = []
    taken: set[str] = set()
    folders: set[str] = set()
    for n, (info, name) in enumerate(zip(infos, names)):
        if "\x00" in info.orig_filename:
            raise ArchiveError("an entry name holds a NUL byte; refusing the archive")
        path = _clean_path(name)
        kind = stat.S_IFMT(info.external_attr >> 16)
        if kind not in (0, stat.S_IFREG, stat.S_IFDIR):
            raise ArchiveError(f"{path!r} is a link or special file, not a regular one; refusing the archive")
        if name.replace("\\", "/").endswith("/") or kind == stat.S_IFDIR:
            if info.file_size:
                raise ArchiveError(f"{path!r} is a folder with content; refusing the archive")
            continue  # folders are made for the files in them
        if info.volume:
            raise ArchiveError("part of a split archive, not supported")
        if info.flag_bits & 0x2041 or info.compress_type == 99:
            raise ArchiveError(f"encrypted ({path!r} needs a password); not supported")
        if info.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED):
            method = _METHODS.get(info.compress_type, f"method {info.compress_type}")
            raise ArchiveError(f"{path!r} is compressed with {method}, not supported (only stored / deflate)")
        parts = path.split("/")
        index = next((i for i, p in enumerate(parts[:-1]) if is_system_dir(p)), None)
        if index is not None and not is_nas_index_path("/".join(parts[index + 1:])):
            # never counted, moved or shown by media-mcp (storage.SYSTEM_DIRS): the file would be lost
            raise ArchiveError(f"{path!r} sits in a NAS index folder but is not an index file; refusing the archive")
        if index is not None or _is_metadata(path):
            skipped.append(path)
            continue
        if path in taken:
            raise ArchiveError(f"two entries have the same path {path!r}; refusing the archive")
        taken.add(path)
        folders.update("/".join(parts[:i]) for i in range(1, len(parts)))
        members.append(Member(n, path, info.file_size))
    clash = sorted(taken & folders)
    if clash:
        raise ArchiveError(f"{clash[0]!r} is both a file and a folder; refusing the archive")
    bad = executable_files(m.path for m in members)
    if bad:
        raise ArchiveError(f"it holds executable files ({', '.join(bad[:5])}); refusing the archive")
    if not members:
        raise ArchiveError("it holds no files")
    out = Contents(members, skipped, encoding)
    if out.bytes > MAX_RATIO_FROM and out.bytes > MAX_RATIO * archive_size:
        raise ArchiveError(f"it would grow from {human_bytes(archive_size)} to {human_bytes(out.bytes)}; "
                           "refusing it as a zip bomb")
    return out


def read_contents(path: str) -> Contents:
    """What unpacking the zip at `path` would write, from its directory alone. ArchiveError when it must not or cannot
    be unpacked; OSError when the NAS cannot be read."""
    fp, zf = _open(path)
    with fp, zf, _damaged_as_archive_error():
        return _contents(zf.infolist(), os.fstat(fp.fileno()).st_size)


# ---- unpacking ----


def _sync(fd: int) -> None:
    getattr(os, "fdatasync", os.fsync)(fd)
    if hasattr(os, "posix_fadvise"):  # on the NAS now: no need to keep it in the page cache
        os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)


def _chunks(zf: zipfile.ZipFile, info: zipfile.ZipInfo) -> Iterator[bytes]:
    """The whole decoded content of an entry, in pieces of at most CHUNK. ArchiveError unless its compressed data is one
    complete stream of exactly the stated length."""
    raw = copy.copy(info)  # zipfile checks the entry's header and hands out the bytes as they are in the archive
    raw.compress_type, raw.file_size = zipfile.ZIP_STORED, info.compress_size
    del raw.CRC  # that of the decoded content
    with _damaged_as_archive_error(), zf.open(raw) as src:
        if info.compress_type == zipfile.ZIP_STORED:
            while chunk := src.read(CHUNK):
                yield chunk
            return
        inflate = zlib.decompressobj(-zlib.MAX_WBITS)
        data = b""
        while not inflate.eof:
            data = data or src.read(CHUNK)
            ended = not data
            out = inflate.decompress(data, CHUNK)
            data = inflate.unconsumed_tail
            if out:
                yield out
            elif ended:
                raise ArchiveError("damaged: the compressed data of an entry is cut off")
        if inflate.unused_data or src.read(1):
            raise ArchiveError("damaged: an entry holds more data than its content")


def unpack(path: str, expected: Contents, parts_dir: str, on_bytes: Callable[[int], None]) -> list[tuple[str, str]]:
    """Write every file of the zip into `parts_dir` (empty, just made) as `<n>.part`, checked; [(part file, relative
    path)]. The names say nothing about the content, so a half-written file is never mistaken for a video. `on_bytes`
    is called after every chunk and may raise to stop. ArchiveError when the archive is bad: the caller removes what
    was written."""
    fp, zf = _open(path)
    out: list[tuple[str, str]] = []
    with fp, zf:
        infos = zf.infolist()
        with _damaged_as_archive_error():
            if _contents(infos, os.fstat(fp.fileno()).st_size) != expected:
                raise ArchiveError("it changed since it was checked")
        for m in expected.members:
            part = os.path.join(parts_dir, f"{m.index:06d}.part")
            info = infos[m.index]
            crc = written = unsynced = 0
            fd = os.open(part, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o666)
            with os.fdopen(fd, "wb") as dst:
                for chunk in _chunks(zf, info):
                    written += len(chunk)
                    if written > m.size:
                        raise ArchiveError(f"{m.path!r} is larger than the {m.size} bytes the archive states")
                    crc = zlib.crc32(chunk, crc)
                    dst.write(chunk)
                    unsynced += len(chunk)
                    if unsynced >= SYNC_EVERY:
                        dst.flush()
                        _sync(fd)
                        unsynced = 0
                    on_bytes(len(chunk))
                dst.flush()
                os.fsync(fd)
                on_disk = os.fstat(fd).st_size
            if written != m.size or on_disk != m.size:
                raise ArchiveError(f"{m.path!r} came out with {on_disk} bytes instead of {m.size}")
            if crc != info.CRC:
                raise ArchiveError(f"{m.path!r} is damaged (CRC does not match)")
            out.append((part, m.path))
    return out
