"""Resolution and duration of a video file, read from its own header (M-1050).

Jellyfin only knows files that are in the library, and a file name is often wrong. So for a file in a job folder this is the only
way to tell what it is, above all whether it is shorter than the one it would replace. MP4 / MOV and Matroska / WebM only; for
anything else, and for a header that does not say it, there is no answer (`{}`), which callers show as "not known". Reads a few
small pieces of the file, never the pictures, and runs no external program.
"""

from __future__ import annotations

import struct
from typing import Any, BinaryIO, Iterator

MAX_ELEMENTS = 5000  # boxes / elements looked at on one level: a broken file must not keep us busy
MAX_HEADER = 8 * 1024 * 1024  # bytes of one Matroska header element that is read as a whole

_MP4_START = (b"ftyp", b"moov", b"mdat", b"free", b"skip", b"wide")
_MP4_CONTENT = (b"moov", b"mdat", b"moof")
_EBML = 0x1A45DFA3
_SEGMENT, _CLUSTER, _INFO, _TRACKS = 0x18538067, 0x1F43B675, 0x1549A966, 0x1654AE6B
_TIME_SCALE, _DURATION = 0x2AD7B1, 0x4489
_TRACK, _TRACK_TYPE, _VIDEO, _WIDTH, _HEIGHT = 0xAE, 0x83, 0xE0, 0xB0, 0xBA


def measure(f: BinaryIO, size: int) -> dict[str, Any]:
    """{"width", "height", "seconds"} as far as the header of the open file states them, and `cut_off` True when it states more
    data than the file (of `size` bytes) has. OSError when it cannot be read."""
    out: dict[str, Any] = {}
    f.seek(0)
    head = f.read(8)
    try:
        if head[4:8] in _MP4_START:
            _mp4(f, size, out)
        elif int.from_bytes(head[:4], "big") == _EBML:
            _matroska(f, size, out)
    except (ValueError, IndexError, struct.error):
        pass  # a broken header: what was read before that stands
    return out


# ---- MP4 / MOV ----


def _boxes(f: BinaryIO, start: int, end: int) -> Iterator[tuple[bytes, int, int]]:
    """(type, start of the content, end) of each box in this range. The end is as stated, it may lie behind the file."""
    pos = start
    for _ in range(MAX_ELEMENTS):
        if pos + 8 > end:
            return
        f.seek(pos)
        head = f.read(16)
        length, kind = struct.unpack(">I4s", head[:8])
        content = 8
        if length == 1:
            length, content = struct.unpack(">Q", head[8:16])[0], 16
        elif length == 0:  # up to the end
            length = end - pos
        if length < content:
            raise ValueError("broken box")
        yield kind, pos + content, pos + length
        pos += length


def _mp4(f: BinaryIO, size: int, out: dict[str, Any]) -> None:
    for kind, start, end in _boxes(f, 0, size):
        if end > size and kind in _MP4_CONTENT:
            out["cut_off"] = True
        if kind == b"moov":
            _moov(f, start, min(end, size), out)


def _moov(f: BinaryIO, start: int, end: int, out: dict[str, Any]) -> None:
    for kind, at, until in _boxes(f, start, end):
        if kind == b"mvhd":
            f.seek(at)
            data = f.read(32)
            scale, length = struct.unpack(">IQ", data[20:32]) if data[0] == 1 else struct.unpack(">II", data[12:20])
            if scale and length and length not in (0xFFFFFFFF, 0xFFFFFFFFFFFFFFFF):
                out["seconds"] = length / scale
        elif kind == b"trak" and "width" not in out:
            _trak(f, at, min(until, end), out)


def _trak(f: BinaryIO, start: int, end: int, out: dict[str, Any]) -> None:
    """The size of the pictures, from the description of a video track."""
    ranges = {b"trak": (start, end)}
    for parent, child in ((b"trak", b"mdia"), (b"mdia", b"minf"), (b"minf", b"stbl"), (b"stbl", b"stsd")):
        if parent == b"mdia":
            for kind, at, _ in _boxes(f, *ranges[b"mdia"]):
                if kind == b"hdlr":
                    f.seek(at)
                    if f.read(12)[8:12] != b"vide":
                        return
        found = next(((at, until) for kind, at, until in _boxes(f, *ranges[parent]) if kind == child), None)
        if found is None:
            return
        ranges[child] = (found[0], min(found[1], end))
    f.seek(ranges[b"stsd"][0] + 8)  # version, flags, number of descriptions; then the first one
    width, height = struct.unpack(">HH", f.read(36)[32:36])
    if width and height:
        out.update(width=width, height=height)


# ---- Matroska / WebM ----


def _number(data: bytes, pos: int, *, is_id: bool = False) -> tuple[int | None, int]:
    """(an EBML id or length at `pos`, the position after it); None = a length that is not known."""
    length = 9 - data[pos].bit_length()
    raw = data[pos : pos + length]
    if length > 8 or len(raw) < length:
        raise ValueError("broken element")
    value = int.from_bytes(raw, "big")
    if not is_id:
        mask = (1 << (7 * length)) - 1
        value &= mask
        if value == mask:
            return None, pos + length
    return value, pos + length


def _children(data: bytes) -> Iterator[tuple[int | None, bytes]]:
    pos = 0
    while pos < len(data):
        kind, pos = _number(data, pos, is_id=True)
        length, pos = _number(data, pos)
        if length is None:
            raise ValueError("broken element")
        yield kind, data[pos : pos + length]
        pos += length


def _matroska(f: BinaryIO, size: int, out: dict[str, Any]) -> None:
    def element(at: int) -> tuple[int | None, int | None, int]:
        f.seek(at)
        head = f.read(12)
        kind, pos = _number(head, 0, is_id=True)
        length, pos = _number(head, pos)
        return kind, length, at + pos

    _, length, at = element(0)
    kind, length, at = element(at + (length or 0))
    if kind != _SEGMENT:
        return
    if length is not None and at + length > size:
        out["cut_off"] = True
    seen = set()
    for _ in range(MAX_ELEMENTS):
        if at >= size or {_INFO, _TRACKS} <= seen:
            return
        kind, length, at = element(at)
        if kind == _CLUSTER or length is None:  # the pictures begin
            return
        if kind in (_INFO, _TRACKS) and length <= MAX_HEADER:
            seen.add(kind)
            f.seek(at)
            (_info if kind == _INFO else _tracks)(f.read(length), out)
        at += length


def _info(data: bytes, out: dict[str, Any]) -> None:
    scale, length = 1_000_000, 0.0
    for kind, value in _children(data):
        if kind == _TIME_SCALE:
            scale = int.from_bytes(value, "big")
        elif kind == _DURATION:
            length = struct.unpack(">f" if len(value) == 4 else ">d", value)[0]
    if 0 < length * scale / 1e9 < 1e7:  # not nan, not inf
        out["seconds"] = length * scale / 1e9


def _tracks(data: bytes, out: dict[str, Any]) -> None:
    for kind, track in _children(data):
        if kind != _TRACK:
            continue
        fields = dict(_children(track))
        if int.from_bytes(fields.get(_TRACK_TYPE, b""), "big") != 1 or _VIDEO not in fields:
            continue
        video = dict(_children(fields[_VIDEO]))
        width, height = (int.from_bytes(video.get(k, b""), "big") for k in (_WIDTH, _HEIGHT))
        if width and height:
            out.update(width=width, height=height)
            return
