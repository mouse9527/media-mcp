"""M-1050: resolution and duration from a video file's own header."""

import struct
from io import BytesIO

import pytest

from media_mcp.mediainfo import measure


def box(kind, content=b""):
    return struct.pack(">I4s", len(content) + 8, kind) + content


def track(handler, width=0, height=0):
    entry = struct.pack(">I4s", 86, b"hvc1") + bytes(6) + struct.pack(">H", 1) + bytes(16) + struct.pack(">HH", width, height) + bytes(50)
    stbl = box(b"stbl", box(b"stts", bytes(8)) + box(b"stsd", bytes(4) + struct.pack(">I", 1) + entry))
    return box(b"trak", box(b"tkhd", bytes(84)) + box(b"mdia", box(b"hdlr", bytes(8) + handler + bytes(12)) + box(b"minf", stbl)))


def mp4(width=3840, height=2160, seconds=1200, *, data=100, moov_last=True, long=False):
    if long:
        mvhd = b"\x01" + bytes(3) + bytes(16) + struct.pack(">IQ", 1000, seconds * 1000) + bytes(80)
    else:
        mvhd = bytes(12) + struct.pack(">II", 1000, seconds * 1000) + bytes(80)
    moov = box(b"moov", box(b"mvhd", mvhd) + track(b"soun", 7, 7) + track(b"vide", width, height))
    mdat = box(b"mdat", b"v" * data)
    return box(b"ftyp", b"isom" + bytes(4)) + (mdat + moov if moov_last else moov + mdat)


def el(ident, content):
    return bytes.fromhex(ident) + b"\x01" + len(content).to_bytes(7, "big") + content


def mkv(width=1920, height=1080, seconds=1300, *, data=100, live=False):
    info = el("1549a966", el("2ad7b1", (1_000_000).to_bytes(3, "big")) + el("4489", struct.pack(">d", seconds * 1000)))
    audio = el("ae", el("83", b"\x02"))
    video = el("ae", el("83", b"\x01") + el("e0", el("b0", width.to_bytes(2, "big")) + el("ba", height.to_bytes(2, "big"))))
    content = el("114d9b74", bytes(5)) + info + el("1654ae6b", audio + video) + el("1f43b675", b"v" * data)
    segment = bytes.fromhex("18538067") + b"\x01" + b"\xff" * 7 + content if live else el("18538067", content)
    return el("1a45dfa3", el("4282", b"matroska")) + segment


def read(data):
    return measure(BytesIO(data), len(data))


@pytest.mark.parametrize("data", [mp4(), mp4(moov_last=False), mp4(long=True)])
def test_mp4(data):
    assert read(data) == {"width": 3840, "height": 2160, "seconds": 1200.0}


@pytest.mark.parametrize("data", [mkv(), mkv(live=True)])
def test_matroska(data):
    assert read(data) == {"width": 1920, "height": 1080, "seconds": 1300.0}


@pytest.mark.parametrize("data, known", [
    (mp4(moov_last=False)[:-30], {"width": 3840, "height": 2160, "seconds": 1200.0}),
    (mp4(data=5000)[:2000], {}),  # what describes it was at the end
    (mkv()[:-30], {"width": 1920, "height": 1080, "seconds": 1300.0}),
])
def test_a_file_that_is_cut_off_says_so(data, known):
    assert read(data) == {**known, "cut_off": True}


@pytest.mark.parametrize("data", [b"", b"v" * 5000, b"\x00\x00\x00\x02ftyp" + bytes(50), bytes.fromhex("1a45dfa3") + b"\x00" * 20,
                                  bytes.fromhex("1a45dfa3")])
def test_anything_else_is_not_known(data):
    assert read(data) == {}


def test_every_shortened_or_damaged_header_is_survived():
    for whole in (mp4(moov_last=False), mkv()):
        for n in range(len(whole)):
            read(whole[:n])
            read(whole[:n] + bytes([whole[n] ^ 0xFF]) + whole[n + 1:])
