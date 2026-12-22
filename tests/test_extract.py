"""M-1021: unpack the archives of a finished download (tool media_extract).

The archives are made here with zipfile; crafted ones by patching the bytes of a good one."""

import asyncio
import json
import os
import re
import stat
import struct
import threading
import warnings
import zipfile
import zlib
from datetime import datetime, timezone
from io import BytesIO

import pytest
import quark_fakes
from test_pipeline import MOUSE, Env
from test_quark_transfer import SHARE, cleanup_events, env as quark_env  # noqa: F401 (fixture)

import media_mcp.extract as extract_module
import media_mcp.server as server_module
from media_mcp.archives import MAX_DIRECTORY, ArchiveError, archive_summary, read_contents, split_archives
from media_mcp.capacity import CapacityGuard
from media_mcp.errors import CapacityError, ConflictError, MediaMCPError
from media_mcp.extract import Extractor
from media_mcp.jobs import JobClaims
from media_mcp.localtime import job_view
from media_mcp.pipeline import Pipeline
from media_mcp.server import build_server, create_app

VIDEO = b"v" * 1000


def zip_bytes(entries, method=zipfile.ZIP_DEFLATED):
    """[(name or ZipInfo, content)] -> the bytes of a zip."""
    out = BytesIO()
    with warnings.catch_warnings(), zipfile.ZipFile(out, "w", method) as zf:
        warnings.simplefilter("ignore")  # two entries with one name, on purpose
        for name, content in entries:
            zf.writestr(name, content)
    return out.getvalue()


def raw_name_zip(name: bytes, content=VIDEO):
    """A zip whose entry name is these bytes, without the UTF-8 flag (what Windows / old macOS packers write)."""
    placeholder = b"Z" * len(name)
    return zip_bytes([(placeholder.decode(), content)]).replace(placeholder, name)


def patched(data, offset, fmt, value, *, local=None):
    """The zip with one field of its (first) central directory record changed, and of its local header at `local`."""
    out = bytearray(data)
    struct.pack_into(fmt, out, data.index(b"PK\x01\x02") + offset, value)
    if local is not None:
        struct.pack_into(fmt, out, local, value)
    return bytes(out)


def deflated(data):
    c = zlib.compressobj(wbits=-15)
    return c.compress(data) + c.flush()


def deflate_entry(raw, content=VIDEO):
    """A zip whose one entry has `raw` as its compressed data and states the size and CRC of `content`."""
    data = patched(zip_bytes([("S01E01.mkv", raw)], zipfile.ZIP_STORED), 10, "<H", 8, local=8)
    return patched(patched(data, 24, "<L", len(content)), 16, "<L", zlib.crc32(content))


def special(name, mode):
    info = zipfile.ZipInfo(name)
    info.create_system = 3
    info.external_attr = mode << 16
    return info


class Unpack(Env):
    """The pipeline environment plus the extractor and one finished tv download."""

    def __init__(self, tmp_path, files, *, type="tv", **kw):
        super().__init__(tmp_path, **kw)
        self.job_id = self.jobs.create(type=type, source="https://pan.quark.cn/s/abc", caller="sub-mouse")["id"]
        self.staging = self.vs / "downloading" / self.job_id
        self.staging.mkdir()
        for name, content in files.items():
            path = self.staging / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
        self.jobs.update(self.job_id, status="downloaded", backend="quark", staging={
            "root": "VideoStation", "local_path": f"downloading/{self.job_id}", "openlist_dir": "/local/x"})
        self.extractor = self.new_extractor()

    def new_extractor(self):
        return Extractor(self.settings, storage=self.storage, jobs=self.jobs, guard=self.guard, audit=self.audit,
                         pipeline=self.pipeline, claims=JobClaims())

    async def run(self):
        out = await self.extractor.start(self.job_id, caller=MOUSE)
        await self.extractor.wait_idle()
        return out

    @property
    def job(self):
        return self.jobs.get(self.job_id)

    @property
    def record(self):
        return self.job["extract"]

    @property
    def work(self):
        """The folder half-unpacked archives are in."""
        return self.staging.parent / ".unpacking" / self.job_id

    def files(self):
        """Every file in the staging dir: relative path -> content."""
        return {str(p.relative_to(self.staging)): p.read_bytes() for p in self.staging.rglob("*") if p.is_file()}

    def events(self, name):
        return [e for e in self.audit_events() if e["event"] == name]


@pytest.fixture
def unpacks(monkeypatch):
    """Which archives were really unpacked."""
    calls = []
    real = extract_module.unpack

    def spy(path, *args):
        calls.append(os.path.basename(path))
        return real(path, *args)

    monkeypatch.setattr(extract_module, "unpack", spy)
    return calls


class Gate:
    """Holds the unpacking after the first chunk it wrote."""

    def __init__(self, monkeypatch):
        self.started, self.go = threading.Event(), threading.Event()
        real = extract_module.unpack

        def gated(path, expected, parts_dir, on_bytes):
            def slow(n):
                self.started.set()
                assert self.go.wait(10)
                on_bytes(n)

            return real(path, expected, parts_dir, slow)

        monkeypatch.setattr(extract_module, "unpack", gated)

    async def reached(self):
        assert await asyncio.to_thread(self.started.wait, 10)


# ---- the normal case ----


async def test_archives_are_unpacked_and_organized(tmp_path):
    one = zip_bytes([("Show/", b""), ("Show/S01E01.mkv", VIDEO), ("Show/S01E01.srt", b"sub")])
    two = zip_bytes([("S01E02.mkv", VIDEO * 2)], zipfile.ZIP_STORED)
    env = Unpack(tmp_path, {"01.zip": one, "more/02.zip": two, "S01E03.mkv": b"3"})
    out = await env.run()
    # returned at once, running in the background, the job itself stays downloaded
    assert out["status"] == "downloaded" and out["extract"]["status"] == "running" and out["message"].startswith("started")
    assert out["extract"]["phase"] == "checking" and "phase" not in env.record

    record = env.record
    assert env.job["status"] == "downloaded" and record["status"] == "done" and record["dir"] == "_extracted"
    assert record["progress"]["percent"] == 100.0 and record["progress"]["files_done"] == 3
    assert record["progress"]["archives_done"] == 2 and record["remaining_bytes"] == 0
    assert env.files() == {
        "01.zip": one, "more/02.zip": two, "S01E03.mkv": b"3",  # the archives are not changed
        "_extracted/01.zip/Show/S01E01.mkv": VIDEO, "_extracted/01.zip/Show/S01E01.srt": b"sub",
        "_extracted/more/02.zip/S01E02.mkv": VIDEO * 2,
    }
    [accepted], [finished] = env.events("media_extract"), env.events("extracted")
    assert accepted["caller"] == "sub-mouse" and accepted["outcome"] == "accepted" and accepted["job_id"] == env.job_id
    assert finished["outcome"] == "done" and finished["files"] == 3 and finished["caller"] == "sub-mouse"
    assert [(a["path"], a["status"]) for a in finished["archives"]] == [("01.zip", "done"), ("more/02.zip", "done")]

    res = await env.pipeline.organize(env.job_id, caller=MOUSE, title="Show", year=2020)
    assert res["status"] == "organized"
    season = env.vs / "TV" / "Show (2020)" / "Season 01"
    assert sorted(p.name for p in season.iterdir()) == ["Show S01E01.mkv", "Show S01E01.srt", "Show S01E02.mkv", "Show S01E03.mkv"]
    assert (season / "Show S01E02.mkv").read_bytes() == VIDEO * 2
    assert sorted(res["plan"]["left_in_staging"]) == ["01.zip", "more/02.zip"]
    assert (env.staging / "01.zip").read_bytes() == one


async def test_files_larger_than_one_piece(tmp_path):
    """Compressed and compressing well: input and output are handed over in many pieces."""
    content = os.urandom(1_500_000) + b"\0" * 5_000_000 + os.urandom(10)
    env = Unpack(tmp_path, {"a.zip": zip_bytes([("S01E01.mkv", content), ("S01E02.mkv", b"")]),
                            "b.zip": zip_bytes([("S01E03.mkv", content)], zipfile.ZIP_STORED)})
    await env.run()
    assert env.record["status"] == "done", env.record
    files = env.files()
    assert files["_extracted/a.zip/S01E01.mkv"] == content == files["_extracted/b.zip/S01E03.mkv"]
    assert files["_extracted/a.zip/S01E02.mkv"] == b""


async def test_zip64(tmp_path, monkeypatch):
    """The zip64 records a package over 4 GB has (written here for a small one)."""
    monkeypatch.setattr(zipfile, "ZIP64_LIMIT", 50)
    data = zip_bytes([("S01E01.mkv", VIDEO), ("S01E02.mkv", VIDEO * 3)], zipfile.ZIP_STORED)
    monkeypatch.undo()
    assert b"PK\x06\x06" in data and b"PK\x06\x07" in data
    env = Unpack(tmp_path, {"big.zip": data})
    await env.run()
    assert env.record["status"] == "done"
    assert env.files()["_extracted/big.zip/S01E02.mkv"] == VIDEO * 3


@pytest.mark.parametrize("encoding, read_as", [("gb18030", "gb18030"), ("utf-8", "utf-8")])
async def test_chinese_names_without_the_utf8_flag(tmp_path, encoding, read_as):
    env = Unpack(tmp_path, {"遮天 01.zip": raw_name_zip("第01集 荒古禁地.mkv".encode(encoding))})
    await env.run()
    assert env.record["archives"][0]["encoding"] == read_as
    assert env.files()["_extracted/遮天 01.zip/第01集 荒古禁地.mkv"] == VIDEO


async def test_chinese_names_with_the_utf8_flag(tmp_path):
    env = Unpack(tmp_path, {"a.zip": zip_bytes([("动漫/第01集.mkv", VIDEO)])})
    await env.run()
    assert env.files()["_extracted/a.zip/动漫/第01集.mkv"] == VIDEO


async def test_the_same_name_in_two_archives_does_not_meet(tmp_path):
    env = Unpack(tmp_path, {"a.zip": zip_bytes([("S01E01.mkv", b"a")]), "b.zip": zip_bytes([("S01E01.mkv", b"b")])})
    await env.run()
    files = env.files()
    assert files["_extracted/a.zip/S01E01.mkv"] == b"a" and files["_extracted/b.zip/S01E01.mkv"] == b"b"
    with pytest.raises(ConflictError, match="same name"):  # the existing rule for two versions of an episode
        await env.pipeline.organize(env.job_id, caller=MOUSE, title="Show", year=2020)


async def test_an_existing_folder_of_that_name_is_left_alone(tmp_path):
    env = Unpack(tmp_path, {"a.zip": zip_bytes([("S01E01.mkv", VIDEO)]), "_extracted/a.zip.txt": b"theirs"})
    await env.run()
    assert env.record["dir"] == "_extracted-2" and env.files()["_extracted/a.zip.txt"] == b"theirs"
    assert env.files()["_extracted-2/a.zip/S01E01.mkv"] == VIDEO


async def test_metadata_is_skipped_and_nested_archives_are_reported(tmp_path):
    env = Unpack(tmp_path, {"a.zip": zip_bytes([
        ("S01E01.mkv", VIDEO), ("__MACOSX/._S01E01.mkv", b"fork"), ("@eaDir/S01E01.mkv/SYNOINDEX_MEDIA_INFO", b"i"),
        ("extras.rar", b"r")])})
    await env.run()
    [archive] = env.record["archives"]
    assert archive["status"] == "done" and archive["nested_archives"] == ["extras.rar"]
    assert archive["skipped"] == ["__MACOSX/._S01E01.mkv", "@eaDir/S01E01.mkv/SYNOINDEX_MEDIA_INFO"]
    assert sorted(env.files()) == ["_extracted/a.zip/S01E01.mkv", "_extracted/a.zip/extras.rar", "a.zip"]


# ---- archives that must not or cannot be unpacked ----

GOOD = zip_bytes([("S01E01.mkv", VIDEO)], zipfile.ZIP_STORED)
BAD = {
    "traversal": (zip_bytes([("ok.mkv", VIDEO), ("../../evil.mkv", VIDEO)]), "'..'"),
    "traversal with backslashes": (zip_bytes([("..\\..\\evil.mkv", VIDEO)]), "'..'"),
    "absolute": (zip_bytes([("/etc/evil.mkv", VIDEO)]), "absolute path"),
    "drive": (zip_bytes([("C:\\evil.mkv", VIDEO)]), "absolute path"),
    "symlink": (zip_bytes([(special("link.mkv", stat.S_IFLNK | 0o777), b"/etc/passwd")]), "link or special file"),
    "device": (zip_bytes([(special("dev.mkv", stat.S_IFCHR | 0o666), b"")]), "link or special file"),
    "fifo": (zip_bytes([(special("fifo.mkv", stat.S_IFIFO | 0o666), b"")]), "link or special file"),
    "same path twice": (zip_bytes([("a.mkv", VIDEO), ("a.mkv", b"other")]), "same path 'a.mkv'"),
    "same path after cleaning": (zip_bytes([("d/a.mkv", VIDEO), ("d//./a.mkv", b"other")]), "same path 'd/a.mkv'"),
    "file and folder": (zip_bytes([("a.mkv", VIDEO), ("a.mkv/b.mkv", VIDEO)]), "both a file and a folder"),
    "encrypted": (patched(GOOD, 8, "<H", 1, local=6), "encrypted"),
    "deflate64": (patched(GOOD, 10, "<H", 9, local=8), "deflate64"),
    "damaged": (GOOD.replace(b"v" * 1000, b"v" * 999 + b"w"), "damaged"),
    "states less than it holds": (patched(GOOD, 24, "<L", 10), "larger than the 10 bytes"),
    # review R1 #4: the first 10 bytes match the stated size and CRC, but the entry holds 1000
    "states less, CRC of the cut data": (
        patched(patched(GOOD, 24, "<L", 10), 16, "<L", zlib.crc32(VIDEO[:10])), "larger than the 10 bytes"),
    "states less, CRC of the cut data, deflated": (deflate_entry(deflated(VIDEO), VIDEO[:10]), "larger than the 10 bytes"),
    "compressed data goes on after its end": (deflate_entry(deflated(VIDEO) + b"more"), "more data than its content"),
    "compressed data is cut off": (deflate_entry(deflated(VIDEO)[:-2]), "cut off"),
    "states more than it holds": (patched(GOOD, 24, "<L", 5000), "damaged|came out with"),
    "cut off": (GOOD[:-30], "damaged"),
    "not a zip": (b"Rar!" * 50, "damaged"),
    "empty": (zip_bytes([]), "holds no files"),
    "executable": (zip_bytes([("S01E01.mkv", VIDEO), ("player.exe", b"MZ")]), "executable"),
    "control characters": (zip_bytes([("a\nb.mkv", VIDEO)]), "control characters"),
    "name too long": (zip_bytes([("长" * 90 + ".mkv", VIDEO)]), "too long"),
}


@pytest.mark.parametrize("case", BAD)
async def test_a_bad_archive_is_reported_and_does_not_stop_the_others(tmp_path, case):
    data, why = BAD[case]
    env = Unpack(tmp_path, {"bad.zip": data, "good.zip": GOOD})
    await env.run()
    record = env.record
    bad, good = record["archives"]
    assert record["status"] == "incomplete" and good["status"] == "done"
    assert bad["status"] == "failed" and re.search(why, bad["reason"]), bad
    # nothing of it is left, nothing outside of the job was written, the archive itself is kept
    assert env.files() == {"bad.zip": data, "good.zip": GOOD, "_extracted/good.zip/S01E01.mkv": VIDEO}
    assert sorted(p.name for p in env.staging.parent.iterdir()) == [".unpacking", env.job_id]
    assert list(env.work.parent.iterdir()) == []
    assert not any(p.is_symlink() for p in env.staging.rglob("*"))
    assert "bad.zip" in env.job["events"][-1]["note"]
    [event] = env.events("extracted")
    assert event["outcome"] == "incomplete" and event["archives"][0]["status"] == "failed" and event["archives"][0]["reason"]


async def test_only_bad_archives_never_start(tmp_path):
    env = Unpack(tmp_path, {"bad.zip": BAD["encrypted"][0], "x.rar": b"r", "y.zip": b"1", "y.z01": b"2", "z.7z.001": b"3"})
    await env.run()
    assert env.record["status"] == "incomplete" and "encrypted" in env.record["archives"][0]["reason"]
    assert {u["path"] for u in env.record["unsupported"]} == {"x.rar", "y.zip", "y.z01", "z.7z.001"}
    assert not (env.staging / "_extracted").exists()
    # what cannot be unpacked is known now: organize says there is no video instead of asking to unpack
    with pytest.raises(MediaMCPError, match="only archives"):
        await env.pipeline.organize(env.job_id, caller=MOUSE, title="Show", year=2020)


def test_a_huge_directory_is_not_loaded(tmp_path):
    data = zip_bytes([("a.mkv", VIDEO)])
    end = data.index(b"PK\x05\x06")
    crafted = bytearray(data[:end] + b"\0" * (MAX_DIRECTORY + 100) + data[end:])
    struct.pack_into("<L", crafted, end + MAX_DIRECTORY + 100 + 12, len(crafted) - 22 - data.index(b"PK\x01\x02"))
    path = tmp_path / "x.zip"
    path.write_bytes(crafted)
    with pytest.raises(ArchiveError, match="directory is larger"):
        read_contents(str(path))


def test_a_zip_bomb_is_refused(tmp_path, monkeypatch):
    monkeypatch.setattr("media_mcp.archives.MAX_RATIO_FROM", 1000)
    path = tmp_path / "x.zip"
    path.write_bytes(zip_bytes([("a.mkv", b"\0" * 1_000_000)]))
    with pytest.raises(ArchiveError, match="zip bomb"):
        read_contents(str(path))


async def test_a_file_that_grows_past_the_stated_size_is_stopped(tmp_path, monkeypatch):
    """Whatever the reader hands out: no more than what the space check counted is accepted."""
    monkeypatch.setattr("media_mcp.archives._chunks", lambda zf, info: iter([VIDEO, VIDEO]))
    env = Unpack(tmp_path, {"a.zip": GOOD})
    await env.run()
    assert "larger than the 1000 bytes" in env.record["archives"][0]["reason"] and env.files() == {"a.zip": GOOD}


# ---- NAS space ----


async def test_not_enough_space_writes_nothing(tmp_path, unpacks):
    env = Unpack(tmp_path, {"a.zip": GOOD}, space={"free": 1199})  # 1000 x 1.2 = 1200
    await env.run()
    assert env.record["status"] == "incomplete" and "not enough NAS space" in env.record["reason"]
    assert env.files() == {"a.zip": GOOD} and unpacks == [] and not (env.staging / "_extracted").exists()
    assert "not enough NAS space" in env.events("extracted")[0]["reason"]
    env.storage.free = 1200
    await env.run()
    assert env.record["status"] == "done"


async def test_what_is_still_to_unpack_counts_for_other_downloads(tmp_path, monkeypatch, quark_env):
    gate = Gate(monkeypatch)
    env = Unpack(tmp_path / "u", {"a.zip": GOOD}, space={"free": 2000})
    await env.extractor.start(env.job_id, caller=MOUSE)
    await gate.reached()
    with pytest.raises(CapacityError):  # 2000 - 1200 for the unpacking
        env.guard.check("VideoStation", 700)
    transfer = quark_env.make()
    transfer._jobs = env.jobs
    assert transfer._outstanding_bytes() == 1200
    gate.go.set()
    await env.extractor.wait_idle()
    env.guard.check("VideoStation", 700)
    assert transfer._outstanding_bytes() == 0


async def test_space_running_out_stops_and_a_new_call_goes_on(tmp_path, monkeypatch, unpacks):
    env = Unpack(tmp_path, {"a.zip": GOOD, "b.zip": GOOD}, settings={"min_free_bytes": 500}, space={"free": 100_000})
    real = env.storage.publish_unpacked

    def then_full(*args):
        real(*args)
        env.storage.free = 499

    monkeypatch.setattr(env.storage, "publish_unpacked", then_full)
    await env.run()
    record = env.record
    assert record["status"] == "incomplete" and "below the keep-free reserve" in record["reason"]
    assert [a["status"] for a in record["archives"]] == ["done", "pending"] and "1 archive(s) not unpacked yet" in env.job["events"][-1]["note"]
    with pytest.raises(MediaMCPError, match="not unpacked"):  # organizing now would lose b.zip
        await env.pipeline.organize(env.job_id, caller=MOUSE, title="Show", year=2020)

    monkeypatch.setattr(env.storage, "publish_unpacked", real)
    env.storage.free = 100_000
    await env.run()
    assert env.record["status"] == "done" and "reason" not in env.record
    assert unpacks == ["a.zip", "b.zip"]  # the finished one was not unpacked again


async def test_space_is_looked_at_while_writing(tmp_path, monkeypatch):
    env = Unpack(tmp_path, {"a.zip": GOOD}, settings={"min_free_bytes": 500, "poll_interval": 0}, space={"free": 100_000})
    gate = Gate(monkeypatch)
    await env.extractor.start(env.job_id, caller=MOUSE)
    await gate.reached()
    env.storage.free = 1
    gate.go.set()
    await env.extractor.wait_idle()
    assert env.record["status"] == "incomplete" and "below the keep-free reserve" in env.record["reason"]
    assert env.files() == {"a.zip": GOOD}


async def test_a_nas_error_ends_the_run_with_the_reason(tmp_path, monkeypatch):
    env = Unpack(tmp_path, {"a.zip": GOOD})

    def broken(*args):
        raise OSError(5, "Input/output error")

    monkeypatch.setattr(extract_module, "unpack", broken)
    await env.run()
    assert env.record["status"] == "incomplete" and "Input/output error" in env.record["reason"]
    assert env.record["archives"][0]["status"] == "pending" and env.files() == {"a.zip": GOOD}


# ---- one thing at a time, repeated calls ----


async def test_nothing_else_touches_the_job_while_it_runs(tmp_path, monkeypatch):
    gate = Gate(monkeypatch)
    env = Unpack(tmp_path, {"a.zip": GOOD})
    env.jobs.update(env.job_id, backend="aria2", aria2={}, staging={
        "root": "VideoStation", "path": f"downloading/{env.job_id}", "aria2_dir": f"/video-station/downloading/{env.job_id}"})
    await env.extractor.start(env.job_id, caller=MOUSE)
    await gate.reached()
    # half-written: outside of the staging dir, and not named like a video
    assert env.files() == {"a.zip": GOOD} and [p.name for p in env.work.iterdir()] == ["000000.part"]
    again = await env.extractor.start(env.job_id, caller=MOUSE)
    assert "already running" in again["message"]
    for call in (env.pipeline.organize(env.job_id, caller=MOUSE, title="Show", year=2020),
                 env.pipeline.organize(env.job_id, caller=MOUSE, dry_run=True, leave_archives=True, title="Show"),
                 env.pipeline.cancel(env.job_id, caller=MOUSE)):
        with pytest.raises(ConflictError, match="being unpacked"):
            await call
    with pytest.raises(ConflictError, match="media_organize first"):
        await env.pipeline.ingest(env.job_id, caller=MOUSE)
    gate.go.set()
    await env.extractor.wait_idle()
    assert env.record["status"] == "done"
    await env.pipeline.cancel(env.job_id, caller=MOUSE)  # allowed again
    assert not env.staging.exists()


async def test_calls_at_once_and_repeated_calls_unpack_once(tmp_path, monkeypatch, unpacks):
    gate = Gate(monkeypatch)
    env = Unpack(tmp_path, {"a.zip": GOOD})
    results = await asyncio.gather(*(env.extractor.start(env.job_id, caller=MOUSE) for _ in range(3)))
    assert sum(r["message"].startswith("started") for r in results) == 1
    gate.go.set()
    await env.extractor.wait_idle()
    await env.run()
    assert env.record["status"] == "done" and unpacks == ["a.zip"]


async def test_the_call_returns_before_the_archives_are_looked_at(tmp_path, monkeypatch, unpacks):
    """Review R1 #1: checking many archives on a slow NAS takes longer than a gateway lets a call last."""
    env = Unpack(tmp_path, {"a.zip": GOOD})
    checking, go = threading.Event(), threading.Event()
    real = env.storage.tree

    def slow(*args, **kw):
        checking.set()
        assert go.wait(10)
        return real(*args, **kw)

    monkeypatch.setattr(env.storage, "tree", slow)
    out = await asyncio.wait_for(env.extractor.start(env.job_id, caller=MOUSE), 5)
    assert out["extract"]["status"] == "running" and out["extract"]["phase"] == "checking"
    assert await asyncio.to_thread(checking.wait, 10)
    with pytest.raises(ConflictError, match="being unpacked"):
        await env.pipeline.organize(env.job_id, caller=MOUSE, title="Show", year=2020)
    assert unpacks == [] and not env.work.exists()
    go.set()
    await env.extractor.wait_idle()
    assert env.record["status"] == "done" and unpacks == ["a.zip"]


async def test_a_failed_check_keeps_what_was_unpacked_before(tmp_path, monkeypatch):
    env = Unpack(tmp_path, {"a.zip": GOOD})
    await env.run()
    before = env.record["archives"]

    def broken(*args, **kw):
        raise OSError(5, "Input/output error")

    monkeypatch.setattr(env.storage, "tree", broken)
    await env.run()
    assert env.record["status"] == "incomplete" and "Input/output error" in env.record["reason"]
    assert env.record["archives"] == before and env.record["dir"] == "_extracted"


async def test_a_run_whose_outcome_could_not_be_written_can_be_started_again(tmp_path, monkeypatch, unpacks):
    env = Unpack(tmp_path, {"a.zip": GOOD})
    real = env.jobs.update

    def broken(job_id, **kw):
        if (kw.get("extract") or {}).get("status") == "running" and env.job.get("extract") is None:
            return real(job_id, **kw)
        raise OSError(5, "Input/output error")

    monkeypatch.setattr(env.jobs, "update", broken)
    await env.run()
    assert env.record["status"] == "running"
    monkeypatch.setattr(env.jobs, "update", real)
    await env.run()
    assert env.record["status"] == "done" and unpacks == ["a.zip"]


async def test_an_unpacked_folder_that_was_changed_is_not_overwritten(tmp_path, unpacks):
    env = Unpack(tmp_path, {"a.zip": GOOD})
    await env.run()
    (env.staging / "_extracted" / "a.zip" / "S01E01.mkv").write_bytes(b"mine")
    await env.run()
    assert env.record["status"] == "incomplete" and "not overwritten" in env.record["archives"][0]["reason"]
    assert env.files()["_extracted/a.zip/S01E01.mkv"] == b"mine" and unpacks == ["a.zip"]


@pytest.mark.parametrize("where", ["target", "work folder", "work root"])
async def test_a_symlinked_folder_is_refused(tmp_path, where, unpacks):
    env = Unpack(tmp_path, {"a.zip": GOOD})
    outside = tmp_path / "outside"
    (outside / env.job_id).mkdir(parents=True)
    (outside / env.job_id / "theirs").write_bytes(b"x")
    if where == "target":
        (env.staging / "_extracted").symlink_to(outside)
        env.jobs.update(env.job_id, extract={"status": "incomplete", "dir": "_extracted", "archives": []})
    elif where == "work folder":
        env.work.parent.mkdir()
        env.work.symlink_to(outside)
    else:
        env.work.parent.symlink_to(outside)
    await env.run()
    assert env.record["status"] == "incomplete" and "symlink" in env.record["reason"] and unpacks == []
    assert [str(p.relative_to(outside)) for p in outside.rglob("*") if p.is_file()] == [f"{env.job_id}/theirs"]


# ---- restart ----


async def test_a_restart_goes_on_with_what_is_missing(tmp_path, monkeypatch, unpacks):
    env = Unpack(tmp_path, {"a.zip": GOOD, "b.zip": GOOD})
    gate_after_first = threading.Event()
    real = env.storage.publish_unpacked

    def stop_after_first(*args):
        real(*args)
        gate_after_first.set()
        env.extractor._stop.set()  # media-mcp shuts down

    monkeypatch.setattr(env.storage, "publish_unpacked", stop_after_first)
    await env.extractor.start(env.job_id, caller=MOUSE)
    assert await asyncio.to_thread(gate_after_first.wait, 10)
    await env.extractor.shutdown()
    assert env.record["status"] == "running"
    monkeypatch.setattr(env.storage, "publish_unpacked", real)
    # what an interrupted archive leaves behind
    env.work.mkdir(parents=True, exist_ok=True)
    (env.work / "000000.part").write_bytes(b"half")

    before = list(unpacks)
    env.extractor = env.new_extractor()
    assert await env.extractor.resume() == {"extracts": 1}
    await env.extractor.wait_idle()
    assert env.record["status"] == "done" and env.events("extracted")[-1]["outcome"] == "done"
    assert unpacks[len(before):] == ["b.zip"]
    assert sorted(env.files()) == ["_extracted/a.zip/S01E01.mkv", "_extracted/b.zip/S01E01.mkv", "a.zip", "b.zip"]
    assert not env.work.exists()


def _killed(env, left=900):
    """What a killed media-mcp leaves: a running record and most of an archive in the work folder. The NAS had just
    enough space for the archive, so free space is short by the leftovers until they are deleted."""
    env.work.mkdir(parents=True)
    (env.work / "000000.part").write_bytes(b"x" * left)
    env.jobs.update(env.job_id, extract={"status": "running", "phase": "unpacking", "dir": "", "archives": [],
                                         "unsupported": [], "remaining_bytes": 1000, "by": "sub-mouse"})
    real = env.storage.free_space

    def free_space(root):
        used = sum(p.stat().st_size for p in env.work.rglob("*") if p.is_file()) if env.work.exists() else 0
        return {**real(root), "free_bytes": 1200 - used}

    return free_space


@pytest.mark.parametrize("by", ["restart", "call"])
async def test_leftovers_are_deleted_before_the_space_is_checked(tmp_path, monkeypatch, by):
    """Review R1 #2: 1000 x 1.2 fits only without the 900 bytes the interrupted run left."""
    env = Unpack(tmp_path, {"a.zip": GOOD})
    monkeypatch.setattr(env.storage, "free_space", _killed(env))
    if by == "restart":
        await env.extractor.resume()
        await env.extractor.wait_idle()
    else:
        await env.run()
    assert env.record["status"] == "done", env.record
    assert env.files()["_extracted/a.zip/S01E01.mkv"] == VIDEO and not env.work.exists()


async def test_space_of_the_leftovers_that_comes_back_late(tmp_path, monkeypatch):
    monkeypatch.setattr(extract_module, "RECLAIM_POLL", 0.001)
    env = Unpack(tmp_path, {"a.zip": GOOD})
    free, looks = _killed(env), []

    def late(root):
        looks.append(root)
        return {**free(root), "free_bytes": 300} if len(looks) < 4 else free(root)

    monkeypatch.setattr(env.storage, "free_space", late)
    await env.extractor.resume()
    await env.extractor.wait_idle()
    assert env.record["status"] == "done" and len(looks) >= 4


async def test_killed_while_putting_an_archive_in_place_then_rolled_back(tmp_path, monkeypatch):
    """Review R1 #3: the files have their real names already, the folder is not in place yet. An older media-mcp (it does
    not know `extract` and lists the whole staging dir) must not see any of them."""
    two = zip_bytes([("S01E01.mkv", VIDEO), ("S01E03.mkv", VIDEO)])
    env = Unpack(tmp_path, {"a.zip": two, "S01E02.mkv": b"2"})
    rename = os.rename

    def killed(src, dst):
        if os.path.isdir(src):
            env.extractor._stop.set()  # nothing after this line runs any more
            raise extract_module._Stopped
        rename(src, dst)

    monkeypatch.setattr(os, "rename", killed)
    await env.run()
    monkeypatch.setattr(os, "rename", rename)
    assert sorted(p.name for p in env.work.rglob("*.mkv")) == ["S01E01.mkv", "S01E03.mkv"]
    assert env.files() == {"a.zip": two, "S01E02.mkv": b"2"}

    record = env.record
    assert record["status"] == "running"
    env.jobs.update(env.job_id, extract=None)  # the older version
    res = await env.pipeline.organize(env.job_id, caller=MOUSE, leave_archives=True, title="Show", year=2020)
    assert [m["to"].rsplit("/", 1)[1] for m in res["plan"]["moves"]] == ["Show S01E02.mkv"]
    assert res["plan"]["left_in_staging"] == ["a.zip"]

    # and forward again: the job moved on, what was left is cleaned up
    env.work.mkdir(parents=True, exist_ok=True)
    env.jobs.update(env.job_id, extract=record)
    env.extractor = env.new_extractor()
    await env.extractor.resume()
    await env.extractor.wait_idle()
    assert env.record["status"] == "incomplete" and not env.work.exists()


async def test_a_restart_in_the_middle_of_an_archive_starts_it_over(tmp_path, monkeypatch):
    gate = Gate(monkeypatch)
    env = Unpack(tmp_path, {"a.zip": GOOD})
    await env.extractor.start(env.job_id, caller=MOUSE)
    await gate.reached()
    env.extractor._stop.set()
    gate.go.set()
    await env.extractor.shutdown()
    assert env.record["status"] == "running" and "_extracted/a.zip/S01E01.mkv" not in env.files()
    env.extractor = env.new_extractor()
    await env.extractor.resume()
    await env.extractor.wait_idle()
    assert env.record["status"] == "done"
    assert env.files() == {"a.zip": GOOD, "_extracted/a.zip/S01E01.mkv": VIDEO}


async def test_an_archive_put_in_place_but_not_recorded_is_kept(tmp_path, unpacks):
    env = Unpack(tmp_path, {"a.zip": GOOD})
    await env.run()
    record = env.record
    record["archives"][0]["status"] = "pending"
    env.jobs.update(env.job_id, extract={**record, "status": "running"})
    env.extractor = env.new_extractor()
    await env.extractor.resume()
    await env.extractor.wait_idle()
    assert env.record["status"] == "done" and unpacks == ["a.zip"]


async def test_a_job_that_moved_on_is_not_resumed(tmp_path):
    """Organized by an older version (which does not know `extract`) in between."""
    env = Unpack(tmp_path, {"a.zip": GOOD})
    await env.run()
    env.jobs.update(env.job_id, status="organized", extract={**env.record, "status": "running"})
    env.extractor = env.new_extractor()
    await env.extractor.resume()
    await env.extractor.wait_idle()
    assert env.job["status"] == "organized" and "the job is organized now" in env.record["reason"]


async def test_the_app_resumes_at_startup(tmp_path):
    env = Unpack(tmp_path, {"a.zip": GOOD})
    env.jobs.update(env.job_id, extract={"status": "running", "dir": "_extracted", "by": "sub-mouse", "archives": [],
                                         "unsupported": []})
    app = create_app(env.settings, storage=env.storage, jobs=env.jobs)
    inner = app
    while not hasattr(inner, "router"):
        inner = getattr(inner, "app", None) or getattr(inner, "_app")
    async with inner.router.lifespan_context(inner):
        for _ in range(500):
            if env.record["status"] != "running":
                break
            await asyncio.sleep(0.01)
    assert env.record["status"] == "done" and env.files()["_extracted/a.zip/S01E01.mkv"] == VIDEO


# ---- which jobs ----


@pytest.mark.parametrize("fields, why", [
    ({"status": "failed"}, "quark_transfer_recheck"),
    ({"status": "failed", "backend": "aria2"}, "is failed; only a finished download"),
    ({"status": "downloading"}, "is downloading"),
    ({"status": "organized"}, "is organized"),
    ({"type": "other"}, "of type other"),
])
async def test_only_finished_video_downloads(tmp_path, fields, why):
    env = Unpack(tmp_path, {"a.zip": GOOD})
    env.jobs.update(env.job_id, **fields)
    with pytest.raises(MediaMCPError, match=why):
        await env.run()
    assert env.files() == {"a.zip": GOOD} and "extract" not in env.job


async def test_a_download_without_archives(tmp_path):
    env = Unpack(tmp_path, {"S01E01.mkv": VIDEO})
    await env.run()
    assert env.record["status"] == "incomplete" and "no archive" in env.record["reason"]
    res = await env.pipeline.organize(env.job_id, caller=MOUSE, title="Show", year=2020)  # not in the way
    assert res["status"] == "organized"


async def test_organize_asks_to_unpack_first(tmp_path):
    env = Unpack(tmp_path, {"a.zip": GOOD, "S01E02.mkv": b"2"})
    for dry_run in (True, False):
        with pytest.raises(MediaMCPError, match=r"media_extract\(job_id\) first"):
            await env.pipeline.organize(env.job_id, caller=MOUSE, dry_run=dry_run, title="Show", year=2020)
    res = await env.pipeline.organize(env.job_id, caller=MOUSE, leave_archives=True, title="Show", year=2020)
    assert len(res["plan"]["moves"]) == 1 and res["plan"]["left_in_staging"] == ["a.zip"]


# ---- Quark: the drive cleanup still compares the originals ----


async def _transferred(env, monkeypatch):
    """A Quark transfer of one zip whose automatic cleanup Quark refused, so its drive folder is still there."""
    monkeypatch.setattr(quark_fakes, "SHARE_ROOT", [
        {"fid": "f-z", "file_name": "a.zip", "dir": False, "size": len(GOOD), "share_fid_token": "t-z"}])
    env.openlist.write_files = {"a.zip": len(GOOD)}
    env.quark.delete_error = quark_fakes.err(41001, "refused")
    t = env.make()
    preview = await t.inspect(SHARE)
    assert preview["archives"]["count"] == 1 and preview["archives"]["total_bytes"] == len(GOOD)
    job = await t.start(SHARE, "tv", caller="sub-mouse")
    assert job["archives"] == preview["archives"]
    out = await t.run(job["id"])
    env.quark.delete_error = None
    assert out["status"] == "downloaded" and out["quark_cleanup"]["status"] == "failed", out
    staging = env.vs / "downloading" / job["id"]
    (staging / "a.zip").write_bytes(GOOD)  # the fake copy writes only the size

    guard = CapacityGuard.from_settings(env.settings, t._storage, env.jobs)
    pipeline = Pipeline(env.settings, aria2=None, jellyfin=None, storage=t._storage, jobs=env.jobs, guard=guard, audit=env.audit)
    extractor = Extractor(env.settings, storage=t._storage, jobs=env.jobs, guard=guard, audit=env.audit, pipeline=pipeline,
                          claims=t._claims)
    return t, extractor, pipeline, job["id"], staging


async def _unpacked(extractor, jid):
    await extractor.start(jid, caller=MOUSE)
    await extractor.wait_idle()


@pytest.mark.parametrize("by", ["retry", "agent"])
async def test_the_drive_cleanup_passes_after_unpacking(quark_env, monkeypatch, by):
    t, extractor, _, jid, staging = await _transferred(quark_env, monkeypatch)
    await _unpacked(extractor, jid)
    assert (staging / "_extracted" / "a.zip" / "S01E01.mkv").read_bytes() == VIDEO
    await (t.retry_cleanup(jid) if by == "retry" else t.agent_cleanup(jid))
    assert cleanup_events(quark_env)[-1]["outcome"] == "done" and quark_env.quark.trash == [f"/media-mcp/{jid}"]
    assert (staging / "a.zip").read_bytes() == GOOD


async def test_the_drive_cleanup_passes_after_unpacking_and_organizing(quark_env, monkeypatch):
    t, extractor, pipeline, jid, staging = await _transferred(quark_env, monkeypatch)
    await _unpacked(extractor, jid)
    await pipeline.organize(jid, caller=MOUSE, title="Show", year=2020)
    assert (await t.agent_cleanup(jid))["result"] == "deleted" and (staging / "a.zip").exists()


@pytest.mark.parametrize("tamper", [
    lambda s: (s / "_extracted" / "a.zip" / "more.mkv").write_bytes(b"x"),  # not one media-mcp unpacked
    lambda s: (s / "_extracted" / "a.zip" / "S01E01.mkv").write_bytes(b"x"),  # not as it was unpacked
    lambda s: (s / "a.zip").write_bytes(b"x"),  # the original changed
    lambda s: (s / "a.zip").unlink(),
])
async def test_unpacking_does_not_loosen_the_check(quark_env, monkeypatch, tamper):
    t, extractor, _, jid, staging = await _transferred(quark_env, monkeypatch)
    await _unpacked(extractor, jid)
    tamper(staging)
    assert (await t.agent_cleanup(jid))["result"] == "refused"
    assert quark_env.quark.deletes == [] and f"/media-mcp/{jid}" in quark_env.quark.dirs


async def test_unpacking_and_the_drive_cleanup_exclude_each_other(quark_env, monkeypatch):
    t, extractor, _, jid, staging = await _transferred(quark_env, monkeypatch)
    gate = Gate(monkeypatch)
    await extractor.start(jid, caller=MOUSE)
    await gate.reached()
    for call in (t.agent_cleanup(jid), t.retry_cleanup(jid)):
        with pytest.raises(ConflictError, match="being unpacked"):
            await call
    # even when a cleanup read the job before the unpacking was recorded
    with pytest.raises(ConflictError, match="unpacking its archives is still running"):
        await t._cleanup(jid, trigger="agent", caller="x")
    gate.go.set()
    await extractor.wait_idle()
    assert quark_env.quark.deletes == []

    with t._claims.hold(jid, "its Quark drive cleanup"):
        with pytest.raises(ConflictError, match="Quark drive cleanup is still running"):
            await extractor.start(jid, caller=MOUSE)
    assert (await t.agent_cleanup(jid))["result"] == "deleted"


async def test_the_automatic_cleanup_holds_the_job_from_the_moment_it_is_downloaded(quark_env):
    """An unpacking that starts right when the job turns downloaded would put files next to the ones being checked."""
    t = quark_env.make()
    seen = []
    real = t._jobs.update

    def update(job_id, **kw):
        if kw.get("status") == "downloaded":
            with pytest.raises(ConflictError):
                t._claims.take(job_id, "unpacking its archives")
            seen.append(job_id)
        return real(job_id, **kw)

    t._jobs.update = update
    job = await t.start(SHARE, "movie")
    out = await t.run(job["id"])
    assert seen == [job["id"]] and out["quark_cleanup"]["status"] == "done"
    t._claims.take(job["id"], "unpacking its archives")  # free again


# ---- what the agent sees ----


def test_archives_of_a_file_list():
    files = [{"path": p, "size": 10} for p in
             ("a.zip", "B.ZIP", "c.rar", "d.7z.001", "e.zip", "e.z01", "f.part1.rar", "video.mkv", "x.265")]
    zips, others = split_archives(files)
    assert [f["path"] for f in zips] == ["a.zip", "B.ZIP"]
    assert [f["path"] for f in others] == ["c.rar", "d.7z.001", "e.zip", "e.z01", "f.part1.rar"]
    assert "split" in others[1]["reason"] and "split" in others[4]["reason"] and "split" not in others[0]["reason"]
    summary = archive_summary(files)
    assert summary["count"] == 7 and summary["total_bytes"] == 70 and summary["extra_bytes_estimate"] == 20
    assert "media_extract" in summary["notice"] and summary["not_supported"][0] == "c.rar"
    assert archive_summary([{"path": "video.mkv", "size": 1}]) is None


async def test_the_tool(tmp_path, monkeypatch):
    monkeypatch.setattr(server_module, "caller_from_context", lambda ctx: MOUSE)
    env = Unpack(tmp_path, {"a.zip": GOOD})
    mcp = build_server(env.settings, storage=env.storage, jobs=env.jobs)
    tool = next(t for t in await mcp.list_tools() if t.name == "media_extract")
    assert set(tool.inputSchema["properties"]) == {"job_id"}  # no path from the caller
    text = " ".join((tool.description or "").split())
    for phrase in ("quark_transfer_recheck(job_id), then unpack it", "the archives are kept", "come back later",
                   "Calling it again is safe", "Not supported and reported: rar, 7z"):
        assert phrase in text, phrase
    assert "media_extract(job_id)" in mcp.instructions and "archives.notice" in mcp.instructions
    await mcp.call_tool("media_extract", {"job_id": env.job_id})
    for _ in range(500):
        if env.record["status"] != "running":
            break
        await asyncio.sleep(0.01)
    status = await mcp.call_tool("media_job_status", {"job_id": env.job_id})
    blocks = status[0] if isinstance(status, tuple) else status
    shown = json.loads(blocks[0].text)["extract"]
    assert shown["status"] == "done" and shown["finished_at"].endswith("+08:00")
    assert shown["archives"][0]["file_count"] == 1 and "files" not in shown["archives"][0]
    listed = env.jobs.list()["jobs"][0]
    assert listed["extract"]["status"] == "done" and listed["extract"]["progress"]["percent"] == 100.0


def test_status_shows_the_estimated_finish():
    now = datetime(2026, 12, 22, 10, 0, tzinfo=timezone.utc)
    job = {"id": "x", "status": "downloaded", "extract": {"status": "running", "archives": [], "progress": {
        "completed_bytes": 400, "total_bytes": 1000, "speed_bps": 1}}}
    shown = job_view(job, now)["extract"]["progress"]
    assert shown["remaining_minutes"] == 10 and shown["eta_at"] == "2026-12-22T10:10:00+00:00"
    assert "eta_at" not in job["extract"]["progress"]
