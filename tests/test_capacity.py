import threading

import pytest
from s4_fakes import FakeStorage

from media_mcp.capacity import CapacityGuard
from media_mcp.config import GiB, Settings
from media_mcp.errors import CapacityError
from media_mcp.jobs import JobStore


@pytest.fixture
def parts(tmp_path):
    (tmp_path / "vs").mkdir()
    storage = FakeStorage({"VideoStation": str(tmp_path / "vs")}, total=21 * 1024 * GiB, free=10_000 * GiB)
    jobs = JobStore(str(tmp_path / "state"))
    guard = CapacityGuard(storage, jobs, reserve_min_bytes=500 * GiB, reserve_percent=5, size_factor=1.2, max_active=3)
    return storage, jobs, guard


def make(jobs):
    def create(reservation, report):
        job = jobs.create(type="movie", source="x")
        return jobs.update(job["id"], status="downloading", reservation=reservation, capacity=report)

    return create


def test_defaults_follow_s0():
    s = Settings.from_env({})
    assert s.min_free_bytes == 500 * GiB and s.min_free_percent == 5.0
    assert s.size_factor == 1.2 and s.max_active_downloads == 3


def test_reserve_floor_is_max_of_min_and_percent(parts):
    _, _, guard = parts
    assert guard.reserve_floor(21 * 1024 * GiB) == 21 * 1024 * GiB * 5 // 100  # 5% of 21 TiB > 500 GiB
    assert guard.reserve_floor(1024 * GiB) == 500 * GiB  # 5% of 1 TiB < 500 GiB


def test_admit_reserves_and_counts_others(parts):
    storage, jobs, guard = parts
    storage.free = 2000 * GiB  # floor 1075.2 GiB -> ~924 GiB usable
    a = guard.admit(root="VideoStation", size_bytes=500 * GiB, create=make(jobs))  # needs 600
    assert a["reservation"]["bytes"] == 600 * GiB and a["capacity"]["outstanding_bytes"] == 0
    with pytest.raises(CapacityError, match="reserved by running tasks"):
        guard.admit(root="VideoStation", size_bytes=500 * GiB, create=make(jobs))  # 924 - 600 < 600
    # what the first job already wrote is no longer outstanding (free space reflects it)
    jobs.update(a["id"], progress={"completed_bytes": 600 * GiB})
    storage.free -= 600 * GiB
    with pytest.raises(CapacityError):
        guard.admit(root="VideoStation", size_bytes=500 * GiB, create=make(jobs))
    jobs.update(a["id"], status="downloaded")  # finished jobs stop counting
    storage.free = 2000 * GiB
    guard.admit(root="VideoStation", size_bytes=500 * GiB, create=make(jobs))


def test_concurrency_limit_and_unknown_size(parts):
    _, jobs, guard = parts
    for _ in range(3):
        guard.admit(root="VideoStation", size_bytes=None, create=make(jobs))
    with pytest.raises(CapacityError, match="too many active downloads"):
        guard.admit(root="VideoStation", size_bytes=None, create=make(jobs))


def test_reserve_later_excludes_itself(parts):
    storage, jobs, guard = parts
    storage.free = 1075 * GiB + int(1075.2 * GiB) + 1  # just enough for one 1075 GiB / 1.2 download
    job = guard.admit(root="VideoStation", size_bytes=None, create=make(jobs))
    guard.reserve(job["id"], root="VideoStation", size_bytes=int(1075 * GiB / 1.2))
    assert jobs.get(job["id"])["reservation"]["size_bytes"] == int(1075 * GiB / 1.2)
    guard.reserve(job["id"], root="VideoStation", size_bytes=int(1075 * GiB / 1.2))  # re-reserving is not double counted


def test_parallel_admits_cannot_overbook(parts):
    storage, jobs, guard = parts
    storage.free = int(1075.2 * GiB) + 1300 * GiB  # room for two 600 GiB reservations, not three
    ok, refused = [], []

    def worker():
        try:
            ok.append(guard.admit(root="VideoStation", size_bytes=500 * GiB, create=make(jobs)))
        except CapacityError:
            refused.append(1)

    threads = [threading.Thread(target=worker) for _ in range(3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(ok) == 2 and len(refused) == 1


def test_reserve_does_not_count_written_bytes_twice(parts):
    storage, jobs, guard = parts
    guard.reserve_min_bytes, guard.reserve_percent = 0, 0
    storage.total, storage.free = 10**6, 3000
    job = jobs.create(type="movie", source="x")
    jobs.update(job["id"], status="downloading")
    with pytest.raises(CapacityError):
        guard.reserve(job["id"], root="VideoStation", size_bytes=10_000)  # 12 000 needed, 3 000 free
    # the 10 000 bytes are already on disk (out of `free`): only the 2 000 of headroom are still needed
    report = guard.reserve(job["id"], root="VideoStation", size_bytes=10_000, written_bytes=10_000)
    assert report["written_bytes"] == 10_000 and jobs.get(job["id"])["reservation"]["size_bytes"] == 10_000
    storage.free = 1000
    with pytest.raises(CapacityError, match="already written"):
        guard.reserve(job["id"], root="VideoStation", size_bytes=10_000, written_bytes=10_000)


def test_quark_transfers_and_downloads_share_the_pool(parts):
    storage, jobs, guard = parts
    guard.reserve_min_bytes, guard.reserve_percent = 0, 0
    storage.total, storage.free = 10**6, 3000
    q = jobs.create(type="movie", source="q")
    jobs.update(q["id"], status="downloading", backend="quark", total_bytes=1000, progress={"bytes": 0})
    # the Quark transfer may still write 1200: one 1000-byte download (1200) fits, a second one does not
    guard.admit(root="VideoStation", size_bytes=1000, create=make(jobs))
    with pytest.raises(CapacityError, match="reserved by running tasks"):
        guard.admit(root="VideoStation", size_bytes=1000, create=make(jobs))
    assert len(guard.active_downloads()) == 1  # the concurrency cap counts downloads only
    jobs.update(q["id"], status="failed", nas_hold=True)  # copy not confirmed stopped: still counts
    assert guard.outstanding_of(jobs.get(q["id"])) == 1200


def test_quark_transfer_counts_download_reservations(parts, tmp_path):
    from media_mcp.quark_transfer import QuarkTransfer

    storage, jobs, guard = parts
    settings = Settings(storage_roots={"VideoStation": str(tmp_path / "vs")}, state_dir=str(tmp_path / "state"))
    transfer = QuarkTransfer(settings, quark=None, openlist=None, storage=storage, jobs=jobs, capacity_lock=guard.lock)
    assert transfer._outstanding_bytes() == 0
    guard.admit(root="VideoStation", size_bytes=1000, create=make(jobs))
    assert transfer._outstanding_bytes() == 1200
    assert transfer._pool_lock is guard.lock
