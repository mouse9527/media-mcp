"""Capacity guard shared by every task that brings new data onto the NAS (S4 downloads, S5 Quark copies).

Rule (S0, M-860): VideoStation, share and the cluster databases all live on NAS volume2, so a task is
admitted only if

    free - outstanding_reservations - reserve  >=  size * size_factor
    reserve = max(MEDIA_MCP_MIN_FREE_BYTES, MEDIA_MCP_MIN_FREE_PERCENT% of the volume)   (default max(500 GiB, 5%))

and fewer than `max_active_downloads` tasks are bringing data in. Reservations are made under one
lock *before* any data is written, so concurrent tasks cannot all pass against the same free space.

A reservation lives on the job record (`reservation = {"root", "bytes", "size_bytes", "at"}`) and
counts while the job is `queued` / `downloading`; what the job has already written
(`progress.completed_bytes`) is subtracted because `free` already reflects it. Once the job leaves
those statuses its data is on disk (or the job ended) and the reservation stops counting. Because
it is persisted, a Pod restart does not forget in-flight reservations.

Quark transfers (quark_transfer.py, M-865) are part of the same pool: their jobs (`backend="quark"`)
count `total_bytes x 1.2 - progress.bytes` while queued / downloading or while `nas_hold` is set, and
QuarkTransfer takes the same lock (`guard.lock`) for its own check-and-create, counting the download
jobs with `CapacityGuard.outstanding_of`. The concurrency cap only applies to downloads.

Unpacking archives (extract.py, M-1021) writes to the NAS too: while a job's `extract.status` is running, what it still
has to unpack (`extract.remaining_bytes` x 1.2) counts here and in QuarkTransfer's check; `reserve_extract` checks and
records it under the same lock.

All roots are pooled into one volume on purpose (S0 measured identical df numbers for every export).

Usage:
    guard.admit(root=..., size_bytes=N | None, create=lambda reservation, report: job)
        -> checks the concurrency limit (and capacity when the size is known), then calls `create`
           while still holding the lock; `create` must persist the job with the reservation.
    guard.reserve(job_id, root=..., size_bytes=N, written_bytes=0)
        -> for jobs admitted before their size was known (magnet / .torrent metadata), or whose data
           turned out bigger than reserved.
"""

from __future__ import annotations

import math
import threading
from datetime import datetime, timezone
from typing import Any, Callable

from .errors import CapacityError
from .jobs import JobStore, is_extracting
from .storage import Storage, human_bytes

# Statuses in which a job is still bringing data onto the NAS.
INFLOW_STATUSES = ("queued", "downloading")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def extract_outstanding(job: dict[str, Any]) -> int:
    """Bytes a job may still write by unpacking its archives (M-1021)."""
    return int(int(job["extract"].get("remaining_bytes") or 0) * 1.2) if is_extracting(job) else 0


class CapacityGuard:
    def __init__(
        self,
        storage: Storage,
        jobs: JobStore,
        *,
        reserve_min_bytes: int,
        reserve_percent: float,
        size_factor: float,
        max_active: int,
    ) -> None:
        self._storage = storage
        self._jobs = jobs
        self.reserve_min_bytes = int(reserve_min_bytes)
        self.reserve_percent = float(reserve_percent)
        self.size_factor = float(size_factor)
        self.max_active = int(max_active)
        # shared with QuarkTransfer: every check-and-reserve on the NAS pool runs under this lock
        self.lock = threading.Lock()
        self._lock = self.lock

    @classmethod
    def from_settings(cls, settings: Any, storage: Storage, jobs: JobStore) -> "CapacityGuard":
        return cls(
            storage,
            jobs,
            reserve_min_bytes=settings.min_free_bytes,
            reserve_percent=settings.min_free_percent,
            size_factor=settings.size_factor,
            max_active=settings.max_active_downloads,
        )

    # ---- pure helpers ----

    def reserve_floor(self, volume_total_bytes: int) -> int:
        return max(self.reserve_min_bytes, int(volume_total_bytes * self.reserve_percent / 100))

    def needed(self, size_bytes: int) -> int:
        return int(math.ceil(max(0, int(size_bytes)) * self.size_factor))

    @staticmethod
    def counts(job: dict[str, Any]) -> bool:
        """Does this job still hold NAS space it may write into?"""
        return (job.get("status") in INFLOW_STATUSES or bool(job.get("backend") == "quark" and job.get("nas_hold"))
                or is_extracting(job))

    @staticmethod
    def outstanding_of(job: dict[str, Any]) -> int:
        """Bytes the job may still write (0 when it does not count any more)."""
        if not CapacityGuard.counts(job):
            return 0
        if is_extracting(job):  # its download is finished
            return extract_outstanding(job)
        progress = job.get("progress") or {}
        if job.get("backend") == "quark":  # same rule as QuarkTransfer._outstanding_bytes
            return max(0, int(int(job.get("total_bytes") or 0) * 1.2) - int(progress.get("bytes") or 0))
        res = job.get("reservation") or {}
        return max(0, int(res.get("bytes") or 0) - int(progress.get("completed_bytes") or 0))

    # ---- state ----

    def inflow_jobs(self) -> list[dict[str, Any]]:
        """Jobs holding NAS space: downloads and Quark transfers."""
        return [j for j in self._jobs.all() if self.counts(j)]

    def active_downloads(self) -> list[dict[str, Any]]:
        """Downloads in flight (the concurrency cap; Quark transfers are not aria2 downloads)."""
        return [j for j in self._jobs.all(INFLOW_STATUSES) if j.get("backend") != "quark"]

    def _check(self, root: str, size_bytes: int, *, exclude: str | None = None, written_bytes: int = 0) -> dict[str, Any]:
        fs = self._storage.free_space(root)
        others = [j for j in self.inflow_jobs() if j.get("id") != exclude]
        outstanding = sum(self.outstanding_of(j) for j in others)
        floor = self.reserve_floor(int(fs["total_bytes"]))
        need = self.needed(size_bytes)
        # bytes this job already wrote are gone from `free`; do not count them twice
        need_now = max(0, need - max(0, int(written_bytes)))
        available = int(fs["free_bytes"]) - outstanding - floor
        report = {
            "root": root,
            "size_bytes": int(size_bytes),
            "needed_bytes": need,
            "free_bytes": int(fs["free_bytes"]),
            "total_bytes": int(fs["total_bytes"]),
            "reserve_bytes": floor,
            "outstanding_bytes": outstanding,
            "written_bytes": max(0, int(written_bytes)),
            "available_bytes": available,
            "rule": f"free - outstanding - max({human_bytes(self.reserve_min_bytes)}, {self.reserve_percent:g}%) "
            f">= size x {self.size_factor:g}",
        }
        if need_now > available:
            written = f", {human_bytes(written_bytes)} already written" if written_bytes else ""
            raise CapacityError(
                f"not enough NAS space: need {human_bytes(need_now)} (size {human_bytes(size_bytes)} x{self.size_factor:g}{written}), "
                f"free {human_bytes(fs['free_bytes'])} - reserved by running tasks {human_bytes(outstanding)} "
                f"- keep-free reserve {human_bytes(floor)} = {human_bytes(max(available, 0))} available"
            )
        return report

    def check(self, root: str, size_bytes: int) -> dict[str, Any]:
        """Dry check (no reservation). Raises CapacityError."""
        with self._lock:
            return self._check(root, size_bytes)

    def admit(
        self,
        *,
        root: str,
        size_bytes: int | None,
        create: Callable[[dict[str, Any] | None, dict[str, Any] | None], dict[str, Any]],
    ) -> dict[str, Any]:
        with self._lock:
            active = self.active_downloads()
            if len(active) >= self.max_active:
                ids = ", ".join(sorted(str(j.get("id")) for j in active))
                raise CapacityError(
                    f"too many active downloads ({len(active)}/{self.max_active}: {ids}); wait for one to finish"
                )
            reservation = report = None
            if size_bytes is not None:
                report = self._check(root, size_bytes)
                reservation = {"root": root, "bytes": report["needed_bytes"], "size_bytes": int(size_bytes), "at": _now()}
            return create(reservation, report)

    def reserve(self, job_id: str, *, root: str, size_bytes: int, written_bytes: int = 0) -> dict[str, Any]:
        """(Re-)reserve for a running job: when the size became known (torrent metadata) or turned out
        bigger than reserved. `written_bytes` = what the job already put on disk (already out of `free`)."""
        with self._lock:
            report = self._check(root, size_bytes, exclude=job_id, written_bytes=written_bytes)
            reservation = {"root": root, "bytes": report["needed_bytes"], "size_bytes": int(size_bytes), "at": _now()}
            self._jobs.update(
                job_id,
                note=f"space reserved: {human_bytes(report['needed_bytes'])} "
                f"({human_bytes(report['available_bytes'])} available above the reserve)",
                reservation=reservation,
                capacity=report,
            )
            return report

    def reserve_extract(self, job_id: str, *, root: str, size_bytes: int,
                        record: Callable[[], dict[str, Any]]) -> dict[str, Any]:
        """Check that `size_bytes` of unpacked files fit, then let `record` write the running `extract` on the job
        (which is what reserves the space) while still holding the lock."""
        with self._lock:
            self._check(root, size_bytes, exclude=job_id)
            return record()

    def below_reserve(self, root: str) -> str:
        """Why nothing more may be written (free space has fallen below the keep-free reserve), or ""."""
        fs = self._storage.free_space(root)
        floor = self.reserve_floor(int(fs["total_bytes"]))
        if int(fs["free_bytes"]) >= floor:
            return ""
        return (f"NAS free space fell to {human_bytes(fs['free_bytes'])}, below the keep-free reserve of "
                f"{human_bytes(floor)}")
