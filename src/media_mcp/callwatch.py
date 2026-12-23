"""One tool call: is its caller still there (M-1025), and is there still time to answer it (M-1035)?

Callers give a call up after 120 s. So every tool call is answered after CALL_LIMIT at the latest, whatever it waits for by
then: its turn behind other calls, a lock, the NAS, Quark, OpenList. There are two answers when the work is not finished:

- refused: nothing was started, saved or moved, and nothing will be. For work that has not begun to change anything;
- still running: it was accepted and goes on without anybody waiting, `media_job_status` shows how it ends. For work that
  has begun to change something: that is never stopped from here.

How a call that was answered as still running stands is kept in memory (`calls_of`) and shown by `media_job_status`: the job
record alone cannot say it. It lies on the NAS that made the call late, and while the first write of such a call hangs, or
after it failed, the record still says what it said before.

`CallerWatch.commit` is the line between the two. The time is kept in one place, `CallerWatch.run` around the whole tool
(server.py); the work itself only says when it begins to change something.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import secrets
import threading
import time
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Coroutine

import anyio
import anyio.from_thread

from .errors import CallerGoneError, CallTimeError, MediaMCPError

log = logging.getLogger("media_mcp.callwatch")

CALL_LIMIT = 115.0  # seconds from the start of a call to its answer
CALLER_POLL = 1.0  # seconds between two looks whether the caller is still there
SETTLE = 0.2  # seconds for stopped work to end before the call is answered; only a thread it waits for takes longer

MAX_FAILED = 1000  # failed calls that are remembered; the oldest go first

_works: dict[asyncio.Task[Any], "CallerWatch"] = {}  # what tool calls are doing, also when they were answered without it
_left: dict[str, dict[str, Any]] = {}  # call_id -> a call that was answered as still running, see `calls_of`


def calls_of(job_id: str) -> list[dict[str, Any]]:
    """The calls on this job that were answered as still running, each with the `call_id` its caller got: `state` running (it is
    still being carried out, whatever the job record says) or failed (with `error`). One that ended well is not here, the job
    record says how; so ask here first and read the record after that. A failed one stays until media-mcp restarts: what
    another call on the job did, whichever tool it was, says nothing about it (review R2)."""
    return [{k: v for k, v in c.items() if k != "job_id"} for c in _left.values() if c["job_id"] == job_id]


def unfinished_calls() -> list[dict[str, Any]]:
    """Every call that is changing something now or still may: also one that waits for its turn, and one whose caller has gone
    without an answer. For `rollback_check`; the job records do not show them while the NAS hangs."""
    loop = asyncio.get_running_loop()
    return [{"tool": w.tool, "job_id": w.job_id, "call_id": w.call_id, "since": w.since}
            for task, w in _works.items() if task.get_loop() is loop and w.may_change()]


def _why(error: BaseException) -> str:
    if isinstance(error, MediaMCPError):
        return str(error)
    return (f"it broke off ({type(error).__name__}): the NAS did not take or give a record, or an internal error. The job record "
            "says what became of the job once the NAS answers")


class Stopped(Exception):
    """Ends work whose call was already answered as refused. Not a MediaMCPError: there is nobody to tell and the refusal is in
    the audit log."""


def _gone_error() -> MediaMCPError:
    return CallerGoneError("the caller closed the connection; stopped, nothing was saved")


def _late_error() -> MediaMCPError:
    return CallTimeError(
        f"this took longer than the {CALL_LIMIT:g} s one call may take (the NAS, Quark or OpenList is slow, or other calls came "
        "first). It was stopped: nothing was started, saved or moved. Try again in a few minutes, one call after the other")


def _late_read_error() -> MediaMCPError:
    return CallTimeError(
        f"reading this took longer than the {CALL_LIMIT:g} s one call may take (the NAS or another service is slow) and was "
        "stopped. That says nothing about any job or file: do not take a job for failed or not started because of it. Try again "
        "in a few minutes")


class CallerWatch:
    """The time and the caller of one tool call.

    `run(work)` carries `work` out in a task of its own and answers without it when the caller is gone or the time is over.
    Work that was not accepted is then cancelled. A worker thread it waits for (a slow NAS) cannot be stopped: the work keeps
    its locks until that thread returns and ends there, but the answer does not wait for it.

    Work that changes something calls `commit()` (in a worker thread) or `commit_here()` (in a coroutine) right before it
    does: a last look at the connection and the clock, then either it is refused or it is accepted. Accepted work is never
    stopped from here, also not when the request itself is cancelled, so everything that belongs together (writing a job and
    starting it) has to be in one `work`.

    `gone` None = the connection cannot be asked. `accepted`: the work changes something from the start (or cannot tell when
    it does), it is never refused. `reads`: it never changes anything. `job_id`: where its result will be, else given to
    `commit`. `tool`: its name."""

    def __init__(self, gone: Callable[[], Awaitable[bool]] | None = None, *, accepted: bool = False, reads: bool = False,
                 job_id: str = "", tool: str = "") -> None:
        self._gone = gone
        self._reads = reads
        self._late = _late_read_error if reads else _late_error
        self.tool = tool
        self.call_id = secrets.token_hex(4)
        self.since = datetime.now(timezone.utc).isoformat(timespec="seconds")
        self._ends = time.monotonic() + CALL_LIMIT
        self._mutex = threading.Lock()  # commit() runs in a worker thread
        self._refused: Callable[[], MediaMCPError] | None = None
        self.job_id = job_id
        self.accepted = accepted
        self.left_work = False  # `run` answered without the work having ended

    def may_change(self) -> bool:
        return not self._reads and self._refused is None

    def left(self) -> float:
        """Seconds until the call is answered."""
        return max(0.0, self._ends - time.monotonic())

    async def _look(self) -> bool:
        try:
            return self._gone is not None and bool(await self._gone())
        except Exception:  # the connection cannot be asked: the time limit still holds
            log.exception("cannot tell whether the caller is still connected")
            self._gone = None
            return False

    def _refuse(self, error: Callable[[], MediaMCPError]) -> None:
        """No effect on work that was accepted before."""
        with self._mutex:
            if not self.accepted and self._refused is None:
                self._refused = error

    def _accept(self, job_id: str) -> None:
        if not self.left():
            self._refuse(self._late)
        with self._mutex:
            if self._refused is not None:
                raise Stopped if self.left_work else self._refused()
            self.accepted, self.job_id = True, job_id

    def commit(self, job_id: str) -> None:
        """In a worker thread: the work changes something from here on."""
        if self._gone is not None:
            try:
                gone = anyio.from_thread.run(self._look)
            except concurrent.futures.CancelledError:  # the call is being cancelled
                gone = True
            if gone:
                self._refuse(_gone_error)
        self._accept(job_id)

    async def commit_here(self, job_id: str) -> None:
        """`commit` in a coroutine."""
        if await self._look():
            self._refuse(_gone_error)
        self._accept(job_id)

    def read(self, what: Callable[[float], Any], limit: float) -> Any:
        """In a worker thread: `what(seconds)`, a long read that ends itself after `seconds`: `limit`, or what the call has left
        (and a moment, so that it is the call that says it is late)."""
        try:
            return what(min(limit, self.left() + 1.0))
        except MediaMCPError:
            if self.left_work and not self.accepted:
                raise Stopped from None
            raise

    async def run(self, work: Coroutine[Any, Any, Any]) -> Any:
        scope = anyio.CancelScope()

        async def attempt() -> Any:
            with scope:
                return await work

        task = asyncio.get_running_loop().create_task(attempt())
        _works[task] = self
        task.add_done_callback(self._ended)
        try:
            while True:
                watched = self._gone is not None and not self.accepted
                await asyncio.wait({task}, timeout=min(CALLER_POLL, self.left()) if watched else self.left())
                if task.done():
                    return task.result()
                if self.accepted:
                    if not self.left():
                        return self._still_running()
                elif await self._look():
                    self._refuse(_gone_error)
                elif not self.left():
                    self._refuse(self._late)
                if self._refused is not None:
                    self.left_work = True
                    scope.cancel()
                    await asyncio.wait({task}, timeout=SETTLE)
                    raise self._refused()
        finally:
            if not task.done():
                self.left_work = True
                self._refuse(_gone_error)  # the request itself was cancelled
                if self._refused is not None:
                    scope.cancel()
                elif self.job_id:
                    _left[self.call_id] = {"job_id": self.job_id, "call_id": self.call_id, "tool": self.tool, "state": "running",
                                           "since": self.since}

    def _ended(self, task: asyncio.Task[Any]) -> None:
        del _works[task]
        error = None if task.cancelled() else task.exception()
        if not self.accepted:
            return
        if error is None:
            _left.pop(self.call_id, None)
        elif self.left_work:
            log.error("job %s: %s was answered as still running and failed", self.job_id or "-", self.tool, exc_info=error)
            if self.call_id in _left:
                _left[self.call_id].update(state="failed", error=_why(error))
                failed = [i for i, c in _left.items() if c["state"] == "failed"]
                for call_id in failed[:max(0, len(failed) - MAX_FAILED)]:
                    del _left[call_id]

    def _still_running(self) -> dict[str, Any]:
        out = {
            "status": "accepted",
            "still_running": True,
            "message": "accepted, but not finished within the time one call may take (the NAS or another service is slow, or other "
                       "calls came first). It goes on in the background; this is no error and nothing was cancelled",
        }
        if not self.job_id:
            return {**out, "next": "do not call this again right away; look in a minute whether it took effect"}
        return {"job_id": self.job_id, "call_id": self.call_id, **out,
                "next": "do not call this again for the same thing now. Tell the user it is still running and look at "
                        "media_job_status(job_id) in a few minutes. Find this call in `calls` there by its call_id: running = it is "
                        "still being carried out, whatever `status` says, so do not repeat it; failed = `error` says why and "
                        "whether anything was done. Not in `calls` = it has ended and `status` says how. A job that is not known "
                        "there was never started"}


async def finish(timeout: float) -> None:
    """At shutdown: give what tool calls have begun (files being moved) this long to end."""
    loop = asyncio.get_running_loop()
    works = [t for t in _works if t.get_loop() is loop]
    if works:
        await asyncio.wait(works, timeout=timeout)
