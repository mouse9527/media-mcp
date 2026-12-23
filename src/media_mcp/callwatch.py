"""One tool call: is its caller still there (M-1025), and is there still time to answer it (M-1035)?

Callers give a call up after 120 s. So every tool call is answered after CALL_LIMIT at the latest, whatever it waits for by
then: its turn behind other calls, a lock, the NAS, Quark, OpenList. There are two answers when the work is not finished:

- refused: nothing was started, saved or moved, and nothing will be. For work that has not begun to change anything;
- still running: it was accepted and goes on without anybody waiting, `media_job_status` shows how it ends. For work that
  has begun to change something: that is never stopped from here.

`CallerWatch.commit` is the line between the two. The time is kept in one place, `CallerWatch.run` around the whole tool
(server.py); the work itself only says when it begins to change something.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import threading
import time
from typing import Any, Awaitable, Callable, Coroutine

import anyio
import anyio.from_thread

from .errors import CallerGoneError, CallTimeError, MediaMCPError

log = logging.getLogger("media_mcp.callwatch")

CALL_LIMIT = 115.0  # seconds from the start of a call to its answer
CALLER_POLL = 1.0  # seconds between two looks whether the caller is still there
SETTLE = 0.2  # seconds for stopped work to end before the call is answered; only a thread it waits for takes longer

_works: set[asyncio.Task[Any]] = set()  # what tool calls are doing, also when they were answered without it


class Stopped(Exception):
    """Ends work whose call was already answered as refused. Not a MediaMCPError: there is nobody to tell and the refusal is in
    the audit log."""


def _gone_error() -> MediaMCPError:
    return CallerGoneError("the caller closed the connection; stopped, nothing was saved")


def _late_error() -> MediaMCPError:
    return CallTimeError(
        f"this took longer than the {CALL_LIMIT:g} s one call may take (the NAS, Quark or OpenList is slow, or other calls came "
        "first). It was stopped: nothing was started, saved or moved. Try again in a few minutes, one call after the other")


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
    it does), it is never refused. `job_id`: where its result will be, else given to `commit`."""

    def __init__(self, gone: Callable[[], Awaitable[bool]] | None = None, *, accepted: bool = False, job_id: str = "") -> None:
        self._gone = gone
        self._ends = time.monotonic() + CALL_LIMIT
        self._mutex = threading.Lock()  # commit() runs in a worker thread
        self._refused: Callable[[], MediaMCPError] | None = None
        self._job_id = job_id
        self.accepted = accepted
        self.left_work = False  # `run` answered without the work having ended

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
            self._refuse(_late_error)
        with self._mutex:
            if self._refused is not None:
                raise Stopped if self.left_work else self._refused()
            self.accepted, self._job_id = True, job_id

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
        _works.add(task)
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
                    self._refuse(_late_error)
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

    def _ended(self, task: asyncio.Task[Any]) -> None:
        _works.discard(task)
        error = None if task.cancelled() else task.exception()
        if error is not None and self.left_work and self.accepted:
            log.error("job %s: a call that was answered as still running failed", self._job_id or "-", exc_info=error)

    def _still_running(self) -> dict[str, Any]:
        out = {
            "status": "accepted",
            "still_running": True,
            "message": "accepted, but not finished within the time one call may take (the NAS or another service is slow, or other "
                       "calls came first). It goes on in the background; this is no error and nothing was cancelled",
        }
        if not self._job_id:
            return {**out, "next": "do not call this again right away; look in a minute whether it took effect"}
        return {"job_id": self._job_id, **out,
                "next": "do not call this again for the same thing now. Tell the user it is still running and look at "
                        "media_job_status(job_id) in a few minutes: it shows how it ended. organizing = files are still being "
                        "moved; failed, or the same status as before = it was not carried out, `error` or the note of the last "
                        "event says why (if they do not, call this again to see the reason); a job that is not known there was "
                        "never started"}


async def finish(timeout: float) -> None:
    """At shutdown: give what tool calls have begun (files being moved) this long to end."""
    loop = asyncio.get_running_loop()
    works = [t for t in _works if t.get_loop() is loop]
    if works:
        await asyncio.wait(works, timeout=timeout)
