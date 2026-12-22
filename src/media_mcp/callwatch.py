"""One tool call: is its caller still there (M-1025), and is there still time to answer it (M-1026)?

Callers give a call up after 120 s. What a call does before it changes anything -- waiting for its turn behind other calls,
reading a share or the games on the NAS, asking OpenList, waiting for the NAS pool lock -- therefore shares one time limit.
When it is over the call is refused, whichever step it is in, and nothing was changed. What has begun to change something is
never stopped from here; when it is not finished in time either, the answer is that it was accepted, with its job id.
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

CALL_LIMIT = 115.0  # seconds from the start of a call to the moment it is accepted
ANSWER_LIMIT = 117.0  # seconds from the start of a call to its answer, when accepted work is still going on
CALLER_POLL = 1.0  # seconds between two looks whether the caller is still there
SETTLE = 0.1  # seconds for stopped work to end before the call is answered; only a thread it waits for takes longer


class StillRunning(Exception):
    """The work was accepted and goes on, but its result does not come in time for this call. Not an error: `answer` is what
    the caller gets instead of the result."""

    def __init__(self, job_id: str) -> None:
        super().__init__(f"job {job_id} was accepted and is still being worked on")
        self.answer = {
            "job_id": job_id,
            "status": "accepted",
            "still_running": True,
            "message": "accepted and being carried out; the NAS is slow, so the result is not there yet. This is no error and "
                       "nothing was cancelled",
            "next": "tell the user it was accepted and is still running, and do not call this again for the same thing. Look at "
                    "media_job_status(job_id) in a few minutes: it shows the result, or why it failed (error, or the last "
                    "event's note). If the job is not known there or nothing has changed after about 10 minutes, tell the user",
        }


_unwatched: set[asyncio.Task[Any]] = set()  # keeps the work of calls alive that were answered without it


class CallerWatch:
    """Answers a tool call without its work once the caller hung up or the time is over, up to the moment the work is
    accepted.

    `run(work)` carries `work` out in a task of its own and waits for it. When the caller is gone or the time is over it
    raises CallerGoneError / CallTimeError: the work is cancelled, and not waited for longer than a moment (SETTLE), since a
    worker thread it waits for (a slow NAS) cannot be stopped. It ends when that thread returns and holds its locks until then. Work that changes
    something calls `commit()` right before it does: a last look at the connection and the clock, then either one of these
    errors or the work is accepted. So a job is made, or a file moved, only for a caller seen connected just before and in
    time, however late a thread gets there.

    Accepted work is never stopped from here, neither by the time nor by the caller or the server cancelling the request: it
    goes on to its end without anybody waiting. When its result is not there after ANSWER_LIMIT, `run` raises StillRunning with
    the job id given to `commit`.
    Whatever belongs to it (writing the job and starting it) has to be in one `work`.
    `gone` None = the connection cannot be asked. `limit` counts from here (default CALL_LIMIT). `run` may be used several
    times, one after the other: the time goes on, and there is one `commit()` for all."""

    def __init__(self, gone: Callable[[], Awaitable[bool]] | None = None, limit: float | None = None) -> None:
        self._gone = gone
        self._limit = CALL_LIMIT if limit is None else limit
        began = time.monotonic()
        self._until = began + self._limit
        self._answer_until = began + ANSWER_LIMIT
        self._mutex = threading.Lock()  # commit() may run in a worker thread
        self._lost = ""  # why the work must not go on: "gone" or "late"
        self._accepted = False
        self._job_id = ""

    def left(self) -> float:
        """Seconds until the call has to be accepted."""
        return max(0.0, self._until - time.monotonic())

    async def _look(self) -> bool:
        try:
            return self._gone is not None and bool(await self._gone())
        except Exception:  # the connection cannot be asked: the time limit still holds
            log.exception("cannot tell whether the caller is still connected")
            self._gone = None
            return False

    def _lose(self, why: str) -> bool:
        """The work must not go on; False when it was accepted before that."""
        with self._mutex:
            if not self._accepted:
                self._lost = self._lost or why
            return bool(self._lost)

    def _error(self) -> MediaMCPError:
        if self._lost == "gone":
            return CallerGoneError("the caller closed the connection; stopped, nothing was saved")
        return CallTimeError(
            f"this took longer than the {self._limit:g} s one call may take (the NAS, Quark or OpenList is slow, or other calls "
            "came first); stopped, nothing was started, saved or moved. Try again in a few minutes, one call at a time")

    def commit(self, job_id: str) -> None:
        """The work changes something from here on; `job_id` = where its result will be."""
        if self._gone is not None:
            try:
                gone = anyio.from_thread.run(self._look)
            except concurrent.futures.CancelledError:  # the call is being cancelled
                gone = True
            if gone:
                self._lose("gone")
        if not self.left():
            self._lose("late")
        with self._mutex:
            if self._lost:
                raise self._error()
            self._job_id = job_id
            self._accepted = True

    async def run(self, work: Coroutine[Any, Any, Any]) -> Any:
        scope = anyio.CancelScope()
        waited_for = True

        async def attempt() -> Any:
            with scope:
                return await work

        def ended(task: asyncio.Task[Any]) -> None:
            _unwatched.discard(task)
            error = None if task.cancelled() else task.exception()
            if error is not None and not waited_for and self._accepted:
                log.error("work that was accepted failed after its caller had left", exc_info=error)

        task = asyncio.get_running_loop().create_task(attempt())
        _unwatched.add(task)
        task.add_done_callback(ended)
        try:
            while not task.done():
                if self._accepted:
                    await asyncio.wait({task}, timeout=max(0.0, self._answer_until - time.monotonic()))
                    break
                why = "gone" if await self._look() else "" if self.left() else "late"
                if why and self._lose(why):
                    break
                # it may be accepted while this waits: wake up in time for the answer, too
                answer = max(0.01, self._answer_until - time.monotonic())
                await asyncio.wait({task}, timeout=min(CALLER_POLL, self.left(), answer))
        except BaseException:  # the request itself is cancelled
            waited_for = False
            if self._lose("gone"):
                scope.cancel()
            raise
        if self._lost:
            waited_for = False
            scope.cancel()
            await asyncio.wait({task}, timeout=SETTLE)
            raise self._error()
        if not task.done():
            waited_for = False
            raise StillRunning(self._job_id)
        return task.result()
