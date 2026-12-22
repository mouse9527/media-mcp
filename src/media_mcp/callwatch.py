"""One tool call: is its caller still there (M-1025), and is there still time to answer it (M-1026)?

Callers give a call up after 120 s. What a call does before it changes anything -- waiting for its turn behind other calls,
reading a share or the games on the NAS, asking OpenList, waiting for the NAS pool lock -- therefore shares one time limit.
When it is over the call is refused, whichever step it is in, and nothing was changed. What has begun to change something is
never stopped from here.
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
CALLER_POLL = 1.0  # seconds between two looks whether the caller is still there
SETTLE = 0.1  # seconds for stopped work to end before the call is answered; only a thread it waits for takes longer


_unwatched: set[asyncio.Task[Any]] = set()  # keeps the work of calls alive that were answered without it


class CallerWatch:
    """Answers a tool call without its work once the caller hung up or the time is over, up to the moment the work is
    accepted.

    `run(work)` carries `work` out in a task of its own and waits for it. When the caller is gone or the time is over it
    raises CallerGoneError / CallTimeError: the work is cancelled, and not waited for longer than a moment (SETTLE), since a worker thread it waits
    for (a slow NAS) cannot be stopped. It ends when that thread returns and holds its locks until then. Work that changes
    something calls `commit()` right before it does: a last look at the connection and the clock, then either one of these
    errors or the work is accepted. So a job is made, or a file moved, only for a caller seen connected just before and in
    time, however late a thread gets there.

    Accepted work is never stopped from here, neither by the time nor by the caller or the server cancelling the request: it
    goes on to its end without anybody waiting. Whatever belongs to it (writing the job and starting it) has to be in one `work`.
    `gone` None = the connection cannot be asked. `limit` counts from here (default CALL_LIMIT). `run` may be used several
    times, one after the other: the time goes on, and there is one `commit()` for all."""

    def __init__(self, gone: Callable[[], Awaitable[bool]] | None = None, limit: float | None = None) -> None:
        self._gone = gone
        self._limit = CALL_LIMIT if limit is None else limit
        self._until = time.monotonic() + self._limit
        self._mutex = threading.Lock()  # commit() may run in a worker thread
        self._lost = ""  # why the work must not go on: "gone" or "late"
        self._accepted = False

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

    def commit(self) -> None:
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
                    await asyncio.wait({task})
                    break
                why = "gone" if await self._look() else "" if self.left() else "late"
                if why and self._lose(why):
                    break
                await asyncio.wait({task}, timeout=min(CALLER_POLL, self.left()))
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
        return task.result()
