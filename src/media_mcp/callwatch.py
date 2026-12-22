"""One tool call: is its caller still there (M-1025), and is there still time to answer it (M-1026)?

Callers give a call up after 120 s. What a call does before it changes anything -- waiting for its turn behind other calls,
reading a share or the games on the NAS, asking OpenList, waiting for the NAS pool lock -- therefore shares one time limit.
When it is over the call is refused, whichever step it is in, and nothing was changed. What has begun to change something is
never stopped from here.
"""

from __future__ import annotations

import concurrent.futures
import logging
import threading
import time
from typing import Any, Awaitable, Callable

import anyio
import anyio.from_thread

from .errors import CallerGoneError, CallTimeError, MediaMCPError

log = logging.getLogger("media_mcp.callwatch")

CALL_LIMIT = 115.0  # seconds from the start of a call to the moment it is accepted
CALLER_POLL = 1.0  # seconds between two looks whether the caller is still there


class CallerWatch:
    """Stops the work of a tool call once its caller hung up or its time is over, up to the moment the work is accepted.

    `run(work)` then cancels `work` and raises CallerGoneError / CallTimeError. Work that changes something calls `commit()`
    right before it does: a last look at the connection and the clock, then either one of these errors or the work is
    accepted and never stopped from here any more. So a job is made, or a file moved, only for a caller seen connected just
    before and in time, and what was begun is never abandoned.

    A worker thread cannot be stopped. Threads that only read, or that call `commit()` before they write, are started with
    `abandon_on_cancel=True`: the call is answered without them, and a late `commit()` in one of them is refused.
    `gone` None = the connection cannot be asked. `limit` counts from here (default CALL_LIMIT)."""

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

    async def run(self, work: Awaitable[Any]) -> Any:
        result, error = None, None

        async def watch() -> None:
            while not self._accepted:
                why = "gone" if await self._look() else "" if self.left() else "late"
                if why:
                    if self._lose(why):
                        group.cancel_scope.cancel()
                    return
                await anyio.sleep(min(CALLER_POLL, self.left()))

        async with anyio.create_task_group() as group:
            group.start_soon(watch)
            try:
                result = await work
            except anyio.get_cancelled_exc_class():
                raise
            except BaseException as exc:  # raised below as it is, not wrapped into the group's ExceptionGroup
                error = exc
            group.cancel_scope.cancel()
        if self._lost:
            raise self._error()
        if error is not None:
            raise error
        return result
