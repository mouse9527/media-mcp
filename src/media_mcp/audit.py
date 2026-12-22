"""Append-only audit trail (M-864): who did what, from which source, to which path.

One JSON object per line in `<state_dir>/audit.jsonl`, mirrored to the log (logger `media_mcp.audit`)
so `kubectl logs` shows it too. Never contains credentials: sources are stored redacted
(see pipeline.redact_source). A failing audit write is logged, it does not break the request --
the job record itself also carries caller, source and paths. `record` is for an entry somebody makes up for later when it
could not be written: it says whether the line is in the file.

The file is on the NAS and `write` is called from the event loop, so it only hands the line over: one thread per log writes
the lines in their order and ends when there are none left. When the NAS hangs nobody waits, neither a refusal that has to be
in time (callwatch.py) nor another request. At most MAX_WAITING lines wait; what comes on top is in the log only, and the file
says later how many are missing. `record` does wait, and is for worker threads.
"""

from __future__ import annotations

import json
import logging
import os
import threading
from collections import deque
from datetime import datetime, timezone
from typing import Any

log = logging.getLogger("media_mcp.audit")

MAX_WAITING = 1000
_busy: set["AuditLog"] = set()  # logs with a running writer


def flush_all(timeout: float = 5.0) -> bool:
    """Wait until every line handed over so far is written (tests)."""
    return all([a.flush(timeout) for a in list(_busy)])


def _line(fields: dict[str, Any]) -> tuple[dict[str, Any], str]:
    record = {"at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **fields}
    line = json.dumps(record, ensure_ascii=False, sort_keys=True, default=str)
    log.info("audit %s", line)
    return record, line


class AuditLog:
    def __init__(self, state_dir: str) -> None:
        self._path = os.path.join(state_dir, "audit.jsonl")
        self._lock = threading.Lock()  # the file: held while a line is written, however long that takes
        self._state = threading.Condition()  # the lines that wait: only ever held for a moment
        self._waiting: deque[str] = deque()
        self._writer: threading.Thread | None = None
        self._dropped = 0

    @property
    def path(self) -> str:
        return self._path

    def write(self, **fields: Any) -> dict[str, Any]:
        record, line = _line(fields)
        with self._state:
            if len(self._waiting) >= MAX_WAITING:
                self._dropped += 1
                log.warning("the audit file %s cannot be written; this line is in the log only", self._path)
                return record
            self._waiting.append(line)
            if self._writer is None:
                self._writer = threading.Thread(target=self._write_waiting, name="media-mcp-audit", daemon=True)
                _busy.add(self)
                try:
                    self._writer.start()
                except RuntimeError:  # no thread to be had: the next line tries again
                    self._writer = None
                    log.warning("no thread to write the audit file; the line waits")
        return record

    def record(self, **fields: Any) -> bool:
        """Like `write`, but waits, and is True only once the line is on disk (M-1024 review R9)."""
        return self._put(_line(fields)[1], sync=True)

    def flush(self, timeout: float) -> bool:
        """Wait until the lines handed over are written, at most `timeout` seconds."""
        with self._state:
            return self._state.wait_for(lambda: self._writer is None, timeout)

    def _write_waiting(self) -> None:
        while True:
            with self._state:
                if not self._waiting and self._dropped:
                    self._waiting.append(_line({"event": "audit_lines_missing", "count": self._dropped})[1])
                    self._dropped = 0
                if not self._waiting:
                    self._writer = None
                    _busy.discard(self)
                    self._state.notify_all()
                    return
                line = self._waiting[0]
            try:
                self._put(line)
            except Exception:
                log.exception("audit write to %s failed", self._path)
            with self._state:
                self._waiting.popleft()

    def _put(self, line: str, *, sync: bool = False) -> bool:
        try:
            with self._lock:
                os.makedirs(os.path.dirname(self._path), exist_ok=True)
                with open(self._path, "ab+") as f:
                    torn = b""
                    if f.seek(0, os.SEEK_END):  # a write that failed half way left no line end: do not continue its line
                        f.seek(-1, os.SEEK_END)
                        torn = b"" if f.read(1) == b"\n" else b"\n"
                    f.write(torn + line.encode("utf-8") + b"\n")
                    if sync:
                        f.flush()
                        os.fsync(f.fileno())
        except OSError as exc:
            log.warning("audit write to %s failed (%s)", self._path, type(exc).__name__)
            return False
        return True

    def tail(self, limit: int = 50) -> list[dict[str, Any]]:
        try:
            with open(self._path, encoding="utf-8") as f:
                lines = f.readlines()[-max(1, min(int(limit), 1000)) :]
        except FileNotFoundError:
            return []
        out = []
        for line in lines:
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        return out
