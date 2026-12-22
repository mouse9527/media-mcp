"""Append-only audit trail (M-864): who did what, from which source, to which path.

One JSON object per line in `<state_dir>/audit.jsonl`, mirrored to the log (logger `media_mcp.audit`)
so `kubectl logs` shows it too. Never contains credentials: sources are stored redacted
(see pipeline.redact_source). A failing audit write is logged, it does not break the request --
the job record itself also carries caller, source and paths. `record` is for an entry somebody makes up for later when it
could not be written: it says whether the line is in the file.

The file is on the NAS and `write` is called from the event loop: the line is written in a thread of its own, and when the NAS
hangs, nobody waits for it longer than WRITE_WAIT -- neither the call, which may be a refusal that has to be in time
(callwatch.py), nor every other request. The line is still written once the NAS answers.
"""

from __future__ import annotations

import json
import logging
import os
import threading
from datetime import datetime, timezone
from typing import Any

log = logging.getLogger("media_mcp.audit")

WRITE_WAIT = 1.0  # seconds


class AuditLog:
    def __init__(self, state_dir: str) -> None:
        self._path = os.path.join(state_dir, "audit.jsonl")
        self._lock = threading.Lock()

    @property
    def path(self) -> str:
        return self._path

    def write(self, **fields: Any) -> dict[str, Any]:
        record = {"at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **fields}
        writer = threading.Thread(target=self._append, args=(record,), name="media-mcp-audit", daemon=True)
        writer.start()
        writer.join(WRITE_WAIT)
        if writer.is_alive():
            log.warning("audit write to %s takes long; going on without waiting for it", self._path)
        return record

    def record(self, **fields: Any) -> bool:
        """Like `write`, but True only once the line is on disk (M-1024 review R9)."""
        return self._append({"at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **fields}, sync=True)

    def _append(self, record: dict[str, Any], *, sync: bool = False) -> bool:
        line = json.dumps(record, ensure_ascii=False, sort_keys=True, default=str)
        log.info("audit %s", line)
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
