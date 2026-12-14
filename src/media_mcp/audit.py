"""Append-only audit trail (M-864): who did what, from which source, to which path.

One JSON object per line in `<state_dir>/audit.jsonl`, mirrored to the log (logger `media_mcp.audit`)
so `kubectl logs` shows it too. Never contains credentials: sources are stored redacted
(see pipeline.redact_source). A failing audit write is logged, it does not break the request --
the job record itself also carries caller, source and paths.
"""

from __future__ import annotations

import json
import logging
import os
import threading
from datetime import datetime, timezone
from typing import Any

log = logging.getLogger("media_mcp.audit")


class AuditLog:
    def __init__(self, state_dir: str) -> None:
        self._path = os.path.join(state_dir, "audit.jsonl")
        self._lock = threading.Lock()

    @property
    def path(self) -> str:
        return self._path

    def write(self, **fields: Any) -> dict[str, Any]:
        record = {"at": datetime.now(timezone.utc).isoformat(timespec="seconds"), **fields}
        line = json.dumps(record, ensure_ascii=False, sort_keys=True, default=str)
        log.info("audit %s", line)
        try:
            with self._lock:
                os.makedirs(os.path.dirname(self._path), exist_ok=True)
                with open(self._path, "a", encoding="utf-8") as f:
                    f.write(line + "\n")
        except OSError as exc:
            log.warning("audit write to %s failed (%s)", self._path, type(exc).__name__)
        return record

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
