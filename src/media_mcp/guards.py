"""Guard rails shared by downloads and Quark transfers (M-917, S12; Owner decisions 2026-12-15).

- `executable_files`: executables are refused outright (`exe bat cmd scr lnk msi apk js vbs ps1 sh`),
  wherever they sit in a torrent's or a Quark share's file list.
- `DailyQuota`: at most `daily_job_limit` (10) downloads / transfers per caller `sub` per Asia/Shanghai
  calendar day. Counted from the job records (every job the caller started that day counts, whatever
  became of it), so a restart does not reset it. Callers run the authoritative check under the NAS
  pool lock right before the job record is written, so concurrent calls cannot both take the last slot.
- `size_notice`: no confirmation for big downloads any more (Owner: 「50GiB规则可以移除，最多提醒一下」),
  only the size in the result and a reminder to tell the user.
"""

from __future__ import annotations

import posixpath
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterable

from .config import GiB
from .errors import QuotaError
from .jobs import JobStore
from .release import EXECUTABLE_EXTENSIONS
from .storage import human_bytes

# Asia/Shanghai has had no daylight saving time since 1991; a fixed offset needs no tzdata in the image.
SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")
_EXEC = frozenset(EXECUTABLE_EXTENSIONS)


def executable_files(paths: Iterable[str]) -> list[str]:
    """The paths whose extension is one of the refused executable types (case-insensitive)."""
    out = []
    for p in paths:
        ext = posixpath.splitext(str(p or "").rstrip("/ "))[1].lower().lstrip(".")
        if ext in _EXEC:
            out.append(str(p))
    return out


def executable_refusal(paths: list[str], what: str) -> str:
    shown = "、".join(paths[:5]) + (f" 等 {len(paths)} 个" if len(paths) > 5 else "")
    return f"拒绝：{what}里有可执行文件（{shown}），可执行文件一律不下载 / 不转存"


def size_notice(size_bytes: int | None, *, estimated: bool = False) -> str:
    """What the agent should tell the user when the download / transfer starts."""
    if not size_bytes:
        return "体积还不知道（等种子元数据到了，media_job_status 里会有），知道后告诉用户大概多大"
    size = f"约 {size_bytes / GiB:.1f} GiB" if size_bytes >= GiB else f"约 {human_bytes(size_bytes)}"
    basis = "（按搜索结果估计，以种子元数据为准）" if estimated else ""
    return f"{size}{basis}；开始时告诉用户大概多大，不需要用户确认"


def shanghai_day(iso: str) -> str:
    """Asia/Shanghai calendar date (YYYY-MM-DD) of an ISO timestamp; '' if it cannot be read."""
    try:
        dt = datetime.fromisoformat(str(iso or "").replace("Z", "+00:00"))
    except ValueError:
        return ""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(SHANGHAI).date().isoformat()


class DailyQuota:
    def __init__(self, jobs: JobStore, limit: int, *, clock: Callable[[], datetime] | None = None) -> None:
        self._jobs = jobs
        self.limit = int(limit)
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def today(self) -> str:
        return self._clock().astimezone(SHANGHAI).date().isoformat()

    def used(self, sub: str) -> int:
        today = self.today()
        return sum(
            1 for j in self._jobs.all() if j.get("caller", "") == sub and shanghai_day(j.get("created_at", "")) == today
        )

    def status(self, sub: str) -> dict[str, Any]:
        used = self.used(sub)
        return {"day": self.today(), "used": used, "limit": self.limit, "remaining": max(0, self.limit - used)}

    def check(self, sub: str) -> dict[str, Any]:
        """Raises QuotaError when `sub` already started `limit` jobs today (Asia/Shanghai)."""
        st = self.status(sub)
        if st["used"] >= self.limit:
            raise QuotaError(
                f"拒绝：每人每天最多 {self.limit} 个下载 / 转存（按 Asia/Shanghai 自然日计），今天（{st['day']}）"
                f"已经有 {st['used']} 个；明天 0 点以后再试"
            )
        return st
