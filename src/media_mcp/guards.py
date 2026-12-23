"""Guard rails shared by downloads and Quark transfers (M-917, S12; Owner decisions 2026-12-15).

- `executable_files`: executables are refused outright (`exe bat cmd scr lnk msi apk js vbs ps1 sh`),
  wherever they sit in a torrent's or a Quark share's file list.
- `DailyQuota`: at most `daily_job_limit` (default 10) downloads / transfers per caller `sub` per Asia/Shanghai
  calendar day. Counted from the job records (every job the caller started that day counts, whatever
  became of it), so a restart does not reset it. Callers run the authoritative check under the NAS
  pool lock right before the job record is written, so concurrent calls cannot both take the last slot.
- `size_notice`: no confirmation for big downloads any more (Owner: 「50GiB规则可以移除，最多提醒一下」),
  only the size in the result and a reminder to tell the user.
- `live_duplicate`: the same torrent (info_hash) / the same Quark share files in a job that did not fail
  or get cancelled (in progress or done), whichever entry point started it (link or search candidate).
  Every download / transfer runs it under the NAS pool lock together with the job creation, before
  anything is written to the drive or the NAS (review R1 / R2 / R3).
- `torrent_info_hash`: the info hash of .torrent bytes (SHA-1 of the bencoded `info` value), to check a
  fetched torrent against the search candidate before anything is added to aria2.
"""

from __future__ import annotations

import hashlib
import posixpath
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterable

from .config import GiB
from .errors import MediaMCPError, QuotaError
from .jobs import ACTIVE_STATUSES, JobStore, cleaned_files

# jobs that hold their source: in progress, or done (finished successfully); failed / cancelled may be retried
HOLDING_STATUSES = ACTIVE_STATUSES + ("done",)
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


def live_duplicate(jobs: JobStore, *, info_hash: str = "", share: tuple[str, str] | None = None,
                   share_fids: Iterable[str] | None = None) -> dict[str, Any] | None:
    """A job that did not fail or get cancelled (in progress or done) and holds the same torrent or some
    of the same Quark share files.

    Torrent identity = info hash: the job's `info_hash` (recorded for every magnet / .torrent download),
    its candidate's, or the btih of a magnet source (jobs from before `info_hash` was recorded).
    Quark: `share` = (pwd_id, pdir_fid) of the link. With `share_fids` (the share file ids the new job
    would save; the check under the pool lock) any common file with a job of the same share is a
    duplicate, so a folder and its sub-folder (A, then A/B) collide while two sibling folders do not; a
    job of that share without recorded file ids (older records) counts as overlapping. Without
    `share_fids` (the early check, before the share is listed) only overlaps that need no listing are
    found: the same folder, or the whole share (`pdir_fid` "0") against any folder of it. `share` stands for
    everything in that folder; a job that saved only a part of the share (`quark.select`, M-1025) does not
    count against another folder of it here, only by its file ids."""
    info_hash = (info_hash or "").lower()
    if not info_hash and not share:
        return None
    wanted = {str(f) for f in share_fids} if share_fids is not None else None
    for job in jobs.all(HOLDING_STATUSES):
        if info_hash:
            known = {str(job.get("info_hash") or "").lower(), str((job.get("candidate") or {}).get("info_hash") or "").lower()}
            if info_hash in known or f"urn:btih:{info_hash}" in str(job.get("source") or "").lower():
                return job
        if share and job.get("backend") == "quark":
            q = job.get("quark") or {}
            if q.get("pwd_id") != share[0]:
                continue
            held = job.get("share_fids")
            if wanted is not None:
                if held is None or wanted & {str(f) for f in held}:
                    return job
            else:
                pdir = str(q.get("pdir_fid") or "0")
                if share[1] in (pdir, "0") or (pdir == "0" and not q.get("select")):
                    return job
    return None


def duplicate_refusal(job: dict[str, Any], what: str) -> str:
    left = len((job.get("partial") or {}).get("left") or [])
    if left:  # M-1029: the rest of it is on the NAS already, not in the library
        return (f"重复：这个{what}已经由任务 {job['id']}（{job.get('status')}）下载 / 转存过，不再下载 / 转存第二份；还有 {left} 个文件"
                f"留在它的暂存目录里（media_job_status 的 partial.left），可以用 media_organize 接着整理")
    if job.get("status") == "done":
        cleaned = len(cleaned_files(job))  # M-1047: these are not in the library
        return (f"重复：这个{what}已经由任务 {job['id']} 下载 / 转存完成（done），不再下载 / 转存第二份；"
                f"文件在库里找（storage_list / media_job_status）"
                + (f"；没入库的 {cleaned} 个文件后来清理掉了（staging_cleanup），用户又想要的话请换一个来源" if cleaned else ""))
    return f"重复：这个{what}已经在任务 {job['id']}（{job.get('status')}）里，不再下载 / 转存第二份"


def _bskip(data: bytes, i: int, depth: int = 0) -> int:
    """Index just past the bencoded value starting at `i`."""
    if depth > 64:
        raise ValueError("nested too deep")
    c = data[i:i + 1]
    if c == b"i":
        return data.index(b"e", i) + 1
    if c in (b"l", b"d"):
        i += 1
        while data[i:i + 1] != b"e":
            if i >= len(data):
                raise ValueError("truncated")
            i = _bskip(data, i, depth + 1)
        return i + 1
    if c.isdigit():
        colon = data.index(b":", i)
        end = colon + 1 + int(data[i:colon])
        if end > len(data):
            raise ValueError("truncated string")
        return end
    raise ValueError(f"unexpected byte at {i}")


def torrent_info_hash(data: bytes) -> str:
    """40-hex info hash of a .torrent file. Raises MediaMCPError when it is not a valid torrent."""
    try:
        if data[:1] != b"d":
            raise ValueError("not a dict")
        i = 1
        while data[i:i + 1] != b"e":
            if i >= len(data) or not data[i:i + 1].isdigit():
                raise ValueError("bad key")
            key_end = _bskip(data, i)
            key = data[data.index(b":", i) + 1:key_end]
            end = _bskip(data, key_end)
            if key == b"info":
                return hashlib.sha1(data[key_end:end]).hexdigest()
            i = end
    except (ValueError, IndexError) as exc:
        raise MediaMCPError(f"the .torrent file is not valid ({exc})") from exc
    raise MediaMCPError("the .torrent file has no info dictionary")


def executable_refusal(paths: list[str], what: str) -> str:
    shown = "、".join(paths[:5]) + (f" 等 {len(paths)} 个" if len(paths) > 5 else "")
    return f"拒绝：{what}里有可执行文件（{shown}），可执行文件一律不下载 / 不转存"


# M-991: model-facing text (server instructions, tool descriptions) mentions the daily limit only up to
# this value. Above it the limit is effectively off (M-986 set 1000000 in production) and a sentence such
# as "at most 1000000 per day" would only be noise - or, if it stayed hard-coded, make an agent stop early.
DAILY_LIMIT_NOTICE_MAX = 100


def daily_limit_sentence(limit: int) -> str:
    """The sentence the tool descriptions carry about the daily limit ('' when the limit is effectively off).

    Starts with a space so it can follow the previous sentence directly. The server still enforces the
    limit whatever this says (DailyQuota)."""
    if int(limit) > DAILY_LIMIT_NOTICE_MAX:
        return ""
    return f" At most {int(limit)} downloads / transfers per person per day (Asia/Shanghai)."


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
