"""Search candidate -> download / Quark transfer (M-917, S12).

Connects `media_search` candidates (search.py, kept server side under `candidate_id`) to the existing
download pipeline (M-864) and the Quark transfer (M-865). Rules (Owner decisions 2026-12-15, M-904):

- Switches first: with the M-864 download switch / M-865 Quark switch off, searching still works but
  downloads / transfers answer 「未启用」, before anything is fetched.
- A candidate belongs to the caller whose search produced it, and expires with the store's TTL.
- Automatic start (the user did not pick it, `user_confirmed=false`) only when the search found exactly
  one high candidate after merging, and it is this one. Several qualified candidates -> the user picks
  (the recommendation is the highest resolution one, but the user still chooses). Quark additionally:
  `quark_share_info(candidate_id)` must have previewed the share (no executables) before an automatic save.
- BT: media-mcp gets the magnet / .torrent itself through Prowlarr (a magnet from any merged listing
  first, else Prowlarr's download endpoint) -- Prowlarr's internal download URL never goes through
  media_download's public-host check, which would refuse it. Then the normal pipeline runs: capacity,
  duplicate checks, staging, organize.
- Refused: executables (torrent file list after metadata, Quark share file list), more than
  `daily_job_limit` jobs per caller per Asia/Shanghai day, the same torrent / share already in a job
  that did not fail or get cancelled.
- No size confirmation (Owner: 「50GiB规则可以移除，最多提醒一下」): the result carries the size and a
  reminder for the agent to tell the user roughly how big it is.
- Audit: every attempt records caller, candidate (id, source, title, trust), and whether it was automatic.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import anyio

from .audit import AuditLog
from .auth import Caller
from .config import GiB
from .errors import ConflictError, MediaMCPError
from .jobs import JobStore
from .pipeline import Pipeline
from .quark_transfer import QuarkTransfer
from .search import SearchService, info_hash_from_magnet
from .guards import size_notice

ENDED = ("failed", "cancelled")


def _gib(size: int | None) -> float | None:
    return round(size / GiB, 2) if size else None


class CandidateAcquirer:
    def __init__(self, *, search: SearchService, pipeline: Pipeline, transfer: QuarkTransfer, jobs: JobStore,
                 audit: AuditLog) -> None:
        self._search = search
        self._pipeline = pipeline
        self._transfer = transfer
        self._jobs = jobs
        self._audit = audit

    # ---- helpers ----

    def _resolve(self, candidate_id: str, caller: Caller, want: str) -> dict[str, Any]:
        item = self._search.store.get(candidate_id)  # NotFoundError: expired / unknown -> search again
        if item.get("caller") and item["caller"] != caller.sub:
            raise MediaMCPError("拒绝：这个候选不是你的搜索结果；请自己用 media_search 再搜一次")
        kind = item["public"].get("type")
        if kind != want:
            if kind == "quark":
                raise MediaMCPError(
                    "这是夸克分享候选：先 quark_share_info(candidate_id=…) 预览，再 quark_share_save(candidate_id=…)"
                )
            raise MediaMCPError("这是 BT 候选：用 media_download(candidate_id=…)")
        return item

    @staticmethod
    def _meta(candidate_id: str, item: dict[str, Any], auto: bool) -> dict[str, Any]:
        """What the job record and the audit log keep about the candidate (no passcode, no Prowlarr URL)."""
        pub = item["public"]
        meta = {
            "id": candidate_id,
            "type": pub.get("type"),
            "title": str(pub.get("title") or "")[:200],
            "source": pub.get("source"),
            "sources": pub.get("sources"),
            "trust": pub.get("trust"),
            "auto": auto,
            "query": item.get("query"),
            "search_high": item.get("search_high"),
            "size_bytes": pub.get("size_bytes"),
        }
        if pub.get("type") == "bt":
            meta["info_hash"] = pub.get("info_hash")
        else:
            meta["share_url"] = pub.get("share_url")
        return meta

    @staticmethod
    def _check_auto(item: dict[str, Any], *, preview_required: bool) -> None:
        """Raises unless the agent may start this candidate without the user choosing."""
        trust = item["public"].get("trust")
        high = item.get("search_high")
        again = "；把候选列给用户，用户选定后带 user_confirmed=true 再调"
        if trust != "high":
            raise MediaMCPError(f"拒绝自动下载：这个候选的可信度是 {trust}，不是 high{again}")
        if high != 1:
            raise MediaMCPError(
                f"拒绝自动下载：这次搜索去重后有 {high} 个高可信候选，不是恰好一个（推荐的是清晰度最高的那个，"
                f"但仍要用户选）{again}"
            )
        if preview_required:
            preview = item.get("preview")
            if not preview:
                raise MediaMCPError(
                    "拒绝自动转存：还没有预览。先调 quark_share_info(candidate_id=…) 看文件列表，再转存"
                )
            if preview.get("executables"):
                raise MediaMCPError("拒绝：预览里有可执行文件，这个分享不能转存")

    def _duplicate(self, match: Any) -> dict[str, Any] | None:
        for job in self._jobs.all():
            if job.get("status") not in ENDED and match(job):
                return job
        return None

    def _refused(self, event: str, caller: Caller, meta: dict[str, Any], exc: Exception, **fields: Any) -> None:
        self._audit.write(event=event, caller=caller.sub, caller_label=caller.label, outcome="refused",
                          candidate=meta, reason=str(exc), **fields)

    # ---- BT ----

    async def _fetch(self, item: dict[str, Any]) -> tuple[str, bytes | None, str]:
        """(magnet, torrent bytes, display) for a BT candidate; a magnet wins when any listing has one."""
        listings = item["private"].get("listings") or []
        expected = item["private"].get("info_hash") or ""
        magnet = next((x["magnet"] for x in listings if x.get("magnet")), "")
        torrent: bytes | None = None
        site = ""
        if not magnet:
            listing = next((x for x in listings if x.get("download_url")), None)
            if listing is None:
                raise MediaMCPError("这个候选既没有磁力链接也没有种子下载地址；换一个候选")
            site = str(listing.get("site") or "")
            kind, value = await self._search.prowlarr.grab(listing["download_url"])
            if kind == "magnet":
                magnet = value
            elif kind == "url":
                torrent = await self._pipeline.fetch_torrent(value)
            else:
                torrent = value
        if magnet:
            got = info_hash_from_magnet(magnet)
            if expected and got and got != expected:
                raise MediaMCPError("拒绝：拿到的磁力链接和搜索结果的 info_hash 对不上")
        return magnet, torrent, f"prowlarr:{site} {expected}".strip()

    async def download(self, *, candidate_id: str, type: str, name: str, dest_hint: str, season: int | None,
                       user_confirmed: bool, caller: Caller) -> dict[str, Any]:
        cid = (candidate_id or "").strip()
        auto = not user_confirmed
        meta: dict[str, Any] = {"id": cid, "auto": auto}
        try:
            self._pipeline.ensure_downloads_enabled()
            item = self._resolve(cid, caller, "bt")
            meta = self._meta(cid, item, auto)
            if auto:
                self._check_auto(item, preview_required=False)
            info_hash = (item["private"].get("info_hash") or "").lower()
            if info_hash:
                dup = await anyio.to_thread.run_sync(lambda: self._duplicate(
                    lambda j: ((j.get("candidate") or {}).get("info_hash") or "").lower() == info_hash
                    or f"urn:btih:{info_hash}" in str(j.get("source") or "").lower()
                ))
                if dup:
                    raise ConflictError(
                        f"重复：这个种子已经在任务 {dup['id']}（{dup.get('status')}）里，不再下载第二份"
                    )
            await anyio.to_thread.run_sync(self._pipeline.quota.check, caller.sub)
            magnet, torrent, display = await self._fetch(item)
        except MediaMCPError as exc:
            self._refused("media_download", caller, meta, exc, type=type)
            raise
        out = await self._pipeline.download(source=magnet, torrent=torrent if not magnet else None,
                                            torrent_display=display, type=type, name=name, dest_hint=dest_hint,
                                            caller=caller, season=season, candidate=meta)
        size = out.get("size_bytes") or item["public"].get("size_bytes")
        estimated = not out.get("size_bytes")
        out.update(
            candidate=meta,
            auto=auto,
            size_bytes=size,
            size_gib=_gib(size),
            size_estimated=estimated and bool(size),
            size_notice=size_notice(size, estimated=estimated),
        )
        return out

    # ---- Quark ----

    def auto_save_status(self, item: dict[str, Any]) -> dict[str, Any]:
        try:
            self._check_auto(item, preview_required=True)
        except MediaMCPError as exc:
            return {"allowed": False, "reason": str(exc)}
        return {"allowed": True, "reason": "这次搜索恰好一个高可信候选，就是这个，且已预览、没有可执行文件"}

    async def quark_info(self, *, candidate_id: str, caller: Caller) -> dict[str, Any]:
        cid = (candidate_id or "").strip()
        item = self._resolve(cid, caller, "quark")
        priv = item["private"]
        preview = await self._transfer.inspect(priv["share_url"], priv.get("passcode") or "")
        self._search.store.annotate(cid, preview={
            "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "file_count": preview["file_count"],
            "total_bytes": preview["total_bytes"],
            "executables": preview["executables"],
        })
        item = self._search.store.get(cid)
        preview.update(
            candidate_id=cid,
            candidate_trust=item["public"].get("trust"),
            auto_save=self.auto_save_status(item),
        )
        return preview

    async def quark_save(self, *, candidate_id: str, type: str, user_confirmed: bool, caller: Caller) -> dict[str, Any]:
        cid = (candidate_id or "").strip()
        auto = not user_confirmed
        meta: dict[str, Any] = {"id": cid, "auto": auto}
        try:
            self._transfer.ensure_enabled()
            item = self._resolve(cid, caller, "quark")
            meta = self._meta(cid, item, auto)
            if auto:
                self._check_auto(item, preview_required=True)
            share_url = item["private"]["share_url"]
            dup = await anyio.to_thread.run_sync(lambda: self._duplicate(
                lambda j: j.get("backend") == "quark" and j.get("source") == share_url
            ))
            if dup:
                raise ConflictError(f"重复：这个分享已经在任务 {dup['id']}（{dup.get('status')}）里，不再转存第二份")
            await anyio.to_thread.run_sync(self._transfer.quota.check, caller.sub)
            job = await self._transfer.submit(share_url, type, passcode=item["private"].get("passcode") or "",
                                              caller=caller.sub, candidate=meta)
        except MediaMCPError as exc:
            self._refused("quark_share_save", caller, meta, exc, type=type)
            raise
        staging = f"VideoStation/{job['staging']['local_path']}"
        self._audit.write(event="quark_share_save", caller=caller.sub, caller_label=caller.label, outcome="accepted",
                          job_id=job["id"], type=type, staging=staging, size_bytes=job["total_bytes"], candidate=meta)
        return {
            "job_id": job["id"],
            "status": job["status"],
            "file_count": job["file_count"],
            "total_bytes": job["total_bytes"],
            "size_gib": _gib(job["total_bytes"]),
            "size_notice": size_notice(job["total_bytes"]),
            "staging": staging,
            "candidate": meta,
            "auto": auto,
            "next": "poll media_job_status(job_id)",
        }
