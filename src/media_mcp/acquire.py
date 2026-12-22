"""Search candidate -> download / Quark transfer (M-917, S12).

Connects `media_search` candidates (search.py, kept server side under `candidate_id`) to the existing
download pipeline (M-864) and the Quark transfer (M-865). Rules (Owner decisions 2026-12-15, M-904):

- Switches first: with the M-864 download switch / M-865 Quark switch off, searching still works but
  downloads / transfers answer 「未启用」, before anything is fetched.
- A candidate belongs to the caller whose search produced it, and expires with the store's TTL.
- Automatic start (the user did not pick it, `user_confirmed=false`) only when the search found exactly
  one high candidate after merging, it is this one, and it is the search's recommendation (with a
  resolution asked, S11 may recommend another one). Several qualified candidates -> the user picks
  (the recommendation is the highest resolution one, but the user still chooses). Quark additionally:
  `quark_share_info(candidate_id)` must have previewed the share (no executables) before an automatic save --
  completely, and the same folder that is saved (M-1025: a preview of a big share may show only its upper levels).
- BT: media-mcp gets the magnet / .torrent itself, magnet first: a plain magnet from any merged listing,
  else Prowlarr's magnet proxy link (v3 wraps `magnetUrl` into `/<id>/download?...`, answered with a
  redirect to the magnet), else Prowlarr's `downloadUrl`. These internal links never go through
  media_download's public-host check, which would refuse them. A fetched .torrent must carry the
  candidate's info_hash; the pipeline checks aria2's torrent again before unpausing. Then the normal
  pipeline runs: capacity, duplicate checks, staging, organize.
- Refused: executables (torrent file list after metadata, Quark share file list), more than
  `daily_job_limit` jobs per caller per Asia/Shanghai day, the same torrent (info hash) / Quark share
  files already in a job in progress or done, whether that job came from a link or a candidate (checked
  early here where possible; the pipeline / transfer check it again for every job under the NAS pool
  lock together with writing the job, before anything is written, so concurrent calls cannot both start
  it; Quark compares the share file ids there, so a folder and its sub-folder collide).
- No size confirmation (Owner: 「50GiB规则可以移除，最多提醒一下」): the result carries the size and a
  reminder for the agent to tell the user roughly how big it is.
- Audit: every attempt records caller, candidate (id, source, title, trust), and whether it was automatic.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Awaitable, Callable

import anyio

from .audit import AuditLog
from .auth import Caller
from .callwatch import CallerWatch, StillRunning
from .config import GiB
from .errors import ConflictError, MediaMCPError
from .guards import duplicate_refusal, live_duplicate, size_notice, torrent_info_hash
from .jobs import NEXT_CHECK_LATER, JobStore
from .pipeline import DOWNLOAD_ACCEPT, Pipeline
from .quark import parse_share_url
from .quark_transfer import QuarkTransfer, saved_again_notice
from .search import SearchService, info_hash_from_magnet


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
    def _check_auto(item: dict[str, Any], *, preview_required: bool, folder: str | None = None) -> None:
        """Raises unless the agent may start this candidate without the user choosing. `folder`: the share folder about
        to be saved, which must be the one that was previewed."""
        trust = item["public"].get("trust")
        high = item.get("search_high")
        again = "；把候选列给用户，用户选定后带 user_confirmed=true 再调"
        if trust != "high":
            raise MediaMCPError(f"拒绝自动下载：这个候选的可信度是 {trust}，不是 high{again}")
        if item["public"].get("recommended") is not True:
            raise MediaMCPError(f"拒绝自动下载：这个候选不是这次搜索推荐的那个（推荐见 recommendation）{again}")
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
            if preview.get("refused"):
                raise MediaMCPError(f"拒绝自动转存：预览里有问题（{preview['refused']}）{again}")
            if not preview.get("complete", True):
                raise MediaMCPError(f"拒绝自动转存：预览没列完，还不知道里面都有什么{again}；或先用 folder_id 预览要存的子目录")
            if folder is not None and preview.get("folder", folder) != folder:
                raise MediaMCPError("拒绝自动转存：预览的不是这次要存的目录。先调 quark_share_info(candidate_id=…, folder_id=…) "
                                    "预览它，再转存")

    async def _duplicate(self, **key: Any) -> dict[str, Any] | None:
        return await anyio.to_thread.run_sync(lambda: live_duplicate(self._jobs, **key))

    def _refused(self, event: str, caller: Caller, meta: dict[str, Any], exc: Exception, **fields: Any) -> None:
        self._audit.write(event=event, caller=caller.sub, caller_label=caller.label, outcome="refused",
                          candidate=meta, reason=str(exc), **fields)

    # ---- BT ----

    async def _fetch(self, item: dict[str, Any]) -> tuple[str, bytes | None, str, str]:
        """(magnet, torrent bytes, display, info_hash) for a BT candidate. Magnet first: a plain magnet from
        any merged listing, then Prowlarr's magnet proxy link, then its downloadUrl."""
        listings = item["private"].get("listings") or []
        expected = (item["private"].get("info_hash") or "").lower()
        magnet = next((x["magnet"] for x in listings if x.get("magnet")), "")
        torrent: bytes | None = None
        site = ""
        if not magnet:
            link = next((("magnet_url", x) for x in listings if x.get("magnet_url")), None) or next(
                (("download_url", x) for x in listings if x.get("download_url")), None)
            if link is None:
                raise MediaMCPError("这个候选既没有磁力链接也没有种子下载地址；换一个候选")
            field, listing = link
            site = str(listing.get("site") or "")
            kind, value = await self._search.prowlarr.grab(listing[field])
            if kind == "magnet":
                magnet = value
            elif kind == "url":
                torrent = await self._pipeline.fetch_torrent(value)
            else:
                torrent = value
        if magnet:
            got = info_hash_from_magnet(magnet)
            if not got:
                raise MediaMCPError("拒绝：拿到的磁力链接里没有可用的 info_hash")
        else:
            assert torrent is not None
            got = torrent_info_hash(torrent)
        if expected and got != expected:
            raise MediaMCPError(f"拒绝：拿到的种子 info_hash（{got}）和搜索结果（{expected}）对不上")
        return magnet, torrent, f"prowlarr:{site} {got}".strip(), got

    async def download(self, *, candidate_id: str, type: str, name: str, dest_hint: str, season: int | None,
                       user_confirmed: bool, caller: Caller,
                       episode_overrides: dict[str, str] | None = None) -> dict[str, Any]:
        cid = (candidate_id or "").strip()
        auto = not user_confirmed
        meta: dict[str, Any] = {"id": cid, "auto": auto}
        watch = CallerWatch(limit=DOWNLOAD_ACCEPT)  # one time limit from here to the job (M-1026)

        async def look(item: dict[str, Any]) -> tuple[str, bytes | None, str]:
            info_hash = (item["private"].get("info_hash") or "").lower()
            dup = await self._duplicate(info_hash=info_hash) if info_hash else None
            if dup:
                raise ConflictError(duplicate_refusal(dup, "种子"))
            await anyio.to_thread.run_sync(self._pipeline.quota.check, caller.sub)
            magnet, torrent, display, got = await self._fetch(item)
            if not info_hash:  # the search had no hash: record (and de-duplicate by) the fetched one
                meta["info_hash"] = got
                dup = await self._duplicate(info_hash=got)
                if dup:
                    raise ConflictError(duplicate_refusal(dup, "种子"))
            return magnet, torrent, display

        try:
            self._pipeline.ensure_downloads_enabled()
            item = self._resolve(cid, caller, "bt")
            meta = self._meta(cid, item, auto)
            if auto:
                self._check_auto(item, preview_required=False)
            magnet, torrent, display = await watch.run(look(item))
        except MediaMCPError as exc:
            self._refused("media_download", caller, meta, exc, type=type)
            raise
        out = await self._pipeline.download(source=magnet, torrent=torrent if not magnet else None,
                                            torrent_display=display, type=type, name=name, dest_hint=dest_hint,
                                            caller=caller, season=season, candidate=meta,
                                            episode_overrides=episode_overrides, watch=watch)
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
        return {"allowed": True, "reason": "这次搜索恰好一个高可信候选，就是推荐的这个，且已预览、没有可执行文件"}

    async def quark_info(self, *, candidate_id: str, caller: Caller, folder_id: str = "", cursor: str = "",
                         gone: Callable[[], Awaitable[bool]] | None = None) -> dict[str, Any]:
        cid = (candidate_id or "").strip()
        item = self._resolve(cid, caller, "quark")
        priv = item["private"]
        passcode = priv.get("passcode") or ""
        preview = await self._transfer.inspect(priv["share_url"], passcode, folder_id=folder_id, cursor=cursor, gone=gone)
        if cursor.strip():  # only more names of a folder, not a preview of what is in it
            return {**preview, "candidate_id": cid}
        self._search.store.annotate(cid, preview={
            "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "file_count": preview["file_count"],
            "total_bytes": preview["total_bytes"],
            "executables": preview["executables"],
            "refused": preview.get("refused", ""),
            "complete": preview["complete"],
            "folder": parse_share_url(priv["share_url"], passcode, folder_id).pdir_fid,
        })
        item = self._search.store.get(cid)
        preview.update(
            candidate_id=cid,
            candidate_trust=item["public"].get("trust"),
            auto_save=self.auto_save_status(item),
        )
        return preview

    async def quark_save(self, *, candidate_id: str, type: str, user_confirmed: bool, caller: Caller,
                         folder_id: str = "", select: list[str] | None = None, give_up: str = "",
                         gone: Callable[[], Awaitable[bool]] | None = None) -> dict[str, Any]:
        cid = (candidate_id or "").strip()
        auto = not user_confirmed
        meta: dict[str, Any] = {"id": cid, "auto": auto}
        part = {k: v for k, v in (("folder_id", folder_id), ("select", select), ("give_up_job_id", give_up)) if v}  # for the audit log
        watch = CallerWatch(gone)  # one time limit from here to the job (M-1026)

        async def look(share: tuple[str, str]) -> None:
            # a part of the folder is compared by its file ids only (under the pool lock, M-1025)
            dup = None if select else await self._duplicate(share=share)
            if dup:
                raise ConflictError(duplicate_refusal(dup, "分享"))
            await anyio.to_thread.run_sync(self._transfer.quota.check, caller.sub)

        def staging_of(job: dict[str, Any]) -> str:
            return f"{job['staging']['root']}/{job['staging']['local_path']}"

        def accepted(job: dict[str, Any]) -> None:
            self._audit.write(event="quark_share_save", caller=caller.sub, caller_label=caller.label, outcome="accepted",
                              job_id=job["id"], type=type, staging=staging_of(job), size_bytes=job["total_bytes"],
                              candidate=meta, continued=bool(job.get("continued")), **part, **saved_again_notice(job))

        try:
            self._transfer.ensure_enabled()
            item = self._resolve(cid, caller, "quark")
            meta = self._meta(cid, item, auto)
            share_url = item["private"]["share_url"]
            ref = parse_share_url(share_url, item["private"].get("passcode") or "", folder_id)
            if auto:
                self._check_auto(item, preview_required=True, folder=ref.pdir_fid)
            await watch.run(look((ref.pwd_id, ref.pdir_fid)))
            job = await self._transfer.submit(share_url, type, passcode=item["private"].get("passcode") or "",
                                              caller=caller.sub, candidate=meta, folder_id=folder_id, select=select,
                                              give_up=give_up, watch=watch, accepted=accepted)
        except StillRunning as late:
            return {**late.answer, "candidate": meta, "auto": auto}
        except MediaMCPError as exc:
            self._refused("quark_share_save", caller, meta, exc, type=type, **part)
            raise
        return {
            "job_id": job["id"],
            "status": job["status"],
            "continued": bool(job.get("continued")),
            **saved_again_notice(job),
            "file_count": job["file_count"],
            "total_bytes": job["total_bytes"],
            "size_gib": _gib(job["total_bytes"]),
            "size_notice": size_notice(job["total_bytes"]),
            "staging": staging_of(job),
            **{k: job[k] for k in ("archives", "games") if job.get(k)},
            "candidate": meta,
            "auto": auto,
            "next": NEXT_CHECK_LATER,
        }
