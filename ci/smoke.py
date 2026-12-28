"""Image smoke test: talk MCP over Streamable HTTP to the running container (CI only)."""

import asyncio
import json
import sys
import time

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

EXPECTED = {
    "downloader_list", "openlist_list", "openlist_search", "storage_list", "storage_free_space",
    "jellyfin_find", "jellyfin_item", "media_job_list", "media_job_status",
    "media_download", "media_extract", "media_organize", "media_replace", "media_ingest", "media_job_cancel",
    "media_staging_cleanup",
    "downloader_pause", "downloader_resume", "jellyfin_scan", "jellyfin_fetch_skip_times",
    "quark_status", "quark_share_info", "quark_share_save", "quark_cleanup_retry", "quark_drive_cleanup",
    "quark_transfer_recheck",
    "media_search", "media_search_sources",
}
CALLER = {"x-mcp-router-caller": "ci-mouse"}
HASH = "0123456789abcdef0123456789abcdef01234567"
MAGNET = f"magnet:?xt=urn:btih:{HASH}&dn=Smoke.Movie.2026.mkv&xl=1000&tr=udp://tracker.example.org:80"
HUGE = f"magnet:?xt=urn:btih:{HASH[::-1]}&dn=Huge.mkv&xl={10**18}"


def payload(result):
    assert not result.isError, result.content
    sc = getattr(result, "structuredContent", None)
    if sc:
        return sc["result"] if set(sc) == {"result"} else sc
    return json.loads(result.content[0].text)


def error_text(result):
    assert result.isError, f"expected an error, got {result.content}"
    return " ".join(getattr(c, "text", "") for c in result.content)


async def wait_status(s, job_id, wanted, timeout=60):
    deadline = time.monotonic() + timeout
    while True:
        job = payload(await s.call_tool("media_job_status", {"job_id": job_id}))
        if job["status"] in wanted:
            return job
        assert time.monotonic() < deadline, job
        await asyncio.sleep(0.3)


async def main(base: str) -> None:
    health = httpx.get(f"{base}/healthz", timeout=5)
    assert health.status_code == 200 and health.json()["status"] == "ok", health.text

    # caller whitelist: anything but a whitelisted router caller is refused before MCP
    init = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "smoke", "version": "0"}}}
    hdrs = {"accept": "application/json, text/event-stream"}
    for extra in ({}, {"x-mcp-router-caller": "intruder"}):
        r = httpx.post(f"{base}/mcp", json=init, headers={**hdrs, **extra}, timeout=5)
        assert r.status_code == 403, (extra, r.status_code, r.text)

    async with streamablehttp_client(f"{base}/mcp", headers=CALLER) as (read, write, _):
        async with ClientSession(read, write) as s:
            await s.initialize()
            tools = {t.name for t in (await s.list_tools()).tools}
            assert tools == EXPECTED, tools

            free = payload(await s.call_tool("storage_free_space", {"root": "all"}))
            assert {r["root"] for r in free["roots"]} == {"VideoStation", "share"}, free
            assert all(r.get("total_bytes", 0) > 0 for r in free["roots"]), free

            listing = payload(await s.call_tool("storage_list", {"root": "VideoStation", "path": "Movie"}))
            assert [e["name"] for e in listing["entries"]] == ["Smoke (2026)"], listing

            assert ".." in error_text(await s.call_tool("storage_list", {"root": "VideoStation", "path": "../"}))
            assert "escapes" in error_text(await s.call_tool("storage_list", {"root": "VideoStation", "path": "escape"}))
            assert error_text(await s.call_tool("storage_list", {"root": "video", "path": ""}))

            dl = payload(await s.call_tool("downloader_list", {"status": "all"}))
            assert dl["tasks"][0]["name"] == "smoke.mkv" and dl["tasks"][0]["progress_percent"] == 25.0, dl

            ol = payload(await s.call_tool("openlist_list", {"path": "/mouse"}))
            assert ol["entries"][0]["name"] == "quark", ol
            ols = payload(await s.call_tool("openlist_search", {"keyword": "smoke"}))
            assert ols["results"][0]["path"] == "/mouse/quark/smoke.mkv", ols

            jf = payload(await s.call_tool("jellyfin_find", {"title": "smoke"}))
            assert jf["items"][0]["name"] == "Smoke Test Movie", jf

            jobs = payload(await s.call_tool("media_job_list", {}))
            assert {j["id"] for j in jobs["jobs"]} == {"smoke-job", "smoke-zip", "smoke-swap"}, jobs
            job = payload(await s.call_tool("media_job_status", {"job_id": "smoke-job"}))
            assert job["status"] == "downloading", job
            assert error_text(await s.call_tool("media_job_status", {"job_id": "../x"}))

            # Quark (M-865 / M-936): official Agent authorization; CI has no token file -> "not authorized",
            # with the Owner's command, and nothing is sent to Quark (no token)
            qs = payload(await s.call_tool("quark_status", {}))
            assert qs["auth"] == "quark-open" and qs["authorized"] is False and qs["logged_in"] is False, qs
            assert "请 Owner 授权夸克一次" in qs["error"] and "media-mcp-quark-auth login" in qs["error"], qs
            msg = error_text(await s.call_tool("quark_share_save", {"share_url": "https://pan.quark.cn/s/abc123", "type": "movie"}))
            assert "请 Owner 授权夸克一次" in msg, msg
            assert "pan.quark.cn/s" in error_text(await s.call_tool("quark_share_info", {"share_url": "https://evil.example/s/x"}))
            # M-1026: without OPENLIST_SHARE_DOWNLOADING_DIR only games are refused, saying so
            msg = error_text(await s.call_tool("quark_share_save", {"share_url": "https://pan.quark.cn/s/abc123", "type": "game"}))
            assert "OPENLIST_SHARE_DOWNLOADING_DIR" in msg, msg
            jobs = payload(await s.call_tool("media_job_list", {}))
            assert {j["id"] for j in jobs["jobs"]} == {"smoke-job", "smoke-zip", "smoke-swap"}, jobs  # refused transfers create no job
            assert "not a Quark transfer" in error_text(await s.call_tool("quark_transfer_recheck", {"job_id": "smoke-job"}))
            # ---- M-916: search sources are not configured in CI -> reported unavailable, nothing else breaks ----
            srcs = payload(await s.call_tool("media_search_sources", {}))
            assert srcs["bt"]["available"] is False and srcs["quark"]["available"] is False, srcs
            found = payload(await s.call_tool("media_search", {"query": "Smoke Movie", "kind": "movie"}))
            assert {v["status"] for v in found["sources"].values()} == {"unavailable"}, found
            assert found["candidates"] == [] and found["recommendation"]["candidate_id"] is None, found
            assert error_text(await s.call_tool("media_search", {"query": "x", "resolution": "8K"}))
            # ---- M-1021: unpack a finished download's zip in the background, then organize it ----
            started = payload(await s.call_tool("media_extract", {"job_id": "smoke-zip"}))
            assert started["extract"]["status"] == "running", started
            deadline = time.monotonic() + 60
            while True:
                job = payload(await s.call_tool("media_job_status", {"job_id": "smoke-zip"}))
                if job["extract"]["status"] != "running":
                    break
                assert time.monotonic() < deadline, job
                await asyncio.sleep(0.3)
            assert job["extract"]["status"] == "done" and job["status"] == "downloaded", job
            org = payload(await s.call_tool("media_organize", {"job_id": "smoke-zip", "title": "压缩包", "year": 2026}))
            assert org["status"] == "organized" and org["plan"]["left_in_staging"] == ["第1季.zip"], org
            # ---- M-1047: not before Jellyfin showed something; the archive is listed first, then deleted, then nothing is left ----
            assert "media_ingest" in error_text(await s.call_tool("media_staging_cleanup", {"job_id": "smoke-zip"}))
            payload(await s.call_tool("media_ingest", {"job_id": "smoke-zip"}))
            assert (await wait_status(s, "smoke-zip", {"done", "organized"}))["status"] == "done"
            left = payload(await s.call_tool("media_staging_cleanup", {"job_id": "smoke-zip"}))
            assert [f["path"] for f in left["files"]] == ["第1季.zip"] and left["archives"][0]["organized"] == 1, left
            gone = payload(await s.call_tool("media_staging_cleanup", {"job_id": "smoke-zip", "dry_run": False}))
            assert gone["result"] == "deleted" and [f["path"] for f in gone["deleted"]] == ["第1季.zip"] and gone["bytes"] == left["bytes"] > 0, gone
            again = payload(await s.call_tool("media_staging_cleanup", {"job_id": "smoke-zip", "dry_run": False}))
            assert again["result"] == "nothing_left" and again["deleted_before"]["file_count"] == 1, again
            assert "downloading" in error_text(await s.call_tool("media_staging_cleanup", {"job_id": "smoke-job", "dry_run": False}))
            # ---- M-1050 / M-1071: what is certainly better at once when the user asked, the other one only once they approved it ----
            swap = {"job_id": "smoke-swap"}
            show = {**swap, "title": "换集", "year": 2026, "dry_run": True}
            assert "plan_id of a list" in error_text(await s.call_tool("media_replace", {**swap, "user_asked": True}))
            plan = payload(await s.call_tool("media_replace", show))
            assert plan["possible"] == 2 and plan["held_back"] == ["S01E01"], plan
            for said in ({}, {"user_confirmed": True}):
                assert "when the user asked for it" in error_text(await s.call_tool("media_replace", {**swap, "plan_id": plan["plan_id"], **said}))
            out = payload(await s.call_tool("media_replace", {**swap, "plan_id": plan["plan_id"], "user_asked": True}))
            assert out["result"] == "done" and [e["episode"] for e in out["exchanged"]] == ["S01E02"], out
            assert [e["episode"] for e in out["held_back"]] == ["S01E01"], out
            plan = payload(await s.call_tool("media_replace", show))
            assert "user's own word" in error_text(await s.call_tool("media_replace", {**swap, "plan_id": plan["plan_id"], "user_asked": True}))
            out = payload(await s.call_tool("media_replace", {**swap, "plan_id": plan["plan_id"], "user_approved_episodes": ["S01E01"]}))
            assert out["result"] == "done" and [e["episode"] for e in out["exchanged"]] == ["S01E01"], out
            # ---- M-864: magnet -> aria2 (explicit dir) -> organize -> Jellyfin ----
            dl = payload(await s.call_tool("media_download", {"source": MAGNET, "type": "movie", "name": "Smoke Movie (2026)"}))
            job_id = dl["job_id"]
            assert dl["staging"] == f"VideoStation/downloading/{job_id}", dl
            job = await wait_status(s, job_id, {"downloaded", "failed"})
            assert job["status"] == "downloaded", job
            assert job["caller"] == "ci-mouse" and job["caller_label"] == "mouse", job
            assert "tracker" not in job["source"], job["source"]
            assert job["reservation"]["size_bytes"] == 1000, job

            org = payload(await s.call_tool("media_organize", {"job_id": job_id, "title": "Smoke Movie", "year": 2026, "tmdb_id": 123}))
            assert org["status"] == "organized", org
            listing = payload(await s.call_tool("storage_list", {"root": "VideoStation", "path": "Movie/Smoke Movie (2026) [tmdbid-123]"}))
            assert [e["name"] for e in listing["entries"]] == ["Smoke Movie (2026).mkv"], listing

            payload(await s.call_tool("media_ingest", {"job_id": job_id}))
            job = await wait_status(s, job_id, {"done", "organized"})
            assert job["status"] == "done" and job["ingest"]["result"]["tmdb_matched"] is True, job

            # target exists -> refused before anything is downloaded
            err = error_text(await s.call_tool("media_download", {"source": MAGNET, "type": "movie", "name": "Smoke Movie (2026)"}))
            assert "already exists" in err, err

            # capacity: the torrent turns out bigger than the space above the reserve -> refused, never unpaused
            big = payload(await s.call_tool("media_download", {"source": HUGE, "type": "movie", "name": "Huge Movie (2026)"}))
            job = await wait_status(s, big["job_id"], {"failed", "downloaded"})
            assert job["status"] == "failed" and "not enough NAS space" in job["error"], job

            # movies need a name (it is the duplicate check)
            assert "name is required" in error_text(await s.call_tool("media_download", {"source": MAGNET, "type": "movie"}))

            # private hosts are not accepted as sources
            assert "public" in error_text(await s.call_tool("media_download", {"source": "http://downloader.media.svc:6800/x", "type": "other"}))
    print(f"smoke ok: {len(tools)} tools")


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8080"))
