"""Image smoke test: talk MCP over Streamable HTTP to the running container (CI only)."""

import asyncio
import json
import sys

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamablehttp_client

EXPECTED = {
    "downloader_list", "openlist_list", "openlist_search", "storage_list", "storage_free_space",
    "jellyfin_find", "jellyfin_item", "media_job_list", "media_job_status",
    "quark_status", "quark_share_info", "quark_share_save",
}


def payload(result):
    assert not result.isError, result.content
    sc = getattr(result, "structuredContent", None)
    if sc:
        return sc["result"] if set(sc) == {"result"} else sc
    return json.loads(result.content[0].text)


def error_text(result):
    assert result.isError, f"expected an error, got {result.content}"
    return " ".join(getattr(c, "text", "") for c in result.content)


async def main(base: str) -> None:
    health = httpx.get(f"{base}/healthz", timeout=5)
    assert health.status_code == 200 and health.json()["status"] == "ok", health.text

    async with streamablehttp_client(f"{base}/mcp") as (read, write, _):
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
            assert [j["id"] for j in jobs["jobs"]] == ["smoke-job"], jobs
            job = payload(await s.call_tool("media_job_status", {"job_id": "smoke-job"}))
            assert job["status"] == "downloading", job
            assert error_text(await s.call_tool("media_job_status", {"job_id": "../x"}))

            # Quark (M-865): no cookie Secret mounted in CI -> explicit "log in again", nothing sent to Quark
            qs = payload(await s.call_tool("quark_status", {}))
            assert qs["cookie_configured"] is False and qs["logged_in"] is False and "log in" in qs["error"], qs
            msg = error_text(await s.call_tool("quark_share_save", {"share_url": "https://pan.quark.cn/s/abc123", "type": "movie"}))
            assert "log in" in msg and "no automatic re-login" in msg, msg
            assert "pan.quark.cn/s" in error_text(await s.call_tool("quark_share_info", {"share_url": "https://evil.example/s/x"}))
            assert error_text(await s.call_tool("quark_share_save", {"share_url": "https://pan.quark.cn/s/abc123", "type": "game"}))
            jobs = payload(await s.call_tool("media_job_list", {}))
            assert [j["id"] for j in jobs["jobs"]] == ["smoke-job"], jobs  # refused transfers create no job
    print(f"smoke ok: {len(tools)} tools")


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8080"))
