"""MCP server: Streamable HTTP on /mcp (default port 8080), read-only tools only in this release.

No tool deletes, moves, renames or overwrites anything. Caller authentication is done upstream
by mcp-router (JWT routing) plus a NetworkPolicy that only admits the router.
"""

from __future__ import annotations

import logging
from typing import Any, Literal

import anyio
from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations
from starlette.requests import Request
from starlette.responses import JSONResponse

from . import __version__
from .aria2 import Aria2Client
from .config import Settings
from .errors import MediaMCPError
from .jellyfin import JellyfinClient
from .jobs import JobStore
from .openlist import OpenListClient
from .storage import Storage

log = logging.getLogger("media_mcp")

INSTRUCTIONS = """\
Home media pipeline (read-only tools in this release).
- downloader_*: aria2 download queue.
- openlist_*: OpenList (alist) virtual file system; /mouse/quark is the Quark drive, /local/downloading is VideoStation/downloading.
- storage_*: NAS storage, only the whitelisted roots `VideoStation` (Movie, TV, Anime, downloading) and `share`; paths are relative to the root.
- jellyfin_*: Jellyfin library lookup (libraries: Movie, TV, Anime).
- media_job_*: media pipeline jobs (download -> organize -> ingest).
Nothing here deletes, moves or overwrites files.
"""

READ_ONLY = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False)


def build_server(
    settings: Settings,
    *,
    aria2: Aria2Client | None = None,
    openlist: OpenListClient | None = None,
    jellyfin: JellyfinClient | None = None,
    storage: Storage | None = None,
    jobs: JobStore | None = None,
) -> FastMCP:
    aria2 = aria2 or Aria2Client(settings.aria2_rpc_url, settings.aria2_rpc_secret, timeout=settings.http_timeout)
    openlist = openlist or OpenListClient(
        settings.openlist_url,
        token=settings.openlist_token,
        username=settings.openlist_username,
        password=settings.openlist_password,
        timeout=settings.http_timeout,
    )
    jellyfin = jellyfin or JellyfinClient(settings.jellyfin_url, settings.jellyfin_api_key, timeout=settings.http_timeout)
    storage = storage or Storage(settings.storage_roots)
    jobs = jobs or JobStore(settings.state_dir)

    mcp = FastMCP(
        "media-mcp",
        instructions=INSTRUCTIONS,
        host=settings.host,
        port=settings.port,
        stateless_http=True,
        json_response=True,
    )

    @mcp.custom_route("/healthz", methods=["GET"])
    async def healthz(request: Request) -> JSONResponse:  # liveness/readiness: no backend calls
        return JSONResponse({"status": "ok", "version": __version__})

    # ---- downloader (aria2) ----

    @mcp.tool(annotations=READ_ONLY)
    async def downloader_list(
        status: Literal["active", "waiting", "stopped", "all"] = "active", limit: int = 100
    ) -> dict[str, Any]:
        """List aria2 download tasks by status (active / waiting / stopped / all) with progress and speed."""
        return await aria2.list_tasks(status, limit)

    # ---- OpenList ----

    @mcp.tool(annotations=READ_ONLY)
    async def openlist_list(path: str = "/", page: int = 1, per_page: int = 200) -> dict[str, Any]:
        """List a directory in OpenList, e.g. "/", "/mouse/quark", "/local/downloading"."""
        return await openlist.list(path, page, per_page)

    @mcp.tool(annotations=READ_ONLY)
    async def openlist_search(keyword: str, parent: str = "/", limit: int = 100) -> dict[str, Any]:
        """Search OpenList by keyword under `parent` (needs the OpenList search index to be enabled)."""
        return await openlist.search(keyword, parent, limit)

    # ---- NAS storage ----

    @mcp.tool(annotations=READ_ONLY)
    async def storage_list(
        path: str = "",
        root: Literal["VideoStation", "share"] = "VideoStation",
        offset: int = 0,
        limit: int = 200,
    ) -> dict[str, Any]:
        """List a directory under a whitelisted root. `path` is relative to the root (e.g. "Movie", "downloading");
        '..' and symlinks pointing outside the root are rejected. Symlinks are reported, not followed."""
        return await anyio.to_thread.run_sync(storage.list, root, path, offset, limit)

    @mcp.tool(annotations=READ_ONLY)
    async def storage_free_space(root: Literal["VideoStation", "share", "all"] = "all") -> dict[str, Any]:
        """Total / free / used space of a whitelisted root (or of all roots)."""
        names = storage.root_names if root == "all" else [root]
        results = []
        for name in names:
            try:
                results.append(await anyio.to_thread.run_sync(storage.free_space, name))
            except MediaMCPError as exc:
                if root != "all":
                    raise
                results.append({"root": name, "error": str(exc)})
        return {"roots": results}

    # ---- Jellyfin ----

    @mcp.tool(annotations=READ_ONLY)
    async def jellyfin_find(title: str = "", id: str = "", limit: int = 20) -> dict[str, Any]:
        """Find Jellyfin items (movies, series, seasons, episodes) by title, or look one up by item id."""
        query = (id or title).strip()
        if not query:
            raise MediaMCPError("give either title or id")
        return await jellyfin.find(query, limit)

    @mcp.tool(annotations=READ_ONLY)
    async def jellyfin_item(id: str) -> dict[str, Any]:
        """Details of one Jellyfin item: path, provider ids, overview, media sources and streams (incl. subtitles)."""
        return await jellyfin.item(id)

    # ---- jobs ----

    @mcp.tool(annotations=READ_ONLY)
    async def media_job_list(active_only: bool = False, limit: int = 50) -> dict[str, Any]:
        """List media pipeline jobs, newest first."""
        return await anyio.to_thread.run_sync(jobs.list, active_only, limit)

    @mcp.tool(annotations=READ_ONLY)
    async def media_job_status(job_id: str) -> dict[str, Any]:
        """Full state of one media pipeline job, including its event history."""
        return await anyio.to_thread.run_sync(jobs.get, job_id)

    return mcp


def main() -> None:
    import uvicorn

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = Settings.from_env()
    mcp = build_server(settings)
    log.info(
        "media-mcp %s listening on %s:%d/mcp (aria2 secret %s, openlist auth %s, jellyfin key %s)",
        __version__,
        settings.host,
        settings.port,
        "set" if settings.aria2_rpc_secret else "unset",
        "login" if settings.openlist_username else ("token" if settings.openlist_token else "unset"),
        "set" if settings.jellyfin_api_key else "unset",
    )
    uvicorn.run(mcp.streamable_http_app(), host=settings.host, port=settings.port, log_level="info")
