import pytest

from media_mcp.config import Settings
from media_mcp.server import build_server

EXPECTED_TOOLS = {
    "downloader_list",
    "openlist_list",
    "openlist_search",
    "storage_list",
    "storage_free_space",
    "jellyfin_find",
    "jellyfin_item",
    "media_job_list",
    "media_job_status",
}
FORBIDDEN_WORDS = ("delete", "remove", "rm", "move", "rename", "overwrite", "write", "upload", "cancel")


async def test_tool_set_is_read_only(tmp_path):
    settings = Settings(storage_roots={"VideoStation": str(tmp_path), "share": str(tmp_path)}, state_dir=str(tmp_path))
    mcp = build_server(settings)
    tools = await mcp.list_tools()
    names = {t.name for t in tools}
    assert names == EXPECTED_TOOLS
    for t in tools:
        assert not any(w in t.name.split("_") for w in FORBIDDEN_WORDS), t.name
        assert t.annotations is not None and t.annotations.readOnlyHint is True
        assert t.annotations.destructiveHint is False


async def test_storage_root_enum(tmp_path):
    settings = Settings(storage_roots={"VideoStation": str(tmp_path), "share": str(tmp_path)}, state_dir=str(tmp_path))
    tools = {t.name: t for t in await build_server(settings).list_tools()}
    root = tools["storage_list"].inputSchema["properties"]["root"]
    assert root.get("enum") == ["VideoStation", "share"]


def test_settings_from_env():
    s = Settings.from_env(
        {
            "MEDIA_MCP_PORT": "9000",
            "ARIA2_RPC_URL": "http://a:6800/jsonrpc",
            "OPENLIST_URL": "http://ol/",
            "OPENLIST_USERNAME": "media-mcp",
            "OPENLIST_PASSWORD": "pw",
            "JELLYFIN_URL": "http://jf:8096/",
            "JELLYFIN_API_KEY": "k",
            "STORAGE_ROOT_VIDEOSTATION": "/vs",
            "STORAGE_ROOT_SHARE": "/sh",
            "MEDIA_MCP_STATE_DIR": "/st",
        }
    )
    assert s.port == 9000 and s.aria2_rpc_secret == ""
    assert s.openlist_url == "http://ol" and s.jellyfin_url == "http://jf:8096"
    assert s.storage_roots == {"VideoStation": "/vs", "share": "/sh"} and s.state_dir == "/st"


def test_settings_defaults_match_s0():
    s = Settings.from_env({})
    assert s.host == "0.0.0.0" and s.port == 8080
    assert s.aria2_rpc_url == "http://downloader.media.svc:6800/jsonrpc" and s.aria2_rpc_secret == ""
    assert s.openlist_url == "http://alist.media.svc"
    assert s.jellyfin_url == "http://jellyfin.media.svc:8096"


def test_settings_bad_port():
    with pytest.raises(ValueError):
        Settings.from_env({"MEDIA_MCP_PORT": "x"})
