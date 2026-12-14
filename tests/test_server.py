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
    "quark_status",
    "quark_share_info",
    "quark_share_save",
}
# the only tool that writes anything: creates new folders and copies into them (M-865)
CREATE_ONLY_TOOLS = {"quark_share_save"}
FORBIDDEN_WORDS = ("delete", "remove", "rm", "move", "rename", "overwrite", "write", "upload", "cancel")


async def test_tool_set_and_annotations(tmp_path):
    settings = Settings(storage_roots={"VideoStation": str(tmp_path), "share": str(tmp_path)}, state_dir=str(tmp_path))
    mcp = build_server(settings)
    tools = await mcp.list_tools()
    names = {t.name for t in tools}
    assert names == EXPECTED_TOOLS
    for t in tools:
        assert not any(w in t.name.split("_") for w in FORBIDDEN_WORDS), t.name
        assert t.annotations is not None and t.annotations.destructiveHint is False
        assert t.annotations.readOnlyHint is (t.name not in CREATE_ONLY_TOOLS), t.name


async def test_quark_save_type_enum(tmp_path):
    settings = Settings(storage_roots={"VideoStation": str(tmp_path), "share": str(tmp_path)}, state_dir=str(tmp_path))
    tools = {t.name: t for t in await build_server(settings).list_tools()}
    assert tools["quark_share_save"].inputSchema["properties"]["type"].get("enum") == ["movie", "tv", "anime"]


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


def test_quark_settings():
    s = Settings.from_env({})
    assert s.quark_cookie_file == "/secrets/quark/cookie" and s.quark_save_dir == "/media-mcp"
    assert s.quark_openlist_save_dir == "/mouse/quark/media-mcp" and s.openlist_downloading_dir == "/local/downloading"
    s = Settings.from_env({"QUARK_SAVE_DIR": "agent/inbox/", "MEDIA_MCP_MIN_FREE_BYTES": "0"})
    assert s.quark_save_dir == "/agent/inbox" and s.min_free_bytes == 0


@pytest.mark.parametrize("bad", ["/", "/a/../b", "./x", "a//b"])
def test_quark_save_dir_must_be_below_root(bad):
    with pytest.raises(ValueError):
        Settings.from_env({"QUARK_SAVE_DIR": bad})
