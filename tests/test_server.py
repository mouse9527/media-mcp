import httpx
import pytest

from media_mcp.config import Settings
from media_mcp.guards import DAILY_LIMIT_NOTICE_MAX, daily_limit_sentence
from media_mcp.server import build_server, create_app

READ_TOOLS = {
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
    "media_search",  # M-916: queries public sites, changes nothing
    "media_search_sources",
}
TASK_TOOLS = {
    "media_download",
    "media_organize",
    "media_ingest",
    "media_job_cancel",
    "downloader_pause",
    "downloader_resume",
    "jellyfin_scan",
    "quark_share_save",  # creates new folders and copies into them (M-865)
}
FORBIDDEN_WORDS = ("delete", "remove", "rm", "move", "rename", "overwrite", "write", "upload")


def _settings(tmp_path, **kw):
    return Settings(storage_roots={"VideoStation": str(tmp_path), "share": str(tmp_path)}, state_dir=str(tmp_path), **kw)


async def test_tool_set_and_annotations(tmp_path):
    tools = await build_server(_settings(tmp_path)).list_tools()
    names = {t.name for t in tools}
    assert names == READ_TOOLS | TASK_TOOLS
    for t in tools:
        assert not any(w in t.name.split("_") for w in FORBIDDEN_WORDS), t.name
        assert t.annotations is not None
        if t.name in READ_TOOLS:
            assert t.annotations.readOnlyHint is True and t.annotations.destructiveHint is False
        else:
            assert t.annotations.readOnlyHint is False
            # only cancel removes anything (its own staging dir)
            assert t.annotations.destructiveHint is (t.name == "media_job_cancel")
        # the injected Context never shows up as a tool argument
        assert "ctx" not in (t.inputSchema.get("properties") or {})


async def test_download_type_enum(tmp_path):
    tools = {t.name: t for t in await build_server(_settings(tmp_path)).list_tools()}
    assert tools["media_download"].inputSchema["properties"]["type"].get("enum") == ["movie", "tv", "anime", "game", "other"]


async def test_task_tool_without_verified_caller_is_refused(tmp_path):
    mcp = build_server(_settings(tmp_path))
    with pytest.raises(Exception, match="no verified caller"):
        await mcp.call_tool("media_job_cancel", {"job_id": "x"})


async def test_app_requires_whitelisted_caller(tmp_path):
    app = create_app(_settings(tmp_path, auth_mode="router-header", allowed_callers={"sub-mouse": "mouse"}))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        assert (await client.get("/healthz")).json()["status"] == "ok"
        r = await client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                              headers={"x-mcp-router-caller": "sub-stranger"})
        assert r.status_code == 403


async def test_app_fails_closed_without_auth_config(tmp_path):
    app = create_app(_settings(tmp_path))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        r = await client.post("/mcp", json={}, headers={"x-mcp-router-caller": "sub-mouse"})
        assert r.status_code == 403 and "not configured" in r.json()["message"]


# ---------------------------------------------------------------- M-991: daily limit in model-facing text

LIMIT_TOOLS = ("media_download", "quark_share_save")


async def _model_text(settings):
    mcp = build_server(settings)
    tools = {t.name: t for t in await mcp.list_tools()}
    return mcp.instructions or "", tools


async def test_daily_limit_text_follows_the_configured_limit(tmp_path):
    instructions, tools = await _model_text(_settings(tmp_path, daily_job_limit=7))
    sentence = "At most 7 downloads / transfers per person per day (Asia/Shanghai)."
    assert sentence in instructions
    for name in LIMIT_TOOLS:
        assert sentence in tools[name].description, name
    assert "{DAILY_LIMIT}" not in instructions
    for t in tools.values():
        assert "{DAILY_LIMIT}" not in (t.description or ""), t.name
        assert "10 downloads" not in (t.description or ""), t.name  # nothing hard-coded left
    assert "10 downloads" not in instructions


async def test_default_limit_is_still_stated(tmp_path):
    instructions, tools = await _model_text(_settings(tmp_path))
    assert "At most 10 downloads / transfers per person per day" in instructions
    for name in LIMIT_TOOLS:
        assert "At most 10 downloads / transfers per person per day" in tools[name].description, name


@pytest.mark.parametrize("limit", [101, 1000000])
async def test_effectively_unlimited_daily_limit_is_not_mentioned(tmp_path, limit):
    instructions, tools = await _model_text(_settings(tmp_path, daily_job_limit=limit))
    texts = [instructions] + [t.description or "" for t in tools.values()]
    for text in texts:
        assert "per person per day" not in text
        assert str(limit) not in text
        assert "{DAILY_LIMIT}" not in text
    # the sentences around the slot still read normally
    assert "No size confirmation: tell the user the size_notice when it starts." in tools["quark_share_save"].description
    assert "expired candidates\n  (search again). With the download / Quark switch off" in instructions


def test_daily_limit_sentence_boundary():
    assert daily_limit_sentence(100) == " At most 100 downloads / transfers per person per day (Asia/Shanghai)."
    assert daily_limit_sentence(101) == ""
    assert DAILY_LIMIT_NOTICE_MAX == 100


async def test_quark_save_type_enum(tmp_path):
    tools = {t.name: t for t in await build_server(_settings(tmp_path)).list_tools()}
    assert tools["quark_share_save"].inputSchema["properties"]["type"].get("enum") == ["movie", "tv", "anime"]


async def test_storage_root_enum(tmp_path):
    settings = _settings(tmp_path)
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
    assert s.quark_save_dir == "/media-mcp" and s.quark_token_file == "/state/quark-open/token.json"
    assert s.quark_open_client_id == "third_party_agent" and len(s.quark_open_sign_key) == 32
    assert s.quark_openlist_save_dir == "/mouse/quark/media-mcp" and s.openlist_downloading_dir == "/local/downloading"
    s = Settings.from_env({"QUARK_SAVE_DIR": "agent/inbox/", "MEDIA_MCP_MIN_FREE_BYTES": "0", "MEDIA_MCP_STATE_DIR": "/data"})
    assert s.quark_save_dir == "/agent/inbox" and s.min_free_bytes == 0
    assert s.quark_token_file == "/data/quark-open/token.json"  # follows the state volume
    s = Settings.from_env({"QUARK_TOKEN_FILE": "/run/q/token.json", "QUARK_OPEN_CLIENT_ID": "c", "QUARK_OPEN_SIGN_KEY": "k"})
    assert (s.quark_token_file, s.quark_open_client_id, s.quark_open_sign_key) == ("/run/q/token.json", "c", "k")
    # M-936: no cookie and no OpenList admin token any more
    for gone in ("quark_cookie_file", "openlist_admin_token_file", "quark_openlist_storage", "quark_openlist_storage_id"):
        assert gone not in Settings.__dataclass_fields__
    with pytest.raises(ValueError):
        Settings.from_env({"QUARK_SAVE_DIR": "/a/../b"})


async def test_search_tool_schema(tmp_path):
    tools = {t.name: t for t in await build_server(_settings(tmp_path)).list_tools()}
    props = tools["media_search"].inputSchema["properties"]
    assert props["kind"].get("enum") == ["any", "movie", "tv", "anime", "game"]
    assert props["sources"]["items"].get("enum") == ["bt", "quark"]
    assert set(props) == {"query", "kind", "sources", "year", "resolution", "limit"}
    assert tools["media_search"].annotations.openWorldHint is True


async def test_search_tool_with_nothing_configured(tmp_path):
    mcp = build_server(_settings(tmp_path))
    result = await mcp.call_tool("media_search", {"query": "让子弹飞"})
    text = str(result)
    assert "unavailable" in text and "Prowlarr not configured" in text and "PanSou not configured" in text
    sources = await mcp.call_tool("media_search_sources", {})
    assert "PROWLARR_URL" in str(sources)


def test_search_settings_from_env():
    s = Settings.from_env({})
    assert s.prowlarr_url == "" and s.pansou_url == "" and s.search_candidate_ttl == 1800
    assert s.search_bt_sites == ("dmhy", "mikan", "acgrip", "nyaa", "thepiratebay")
    assert s.search_no_seeder_sites == ("dmhy", "mikan", "acgrip")
    assert "VCB-Studio" in s.search_trusted_groups and "喵萌奶茶屋" in s.search_trusted_groups
    s = Settings.from_env({
        "PROWLARR_URL": "http://prowlarr.media.svc:9696/",
        "PROWLARR_API_KEY": "k",
        "PANSOU_URL": "http://pansou.media.svc/",
        "MEDIA_SEARCH_NO_SEEDER_SITES": "",
        "MEDIA_SEARCH_TRUSTED_GROUPS": "VCB-Studio, Nekomoe kissaten",
        "MEDIA_SEARCH_BT_SITES": "Nyaa, dmhy",
        "MEDIA_SEARCH_QUARK_AD_SOURCES": "tg:Spam",
        "MEDIA_SEARCH_CANDIDATE_TTL": "600",
    })
    assert s.prowlarr_url == "http://prowlarr.media.svc:9696" and s.pansou_url == "http://pansou.media.svc"
    assert s.search_no_seeder_sites == ()  # set but empty: every site's counts are used
    assert s.search_trusted_groups == ("VCB-Studio", "Nekomoe kissaten")
    assert s.search_bt_sites == ("nyaa", "dmhy") and s.search_quark_ad_sources == ("tg:spam",)
    assert s.search_candidate_ttl == 600


@pytest.mark.parametrize(
    "name", ["QUARK_SAVE_DIR", "QUARK_OPENLIST_SAVE_DIR", "OPENLIST_DOWNLOADING_DIR"]
)
@pytest.mark.parametrize("bad", ["/mouse/quark/media\\inbox", "\\mouse\\quark", "/a/b\tc"])
def test_path_settings_refuse_backslash(name, bad):
    """M-936 review R2: OpenList reads a backslash as '/', so the setting would not be the path checked."""
    with pytest.raises(ValueError, match="backslash"):
        Settings.from_env({name: bad})


@pytest.mark.parametrize("bad", ["/", "/a/../b", "./x", "a//b"])
def test_quark_save_dir_must_be_below_root(bad):
    with pytest.raises(ValueError):
        Settings.from_env({"QUARK_SAVE_DIR": bad})
