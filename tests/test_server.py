import json
import re

import httpx
import pytest

from search_fakes import H1, KEY, ProwlarrFake, rel, service

from media_mcp.config import Settings
from media_mcp.guards import DAILY_LIMIT_NOTICE_MAX, daily_limit_sentence
from media_mcp.jobs import NEXT_CHECK_EXTRACT, NEXT_CHECK_INGEST, NEXT_CHECK_LATER, JobStore
from media_mcp.localtime import TIME_ZONE_LABEL, WRAPPED_ATTR, to_local
from media_mcp.server import AFTER_INGEST, FOLLOW_UP, ON_YOUR_OWN, WHEN_DOWNLOADED, build_server, create_app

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
    "media_extract",  # unpacks a download's archives inside its own staging dir (M-1021)
    "media_organize",
    "media_replace",  # exchanges library episodes for files of a download, when the user asked for it (M-1050)
    "media_ingest",
    "media_job_cancel",
    "media_staging_cleanup",  # deletes what an organized job left in its own staging dir (M-1047)
    "downloader_pause",
    "downloader_resume",
    "jellyfin_scan",
    "jellyfin_fetch_skip_times",  # has Jellyfin's plugin fetch skip times for what has none; never changes the ones there
    "quark_share_save",  # creates new folders and copies into them (M-865)
    "quark_transfer_recheck",  # a failed transfer whose files did arrive is downloaded again (M-1017)
    "quark_cleanup_retry",  # deletes one transfer's own Quark job folder again (M-994)
    "quark_drive_cleanup",  # the agent decides when one transfer's own Quark job folder is deleted (M-1003)
}
# tools that remove something: cancel and the staging cleanup (a job's own staging dir), the Quark cleanup retry and the agent's Quark cleanup
# (a transfer's own Quark job folder); media_replace deletes nothing but takes files out of the library
DESTRUCTIVE_TOOLS = {"media_job_cancel", "media_replace", "media_staging_cleanup", "quark_cleanup_retry", "quark_drive_cleanup"}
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
            assert t.annotations.destructiveHint is (t.name in DESTRUCTIVE_TOOLS)
        # the injected Context never shows up as a tool argument
        assert "ctx" not in (t.inputSchema.get("properties") or {})


async def test_download_type_enum(tmp_path):
    tools = {t.name: t for t in await build_server(_settings(tmp_path)).list_tools()}
    assert tools["media_download"].inputSchema["properties"]["type"].get("enum") == ["movie", "tv", "anime", "game", "other"]


async def test_task_tool_without_verified_caller_is_refused(tmp_path):
    mcp = build_server(_settings(tmp_path))
    with pytest.raises(Exception, match="no verified caller"):
        await mcp.call_tool("media_job_cancel", {"job_id": "x"})
    with pytest.raises(Exception, match="no verified caller"):
        await mcp.call_tool("quark_cleanup_retry", {"job_id": "x"})
    with pytest.raises(Exception, match="no verified caller"):
        await mcp.call_tool("quark_drive_cleanup", {"job_id": "x"})
    with pytest.raises(Exception, match="no verified caller"):
        await mcp.call_tool("quark_transfer_recheck", {"job_id": "x"})
    with pytest.raises(Exception, match="no verified caller"):
        await mcp.call_tool("media_extract", {"job_id": "x"})
    for dry_run in (True, False):
        with pytest.raises(Exception, match="no verified caller"):
            await mcp.call_tool("media_staging_cleanup", {"job_id": "x", "dry_run": dry_run})
    with pytest.raises(Exception, match="no verified caller"):
        await mcp.call_tool("media_replace", {"job_id": "x"})


async def test_agent_quark_cleanup_tool_text(tmp_path):
    """M-1003: the agent decides when, only by job_id; the text says when it may, to tell the user before and after,
    and Beijing time for the user."""
    tools = {t.name: t for t in await build_server(_settings(tmp_path)).list_tools()}
    tool = tools["quark_drive_cleanup"]
    assert set(tool.inputSchema["properties"]) == {"job_id"}  # no path, name or file id
    text = " ".join((tool.description or "").split())
    for phrase in ("only after the job's files are on the NAS", "safer once they are organized / in the library",
                   "Before calling, tell the user", "afterwards tell them the result", "Beijing time",
                   "into the Quark recycle bin", "already_deleted", "the job's status does not change"):
        assert phrase in text, phrase
    instructions = " ".join(build_server(_settings(tmp_path)).instructions.split())
    assert "quark_drive_cleanup(job_id)" in instructions and "tell the user before and after" in instructions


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
    assert tools["quark_share_save"].inputSchema["properties"]["type"].get("enum") == ["movie", "tv", "anime", "game"]


async def test_games_in_the_tool_text(tmp_path):
    """M-1026: where games go, only the games the user named, and names are never made up."""
    instructions, tools = await _model_text(_settings(tmp_path))
    save = " ".join(tools["quark_share_save"].description.split())
    assert "without select (or the folder_id of one game) it is refused" in save
    assert "save only the games the user named" in save and "share/games or share/switch/games already is refused" in save
    for text in (instructions, tools["media_job_status"].description, tools["media_organize"].description):
        text = " ".join(text.split())
        for phrase in ("puts them into share/games", "never make them up", "plan.games.kept_names"):
            assert phrase in text, phrase
    assert "their archives are not unpacked" in " ".join(tools["quark_share_info"].description.split())
    assert "game -> share/games/" in instructions and "game -> share/switch/games" not in instructions


async def test_quark_share_tools_take_a_part_of_the_share(tmp_path):
    """M-1025: how to go down a big share and save only a part of it."""
    instructions, tools = await _model_text(_settings(tmp_path))
    info, save = tools["quark_share_info"], tools["quark_share_save"]
    assert set(info.inputSchema["properties"]) == {"share_url", "passcode", "candidate_id", "folder_id", "cursor"}
    assert {"folder_id", "select"} <= set(save.inputSchema["properties"]) and save.inputSchema["required"] == ["type"]
    for phrase in ("complete=false", "ask which one", "`folder_id` = the folder_id of an entry", "next_cursor", "conflict=true"):
        assert phrase in " ".join(info.description.split()), phrase
    for phrase in ("Only a part of it", "always save just the part the user wants", "put id:<its id> in place of the name"):
        assert phrase in " ".join(save.description.split()), phrase
    assert "only shows its upper folders (complete=false)" in " ".join(instructions.split())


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
    assert s.games_check_timeout + s.quark_check_timeout < 120 and Settings.from_env({"GAMES_CHECK_TIMEOUT": "9"}).games_check_timeout == 9
    assert s.openlist_share_downloading_dir == ""  # M-1026: games by Quark only once the deployment sets it
    assert Settings.from_env({"OPENLIST_SHARE_DOWNLOADING_DIR": "/local/games-in/"}).openlist_share_downloading_dir == "/local/games-in"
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
    "name", ["QUARK_SAVE_DIR", "QUARK_OPENLIST_SAVE_DIR", "OPENLIST_DOWNLOADING_DIR", "OPENLIST_SHARE_DOWNLOADING_DIR"]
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


# ---------------------------------------------------------------- M-995: platform-neutral follow-up guidance

# Client / platform names and scheduling-tool names that must not appear in model-facing text: the caller may be
# any agent platform and decides itself how to come back later (Owner, 2026-12-21).
PLATFORM_OR_TOOL_NAMES = re.compile(
    r"\b(owui|open[ -]?webui|open-webui|timers?|cron\w*|litellm|multica|chatgpt|openai|claude|anthropic|gemini|"
    r"n8n|dify|langchain|mcp-router|\w+_(timer|schedule|scheduler|reminder|cron)\w*|(set|create|add)_\w+)\b",
    re.IGNORECASE,
)
FOLLOW_UP_TOOLS = ("media_download", "quark_share_save", "media_job_status")
WHEN_DOWNLOADED_TOOLS = ("media_job_status", "media_organize")


async def test_model_text_names_no_platform_or_scheduling_tool(tmp_path):
    instructions, tools = await _model_text(_settings(tmp_path))
    texts = {"instructions": instructions, "NEXT_CHECK_LATER": NEXT_CHECK_LATER, "NEXT_CHECK_INGEST": NEXT_CHECK_INGEST,
             "NEXT_CHECK_EXTRACT": NEXT_CHECK_EXTRACT}
    texts.update({name: t.description or "" for name, t in tools.items()})
    for where, text in texts.items():
        hit = PLATFORM_OR_TOOL_NAMES.search(text)
        assert hit is None, f"{where}: {hit.group(0)!r}"


def test_platform_name_check_catches_names():
    for text in ("use the OWUI timer", "Open WebUI", "set_timer(...)", "schedule via cron", "LiteLLM", "create_reminder"):
        assert PLATFORM_OR_TOOL_NAMES.search(text), text
    assert PLATFORM_OR_TOOL_NAMES.search(ON_YOUR_OWN) is None
    assert PLATFORM_OR_TOOL_NAMES.search(FOLLOW_UP) is None and PLATFORM_OR_TOOL_NAMES.search(WHEN_DOWNLOADED) is None


async def test_follow_up_guidance_is_in_the_tools_that_start_or_track_jobs(tmp_path):
    instructions, tools = await _model_text(_settings(tmp_path))
    for text in [instructions] + [tools[n].description for n in FOLLOW_UP_TOOLS]:
        assert FOLLOW_UP.strip() in text
    for text in [instructions] + [tools[n].description for n in WHEN_DOWNLOADED_TOOLS]:
        assert WHEN_DOWNLOADED.strip() in text
    for text in [instructions] + [t.description or "" for t in tools.values()]:
        assert "{FOLLOW_UP}" not in text and "{WHEN_DOWNLOADED}" not in text and "{ARCHIVES}" not in text
        assert "poll media_job_status" not in text  # come back later, do not loop in one turn


def test_follow_up_rules():
    # what the Owner asked for (M-995): self-arranged later check, the interval rule, the fallback, the tracking tool
    for phrase in (
        # M-1024 (Owner 2026-12-22): accepted is not started; a longer wait happens between turns
        "tell the user the download has started only once\ndownload_started is true",
        "a few minutes fit inside this turn. When the next check (below) is further away, have your platform run you\nagain at "
        "that time",
        "and end this turn",
        "if it has none, tell the user to ask you again later",
        "(progress.total_bytes - progress.completed_bytes) / progress.speed_bps",
        "between\n10 minutes and 2 hours",
        "in 30 minutes when the speed is 0 or the total is not known yet",
        "Track one job with media_job_status(job_id); media_job_list is only for finding a job_id",
    ):
        assert phrase in FOLLOW_UP, phrase
    # Owner decision 2026-12-21: organize + ingest only what is certain; since 2026-12-23 (M-1049) a few unclear files do not
    # hold up the others
    for phrase in ("title and year (tv / anime: also the season)", "Place what is certain", "name the certain ones in files=[...]",
                   "tell the user at the end which these are\nand why",
                   "Only when the title, year or season of the whole job is unclear, move nothing and ask",
                   # review R1 #1: Quark jobs carry no name; confirmed values go to the dry run and the real organize
                   "for a job without a name (Quark\ntransfers), from what the user confirmed or the chosen search result",
                   "Pass the same title / year (tv / anime: season) to media_organize(job_id, ..., dry_run=true)\n"
                   "and then to media_organize(job_id, ...) itself, run media_ingest(job_id)"):
        assert phrase in WHEN_DOWNLOADED, phrase
    # review R1: numbers fixed before a download cannot be changed any more, not even for a film
    for phrase in ("in a Quark transfer those of any file", "changing a single one refuses the whole call",
                   "A file whose fixed number is wrong gets no override", "season 0 (S00E01, ...), wherever a number can be given"):
        assert phrase in " ".join(WHEN_DOWNLOADED.split()), phrase
    assert "failed / cancelled ->\ntell the user why (error) and stop" in FOLLOW_UP


async def test_ingest_follow_up_stops_when_the_scan_times_out(tmp_path):
    """Review R1 #2: only `ingesting` gets another check; `done` is reported, a timeout back to `organized` is
    reported and checking stops. The same rule in the instructions, media_job_status, media_ingest and `next`."""
    for phrase in ("again only while it is still ingesting", "done -> tell the user it is in the library",
                   "back to organized -> it is not confirmed in the library", "ingest.missing", "ingest.error",
                   "stop checking", "never report it as in the library",
                   "normal shortly after many files were added", "ingest.result.not_numbered_yet"):
        assert phrase in NEXT_CHECK_INGEST, phrase
    assert AFTER_INGEST.strip() == "After media_ingest: " + NEXT_CHECK_INGEST + "."
    instructions, tools = await _model_text(_settings(tmp_path))
    for text in (instructions, tools["media_job_status"].description, tools["media_ingest"].description,
                 tools["media_organize"].description):
        assert AFTER_INGEST.strip() in text
    for text in [instructions, NEXT_CHECK_INGEST] + [t.description or "" for t in tools.values()]:
        assert "{AFTER_INGEST}" not in text
        assert "until done" not in text and "until `done`" not in text  # a timeout never reaches done


def test_next_hints_do_not_ask_for_polling():
    assert "poll" not in NEXT_CHECK_LATER
    assert "media_job_status(job_id)" in NEXT_CHECK_LATER and "ask again later" in NEXT_CHECK_LATER
    assert "poll" not in NEXT_CHECK_INGEST and "media_job_status(job_id)" in NEXT_CHECK_INGEST


# Owner 2026-12-21 (after a caller waited with a blocking command): no ban on any way of waiting; since 2026-12-22
# (M-1024) the text says that a wait of more than a few minutes belongs between turns, and leaves the means to the
# caller; and times for the user in their local time zone or as "in about N minutes".
NO_WAIT_BAN = re.compile(r"\b(do not|don't|never|must not|avoid|instead of)\b[^.;:]*\b(poll\w*|wait\w*|sleep\w*|block\w*)",
                         re.IGNORECASE)


async def test_waiting_is_left_to_the_caller(tmp_path):
    for phrase in ("Which of your platform's means you use is your\nchoice", "keeps the conversation busy",
                   "shows the user nothing meanwhile"):
        assert phrase in FOLLOW_UP, phrase
    for phrase in ("accepted, not started yet", "only once download_started is true",
                   "more than a few minutes away, have your platform run you again then and end this turn"):
        assert phrase in NEXT_CHECK_LATER, phrase
    instructions, tools = await _model_text(_settings(tmp_path))
    texts = {"instructions": instructions, "NEXT_CHECK_LATER": NEXT_CHECK_LATER, "NEXT_CHECK_INGEST": NEXT_CHECK_INGEST,
             "NEXT_CHECK_EXTRACT": NEXT_CHECK_EXTRACT}
    texts.update({name: t.description or "" for name, t in tools.items()})
    for where, text in texts.items():
        assert "sleep" not in text.lower(), where
        hit = NO_WAIT_BAN.search(text)
        assert hit is None, f"{where}: {hit.group(0)!r}"


def test_wait_ban_check_catches_bans():
    for text in ("do not keep polling now", "Never sleep in a turn", "avoid blocking waits", "instead of waiting here"):
        assert NO_WAIT_BAN.search(text), text


async def test_times_for_the_user_are_local(tmp_path):
    """Owner 2026-12-22: tool results carry Beijing time, and the text tells the caller to use it."""
    for phrase in ("every time media-mcp returns is already Beijing time (+08:00, see time_zone",
                   "`now` = the\ncurrent time, progress.eta_at = the estimated finish",
                   'Tell the user those clock times or "in about N minutes"',
                   "convert a UTC time from elsewhere (a trailing Z or +00:00",
                   "The digits in a job_id are UTC and not a time to tell",
                   "Next check in progress.remaining_minutes"):
        assert phrase in FOLLOW_UP, phrase
    assert "Beijing times media-mcp returns (+08:00)" in NEXT_CHECK_LATER and "never a UTC time" in NEXT_CHECK_LATER
    instructions, tools = await _model_text(_settings(tmp_path))
    for text in [instructions] + [tools[n].description for n in FOLLOW_UP_TOOLS]:
        assert "already Beijing time" in text
    # newer FastMCP versions dedent docstrings: compare with whitespace collapsed
    assert "All times are Beijing time (+08:00)" in " ".join(tools["media_job_status"].description.split())


UTC_LEFT = re.compile(r'\d{2}:\d{2}(?::\d{2})?(?:\.\d+)?(?:Z|[+-]00:?00)"')


def _utc_left(obj):
    """UTC timestamps still in a tool result (as JSON string values)."""
    return UTC_LEFT.findall(json.dumps(obj))


def _payload(result):
    blocks = result[0] if isinstance(result, tuple) else result  # (content, structured) on newer mcp versions
    return json.loads(next(b.text for b in blocks if getattr(b, "type", "") == "text"))


async def test_every_tool_result_goes_through_local_times(tmp_path):
    mcp = build_server(_settings(tmp_path))
    tools = mcp._tool_manager.list_tools()
    assert {t.name for t in tools} == READ_TOOLS | TASK_TOOLS
    for t in tools:
        assert getattr(t.fn, WRAPPED_ATTR, False), t.name


async def test_job_status_shows_beijing_time_now_and_eta(tmp_path):
    settings = _settings(tmp_path)
    store = JobStore(settings.state_dir)
    store.create(type="movie", source="magnet:?xt=urn:btih:1", job_id="dl", extra={"name": "Paperman (2012)"})
    store.update("dl", status="downloading", progress={"completed_bytes": 600, "total_bytes": 6600, "percent": 9.1,
                                                       "speed_bps": 10, "aria2_status": "active"})
    stored = store.get("dl")
    assert stored["created_at"].endswith("+00:00")  # the record itself stays UTC
    mcp = build_server(settings)
    job = _payload(await mcp.call_tool("media_job_status", {"job_id": "dl"}))
    assert not _utc_left(job), job  # no UTC timestamp left anywhere in the result
    assert job["time_zone"] == TIME_ZONE_LABEL
    assert job["created_at"] == to_local(stored["created_at"]) and job["created_at"].endswith("+08:00")
    assert [e["at"] for e in job["events"]] == [to_local(e["at"]) for e in stored["events"]]
    assert job["now"].endswith("+08:00") and job["progress"]["eta_at"].endswith("+08:00")
    assert job["progress"]["remaining_minutes"] == 10  # 6000 bytes left at 10 B/s = 600 s
    assert job["id"] == "dl" and job["name"] == "Paperman (2012)"  # the job id is not touched
    assert store.get("dl") == stored  # nothing written back

    listed = _payload(await mcp.call_tool("media_job_list", {}))
    assert not _utc_left(listed) and listed["time_zone"] == TIME_ZONE_LABEL and listed["now"].endswith("+08:00")
    assert listed["jobs"][0]["updated_at"] == to_local(stored["updated_at"])


async def test_storage_listing_keeps_names_and_shows_beijing_time(tmp_path):
    """Review R7 #1: an entry named like a time keeps its name (it can be browsed with it); only `modified`
    changes."""
    snap = "2026-12-21T10:22:00Z"
    (tmp_path / snap).mkdir()
    (tmp_path / snap / "a.mkv").write_bytes(b"x")
    mcp = build_server(_settings(tmp_path))
    listing = _payload(await mcp.call_tool("storage_list", {"root": "VideoStation", "path": ""}))
    entry = next(e for e in listing["entries"] if e["name"] == snap)
    assert entry["modified"].endswith("+08:00") and listing["time_zone"] == TIME_ZONE_LABEL
    inner = _payload(await mcp.call_tool("storage_list", {"root": "VideoStation", "path": entry["name"]}))
    assert [e["name"] for e in inner["entries"]] == ["a.mkv"] and inner["entries"][0]["modified"].endswith("+08:00")


async def test_search_sources_show_hold_and_failure_times_in_beijing_time(tmp_path):
    """Review R8: media_search_sources returns Prowlarr's hold end and last failure in Beijing time; the hold
    decision and the other fields are unchanged."""
    fake = ProwlarrFake(statuses=[{"id": 2, "indexerId": 2, "disabledTill": "2099-01-01T00:00:00Z",
                                   "mostRecentFailure": "2026-12-15T01:00:00Z", "initialFailure": "2026-12-15T00:00:00Z"}])
    configured = {"prowlarr_url": "http://prowlarr.media.svc:9696", "prowlarr_api_key": KEY}
    mcp = build_server(_settings(tmp_path, **configured), search=service(fake, **configured))
    status = _payload(await mcp.call_tool("media_search_sources", {}))
    bt = status["bt"]
    tpb = next(s for s in bt["sites"] if s["site"] == "thepiratebay")
    assert tpb["on_hold_until"] == "2099-01-01T08:00:00+08:00"
    assert tpb["last_failure"] == "2026-12-15T09:00:00+08:00"
    assert tpb["indexer"] == "The Pirate Bay" and bt["missing_sites"] == ["thepiratebay"]  # still on hold
    assert status["time_zone"] == TIME_ZONE_LABEL and not _utc_left(status), _utc_left(status)


async def test_search_release_time_without_offset_is_shown_in_beijing_time(tmp_path):
    """Review R7 #2: Prowlarr may send publishDate without an offset; ranking reads it as UTC, so the caller is
    shown that instant in Beijing time instead of the bare value."""
    fake = ProwlarrFake([rel(1, "[SubsPlease] Sousou no Frieren - 01 (1080p) [ABCD1234].mkv", seeders=120,
                             info_hash=H1, published="2026-12-21T10:22:00")])
    configured = {"prowlarr_url": "http://prowlarr.media.svc:9696", "prowlarr_api_key": KEY}
    mcp = build_server(_settings(tmp_path, **configured), search=service(fake, **configured))
    found = _payload(await mcp.call_tool("media_search", {"query": "Sousou no Frieren", "kind": "anime",
                                                          "sources": ["bt"]}))
    assert found["candidates"], found
    assert {c["published"] for c in found["candidates"]} == {"2026-12-21T18:22:00+08:00"}
    assert not any(k.endswith("_time_zone") for c in found["candidates"] for k in c)
    assert found["time_zone"] == TIME_ZONE_LABEL


async def test_job_list_carries_progress(tmp_path):
    settings = _settings(tmp_path)
    store = JobStore(settings.state_dir)
    store.create(type="movie", source="magnet:?xt=urn:btih:1", job_id="dl")
    store.update("dl", status="downloading", progress={"completed_bytes": 5, "total_bytes": 10, "percent": 50.0,
                                                       "speed_bps": 1, "aria2_status": "active"})
    mcp = build_server(settings)
    listed = _payload(await mcp.call_tool("media_job_list", {}))
    job = listed["jobs"][0]
    assert job["id"] == "dl" and job["progress"]["percent"] == 50.0 and job["progress"]["speed_bps"] == 1


# ---------------------------------------------------------------- M-1024: fewer stops on the way to the library


async def test_text_for_slow_jobs_and_multi_season_packs(tmp_path):
    instructions, tools = await _model_text(_settings(tmp_path))
    flat = {name: " ".join((t.description or "").split()) for name, t in tools.items()}
    flat["instructions"] = " ".join(instructions.split())
    for name in ("instructions", *FOLLOW_UP_TOOLS):
        for phrase in ("search again with media_search using other wordings", "give the user the sources you found",
                       "The user decides whether to switch", "cancelled only when the user says so"):
            assert phrase in flat[name], (name, phrase)
    for name in ("instructions", *WHEN_DOWNLOADED_TOOLS):
        for phrase in ("work out the season and episode of every video file yourself from its folder and file name",
                       "files where these leave a real doubt stay in the job's folder"):
            assert phrase in flat[name], (name, phrase)
    assert "Only when the user asked to cancel it" in flat["media_job_cancel"]
    assert "episode_overrides" in tools["media_download"].inputSchema["properties"]
    assert "download_started" in flat["media_job_status"] and "`slow` =" in flat["media_job_status"]


async def test_job_status_shows_slow_and_not_the_marks(tmp_path):
    settings = _settings(tmp_path)
    store = JobStore(settings.state_dir)
    store.create(type="anime", source="magnet:?xt=urn:btih:1", job_id="dl")
    store.update("dl", status="downloading", pace=[{"at": "2026-12-21T00:00:00+00:00", "bytes": 5}],
                 progress={"completed_bytes": 5, "total_bytes": 10**12, "percent": 0.0, "speed_bps": 0, "aria2_status": "active"})
    job = _payload(await build_server(settings).call_tool("media_job_status", {"job_id": "dl"}))
    assert job["slow"]["problem"].startswith("almost no speed") and "media_search" in job["slow"]["what_to_do"]
    assert job["download_started"] is True and "pace" not in job and job["status"] == "downloading"


# ---------------------------------------------------------------- M-1049: one sentence from the user is enough


async def test_the_agent_handles_a_download_by_itself(tmp_path):
    """In the tools' own descriptions: a gateway may replace the instructions."""
    instructions, tools = await _model_text(_settings(tmp_path))
    flat = {name: " ".join((t.description or "").split()) for name, t in tools.items()}
    flat["instructions"] = " ".join(instructions.split())
    for name in ("instructions", "media_search", "media_download", "quark_share_save"):
        assert " ".join(ON_YOUR_OWN.split()) in flat[name], name
    for phrase in ("Take it all the way into the library yourself", "Choose the source yourself", "Ask only when the name fits several",
                   "would have to be deleted, or replaced without the user having asked for that", "login, space or payment"):
        assert phrase in " ".join(ON_YOUR_OWN.split()), phrase
    for name, text in flat.items():
        assert "{ON_YOUR_OWN}" not in text and "exactly one high" not in text and "move nothing: tell" not in text, name
    for name in ("media_download", "quark_share_save"):  # what stays the user's choice
        assert "medium / low one only when the user picked it (`user_confirmed=true`, never set it on your own)" in flat[name], name
    assert "has shown the very folder you save completely and without `refused`" in flat["quark_share_save"]
    for phrase in ("`recommended` compares resolutions, nothing else", "A novel, audiobook, comic, soundtrack or film",
                   "look first which episodes the library has"):
        assert phrase in flat["media_search"], phrase


# ---------------------------------------------------------------- M-1029: facts and a free choice, no rule for duplicates


async def test_organize_text_states_facts_and_leaves_the_decision(tmp_path):
    instructions, tools = await _model_text(_settings(tmp_path))
    assert "files" in tools["media_organize"].inputSchema["properties"]
    for text in (instructions, tools["media_organize"].description, tools["media_job_status"].description):
        flat = " ".join(text.split())
        for phrase in ("What to do is your decision", "null = not known", "which does not mean none", "files=[...] places only the files you name"):
            assert phrase in flat, phrase
    assert "`partial` = a job organized in part" in " ".join(tools["media_job_status"].description.split())


# ---------------------------------------------------------------- M-1071: asked once is enough, a doubt needs the user's own word


async def test_the_text_about_exchanging_library_episodes(tmp_path):
    instructions, tools = await _model_text(_settings(tmp_path))
    flat = {name: " ".join((t.description or "").split()) for name, t in tools.items()}
    flat["instructions"] = " ".join(instructions.split())
    tool = tools["media_replace"]
    assert {"plan_id", "user_asked", "user_approved_episodes", "user_confirmed"} <= set(tool.inputSchema["properties"])
    assert tool.inputSchema["properties"]["user_asked"]["default"] is False and tool.inputSchema["required"] == ["job_id"]
    for phrase in ("Only when the user asked to have this series or these episodes exchanged", "do not ask again and do not show the list first",
                   "never your own idea", "is no such request", "the old files are kept and can be put back", "together at the end",
                   "user_asked does not cover it", "only when they said yes to it its plan_id with user_confirmed=true, which is for this alone"):
        assert phrase in flat["media_replace"], phrase
    # M-1084: when it asks about the season, and how a transfer states it
    for phrase in ("it is not certain which season and episode it is", "It is not when only you say it now, when these disagree"):
        assert phrase in flat["media_replace"], phrase
    assert "season" in tools["quark_share_save"].inputSchema["properties"]
    for phrase in ("Leave it out when you are only guessing", "that the library holds just one, does not make it season 1", "cannot be added later"):
        assert phrase in flat["quark_share_save"], phrase
    for name in ("instructions", *WHEN_DOWNLOADED_TOOLS):
        for phrase in ("do it without another question; only episodes with a doubt wait for their word",
                       "When they did not ask for it, exchange nothing"):
            assert phrase in flat[name], (name, phrase)
    for name, text in flat.items():  # what it said before
        for phrase in ("only after the user agreed to that list", "Every exchange needs their yes", "only when they agreed call it",
                       "have the user look at it"):
            assert phrase not in text, (name, phrase)
