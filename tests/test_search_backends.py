"""Contract tests for the Prowlarr / PanSou clients against fixed upstream responses (M-916)."""

import json
from urllib.parse import parse_qs

import httpx
import pytest
from search_fakes import H1, HEALTH, INDEXERS, KEY, NYAA_RELEASE, PANSOU_URL, PROWLARR_URL, PanSouFake, ProwlarrFake, link

from media_mcp.errors import BackendError, ConfigError
from media_mcp.pansou import PanSouClient
from media_mcp.prowlarr import ProwlarrClient, site_key


async def test_prowlarr_indexers_and_key_header():
    fake = ProwlarrFake()
    out = await fake.client().indexers()
    assert [(x["id"], x["site"], x["enabled"]) for x in out] == [
        (1, "nyaa", True), (2, "thepiratebay", True), (3, "dmhy", True), (4, "mikan", True), (5, "acgrip", True),
        (6, "1337x", True),
    ]
    req = fake.requests[0]
    assert req.headers["X-Api-Key"] == KEY and KEY not in str(req.url)


async def test_prowlarr_search_request_and_raw_release():
    fake = ProwlarrFake([NYAA_RELEASE])
    out = await fake.client().search("Sousou no Frieren", [1, 3], limit=50)
    assert out == [NYAA_RELEASE]
    req = fake.requests[0]
    assert req.url.path == "/api/v1/search"
    assert parse_qs(req.url.query.decode()) == {"query": ["Sousou no Frieren"], "type": ["search"], "limit": ["50"],
                                               "indexerIds": ["1", "3"]}


async def test_prowlarr_indexer_status():
    fake = ProwlarrFake(statuses=[{"id": 9, "indexerId": 2, "disabledTill": "2099-01-01T00:00:00Z",
                                   "mostRecentFailure": "2026-12-15T01:00:00Z", "initialFailure": None}])
    assert await fake.client().indexer_status() == {
        2: {"disabled_till": "2099-01-01T00:00:00Z", "most_recent_failure": "2026-12-15T01:00:00Z"}
    }


async def test_prowlarr_errors():
    fake = ProwlarrFake()
    with pytest.raises(BackendError, match="API key rejected") as exc:
        await fake.client(key="nope").indexers()
    assert "nope" not in str(exc.value)
    with pytest.raises(ConfigError, match="PROWLARR_API_KEY"):
        await ProwlarrClient(PROWLARR_URL, "").indexers()
    with pytest.raises(BackendError, match="HTTP 500"):
        await ProwlarrFake(search_status=500).client().search("x", [1])

    def boom(request):
        raise httpx.ConnectError("refused")

    with pytest.raises(BackendError, match="ConnectError"):
        await ProwlarrClient(PROWLARR_URL, KEY, transport=httpx.MockTransport(boom)).indexers()

    def not_json(request):
        return httpx.Response(200, text="<html>")

    with pytest.raises(BackendError, match="non-JSON"):
        await ProwlarrClient(PROWLARR_URL, KEY, transport=httpx.MockTransport(not_json)).indexers()


def test_site_key():
    assert site_key("nyaasi", "Nyaa.si") == "nyaa"
    assert site_key("", "The Pirate Bay") == "thepiratebay"
    assert site_key("acgrip") == "acgrip" and site_key("", "ACG.RIP") == "acgrip"
    assert site_key("mikan") == "mikan" and site_key("1337x") == "1337x"
    assert {ix["definitionName"] for ix in INDEXERS} >= {"nyaasi", "thepiratebay", "dmhy", "mikan", "acgrip"}


async def test_pansou_search_request_and_merge_response():
    links = [link("https://pan.quark.cn/s/aaa111", "让子弹飞 4K", password="1234"), {"url": "", "note": "empty"}]
    fake = PanSouFake(links)
    out = await fake.client().search_quark("让子弹飞")
    assert out == [links[0]]
    req = fake.requests[0]
    assert req.method == "GET" and req.url.path == "/api/search"
    assert parse_qs(req.url.query.decode()) == {"kw": ["让子弹飞"], "cloud_types": ["quark"], "res": ["merge"], "src": ["all"]}
    assert "authorization" not in req.headers


async def test_pansou_token_is_sent_when_set():
    fake = PanSouFake([])
    await PanSouClient(PANSOU_URL, "jwt-token", transport=httpx.MockTransport(fake.handler)).search_quark("x")
    assert fake.requests[0].headers["authorization"] == "Bearer jwt-token"


async def test_pansou_search_without_quark_group():
    fake = PanSouFake(search_body={"code": 0, "message": "success", "data": {"total": 0}})
    assert await fake.client().search_quark("x") == []


async def test_pansou_check_links_request_and_response():
    fake = PanSouFake(states={"https://pan.quark.cn/s/bbb": "bad", "https://pan.quark.cn/s/ccc": "weird"})
    out = await fake.client().check_links([("https://pan.quark.cn/s/aaa", ""), ("https://pan.quark.cn/s/bbb", "x1"),
                                           ("https://pan.quark.cn/s/ccc", "")])
    req = fake.requests[0]
    assert req.method == "POST" and req.url.path == "/api/check/links"
    assert json.loads(req.content) == {"items": [
        {"disk_type": "quark", "url": "https://pan.quark.cn/s/aaa", "password": ""},
        {"disk_type": "quark", "url": "https://pan.quark.cn/s/bbb", "password": "x1"},
        {"disk_type": "quark", "url": "https://pan.quark.cn/s/ccc", "password": ""},
    ]}
    assert out["https://pan.quark.cn/s/aaa"]["state"] == "ok"
    assert out["https://pan.quark.cn/s/bbb"] == {"state": "bad", "summary": "链接失效",
                                                 "normalized_url": "https://pan.quark.cn/s/bbb"}
    assert out["https://pan.quark.cn/s/ccc"]["state"] == "uncertain"  # unknown states are treated as uncertain


async def test_pansou_check_links_chunks_at_256():
    fake = PanSouFake()
    items = [(f"https://pan.quark.cn/s/x{i}", "") for i in range(300)]
    out = await fake.client().check_links(items)
    assert len(out) == 300 and len([r for r in fake.requests if r.url.path == "/api/check/links"]) == 2


async def test_pansou_health():
    out = await PanSouFake().client().health()
    assert out["status"] == "ok" and out["plugin_count"] == HEALTH["plugin_count"]
    assert out["telegram"] == {"reachable": True, "reason": "", "checked_at": "2026-12-15T02:00:00Z"}
    assert "channels" not in out  # channel names are not passed through


async def test_pansou_errors():
    with pytest.raises(ConfigError, match="PANSOU_URL"):
        await PanSouClient("").search_quark("x")
    with pytest.raises(BackendError, match="HTTP 500"):
        await PanSouFake(check_status=500).client().check_links([("https://pan.quark.cn/s/a", "")])

    def unauthorized(request):
        return httpx.Response(401, json={"error": "未授权"})

    with pytest.raises(BackendError, match="auth required"):
        await PanSouClient(PANSOU_URL, transport=httpx.MockTransport(unauthorized)).search_quark("x")


def test_release_template_is_a_real_prowlarr_shape():
    # guard against the fixture drifting from what the client reads
    for key in ("guid", "indexerId", "indexer", "title", "size", "publishDate", "downloadUrl", "infoUrl",
                "categories", "magnetUrl", "infoHash", "seeders", "leechers", "protocol"):
        assert key in NYAA_RELEASE
    assert NYAA_RELEASE["infoHash"] == H1
