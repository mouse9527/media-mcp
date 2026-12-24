"""media_search trust rules, de-duplication, ranking and source isolation (M-916, S11)."""

import base64
import json
from urllib.parse import parse_qs

import pytest
from search_fakes import (
    H1,
    H2,
    H3,
    H4,
    KEY,
    MOVIE_CATS,
    PanSouFake,
    ProwlarrFake,
    link,
    rel,
    service,
)

from media_mcp.acquire import CandidateAcquirer
from media_mcp.errors import MediaMCPError, NotFoundError
from media_mcp.search import CandidateStore, normalize_info_hash, normalize_quark_url, size_problem

GiB = 1024**3
MiB = 1024**2
CONFIGURED = {"prowlarr_url": "http://prowlarr.media.svc:9696", "prowlarr_api_key": KEY,
              "pansou_url": "http://pansou.media.svc"}


def by_title(result):
    return {c["title"]: c for c in result["candidates"]}


async def bt_search(releases, query="Sousou no Frieren", kind="anime", **kw):
    fake = ProwlarrFake(releases)
    svc = service(fake, **CONFIGURED)
    kw.setdefault("limit", 20)
    result = await svc.search(query, kind=kind, sources=["bt"], **kw)
    return result, fake, svc


# ---------------------------------------------------------------- BT: sites with seeder counts


async def test_seeded_site_high_medium_low():
    result, _, _ = await bt_search([
        rel(1, "[SubsPlease] Sousou no Frieren - 01 (1080p) [ABCD1234].mkv", seeders=120, leechers=4, info_hash=H1),
        rel(2, "Sousou no Frieren S01 1080p WEB x264", size=20 * GiB, seeders=5, info_hash=H2),
        rel(1, "[Dead] Sousou no Frieren - 02 (1080p).mkv", seeders=0, info_hash=H3),
    ])
    c = by_title(result)
    high = c["[SubsPlease] Sousou no Frieren - 01 (1080p) [ABCD1234].mkv"]
    assert high["trust"] == "high" and high["seeders"] == 120 and high["leechers"] == 4
    assert high["source"] == "prowlarr:nyaa" and high["resolution"] == "1080p" and high["info_hash"] == H1
    assert any("做种 120" in r for r in high["trust_reasons"])
    mid = c["Sousou no Frieren S01 1080p WEB x264"]
    assert mid["trust"] == "medium" and mid["source"] == "prowlarr:thepiratebay"
    assert any("做种只有 5" in r for r in mid["trust_reasons"])
    low = c["[Dead] Sousou no Frieren - 02 (1080p).mkv"]
    assert low["trust"] == "low" and any("做种数为 0" in w for w in low["warnings"])
    assert result["summary"] == {"shown": 3, "total": 3, "high": 1, "medium": 1, "low": 1,
                                 "hidden_bad_links": 0, "hidden_executables": 0}


@pytest.mark.parametrize(
    "title, size, reason",
    [
        ("Some Other Show - 01 (1080p).mkv", 1450000000, "标题和查询对不上"),  # name does not match
        ("Sousou no Frieren 1080p 解压密码在压缩包里", 1450000000, "可疑词"),  # suspicious words
        ("Sousou no Frieren - 01 (1080p).mkv", 10 * MiB, "大小与清晰度不符"),  # 10 MiB for 1080p
    ],
)
async def test_general_checks_cap_seeded_site_at_medium(title, size, reason):
    result, _, _ = await bt_search([rel(1, title, size=size, seeders=500, info_hash=H1)])
    cand = result["candidates"][0]
    assert cand["trust"] == "medium"
    assert any(reason in r for r in cand["trust_reasons"]), cand["trust_reasons"]


async def test_year_and_season_mismatch_cap_at_medium():
    result, _, _ = await bt_search(
        [rel(1, "Big.Buck.Bunny.2009.1080p.BluRay.x264-GRP", size=8 * GiB, seeders=50, info_hash=H1, categories=MOVIE_CATS)],
        query="Big Buck Bunny 2008", kind="movie",
    )
    assert result["candidates"][0]["trust"] == "medium"
    assert any("年份对不上" in r for r in result["candidates"][0]["trust_reasons"])

    result, _, _ = await bt_search([rel(1, "Sousou no Frieren S01 1080p WEB", size=20 * GiB, seeders=50, info_hash=H1)],
                                   query="Sousou no Frieren S02")
    assert result["candidates"][0]["trust"] == "medium"
    assert any("季数对不上" in r for r in result["candidates"][0]["trust_reasons"])


async def test_movie_size_plausibility():
    result, _, _ = await bt_search(
        [rel(1, "Big.Buck.Bunny.2008.1080p.BluRay.x264-GRP", size=50 * MiB, seeders=30, info_hash=H1, categories=MOVIE_CATS)],
        query="Big Buck Bunny", kind="movie",
    )
    cand = result["candidates"][0]
    assert cand["trust"] == "medium" and any("大小与清晰度不符" in w for w in cand["warnings"])
    assert size_problem("movie", 2160, 30 * GiB) == "" and size_problem("tv", 1080, 300 * MiB) == ""
    assert "大小未知" in size_problem("movie", 1080, None)
    assert size_problem("game", None, 5 * MiB) == ""


# ---------------------------------------------------------------- BT: sites without seeder counts


async def test_site_without_seeders_is_at_most_medium_even_when_whitelisted():
    title = "[LoliHouse] Sousou no Frieren - 01 [WebRip 1080p HEVC-10bit AAC][简繁内封字幕]"
    result, _, _ = await bt_search([rel(3, title, size=600 * MiB, seeders=37, info_hash=H1)])  # dmhy
    cand = result["candidates"][0]
    assert cand["trust"] == "medium" and cand["source"] == "prowlarr:dmhy"
    assert cand["seeders"] is None  # dmhy counts are not used
    assert "该站不提供做种数（dmhy）" in cand["trust_reasons"]
    assert "发布组在白名单（LoliHouse）" in cand["trust_reasons"]
    assert any("没有找到同一个种子" in r for r in cand["trust_reasons"])
    assert cand["subtitle_hint"] == ["简繁", "内封"] and cand["codec"] == "HEVC"


async def test_placeholder_seeders_of_mikan_are_ignored():
    title = "[喵萌奶茶屋&LoliHouse] 葬送的芙莉莲 / Sousou no Frieren - 04 [WebRip 1080p HEVC-10bit AAC][简繁日内封字幕]"
    result, _, _ = await bt_search([rel(4, title, size=500 * MiB, seeders=1, leechers=1, info_hash=H1)])  # mikan
    cand = result["candidates"][0]
    assert cand["seeders"] is None and cand["leechers"] is None
    assert cand["trust"] == "medium" and "该站不提供做种数（mikan）" in cand["trust_reasons"]


async def test_whitelisted_group_cross_checked_on_seeded_site_is_high():
    title = "[LoliHouse] Sousou no Frieren - 02 [WebRip 1080p HEVC-10bit AAC]"
    result, _, _ = await bt_search([
        rel(3, title, size=600 * MiB, info_hash=H1),  # dmhy
        rel(1, title, size=600 * MiB, seeders=40, leechers=2, info_hash=H1),  # nyaa, same torrent
    ])
    assert len(result["candidates"]) == 1
    cand = result["candidates"][0]
    assert cand["trust"] == "high", cand["trust_reasons"]
    assert cand["sources"] == ["prowlarr:nyaa", "prowlarr:dmhy"] and cand["seeders"] == 40
    assert any("已合并" in r for r in cand["trust_reasons"])


@pytest.mark.parametrize(
    "title, size, missing",
    [
        ("[SomeSubs] Sousou no Frieren - 03 [1080p]", 600 * MiB, "发布组不在白名单"),  # not whitelisted
        ("[LoliHouse] Sousou no Frieren - 03 [WebRip HEVC AAC]", 600 * MiB, "解析不出清晰度"),  # no resolution
    ],
)
async def test_no_seeder_site_needs_every_condition(title, size, missing):
    result, _, _ = await bt_search([
        rel(3, title, size=size, info_hash=H1),
        rel(1, title, size=size, seeders=40, info_hash=H1),
    ])
    cand = result["candidates"][0]
    assert cand["trust"] == "medium"
    assert any(missing in r for r in cand["trust_reasons"]), cand["trust_reasons"]


async def test_no_seeder_cross_check_needs_ten_seeders():
    title = "[LoliHouse] Sousou no Frieren - 05 [WebRip 1080p HEVC-10bit AAC]"
    result, _, _ = await bt_search([rel(5, title, size=600 * MiB, info_hash=H1), rel(1, title, size=600 * MiB, seeders=7, info_hash=H1)])
    cand = result["candidates"][0]
    assert cand["trust"] == "medium" and any("做种不到 10" in r for r in cand["trust_reasons"])


async def test_sites_without_seeders_are_configurable():
    # S9 may show Prowlarr returns real dmhy counts: then dmhy is dropped from the list and its counts count
    fake = ProwlarrFake([rel(3, "Sousou no Frieren - 01 (1080p).mkv", seeders=37, info_hash=H1)])
    svc = service(fake, search_no_seeder_sites=("mikan", "acgrip"), **CONFIGURED)
    cand = (await svc.search("Sousou no Frieren", kind="anime", sources=["bt"]))["candidates"][0]
    assert cand["seeders"] == 37 and cand["trust"] == "high"


async def test_trusted_groups_are_configurable():
    title = "[SomeSubs] Sousou no Frieren - 03 [1080p]"
    fake = ProwlarrFake([rel(3, title, size=600 * MiB, info_hash=H1), rel(1, title, size=600 * MiB, seeders=40, info_hash=H1)])
    svc = service(fake, search_trusted_groups=("SomeSubs",), **CONFIGURED)
    assert (await svc.search("Sousou no Frieren", kind="anime", sources=["bt"]))["candidates"][0]["trust"] == "high"


# ---------------------------------------------------------------- BT: de-duplication and filtering


async def test_same_info_hash_is_one_candidate_hex_or_base32():
    b32 = base64.b32encode(bytes.fromhex(H1)).decode()
    title = "[SubsPlease] Sousou no Frieren - 01 (1080p) [ABCD1234].mkv"
    result, _, _ = await bt_search([
        rel(1, title, seeders=120, info_hash=H1),
        rel(2, title, seeders=30, magnet=f"magnet:?xt=urn:btih:{b32}&dn=x"),  # TPB: hash only in the magnet, base32
        rel(5, title, info_hash=H1.upper()),  # acgrip
        rel(1, "[SubsPlease] Sousou no Frieren - 02 (1080p) [EF567890].mkv", seeders=99, info_hash=H2),
    ])
    assert len(result["candidates"]) == 2
    merged = by_title(result)[title]
    assert merged["sources"] == ["prowlarr:nyaa", "prowlarr:thepiratebay", "prowlarr:acgrip"]
    assert merged["seeders"] == 120 and merged["info_hash"] == H1
    assert normalize_info_hash(b32) == H1 and normalize_info_hash("nope") == ""


async def test_only_allowed_sites_are_queried_and_kept():
    result, fake, _ = await bt_search([
        rel(1, "Sousou no Frieren - 01 (1080p).mkv", seeders=50, info_hash=H1),
        rel(6, "Sousou no Frieren - 01 (1080p) 1337x.mkv", seeders=900, info_hash=H2),  # 1337x: not allowed
    ])
    search_req = next(r for r in fake.requests if r.url.path == "/api/v1/search")
    params = parse_qs(search_req.url.query.decode())
    assert params["indexerIds"] == ["1", "2", "3", "4", "5"]
    assert params["query"] == ["Sousou no Frieren"] and params["type"] == ["search"]
    assert [c["source"] for c in result["candidates"]] == ["prowlarr:nyaa"]


async def test_executable_titles_are_not_shown():
    result, _, _ = await bt_search([
        rel(1, "Sousou no Frieren - 01 (1080p).mkv", seeders=50, info_hash=H1),
        rel(1, "Sousou no Frieren 1080p Player Setup.exe", seeders=900, info_hash=H2),
    ])
    assert len(result["candidates"]) == 1 and result["summary"]["hidden_executables"] == 1


async def test_query_markers_are_not_sent_to_backends():
    _, fake, _ = await bt_search([], query="Sousou no Frieren S02 1080p")
    search_req = next(r for r in fake.requests if r.url.path == "/api/v1/search")
    assert parse_qs(search_req.url.query.decode())["query"] == ["Sousou no Frieren"]


# ---------------------------------------------------------------- secrets


async def test_no_api_key_or_internal_url_in_results():
    result, _, svc = await bt_search([
        rel(1, "[SubsPlease] Sousou no Frieren - 01 (1080p) [ABCD1234].mkv", seeders=120, info_hash=H1),
    ])
    dump = json.dumps(result, ensure_ascii=False)
    assert KEY not in dump and "prowlarr.media.svc" not in dump and "magnet:" not in dump and "apikey" not in dump
    cand = result["candidates"][0]
    assert cand["info_url"] == "https://site1.example/view/1"
    # the private part stays server side for the download step (S12)
    stored = svc.store.get(cand["candidate_id"])
    assert stored["private"]["listings"][0]["download_url"].startswith("http://prowlarr.media.svc:9696/1/download")
    assert stored["private"]["listings"][0]["magnet"].startswith("magnet:?xt=urn:btih:")
    assert stored["public"]["trust"] == "high" and stored["query"] == "Sousou no Frieren"


async def test_backend_errors_do_not_leak_the_key():
    fake = ProwlarrFake([])
    svc = service(fake, prowlarr_client=fake.client(key="wrong-key"), **CONFIGURED)
    result = await svc.search("Sousou no Frieren", sources=["bt"])
    assert result["sources"]["bt"]["status"] == "error"
    assert "API key rejected" in result["sources"]["bt"]["error"] and "wrong-key" not in json.dumps(result)


# ---------------------------------------------------------------- Quark


QUARK_LINKS = [
    link("https://pan.quark.cn/s/aaa111", "让子弹飞 (2010) 4K 高码率 国语中字"),
    link("https://pan.quark.cn/s/bbb222", "让子弹飞 1080P"),  # bad -> hidden
    link("https://pan.quark.cn/s/ccc333", "让子弹飞 1080P 收藏版"),  # locked -> low
    link("https://pan.quark.cn/s/ddd444", "让子弹飞 720P"),  # uncertain -> low
    link("https://pan.quark.cn/s/eee555?pwd=x1y2", "让子弹飞 加群看更多", source="tg:adchan"),  # suspicious -> medium
    link("https://pan.quark.cn/s/aaa111#/list", "让子弹飞 2010 4K", source="plugin:labi",
         datetime="2026-11-01T10:00:00Z"),  # same share as aaa111
    link("https://www.aliyundrive.com/s/zzz999", "让子弹飞 阿里"),  # not Quark -> dropped
    link("https://pan.quark.cn/s/fff666", "一出好戏 2018 1080P"),  # name mismatch -> medium
]
QUARK_STATES = {"https://pan.quark.cn/s/bbb222": "bad", "https://pan.quark.cn/s/ccc333": "locked",
                "https://pan.quark.cn/s/ddd444": "uncertain"}


async def quark_search(links=QUARK_LINKS, states=QUARK_STATES, query="让子弹飞", **settings):
    fake = PanSouFake(links, states=states)
    svc = service(pansou=fake, **{**CONFIGURED, **settings})
    return await svc.search(query, kind="movie", sources=["quark"], limit=20), fake


async def test_quark_trust_and_link_states():
    result, fake = await quark_search()
    c = {x["share_url"]: x for x in result["candidates"]}
    assert set(c) == {"https://pan.quark.cn/s/aaa111", "https://pan.quark.cn/s/ccc333", "https://pan.quark.cn/s/ddd444",
                      "https://pan.quark.cn/s/eee555", "https://pan.quark.cn/s/fff666"}
    assert result["summary"]["hidden_bad_links"] == 1
    good = c["https://pan.quark.cn/s/aaa111"]
    assert good["trust"] == "high" and good["link_status"] == "ok" and good["resolution"] == "2160p"
    assert good["sources"] == ["pansou:tg:goodchannel", "pansou:plugin:labi"]
    assert good["title"] == "让子弹飞 (2010) 4K 高码率 国语中字" and good["type"] == "quark"
    assert any("quark_share_info" in w for w in good["warnings"])
    assert c["https://pan.quark.cn/s/ccc333"]["trust"] == "low" and c["https://pan.quark.cn/s/ccc333"]["link_status"] == "locked"
    assert c["https://pan.quark.cn/s/ddd444"]["trust"] == "low"
    ad = c["https://pan.quark.cn/s/eee555"]
    assert ad["trust"] == "medium" and ad["passcode"] == "x1y2"
    assert c["https://pan.quark.cn/s/fff666"]["trust"] == "medium"
    # each share checked once, with its passcode
    checked = {i["url"]: i for i in fake.checked}
    assert len(fake.checked) == 6 and checked["https://pan.quark.cn/s/eee555"]["password"] == "x1y2"
    assert all(i["disk_type"] == "quark" for i in fake.checked)
    search_req = next(r for r in fake.requests if r.url.path == "/api/search")
    assert parse_qs(search_req.url.query.decode())["cloud_types"] == ["quark"]


async def test_trust_and_recommendation_say_that_they_do_not_look_at_the_content():
    """M-1049: a novel of the same name is as trustworthy as the series; the title tells them apart and the answer says so."""
    links = [link("https://pan.quark.cn/s/aaa111", "某剧 小说 全本 epub"), link("https://pan.quark.cn/s/bbb222", "某剧 全40集 1080P")]
    result, _ = await quark_search(links, {}, query="某剧")
    assert {c["trust"] for c in result["candidates"]} == {"high"}
    assert {c["title"] for c in result["candidates"]} == {"某剧 小说 全本 epub", "某剧 全40集 1080P"}
    assert "trust 和推荐都不看内容" in result["disclaimer"] and "quark_share_info" in result["disclaimer"]


async def test_quark_known_ad_source_is_never_high():
    links = [link("https://pan.quark.cn/s/aaa111", "让子弹飞 (2010) 4K", source="tg:spamchannel")]
    result, _ = await quark_search(links, {}, search_quark_ad_sources=("tg:spamchannel",))
    cand = result["candidates"][0]
    assert cand["trust"] == "medium" and any("广告名单" in r for r in cand["trust_reasons"])


async def test_quark_unchecked_links_are_low():
    result, fake = await quark_search(search_quark_check_limit=0)
    assert fake.checked == [] and {c["trust"] for c in result["candidates"]} == {"low"}
    assert {c["link_status"] for c in result["candidates"]} == {"unchecked"}


async def test_quark_check_failure_keeps_results_low():
    fake = PanSouFake(QUARK_LINKS, check_status=500)
    svc = service(pansou=fake, **CONFIGURED)
    result = await svc.search("让子弹飞", sources=["quark"], limit=20)
    assert result["sources"]["quark"]["status"] == "ok"
    assert {c["trust"] for c in result["candidates"]} == {"low"}
    assert any("夸克链接检查失败" in n for n in result["notes"])


async def test_quark_search_error_code():
    fake = PanSouFake(search_body={"code": 500, "message": "搜索失败"})
    svc = service(pansou=fake, **CONFIGURED)
    result = await svc.search("让子弹飞", sources=["quark"])
    assert result["sources"]["quark"]["status"] == "error" and "搜索失败" in result["sources"]["quark"]["error"]


def test_normalize_quark_url():
    assert normalize_quark_url("https://pan.quark.cn/s/abc123?pwd=9z9z") == ("https://pan.quark.cn/s/abc123", "9z9z")
    assert normalize_quark_url("https://pan.quark.cn/s/abc123#/list/share") == ("https://pan.quark.cn/s/abc123", "")
    assert normalize_quark_url("https://evil.example/s/abc123") == ("", "")
    assert normalize_quark_url("https://pan.quark.cn/list") == ("", "")


# ---------------------------------------------------------------- ranking / recommendation

R2160 = "Big.Buck.Bunny.2008.2160p.UHD.BluRay.x265-GRP"
R1080 = "Big.Buck.Bunny.2008.1080p.BluRay.x264-GRP"
R720 = "Big.Buck.Bunny.2008.720p.BluRay.x264-GRP"


async def movie_search(releases, **kw):
    fake = ProwlarrFake(releases)
    svc = service(fake, **CONFIGURED)
    kw.setdefault("limit", 20)
    return await svc.search("Big Buck Bunny", kind="movie", sources=["bt"], **kw)


def mrel(title, seeders, size, h):
    return rel(1, title, size=size, seeders=seeders, info_hash=h, categories=MOVIE_CATS)


async def test_no_resolution_asked_recommends_highest_resolution_among_high():
    result = await movie_search([mrel(R1080, 300, 10 * GiB, H1), mrel(R2160, 15, 30 * GiB, H2), mrel(R720, 900, 4 * GiB, H3)])
    first = result["candidates"][0]
    assert first["title"] == R2160 and first["recommended"] is True and first["trust"] == "high"
    assert result["recommendation"]["candidate_id"] == first["candidate_id"]
    assert "清晰度最高（2160p）" in first["recommend_reason"] and "做种 15" in first["recommend_reason"]
    assert [c["recommended"] for c in result["candidates"]].count(True) == 1
    # the rest: high ones by resolution, then seeders
    assert [c["title"] for c in result["candidates"]] == [R2160, R1080, R720]


async def test_high_beats_higher_resolution_medium():
    result = await movie_search([mrel(R2160, 5, 30 * GiB, H1), mrel(R1080, 300, 10 * GiB, H2)])
    assert result["candidates"][0]["title"] == R1080 and result["candidates"][0]["recommended"]
    assert result["candidates"][1]["trust"] == "medium"


async def test_medium_pool_when_no_high():
    result = await movie_search([mrel(R1080, 8, 10 * GiB, H1), mrel(R2160, 5, 30 * GiB, H2), mrel(R720, 0, 4 * GiB, H3)])
    rec = result["candidates"][0]
    assert rec["title"] == R2160 and rec["trust"] == "medium" and "没有高可信候选" in rec["recommend_reason"]
    assert result["candidates"][-1]["trust"] == "low"


async def test_requested_resolution_wins():
    result = await movie_search([mrel(R2160, 50, 30 * GiB, H1), mrel(R1080, 20, 10 * GiB, H2), mrel(R1080 + ".v2", 80, 11 * GiB, H3)],
                                resolution="1080p")
    rec = result["candidates"][0]
    assert rec["title"] == R1080 + ".v2" and rec["recommended"] and "按你要的 1080p" in rec["recommend_reason"]
    assert result["resolution"] == "1080p"
    assert [c["title"] for c in result["candidates"]][:2] == [R1080 + ".v2", R1080]


async def test_requested_resolution_missing_gives_no_recommendation():
    result = await movie_search([mrel(R2160, 50, 30 * GiB, H1)], resolution="720p")
    assert result["recommendation"]["candidate_id"] is None and "720p" in result["recommendation"]["reason"]
    assert not any(c["recommended"] for c in result["candidates"])


async def test_low_is_never_recommended():
    result = await movie_search([mrel(R2160, 0, 30 * GiB, H1)])
    assert result["recommendation"]["candidate_id"] is None


async def test_mixed_sources_rank_together():
    prowlarr = ProwlarrFake([mrel(R1080, 300, 10 * GiB, H1)])
    pansou = PanSouFake([link("https://pan.quark.cn/s/aaa111", "Big Buck Bunny 2008 4K")])
    svc = service(prowlarr, pansou, **CONFIGURED)
    result = await svc.search("Big Buck Bunny", kind="movie")
    assert [c["type"] for c in result["candidates"]] == ["quark", "bt"]  # both high, 2160p first
    assert result["candidates"][0]["recommended"] and "链接检查 ok" in result["candidates"][0]["recommend_reason"]
    assert "可信度" in result["disclaimer"] or "启发式" in result["disclaimer"]


async def test_limit_keeps_recommended():
    releases = [mrel(f"Big.Buck.Bunny.2008.1080p.BluRay.x264-G{i}", 100 + i, 10 * GiB, f"{i:040x}") for i in range(12)]
    releases.append(mrel(R2160, 11, 30 * GiB, H4))
    result = await movie_search(releases, limit=3)
    assert len(result["candidates"]) == 3 and result["candidates"][0]["title"] == R2160
    assert result["summary"]["total"] == 13 and result["summary"]["shown"] == 3


# ---------------------------------------------------------------- isolation / validation / store


async def test_unconfigured_source_does_not_block_the_other():
    pansou = PanSouFake([link("https://pan.quark.cn/s/aaa111", "让子弹飞 (2010) 4K")])
    svc = service(pansou=pansou, pansou_url="http://pansou.media.svc")
    result = await svc.search("让子弹飞")
    assert result["sources"]["bt"] == {"status": "unavailable", "error": "Prowlarr not configured"}
    assert result["sources"]["quark"]["status"] == "ok" and len(result["candidates"]) == 1


async def test_failing_source_does_not_block_the_other():
    prowlarr = ProwlarrFake([], search_status=500)
    pansou = PanSouFake([link("https://pan.quark.cn/s/aaa111", "让子弹飞 (2010) 4K")])
    svc = service(prowlarr, pansou, **CONFIGURED)
    result = await svc.search("让子弹飞")
    assert result["sources"]["bt"]["status"] == "error" and "HTTP 500" in result["sources"]["bt"]["error"]
    assert result["sources"]["quark"]["status"] == "ok" and len(result["candidates"]) == 1
    status = await svc.sources_status()
    assert "HTTP 500" in status["bt"]["last_error"]["message"] and status["quark"]["last_ok_at"]


async def test_nothing_configured():
    svc = service()
    result = await svc.search("让子弹飞")
    assert {v["status"] for v in result["sources"].values()} == {"unavailable"}
    assert result["candidates"] == [] and result["recommendation"]["candidate_id"] is None


@pytest.mark.parametrize(
    "kw",
    [{"query": ""}, {"query": "x" * 201}, {"query": "x", "kind": "music"}, {"query": "x", "sources": ["ed2k"]},
     {"query": "x", "resolution": "8K"}, {"query": "x", "year": 1500}],
)
async def test_validation(kw):
    with pytest.raises(MediaMCPError):
        await service().search(**kw)


def test_candidate_store_ttl():
    now = [1000.0]
    store = CandidateStore(1800, clock=lambda: now[0])
    cid = store.put({"title": "x"}, {"magnet": "magnet:?xt=urn:btih:" + H1}, caller="sub-mouse", query="x")
    assert cid.startswith("c-") and store.get(cid)["caller"] == "sub-mouse" and len(store) == 1
    now[0] += 1799
    assert store.get(cid)["private"]["magnet"].endswith(H1)
    now[0] += 2
    with pytest.raises(NotFoundError, match="expired"):
        store.get(cid)
    assert len(store) == 0


def test_candidate_store_is_bounded():
    store = CandidateStore(1800, max_entries=3)
    ids = [store.put({"n": i}, {}) for i in range(5)]
    assert len(store) == 3
    with pytest.raises(NotFoundError):
        store.get(ids[0])
    assert store.get(ids[-1])["public"] == {"n": 4}


async def test_candidates_record_the_caller():
    fake = ProwlarrFake([rel(1, "Sousou no Frieren - 01 (1080p).mkv", seeders=50, info_hash=H1)])
    svc = service(fake, **CONFIGURED)
    result = await svc.search("Sousou no Frieren", sources=["bt"], caller="sub-mouse")
    assert svc.store.get(result["candidates"][0]["candidate_id"])["caller"] == "sub-mouse"
    assert result["candidate_ttl_seconds"] == 1800


# ---------------------------------------------------------------- media_search_sources


async def test_sources_status_unconfigured():
    status = await service().sources_status()
    assert status["bt"]["available"] is False and "PROWLARR_URL" in status["bt"]["error"]
    assert status["quark"]["available"] is False and "PANSOU_URL" in status["quark"]["error"]
    assert status["bt"]["allowed_sites"] == ["dmhy", "mikan", "acgrip", "nyaa", "thepiratebay"]
    assert status["bt"]["sites_without_seeders"] == ["acgrip", "dmhy", "mikan"]
    assert "VCB-Studio" in status["bt"]["trusted_groups"]


async def test_sources_status_configured():
    prowlarr = ProwlarrFake(statuses=[{"id": 2, "indexerId": 2, "disabledTill": "2099-01-01T00:00:00Z",
                                       "mostRecentFailure": "2026-12-15T01:00:00Z", "initialFailure": "2026-12-15T00:00:00Z"}])
    svc = service(prowlarr, PanSouFake(), **CONFIGURED)
    status = await svc.sources_status()
    bt = status["bt"]
    assert bt["available"] is True and bt["missing_sites"] == ["thepiratebay"] and bt["ignored_indexers"] == ["1337x"]
    tpb = next(s for s in bt["sites"] if s["site"] == "thepiratebay")
    assert tpb["on_hold_until"] == "2099-01-01T00:00:00Z" and tpb["indexer"] == "The Pirate Bay"
    q = status["quark"]
    assert q["available"] is True and q["health"]["plugin_count"] == 3
    assert q["health"]["telegram"]["reachable"] is True
    assert KEY not in json.dumps(status)


# ---------------------------------------------------------------- review R1 (M-916)

TV_CATS = [{"id": 5000, "name": "TV", "subCategories": [{"id": 5040, "name": "TV/HD"}]}]
TV_4K = "Big.Buck.Bunny.2008.2160p.WEB.x265-GRP"


async def test_kind_conflict_caps_and_is_never_recommended():
    # R1 #1: asked for a movie, the site files the 4K release under TV
    result = await movie_search([rel(1, TV_4K, size=40 * GiB, seeders=500, info_hash=H1, categories=TV_CATS),
                                 mrel(R1080, 50, 10 * GiB, H2)])
    first = result["candidates"][0]
    assert first["title"] == R1080 and first["recommended"] and first["trust"] == "high"
    tv = by_title(result)[TV_4K]
    assert tv["trust"] == "medium" and tv["recommended"] is False and tv["kind"] == "tv"
    assert any("站点分类是剧集，不是电影" in r for r in tv["trust_reasons"])
    # alone it is still not recommended, even from the medium pool
    alone = await movie_search([rel(1, TV_4K, size=40 * GiB, seeders=500, info_hash=H1, categories=TV_CATS)])
    assert alone["recommendation"]["candidate_id"] is None


async def test_anime_filed_under_tv_is_no_conflict():
    result, _, _ = await bt_search([rel(1, "Sousou no Frieren - 01 (1080p).mkv", seeders=50, info_hash=H1, categories=TV_CATS)])
    assert result["candidates"][0]["trust"] == "high" and result["candidates"][0]["recommended"]


async def test_quark_asked_year_needs_evidence_in_a_note():
    # R1 #2: year=2021, a note without a year is no evidence
    fake = PanSouFake([link("https://pan.quark.cn/s/aaa111", "沙丘 4K"), link("https://pan.quark.cn/s/bbb222", "沙丘 2021 4K")])
    svc = service(pansou=fake, **CONFIGURED)
    result = await svc.search("沙丘", year=2021, kind="movie", sources=["quark"])
    c = {x["share_url"]: x for x in result["candidates"]}
    old = c["https://pan.quark.cn/s/aaa111"]
    assert old["trust"] == "medium" and any("备注里没有年份，确认不了是 2021 年的版本" in r for r in old["trust_reasons"])
    assert not any("年份对得上" in r for r in old["trust_reasons"])
    new = c["https://pan.quark.cn/s/bbb222"]
    assert new["trust"] == "high" and "备注里名称、年份对得上" in new["trust_reasons"] and new["recommended"]


async def test_bt_asked_year_needs_evidence_in_a_title():
    result, _, _ = await bt_search(
        [rel(1, "Big.Buck.Bunny.1080p.BluRay.x264-GRP", size=8 * GiB, seeders=50, info_hash=H1, categories=MOVIE_CATS)],
        query="Big Buck Bunny", kind="movie", year=2008,
    )
    cand = result["candidates"][0]
    assert cand["trust"] == "medium" and any("没有年份" in r for r in cand["trust_reasons"])


async def test_asked_season_one_needs_evidence():
    result, _, _ = await bt_search([rel(1, "Sousou no Frieren - 01 (1080p).mkv", seeders=50, info_hash=H1)],
                                   query="Sousou no Frieren S01")
    cand = result["candidates"][0]
    assert cand["trust"] == "medium" and any("确认不了是第 1 季" in r for r in cand["trust_reasons"])


async def test_merged_listing_with_other_season_is_a_conflict():
    # R1 #3: same torrent, nyaa says S01 (100 seeders), TPB says S02 (1 seeder); the user asked for S02
    result, _, svc = await bt_search([
        rel(1, "Sousou no Frieren S01 1080p WEB", size=20 * GiB, seeders=100, info_hash=H1),
        rel(2, "Sousou no Frieren S02 1080p WEB", size=20 * GiB, seeders=1, info_hash=H1),
    ], query="Sousou no Frieren S02")
    assert len(result["candidates"]) == 1
    cand = result["candidates"][0]
    assert cand["trust"] == "medium" and cand["title"] == "Sousou no Frieren S02 1080p WEB"
    assert any("季数对不上" in r for r in cand["trust_reasons"])
    # the shown listing is also the first one the download step uses
    stored = svc.store.get(cand["candidate_id"])
    assert stored["private"]["listings"][0]["title"] == "Sousou no Frieren S02 1080p WEB"


async def test_merged_title_in_another_language_is_no_conflict():
    result, _, _ = await bt_search([
        rel(3, "[LoliHouse] 葬送的芙莉莲 - 02 [WebRip 1080p HEVC-10bit AAC]", size=600 * MiB, info_hash=H1),  # dmhy
        rel(1, "[LoliHouse] Sousou no Frieren - 02 [WebRip 1080p HEVC-10bit AAC]", size=600 * MiB, seeders=40, info_hash=H1),
    ])
    cand = result["candidates"][0]
    assert cand["trust"] == "high", cand["trust_reasons"]
    assert cand["title"] == "[LoliHouse] Sousou no Frieren - 02 [WebRip 1080p HEVC-10bit AAC]"


async def test_merged_listings_with_different_resolutions():
    result, _, _ = await bt_search([
        rel(1, "Sousou no Frieren - 01 (1080p).mkv", seeders=50, info_hash=H1),
        rel(2, "Sousou no Frieren - 01 2160p.mkv", seeders=20, info_hash=H1),
    ])
    cand = result["candidates"][0]
    assert cand["trust"] == "medium" and cand["resolution"] == "1080p"
    assert any("清晰度不一样" in r for r in cand["trust_reasons"])


async def test_requested_resolution_is_listed_first_before_limit():
    # R1 #4: 1080p asked, limit 2, two medium 1080p and one high 4K -> both 1080p are returned
    result = await movie_search([mrel(R2160, 50, 30 * GiB, H1), mrel(R1080, 5, 10 * GiB, H2), mrel(R1080 + ".v2", 8, 11 * GiB, H3)],
                                resolution="1080p", limit=2)
    assert [c["title"] for c in result["candidates"]] == [R1080 + ".v2", R1080]
    assert result["candidates"][0]["recommended"] and result["summary"]["total"] == 3


# ---------------------------------------------------------------- review R2 (M-916)


async def test_no_seeder_listing_without_group_does_not_borrow_one():
    # R2 #1: the dmhy listing names no group; the nyaa listing of the same torrent says LoliHouse
    result, _, _ = await bt_search([
        rel(3, "Sousou no Frieren - 02 [WebRip 1080p HEVC-10bit AAC]", size=600 * MiB, info_hash=H1),  # dmhy
        rel(1, "[LoliHouse] Sousou no Frieren - 02 [WebRip 1080p HEVC-10bit AAC]", size=600 * MiB, seeders=40, info_hash=H1),
    ])
    cand = result["candidates"][0]
    assert cand["trust"] == "medium", cand["trust_reasons"]
    assert "发布组不在白名单（没有解析出发布组）" in cand["trust_reasons"]


async def test_quark_name_and_year_must_come_from_one_note():
    # R2 #2: same share, one note has the name, another note has the year
    fake = PanSouFake([link("https://pan.quark.cn/s/aaa111", "沙丘 4K"),
                       link("https://pan.quark.cn/s/aaa111", "银翼杀手 2021", source="tg:other")])
    svc = service(pansou=fake, **CONFIGURED)
    result = await svc.search("沙丘", year=2021, kind="movie", sources=["quark"])
    cand = result["candidates"][0]
    assert cand["trust"] == "medium" and cand["title"] == "沙丘 4K"
    assert any("写了名称的备注里没有年份" in r for r in cand["trust_reasons"])
    assert not any("年份对得上" in r for r in cand["trust_reasons"])


async def test_bt_name_and_year_must_come_from_one_title():
    result, _, _ = await bt_search([
        rel(1, "Big.Buck.Bunny.1080p.BluRay.x264-GRP", size=8 * GiB, seeders=50, info_hash=H1, categories=MOVIE_CATS),
        rel(2, "Other.Movie.2008.1080p.BluRay.x264-GRP", size=8 * GiB, seeders=50, info_hash=H1, categories=MOVIE_CATS),
    ], query="Big Buck Bunny 2008", kind="movie")
    cand = result["candidates"][0]
    assert cand["trust"] == "medium" and cand["title"] == "Big.Buck.Bunny.1080p.BluRay.x264-GRP"
    assert any("没有年份" in r for r in cand["trust_reasons"])


async def test_year_and_season_must_come_from_one_note():
    fake = PanSouFake([link("https://pan.quark.cn/s/aaa111", "某剧 2021 1080P"),
                       link("https://pan.quark.cn/s/aaa111", "某剧 第2季 1080P", source="tg:other")])
    svc = service(pansou=fake, **CONFIGURED)
    result = await svc.search("某剧 第2季", year=2021, kind="tv", sources=["quark"])
    cand = result["candidates"][0]
    assert cand["trust"] == "medium" and any("同时写明名称、年份和季数" in r for r in cand["trust_reasons"])
    # one note stating all three -> high
    fake = PanSouFake([link("https://pan.quark.cn/s/bbb222", "某剧 2021 第2季 1080P")])
    svc = service(pansou=fake, **CONFIGURED)
    result = await svc.search("某剧 第2季", year=2021, kind="tv", sources=["quark"])
    assert result["candidates"][0]["trust"] == "high", result["candidates"][0]["trust_reasons"]


async def test_every_note_about_the_wanted_title_goes_with_a_quark_candidate():
    """M-1084: only one is shown, and another one may contradict its season."""
    url = "https://pan.quark.cn/s/aaa111"
    fake = PanSouFake([link(url, "某剧 第1季 4K"), link(url, "某剧 第2季", source="tg:other"), link(url, "别的 第3季", source="tg:third"),
                       link("https://pan.quark.cn/s/bbb222", "某剧 1080P")])
    svc = service(pansou=fake, **CONFIGURED)
    result = await svc.search("某剧", kind="tv", sources=["quark"])
    metas = {c["share_url"]: CandidateAcquirer._meta("c", svc.store.get(c["candidate_id"]), True) for c in result["candidates"]}
    assert sorted(metas[url]["titles"]) == ["某剧 第1季 4K", "某剧 第2季"]
    assert "titles" not in metas["https://pan.quark.cn/s/bbb222"]
