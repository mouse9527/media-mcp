import pytest

from media_mcp.release import (
    looks_executable,
    match_problems,
    parse_query,
    parse_resolution,
    parse_resolution_cjk,
    parse_seasons,
    parse_title,
    parse_years,
    release_groups,
    suspicious_words,
)


@pytest.mark.parametrize(
    "text, height",
    [
        ("Movie 2008 2160p UHD BluRay x265", 2160),
        ("Movie 4K HDR", 2160),
        ("[Group] Show - 01 (1080p) [ABCD].mkv", 1080),
        ("Show [WebRip 1920x1080 HEVC]", 1080),
        ("Show 720p WEB", 720),
        ("Show DVDRip", 480),
        ("Show 10bit AAC", None),
    ],
)
def test_parse_resolution(text, height):
    assert parse_resolution(text) == height


def test_parse_resolution_cjk_notes():
    assert parse_resolution_cjk("让子弹飞 1080P 国语中字") == 1080
    assert parse_resolution_cjk("让子弹飞 超清4K") == 2160
    assert parse_resolution_cjk("让子弹飞 蓝光原盘") == 1080
    assert parse_resolution_cjk("4k") == 2160 and parse_resolution_cjk("1080") == 1080
    assert parse_resolution_cjk("让子弹飞") is None


def test_parse_title_fields():
    p = parse_title("[LoliHouse] Sousou no Frieren - 01 [WebRip 1080p HEVC-10bit AAC][简繁内封字幕]")
    assert p.resolution == 1080 and p.codec == "HEVC" and p.audio == ["AAC"]
    assert p.subtitle_hint == ["简繁", "内封"]
    assert p.groups == ["LoliHouse"]
    assert not p.suspicious and not p.executable
    p = parse_title("Big.Buck.Bunny.2008.1080p.BluRay.DTS-HD.MA.5.1.x264-SPARKS")
    assert p.codec == "AVC" and "DTS" in p.audio and p.groups == ["SPARKS"] and p.years == {2008}
    assert parse_title("[喵萌奶茶屋&LoliHouse] 葬送的芙莉莲 [简日双语]").subtitle_hint == ["简体", "双语"]


def test_release_groups():
    assert release_groups("[喵萌奶茶屋&LoliHouse] 葬送的芙莉莲 - 04") == ["喵萌奶茶屋", "LoliHouse"]
    assert release_groups("【桜都字幕组】 Frieren 01") == ["桜都字幕组"]
    assert release_groups("Movie.2010.1080p.WEB-DL.x264-GRP.mkv") == ["GRP"]
    assert release_groups("Movie 2010 1080p") == []


def test_years_and_seasons():
    assert parse_years("Movie 2008 1080p 2160p") == {2008}
    assert parse_seasons("Show.S02E05.1080p") == {2}
    assert parse_seasons("某剧 第二季") == {2}
    assert parse_seasons("某剧 第十二季") == {12}
    assert parse_seasons("某剧 第3季") == {3}
    assert parse_seasons("Show Season 3") == {3}
    assert parse_seasons("Frieren 2nd Season") == {2}
    assert parse_seasons("Frieren - 01 [1080p]") == set()


def test_suspicious_and_executable():
    found = suspicious_words("让子弹飞 需安装播放器观看")
    assert "需安装播放器" in found and "安装播放器" not in found
    assert suspicious_words("Movie 解压密码 1234") == ["解压密码"]
    assert suspicious_words("Movie 1080p") == []
    assert looks_executable("Movie 1080p.exe") and looks_executable("setup.MSI ")
    assert not looks_executable("Movie 1080p.mkv")


def test_match_problems_name_year_season():
    q = parse_query("The Office S02")
    assert q.name == "The Office" and q.season == 2 and q.year is None
    assert match_problems(q, "The.Office.US.S02.1080p", parse_title("The.Office.US.S02.1080p")) == []
    problems = match_problems(q, "The.Office.US.S03.1080p", parse_title("The.Office.US.S03.1080p"))
    assert len(problems) == 1 and "季数对不上" in problems[0]
    assert "没有季数" in match_problems(q, "The.Office.US.1080p", parse_title("The.Office.US.1080p"))[0]
    assert "缺 office" in match_problems(q, "The.Officer.S02", parse_title("The.Officer.S02"))[0]

    q = parse_query("让子弹飞 2010")
    assert q.name == "让子弹飞" and q.year == 2010
    assert match_problems(q, "让子弹飞 (2010) 4K", parse_title("让子弹飞 (2010) 4K", cjk_note=True)) == []
    assert "年份对不上" in match_problems(q, "让子弹飞 2011", parse_title("让子弹飞 2011"))[0]
    assert match_problems(q, "让子弹飞 4K", parse_title("让子弹飞 4K")) == []  # no year in the title is no conflict
    assert "名称" in match_problems(q, "一出好戏 2010", parse_title("一出好戏 2010"))[0]

    # an explicit year argument wins over the query text
    assert parse_query("Dune", 2021).year == 2021
