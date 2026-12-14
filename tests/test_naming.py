import pytest

from media_mcp.errors import ConflictError, MediaMCPError
from media_mcp.naming import (
    check_category,
    clean_name,
    find_same_title,
    parse_episode,
    plan_game,
    plan_movie,
    plan_other,
    plan_series,
)


def f(path, size=10):
    return {"path": path, "size": size}


@pytest.mark.parametrize(
    "name,expected",
    [
        ("Show.S01E02.1080p.WEB-DL.x265.mkv", (1, 2)),
        ("show s2 e10.mkv", (2, 10)),
        ("Show.1x05.mkv", (1, 5)),
        ("某剧 第12集.mp4", (None, 12)),
        ("Show.EP07.mkv", (None, 7)),
        ("[Group] Anime - 05 [1080p].mkv", (None, 5)),
        ("[Group][Anime][03][1080p].mkv", (None, 3)),
        ("08.mp4", (None, 8)),
        ("Movie.2160p.HEVC.mkv", None),
    ],
)
def test_parse_episode(name, expected):
    assert parse_episode(name) == expected


def test_clean_name_strips_path_characters():
    assert clean_name('  A/B: "C"? ') == "A B C"
    with pytest.raises(MediaMCPError):
        clean_name("../")
    with pytest.raises(MediaMCPError):
        clean_name("")


def test_find_same_title_ignores_tmdb_and_year():
    entries = ["Film (2020) [tmdbid-1]", "Film (2010)", "Other (2020)"]
    assert find_same_title(entries, "film", 2020) == ["Film (2020) [tmdbid-1]"]
    assert find_same_title(entries, "Film", None) == ["Film (2010)", "Film (2020) [tmdbid-1]"]


def test_plan_movie_picks_main_video_and_sidecars():
    files = [f("a/Film.2020.mkv", 1000), f("a/Film.2020.chi.srt", 1), f("a/sample.mkv", 5), f("a/info.nfo", 1)]
    plan = plan_movie(files, title="Film", year=2020, tmdb_id=42, library_entries=[])
    assert plan["dest"] == "Movie/Film (2020) [tmdbid-42]"
    assert [(m["from"], m["to"]) for m in plan["moves"]] == [
        ("a/Film.2020.mkv", "Movie/Film (2020) [tmdbid-42]/Film (2020).mkv"),
        ("a/Film.2020.chi.srt", "Movie/Film (2020) [tmdbid-42]/Film (2020).chi.srt"),
    ]
    assert sorted(plan["left"]) == ["a/info.nfo", "a/sample.mkv"]
    assert plan["must_not_exist"] == ["Movie/Film (2020) [tmdbid-42]"]


def test_plan_movie_flags_existing_title_without_tmdb():
    plan = plan_movie([f("x.mkv")], title="Film", year=2020, tmdb_id=42, library_entries=["Film (2020)"])
    assert "Movie/Film (2020)" in plan["must_not_exist"]


def test_plan_movie_needs_video():
    with pytest.raises(MediaMCPError, match="no video"):
        plan_movie([f("x.txt")], title="Film", year=None, tmdb_id=None, library_entries=[])


def test_plan_series_reuses_folder_and_overrides():
    files = [f("E1.mkv"), f("weird name.mkv"), f("Show.S02E03.mkv")]
    plan = plan_series(files, library="TV", title="Show", year=None, tmdb_id=None, season=1,
                       episode_overrides={"weird name.mkv": "S01E09"}, library_entries=["Show (2019) [tmdbid-5]"])
    tos = sorted(m["to"] for m in plan["moves"])
    assert tos == [
        "TV/Show (2019) [tmdbid-5]/Season 01/Show S01E01.mkv",
        "TV/Show (2019) [tmdbid-5]/Season 01/Show S01E09.mkv",
        "TV/Show (2019) [tmdbid-5]/Season 02/Show S02E03.mkv",
    ]


def test_plan_series_unparsed_and_duplicates():
    with pytest.raises(MediaMCPError, match="episode_overrides"):
        plan_series([f("finale.mkv")], library="Anime", title="A", year=None, tmdb_id=None, season=None,
                    episode_overrides=None, library_entries=[])
    with pytest.raises(ConflictError, match="same name"):
        plan_series([f("A.S01E01.mkv"), f("b/A.S01E01.mkv")], library="Anime", title="A", year=None, tmdb_id=None,
                    season=None, episode_overrides=None, library_entries=[])


def test_plan_game_names_base_update_dlc():
    files = [f("Game [0100AAAA00000000][v0].nsp"), f("Game Update [0100AAAA00000800][v65536].nsp"),
             f("Game DLC [0100AAAA00001001][v0].nsp")]
    plan = plan_game(files, name="", title_id="", version="", library_entries=[])
    assert sorted(m["to"] for m in plan["moves"]) == [
        "switch/games/Game [0100AAAA00000000][v0].nsp",
        "switch/games/[DLC] Game DLC [0100AAAA00001001][v0].nsp",
        "switch/games/[UPD] Game Update [0100AAAA00000800][v65536].nsp",
    ]
    with pytest.raises(ConflictError, match="already holds"):
        plan_game([files[0]], name="", title_id="", version="", library_entries=["Old Name [0100AAAA00000000][v0].nsp"])
    with pytest.raises(MediaMCPError, match="TitleID"):
        plan_game([f("nameless.xci")], name="X", title_id="", version="", library_entries=[])
    plan = plan_game([f("nameless.xci")], name="Good Game", title_id="0100bbbb00000000", version="v3", library_entries=[])
    assert plan["moves"][0]["to"] == "switch/games/Good Game [0100BBBB00000000][v3].xci"


def test_plan_other_keeps_structure():
    plan = plan_other([f("Tool/setup.exe"), f("Tool/readme.txt")], category="software/windows")
    assert [m["to"] for m in plan["moves"]] == ["software/windows/Tool/setup.exe", "software/windows/Tool/readme.txt"]
    assert plan["must_not_exist"] == ["software/windows/Tool"]
    assert check_category("os-images/linux") == "os-images/linux"
    for bad in ("software", "download/iso", "software/../x", ""):
        with pytest.raises(MediaMCPError):
            check_category(bad)
