import os

import pytest

from media_mcp.errors import PathError
from media_mcp.storage import Storage, human_bytes


@pytest.fixture
def roots(tmp_path):
    vs = tmp_path / "vs"
    share = tmp_path / "share"
    outside = tmp_path / "outside"
    for d in (vs / "Movie" / "Film (2020)", vs / "downloading", share / "switch", outside):
        d.mkdir(parents=True)
    (vs / "Movie" / "Film (2020)" / "Film (2020).mkv").write_bytes(b"x" * 10)
    (outside / "secret.txt").write_text("nope")
    os.symlink(outside, vs / "escape")  # symlink pointing outside the root
    os.symlink(vs / "Movie", vs / "movies-link")  # symlink staying inside the root
    return Storage({"VideoStation": str(vs), "share": str(share)})


def test_list_root_dirs_first(roots):
    out = roots.list("VideoStation", "")
    assert out["type"] == "dir" and out["path"] == ""
    names = [(e["name"], e["type"]) for e in out["entries"]]
    assert names[:2] == [("Movie", "dir"), ("downloading", "dir")]
    assert ("escape", "symlink") in names and ("movies-link", "symlink") in names


def test_list_nested_and_file(roots):
    out = roots.list("VideoStation", "/Movie/Film (2020)/")
    assert out["path"] == os.path.join("Movie", "Film (2020)")
    assert out["entries"] == [{"name": "Film (2020).mkv", "type": "file", "modified": out["entries"][0]["modified"], "size": 10}]
    f = roots.list("VideoStation", "Movie/Film (2020)/Film (2020).mkv")
    assert f["type"] == "file" and f["size"] == 10


@pytest.mark.parametrize("path", ["..", "../outside", "Movie/../../outside", "Movie/..", "..\\outside"])
def test_dotdot_rejected(roots, path):
    with pytest.raises(PathError, match=r"\.\."):
        roots.list("VideoStation", path)


@pytest.mark.parametrize("path", ["escape", "escape/secret.txt"])
def test_symlink_escape_rejected(roots, path):
    with pytest.raises(PathError, match="escapes"):
        roots.list("VideoStation", path)


def test_symlink_inside_root_allowed(roots):
    out = roots.list("VideoStation", "movies-link")
    assert out["path"] == "Movie"


def test_root_whitelist(roots):
    for bad in ("video", "/", "VideoStation/..", "Share"):
        with pytest.raises(PathError, match="root must be one of"):
            roots.list(bad, "")
    with pytest.raises(ValueError):
        Storage({"video": "/video"})


def test_missing_path_and_unmounted_root(roots, tmp_path):
    with pytest.raises(PathError, match="does not exist"):
        roots.list("share", "nope")
    s = Storage({"VideoStation": str(tmp_path / "not-mounted")})
    with pytest.raises(PathError, match="not mounted"):
        s.free_space("VideoStation")


def test_pagination(roots):
    out = roots.list("VideoStation", "", offset=1, limit=2)
    assert out["total"] == 4 and len(out["entries"]) == 2 and out["offset"] == 1


def test_free_space(roots):
    out = roots.free_space("share")
    assert out["root"] == "share"
    assert out["total_bytes"] > 0 and 0 <= out["free_bytes"] <= out["total_bytes"]


def test_human_bytes():
    assert human_bytes(512) == "512 B"
    assert human_bytes(1536) == "1.5 KiB"
    assert human_bytes(8.6 * 1024**4) == "8.6 TiB"
