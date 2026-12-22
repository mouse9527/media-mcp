import os

import pytest

from media_mcp.errors import PathError
from media_mcp.storage import Storage, human_bytes, is_nas_index_path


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


# ---- write helpers (M-864) ----

from media_mcp.errors import ConflictError  # noqa: E402


@pytest.fixture
def rw(tmp_path):
    vs = tmp_path / "vs"
    (vs / "downloading" / "job-1" / "sub").mkdir(parents=True)
    (vs / "downloading" / "job-1" / "a.mkv").write_bytes(b"a" * 3)
    (vs / "downloading" / "job-1" / "sub" / "b.srt").write_bytes(b"b")
    (vs / "Movie" / "Old (2000)").mkdir(parents=True)
    (vs / "Movie" / "Old (2000)" / "Old (2000).mkv").write_bytes(b"old")
    (tmp_path / "outside").mkdir()
    os.symlink(tmp_path / "outside", vs / "Movie" / "evil")
    return vs, Storage({"VideoStation": str(vs), "share": str(tmp_path)})


def test_tree_and_move(rw):
    vs, s = rw
    tree = s.tree("VideoStation", "downloading/job-1")
    assert tree["files"] == [{"path": "a.mkv", "size": 3}, {"path": "sub/b.srt", "size": 1}] and tree["bytes"] == 4
    s.move_no_replace("VideoStation", "downloading/job-1/a.mkv", "Movie/New (2020)/New (2020).mkv")
    assert (vs / "Movie" / "New (2020)" / "New (2020).mkv").read_bytes() == b"aaa"
    assert not (vs / "downloading" / "job-1" / "a.mkv").exists()


def test_move_never_overwrites(rw):
    vs, s = rw
    with pytest.raises(ConflictError):
        s.move_no_replace("VideoStation", "downloading/job-1/a.mkv", "Movie/Old (2000)/Old (2000).mkv")
    assert (vs / "Movie" / "Old (2000)" / "Old (2000).mkv").read_bytes() == b"old"
    assert (vs / "downloading" / "job-1" / "a.mkv").exists()


@pytest.mark.skipif(not hasattr(os, "sched_getaffinity"), reason="renameat2 is Linux-only")
def test_move_without_hardlinks_uses_atomic_noreplace_rename(rw, monkeypatch):
    vs, s = rw

    def no_link(*a, **k):
        raise PermissionError(1, "Operation not permitted")

    monkeypatch.setattr(os, "link", no_link)
    monkeypatch.setattr(os, "rename", lambda *a, **k: pytest.fail("plain rename must never be used"))
    with pytest.raises(ConflictError):
        s.move_no_replace("VideoStation", "downloading/job-1/a.mkv", "Movie/Old (2000)/Old (2000).mkv")
    assert (vs / "Movie" / "Old (2000)" / "Old (2000).mkv").read_bytes() == b"old"
    s.move_no_replace("VideoStation", "downloading/job-1/a.mkv", "Movie/X/X.mkv")
    assert (vs / "Movie" / "X" / "X.mkv").read_bytes() == b"aaa"


def test_move_refused_when_no_atomic_primitive(rw, monkeypatch):
    import errno

    import media_mcp.storage as storage_mod

    vs, s = rw

    def no_link(*a, **k):
        raise PermissionError(1, "Operation not permitted")

    def no_renameat2(src, dst):
        raise OSError(errno.EINVAL, "Invalid argument")

    monkeypatch.setattr(os, "link", no_link)
    monkeypatch.setattr(storage_mod, "rename_noreplace", no_renameat2)
    with pytest.raises(PathError, match="without risking an overwrite"):
        s.move_no_replace("VideoStation", "downloading/job-1/a.mkv", "Movie/X/X.mkv")
    assert (vs / "downloading" / "job-1" / "a.mkv").exists() and not (vs / "Movie" / "X" / "X.mkv").exists()


def test_move_refuses_escapes(rw):
    vs, s = rw
    with pytest.raises(PathError):
        s.move_no_replace("VideoStation", "downloading/job-1/a.mkv", "Movie/evil/x.mkv")
    with pytest.raises(PathError):
        s.move_no_replace("VideoStation", "downloading/job-1/a.mkv", "../x.mkv")
    with pytest.raises(PathError):
        s.move_no_replace("VideoStation", "downloading/job-1/sub", "Movie/sub")
    assert not (vs.parent / "outside" / "x.mkv").exists()


def test_make_new_dir_and_remove_job_dir(rw):
    vs, s = rw
    s.make_new_dir("VideoStation", "downloading/job-2")
    with pytest.raises(ConflictError):
        s.make_new_dir("VideoStation", "downloading/job-2")
    for bad in ("Movie", "Movie/Old (2000)", "downloading", "downloading/job-1/sub", "downloading/../Movie"):
        with pytest.raises(PathError):
            s.remove_job_dir("VideoStation", bad)
    assert s.remove_job_dir("VideoStation", "downloading/job-1") is True
    assert not (vs / "downloading" / "job-1").exists() and (vs / "Movie" / "Old (2000)").exists()
    assert s.remove_job_dir("VideoStation", "downloading/job-1") is False


def test_prune_only_empty_dirs_in_staging(rw):
    vs, s = rw
    (vs / "downloading" / "job-1" / "empty").mkdir()
    s.prune_empty_dirs("VideoStation", "downloading/job-1")
    assert not (vs / "downloading" / "job-1" / "empty").exists()
    assert (vs / "downloading" / "job-1" / "a.mkv").exists()
    with pytest.raises(PathError):
        s.prune_empty_dirs("VideoStation", "Movie")


# ---- M-996: NAS index folders ----


def _nas_index(staging):
    """What Synology's media indexer leaves next to files it indexed (M-934 run 3)."""
    for d, name, size in (("@eaDir/a.mkv", "SYNOINDEX_MEDIA_INFO", 468), ("sub/@eaDir/b.srt", "SYNOVIDEO_VIDEO_SCREENSHOT.jpg", 7)):
        (staging / d).mkdir(parents=True)
        (staging / d / name).write_bytes(b"i" * size)


def test_nas_index_folders_are_not_counted(rw):
    vs, s = rw
    before = s.tree_stats("VideoStation", "downloading/job-1")
    assert (before["files"], before["bytes"]) == (2, 4)
    _nas_index(vs / "downloading" / "job-1")
    assert s.tree_stats("VideoStation", "downloading/job-1") == before
    tree = s.tree("VideoStation", "downloading/job-1")
    assert tree == {"files": [{"path": "a.mkv", "size": 3}, {"path": "sub/b.srt", "size": 1}], "other": [], "bytes": 4}


def test_real_extra_content_still_counts(rw):
    vs, s = rw
    staging = vs / "downloading" / "job-1"
    _nas_index(staging)
    # not NAS index folders: a person's Finder / Explorer files, a folder that only looks like the recycle
    # bin or the index folder, a file named @eaDir -- all real content, all counted
    extra = {".DS_Store": 5, "Thumbs.db": 6, "#recycle/x.mkv": 7, "eaDir/y": 8, "z/@eaDir": 9, "extra.txt": 10}
    for rel, size in extra.items():
        (staging / rel).parent.mkdir(parents=True, exist_ok=True)
        (staging / rel).write_bytes(b"e" * size)
    stats = s.tree_stats("VideoStation", "downloading/job-1")
    assert (stats["files"], stats["bytes"]) == (2 + len(extra), 4 + sum(extra.values()))
    paths = [f["path"] for f in s.tree("VideoStation", "downloading/job-1")["files"]]
    assert set(extra) <= set(paths) and not any(p.startswith("@eaDir/") or "/@eaDir/" in p for p in paths)


def test_symlink_named_like_an_index_folder_is_still_reported(rw):
    vs, s = rw
    os.symlink(vs.parent / "outside", vs / "downloading" / "job-1" / "@eaDir")
    assert s.tree("VideoStation", "downloading/job-1")["other"] == ["@eaDir"]


@pytest.mark.parametrize("rel,expected", [
    # what the NAS writes, where it writes it (relative to the @eaDir folder)
    ("film.mkv/SYNOINDEX_MEDIA_INFO", True),
    ("film.mkv/SYNOVIDEO_VIDEO_SCREENSHOT.jpg", True),
    ("photo.jpg/SYNOPHOTO_THUMB_M.jpg", True),
    ("photo.jpg/SYNOPHOTO_THUMB_XL.jpg", True),
    ("doc.pdf/SYNOFILE_THUMB_S.jpg", True),
    ("film.mkv@SynoEAStream", True),
    ("film.mkv@SynoResource", True),
    # review R2: a name merely starting with SYNO is content
    ("SYNOLOGY_DS923.jpg", False),
    ("x/SYNOLOGY_DS923.jpg", False),
    ("x/SYNOPHOTO_THUMB_HUGE.jpg", False),
    ("x/SYNOINDEX_MEDIA_INFO.mkv", False),
    ("x/SYNOINDEX_MEDIA_INFO2", False),
    ("x/synoindex_media_info", False),
    # right name, wrong place
    ("SYNOINDEX_MEDIA_INFO", False),
    ("x/y/SYNOINDEX_MEDIA_INFO", False),
    ("/SYNOINDEX_MEDIA_INFO", False),
    ("x/film.mkv@SynoEAStream", False),
    ("@SynoEAStream", False),
    # plain content
    ("film.mkv", False),
    ("x/film.mkv", False),
    ("x/cover.jpg", False),
    ("x/Thumbs.db", False),
])
def test_nas_index_paths(rel, expected):
    assert is_nas_index_path(rel) is expected


# ---- M-1017: the copy watch must not take a read error for files changing ----


def test_strict_tree_stats_raises_what_it_cannot_read(tmp_path, monkeypatch):
    root = tmp_path / "vs"
    (root / "downloading" / "j1").mkdir(parents=True)
    (root / "downloading" / "j1" / "a.mkv").write_bytes(b"x" * 5)
    (root / "downloading" / "j1" / "b.mkv").write_bytes(b"x" * 6)
    storage = Storage({"VideoStation": str(root)})
    real = os.lstat
    error = [OSError(5, "I/O error")]

    def lstat(path, *args, **kwargs):
        if str(path).endswith("b.mkv"):
            raise error[0]
        return real(path, *args, **kwargs)

    monkeypatch.setattr(os, "lstat", lstat)
    assert storage.tree_stats("VideoStation", "downloading/j1")["bytes"] == 5  # as before: left out
    with pytest.raises(OSError):
        storage.tree_stats("VideoStation", "downloading/j1", strict=True)
    error[0] = FileNotFoundError(2, "gone")  # gone between listing and stat: really not there
    assert storage.tree_stats("VideoStation", "downloading/j1", strict=True)["files"] == 1
    assert storage.tree_stats("VideoStation", "downloading/none", strict=True)["files"] == 0  # not started yet


def test_strict_tree_refuses_a_folder_it_cannot_list(tmp_path, monkeypatch):
    root = tmp_path / "vs"
    (root / "downloading" / "j1" / "sub").mkdir(parents=True)
    (root / "downloading" / "j1" / "@eaDir").mkdir()
    (root / "downloading" / "j1" / "a.mkv").write_bytes(b"x")
    storage = Storage({"VideoStation": str(root)})
    real = os.scandir
    blocked = ["@eaDir"]

    def scandir(path="."):
        if os.path.basename(str(path)) in blocked:
            raise PermissionError(13, "Permission denied", str(path))
        return real(path)

    monkeypatch.setattr(os, "scandir", scandir)
    assert len(storage.tree("VideoStation", "downloading/j1", strict=True)["files"]) == 1  # the NAS's own folder: not entered
    blocked.append("sub")
    with pytest.raises(PathError, match=r"folder sub cannot be read \(EACCES\)"):
        storage.tree("VideoStation", "downloading/j1", strict=True)
    assert len(storage.tree("VideoStation", "downloading/j1")["files"]) == 1  # as before
