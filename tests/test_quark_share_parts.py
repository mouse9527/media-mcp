"""M-1025: a big share answers within the limits with its upper folders, one folder of it can be previewed, entries with
the same path do not sink the preview, reading stops when the caller is gone, and a transfer can take only a part."""

import asyncio
import json
import os
import threading
import time

import httpx
import pytest
import quark_fakes
import test_acquire
from quark_fakes import SAVE_MIRROR, hexfid, open_auth
from test_quark_transfer import SHARE, env  # noqa: F401 (env: fixture)

import media_mcp.callwatch as callwatch
from media_mcp.audit import flush_all
from media_mcp.config import Settings
from media_mcp.errors import CallerGoneError, CallTimeError, CapacityError, ConflictError, MediaMCPError, NotFoundError, QuarkShareError
from media_mcp.guards import live_duplicate
from media_mcp.quark import PAN_SHARE_LIST, QuarkClient, ShareRef, parse_share_url
from media_mcp.server import create_app


def d(n, name):
    return {"fid": hexfid(n), "file_name": name, "dir": True, "size": 0, "share_fid_token": f"t-{n}"}


def f(n, name, size=10):
    return {"fid": hexfid(n), "file_name": name, "dir": False, "size": size, "share_fid_token": f"t-{n}"}


def share(monkeypatch, root, sub=None):
    """The fake share: `root` = its top entries, `sub` = {folder number: entries}."""
    monkeypatch.setattr(quark_fakes, "SHARE_ROOT", root)
    monkeypatch.setattr(quark_fakes, "SHARE_SUB", {hexfid(n): entries for n, entries in (sub or {}).items()})


def collection(monkeypatch, folders):
    """`folders` folders at the top, one file in each."""
    share(monkeypatch, [d(1000 + i, f"Show {i:04}") for i in range(folders)],
          {1000 + i: [f(5000 + i, "e01.mkv")] for i in range(folders)})


def listings(env):  # noqa: F811
    return len(env.quark.calls(PAN_SHARE_LIST))


def slow(env, t, seconds):  # noqa: F811
    """Every Quark request of the transfer `t` takes `seconds`."""
    async def handler(request):
        await asyncio.sleep(seconds)
        return env.quark.handler(request)

    t._quark._transport = httpx.MockTransport(handler)


def openlist_shows_the_drive(env, files):  # noqa: F811
    """OpenList lists what the fake drive holds, and copies `files` (relative path -> size) onto the NAS."""
    plain = env.openlist.listing

    def listing(path):
        if not path.startswith(SAVE_MIRROR + "/"):
            return plain(path)
        folder = "/media-mcp" + path[len(SAVE_MIRROR):]
        return ([{"name": os.path.basename(p), "is_dir": True, "size": 0}
                 for p in env.quark.dirs if os.path.dirname(p) == folder]
                + [{"name": os.path.basename(p), "is_dir": False, "size": s}
                   for p, s in env.quark.files.items() if os.path.dirname(p) == folder])

    env.openlist.listing = listing
    env.openlist.write_files = files


def saved(env):  # noqa: F811
    return sorted(fid for s in env.quark.saves for fid in s["fid_list"])


# ---- a big share: the upper folders, within the limits ----


@pytest.mark.parametrize("with_total", [True, False])
async def test_a_collection_answers_with_its_upper_folders(env, monkeypatch, with_total):  # noqa: F811
    collection(monkeypatch, 420)
    env.quark.share_total = with_total
    t = env.make()
    out = await t.inspect(SHARE)
    assert out["complete"] is False and "没列完" in out["next"] and "folder_id" in out["next"]
    assert [e["name"] for e in out["entries"]] == [f"Show {i:04}" for i in range(200)]
    assert out["entries"][3] == {"name": "Show 0003", "is_dir": True, "size": 0, "folder_id": hexfid(1003)}
    assert out["entries_truncated"] is True and out["next_cursor"] == "5.0.200" and out["folders_not_listed"] == 420
    assert "没列完" in out["size_notice"]
    assert listings(env) == 9  # only the top folder: 420 more could not fit, so none of them is asked for

    # the rest of the same folder, reading only those pages
    before = listings(env)
    second = await t.inspect(SHARE, cursor=out["next_cursor"])
    assert [e["name"] for e in second["entries"]] == [f"Show {i:04}" for i in range(200, 400)]
    assert second["next_cursor"] == "9.0.400" and listings(env) - before == 4
    last = await t.inspect(SHARE, cursor=second["next_cursor"])
    assert [e["name"] for e in last["entries"]] == [f"Show {i:04}" for i in range(400, 420)]
    assert last["entries_truncated"] is False and "next_cursor" not in last
    assert listings(env) - before == 5
    assert env.quark.saves == [] and env.jobs.all() == []


async def test_requests_are_limited_when_the_folders_are_deep(env, monkeypatch):  # noqa: F811
    # a chain that never shows how much is still below it
    share(monkeypatch, [d(1, "a")], {n: [d(n + 1, "a")] for n in range(1, 400)})
    out = await env.make(quark_preview_max_requests=20).inspect(SHARE)
    assert out["complete"] is False and listings(env) == 20


async def test_time_is_limited_and_nothing_goes_on_afterwards(env, monkeypatch):  # noqa: F811
    collection(monkeypatch, 100)  # fits into the request limit
    t = env.make(quark_preview_timeout=0.4)
    slow(env, t, 0.02)
    began = time.monotonic()
    out = await t.inspect(SHARE)
    assert time.monotonic() - began < 1.5
    assert out["complete"] is False and "列不完" in out["next"] and len(out["entries"]) == 100
    sent = len(env.quark.requests)
    await asyncio.sleep(0.1)
    assert len(env.quark.requests) == sent < 100


async def test_a_share_that_does_not_answer_in_time_is_an_error(env):  # noqa: F811
    t = env.make(quark_preview_timeout=0.05)
    slow(env, t, 1)
    with pytest.raises(MediaMCPError, match="did not list the share within"):
        await t.inspect(SHARE)
    with pytest.raises(MediaMCPError, match="did not list the share within"):
        await t.inspect(SHARE, cursor="5.0.200")


async def test_a_folder_that_cannot_be_read_does_not_sink_the_preview(env, monkeypatch):  # noqa: F811
    share(monkeypatch, [d(1, "A"), d(2, "B")], {1: [f(11, "a.mkv")], 2: [f(12, "b.mkv")]})
    t = env.make()

    def handler(request):
        if request.url.params.get("pdir_fid") == hexfid(2):
            raise httpx.ReadTimeout("slow")
        return env.quark.handler(request)

    t._quark._transport = httpx.MockTransport(handler)
    out = await t.inspect(SHARE)
    assert out["complete"] is False and "ReadTimeout" in out["next"] and out["file_count"] == 1
    assert [e["name"] for e in out["entries"]] == ["A", "B"]
    with pytest.raises(MediaMCPError, match="ReadTimeout"):  # a transfer needs the whole list
        await t.start(SHARE, "movie")
    assert env.jobs.all() == []


def page_two(env, t, answer):  # noqa: F811
    """The second page of a listing gets `answer()` instead of the fake's."""
    async def handler(request):
        if request.url.params.get("_page") == "2":
            env.quark.requests.append(request)
            return await answer()
        return env.quark.handler(request)

    t._quark._transport = httpx.MockTransport(handler)


async def lost():
    raise httpx.ReadTimeout("slow")


async def hanging():
    await asyncio.sleep(30)


async def broken_page():
    return httpx.Response(200, json={"status": 200, "code": 0, "data": {"list": [{"fid": hexfid(9), "file_name": "x",
                                                                                  "dir": True}, {"file_name": "no fid"}]}})


def page_with_size(size):
    async def answer():
        entry = {"fid": hexfid(9), "file_name": "x.mkv", "dir": False, "share_fid_token": "t"}
        return httpx.Response(200, json={"status": 200, "code": 0, "data": {"list": [entry, {**entry, "fid": hexfid(8), "size": size}]}})
    return answer


@pytest.mark.parametrize("answer", [lost, hanging, broken_page, page_with_size("big"), page_with_size({"b": 1}),
                                    page_with_size(-5)])
async def test_pages_already_read_stay_when_the_next_one_fails(env, monkeypatch, answer):  # noqa: F811
    """Review R1 #2: the top folder has several pages and the second one does not come (or is unusable)."""
    collection(monkeypatch, 120)
    t = env.make(quark_preview_timeout=0.3)
    page_two(env, t, answer)
    out = await t.inspect(SHARE)
    assert out["complete"] is False and [e["name"] for e in out["entries"]] == [f"Show {i:04}" for i in range(50)]
    assert out["entries_truncated"] is True and out["next_cursor"] == "2.0.50" and "cursor=2.0.50" in out["next"]
    assert "folders_not_listed" not in out  # nobody knows how many
    with pytest.raises(MediaMCPError):  # nothing at all from there: an error, not an empty folder
        await t.inspect(SHARE, cursor="2.0.50")
    # going on by cursor: what came before the failing page stays there too
    out = await t.inspect(SHARE, cursor="1.10.0")
    assert [e["name"] for e in out["entries"]] == [f"Show {i:04}" for i in range(10, 50)]
    assert out["entries_truncated"] is True and out["next_cursor"] == "2.0.50" and "cursor=2.0.50" in out["next"]
    # once Quark answers again, the rest follows without a gap
    out = await env.make().inspect(SHARE, cursor=out["next_cursor"])
    assert [e["name"] for e in out["entries"]] == [f"Show {i:04}" for i in range(50, 120)] and "next" not in out


def place(cursor):
    return [int(n) for n in cursor.split(".")]


async def every_name(t, cursor="1.0.0"):
    """All names of the top folder, following next_cursor (which has to move on every time)."""
    names = []
    for _ in range(40):
        out = await t.inspect(SHARE, cursor=cursor)
        names += [e["name"] for e in out["entries"]]
        if "next_cursor" not in out:
            assert out["entries_truncated"] is False
            return names
        assert place(out["next_cursor"]) > place(cursor), out
        cursor = out["next_cursor"]
    raise AssertionError("never ends")


@pytest.mark.parametrize("page_len", [
    {2: 45}, {1: 45}, {1: 45, 2: 45, 3: 1, 5: 49}, {8: 20, 9: 50}, {p: 42 for p in range(1, 11)}, {9: 5, 10: 5, 11: 5}])
@pytest.mark.parametrize("limit", [1, 3, 150])
async def test_short_pages_neither_stop_nor_hide_anything(env, monkeypatch, limit, page_len):  # noqa: F811
    """Review R2: a page comes with fewer entries than asked for although more follow (`_total` says so)."""
    collection(monkeypatch, 420)
    env.quark.share_total = True
    env.quark.page_len = page_len
    everything = [f"Show {i:04}" for i in range(420)]
    t = env.make(quark_preview_max_requests=limit)
    first = await t.inspect(SHARE)
    shown = [e["name"] for e in first["entries"]]
    assert shown == everything[:len(shown)] and first["complete"] is False
    assert shown + await every_name(t, first["next_cursor"]) == everything
    # and from a place inside a page
    assert (await every_name(t, "1.3.0")) == everything[3:]


async def test_a_listing_that_ends_early_is_not_taken_for_complete(env, monkeypatch):  # noqa: F811
    collection(monkeypatch, 120)
    env.quark.share_total = True
    env.quark.page_len = {2: 0}
    t = env.make()
    out = await t.inspect(SHARE, cursor="1.10.0")
    assert len(out["entries"]) == 40 and out["next_cursor"] == "2.0.50" and "ended before _total" in out["next"]
    with pytest.raises(MediaMCPError, match="ended before _total"):
        await t.inspect(SHARE, cursor="2.0.50")


@pytest.mark.parametrize("limit", [1, 2, 150])
async def test_a_short_page_then_an_early_empty_one_is_not_the_end(env, monkeypatch, limit):  # noqa: F811
    """Review R3: `_total` 100, pages of 45 and 50, then an empty one: five entries never came. By page numbers alone
    (2 x 50 = 100) that would look complete."""
    collection(monkeypatch, 100)
    env.quark.share_total = True
    env.quark.page_len = {1: 45, 2: 50, 3: 0}
    t = env.make(quark_preview_max_requests=limit)
    out = await t.inspect(SHARE)
    names = [e["name"] for e in out["entries"]]
    for _ in range(3):
        assert out["entries_truncated"] is True
        if out["next_cursor"] == "3.0.95":
            break
        out = await t.inspect(SHARE, cursor=out["next_cursor"])
        names += [e["name"] for e in out["entries"]]
    assert out["next_cursor"] == "3.0.95" and names == [f"Show {i:04}" for i in range(95)]
    with pytest.raises(MediaMCPError, match=r"ended before _total \(95 of 100 entries came\)"):
        await t.inspect(SHARE, cursor="3.0.95")
    env.quark.page_len = {1: 45, 2: 50}  # Quark sends the rest after all
    assert await every_name(t, "3.0.95") == [f"Show {i:04}" for i in range(95, 100)]


async def test_a_listing_that_changed_between_two_calls_is_said_so(env, monkeypatch):  # noqa: F811
    collection(monkeypatch, 120)
    env.quark.share_total = True
    t = env.make()
    collection(monkeypatch, 90)  # shorter than what the cursor has counted already
    with pytest.raises(MediaMCPError, match="list the folder from its start again"):
        await t.inspect(SHARE, cursor="3.0.100")


@pytest.mark.parametrize("bad", ["50", "0.0.0", "1.50.0", "2.0.51", "1.0.1", "-1.0.0", "a.b.c", "1.0.0.0"])
async def test_a_made_up_cursor_is_refused(env, bad):  # noqa: F811
    with pytest.raises(MediaMCPError, match="invalid cursor"):
        await env.make().inspect(SHARE, cursor=bad)
    assert env.quark.requests == []


@pytest.mark.parametrize("answer", [lost, hanging])
@pytest.mark.parametrize("below", [False, True])
async def test_files_of_an_unfinished_folder_count(env, monkeypatch, answer, below):  # noqa: F811
    """Review R4: the first page shows a big zip, the second page never comes: at the top, or one folder down."""
    entries = [f(100, "big.zip", 4000), f(101, "setup.exe", 5), *(f(200 + i, f"{i:03}.mkv", 1) for i in range(70)),
               f(300, "late.zip", 7)]
    share(monkeypatch, [d(1, "Pack")] if below else entries, {1: entries} if below else {})
    t = env.make(quark_preview_timeout=0.3)
    page_two(env, t, answer)
    out = await t.inspect(SHARE)
    folder = "Pack/" if below else ""
    assert out["complete"] is False
    assert (out["file_count"], out["total_bytes"]) == (50, 4053)  # the page that arrived
    assert (out["archives"]["count"], out["archives"]["total_bytes"], out["archives"]["extra_bytes_estimate"]) == (1, 4000, 4000)
    assert out["archives"]["notice"].startswith("没列完，只算已看到的部分：")
    assert out["executables"] == [f"{folder}setup.exe"] and "可执行文件" in out["refused"]
    assert ("next_cursor" in out) is not below  # only the start folder is gone on with
    # the zip chosen from that answer
    assert (await env.make().start(SHARE, "movie", select=[f"{folder}big.zip"]))["archives"]["total_bytes"] == 4000


async def test_same_names_in_an_unfinished_folder_are_marked(env, monkeypatch):  # noqa: F811
    share(monkeypatch, [f(1, "x.mkv"), f(2, "x.mkv"), *(f(100 + i, f"{i:03}.mkv") for i in range(70))])
    t = env.make()
    page_two(env, t, lost)
    out = await t.inspect(SHARE)
    assert out["duplicates"][0]["conflict"] is True
    assert [c["select"] for c in out["duplicates"][0]["copies"]] == [f"id:{hexfid(1)}", f"id:{hexfid(2)}"]


async def test_every_cursor_page_says_what_its_files_are(env, monkeypatch):  # noqa: F811
    """Review R4: files reached with a cursor: said for that page, folders in it are not looked into."""
    share(monkeypatch, [*(f(1000 + i, f"{i:03}.mkv", 1) for i in range(200)), f(1, "second.zip", 300), d(2, "Folder"),
                        f(3, "third.rar", 20), f(4, "run.exe", 1), *(f(2000 + i, f"b{i:03}.mkv", 1) for i in range(196)),
                        f(5, "plain.mkv", 1)], {2: [f(21, "inside.zip", 9000)]})
    t = env.make()
    first = await t.inspect(SHARE)
    assert "second.zip" not in {e["name"] for e in first["entries"]} and first["archives"]["count"] == 3  # all was read
    second = await t.inspect(SHARE, cursor=first["next_cursor"])
    assert (second["archives"]["count"], second["archives"]["total_bytes"]) == (2, 320)
    assert second["archives"]["extra_bytes_estimate"] == 300 and second["archives"]["not_supported"] == ["third.rar"]
    assert second["archives"]["notice"].startswith("只算这一段列出的文件，不含目录里面的：")
    assert second["executables"] == ["run.exe"] and "可执行文件" in second["refused"]
    last = await t.inspect(SHARE, cursor=second["next_cursor"])
    assert [e["name"] for e in last["entries"]] == ["plain.mkv"]
    assert "archives" not in last and "refused" not in last and last["executables"] == []


async def test_archives_are_announced_also_by_a_partial_preview(env, monkeypatch):  # noqa: F811
    """M-1021 together with M-1025: only what was seen, and it says so; a selection counts only its own."""
    share(monkeypatch, [f(1, "a.zip", 100), d(2, "B"), d(3, "C")], {2: [f(21, "b.zip", 50)], 3: [f(31, "c.mkv")]})
    part = await env.make(quark_preview_max_requests=1).inspect(SHARE)
    assert part["complete"] is False and part["archives"]["count"] == 1 and "没列完" in part["archives"]["notice"]
    t = env.make()
    whole = await t.inspect(SHARE)
    assert whole["archives"]["count"] == 2 and "没列完" not in whole["archives"]["notice"]
    assert (await t.start(SHARE, "tv", select=["B"]))["archives"]["total_bytes"] == 50
    assert "archives" not in await t.start(SHARE, "tv", select=["C"])


@pytest.mark.parametrize("with_total", [True, False])
@pytest.mark.parametrize("limit", [1, 3])
async def test_going_on_by_cursor_keeps_the_request_limit(env, monkeypatch, limit, with_total):  # noqa: F811
    collection(monkeypatch, 420)
    env.quark.share_total = with_total
    t = env.make(quark_preview_max_requests=limit)
    names, cursor = [], "1.0.0"
    for _ in range(20):
        before = listings(env)
        out = await t.inspect(SHARE, cursor=cursor)
        assert listings(env) - before <= limit
        names += [e["name"] for e in out["entries"]]
        if "next_cursor" not in out:
            break
        assert place(out["next_cursor"]) > place(cursor)
        cursor = out["next_cursor"]
    assert names == [f"Show {i:04}" for i in range(420)]


async def test_a_small_share_is_previewed_as_before(env):  # noqa: F811
    out = await env.make().inspect(SHARE)
    assert out.pop("complete") is True
    assert [e.pop("folder_id", None) for e in out["entries"]] == ["f-dir", None]
    size_notice = out.pop("size_notice")
    assert "150 B" in size_notice and "没列完" not in size_notice
    assert out == {
        "share": SHARE, "has_passcode": False, "file_count": 2, "total_bytes": 150, "total_human": "150 B",
        "entries": [{"name": "Show", "is_dir": True, "size": 0}, {"name": "a.mkv", "is_dir": False, "size": 100}],
        "entries_truncated": False, "executables": [],
    }


# ---- one folder of the share ----


def layered(monkeypatch):
    share(monkeypatch, [d(1, "剧集"), d(2, "电影")], {
        1: [d(11, "Show A"), d(12, "Show B")],
        11: [d(111, "Season 1"), d(112, "Season 2")],
        111: [f(1111, "e01.mkv", 10), f(1112, "e02.mkv", 20)],
        112: [f(1121, "e01.mkv", 30)],
        12: [f(121, "e01.mkv", 40)],
        2: [f(21, "film.mkv", 50)],
    })


async def test_going_down_folder_by_folder(env, monkeypatch):  # noqa: F811
    layered(monkeypatch)
    t = env.make(quark_preview_max_requests=2)
    top = await t.inspect(SHARE)
    assert top["complete"] is False and [e["name"] for e in top["entries"]] == ["剧集", "电影"]
    t = env.make()
    shows = await t.inspect(SHARE, folder_id=top["entries"][0]["folder_id"])
    assert shows["complete"] is True and shows["folder_id"] == hexfid(1)
    assert [e["name"] for e in shows["entries"]] == ["Show A", "Show B"] and shows["total_bytes"] == 100
    seasons = await t.inspect(SHARE, folder_id=shows["entries"][0]["folder_id"])
    assert (seasons["file_count"], seasons["total_bytes"]) == (3, 60)


def test_links_into_a_sub_folder():
    """The shapes a browser shows inside a share: <fid>-<name> per folder, names percent-encoded or not. The last folder
    counts, never 32 hex digits inside a name."""
    outer, inner = "7e25ddd87cf64443b637125478733295", "680d91e490814da0927c38b432f88edc"
    for tail, fid in (
        (f"{outer}-%E6%B5%8B%E8%AF%95", outer),
        (f"{outer}-测试/{inner}-%E7%BB%BC%E8%89%BA", inner),
        (f"{outer}/{inner}", inner),
        (f"{outer}-{'0' * 32}", outer),
        (f"{outer}-x/{inner}-md5 {'a' * 32}", inner),
    ):
        assert parse_share_url(f"{SHARE}?pwd=pw12#/list/share/{tail}") == ShareRef("abc123", "pw12", fid), tail
    assert parse_share_url(f"{SHARE}#/list/share").pdir_fid == "0"
    # folder_id wins over the folder of the link
    assert parse_share_url(f"{SHARE}#/list/share/{outer}-x", "", inner).pdir_fid == inner
    for bad in ("../x", "a b", "x" * 65, "a&b=c"):
        with pytest.raises(QuarkShareError, match="invalid folder_id"):
            parse_share_url(SHARE, "", bad)


async def test_a_sub_folder_link_previews_that_folder(env, monkeypatch):  # noqa: F811
    layered(monkeypatch)
    out = await env.make().inspect(f"{SHARE}#/list/share/{hexfid(1)}-%E5%89%A7%E9%9B%86/{hexfid(11)}-Show%20A")
    assert out["folder_id"] == hexfid(11) and [e["name"] for e in out["entries"]] == ["Season 1", "Season 2"]
    assert out["total_bytes"] == 60


# ---- entries with the same path ----


async def test_folders_of_one_name_are_marked_and_saved_together(env, monkeypatch):  # noqa: F811
    share(monkeypatch, [d(1, "Show"), d(2, "Show")], {1: [f(11, "e01.mkv", 10)], 2: [f(12, "e02.mkv", 20)]})
    t = env.make()
    out = await t.inspect(SHARE)
    assert out["complete"] is True and out["file_count"] == 2 and "refused" not in out
    assert out["duplicate_count"] == 1
    assert out["duplicates"] == [{"path": "Show", "conflict": False, "copies": [
        {"select": f"id:{hexfid(1)}", "is_dir": True, "size": 0, "folder_id": hexfid(1)},
        {"select": f"id:{hexfid(2)}", "is_dir": True, "size": 0, "folder_id": hexfid(2)}]}]
    assert [(e["duplicate_name"], e["select"]) for e in out["entries"]] == [
        (True, f"id:{hexfid(1)}"), (True, f"id:{hexfid(2)}")]

    # nothing of either is lost, and the drive folder is still checked and deleted as a whole
    openlist_shows_the_drive(env, {"Show/e01.mkv": 10, "Show/e02.mkv": 20})
    job = await t.start(SHARE, "tv")
    assert job["manifest"] == [{"path": "Show/e01.mkv", "size": 10}, {"path": "Show/e02.mkv", "size": 20}]
    done = await t.run(job["id"])
    assert done["status"] == "downloaded", done["error"]
    assert saved(env) == [hexfid(11), hexfid(12)]
    assert done["quark"]["saved_listing"] is not None and done["quark_cleanup"]["status"] == "done", done["quark_cleanup"]
    assert env.quark.trash == [f"/media-mcp/{job['id']}"]


async def test_files_that_would_overwrite_each_other_refuse_only_their_part(env, monkeypatch):  # noqa: F811
    share(monkeypatch, [d(1, "合集"), d(2, "Film")], {
        1: [d(11, "Cheats"), d(12, "Cheats")],
        11: [f(111, "a.zip", 1)],
        12: [f(121, "a.zip", 2)],
        2: [f(21, "film.mkv", 50)],
    })
    t = env.make()
    out = await t.inspect(SHARE)
    assert out["complete"] is True and [e["name"] for e in out["entries"]] == ["合集", "Film"]
    assert "合集/Cheats/a.zip" in out["refused"] and "select" in out["next"]
    first, second = out["duplicates"]
    assert first["path"] == "合集/Cheats/a.zip" and first["conflict"] is True
    assert [c["select"] for c in first["copies"]] == [f"合集/id:{hexfid(11)}/a.zip", f"合集/id:{hexfid(12)}/a.zip"]
    assert second["path"] == "合集/Cheats" and second["conflict"] is False

    for chosen in (None, ["合集"], ["合集/Cheats"], ["Film", "合集/Cheats/a.zip"]):
        with pytest.raises(QuarkShareError, match="two entries named '合集/Cheats/a.zip'"):
            await t.start(SHARE, "movie", select=chosen)
    assert env.jobs.all() == [] and env.quark.saves == []
    # a part without them, or one of the two
    assert (await t.start(SHARE, "movie", select=["Film"]))["manifest"] == [{"path": "Film/film.mkv", "size": 50}]
    one = await t.start(SHARE, "movie", select=[first["copies"][1]["select"]])
    assert one["manifest"] == [{"path": "合集/Cheats/a.zip", "size": 2}] and one["share_fids"] == [hexfid(121)]


async def test_an_id_is_never_mistaken_for_a_name(env, monkeypatch):  # noqa: F811
    """Review R1 #1: a folder may be called like the id of another one. What the preview offers picks exactly that entry."""
    share(monkeypatch, [d(1, "X"), d(2, "X"), d(3, hexfid(1)), d(4, f"id:{hexfid(2)}")], {
        1: [f(11, "one.mkv")], 2: [f(12, "two.mkv")], 3: [f(13, "three.mkv")], 4: [f(14, "four.mkv")]})
    t = env.make()
    out = await t.inspect(SHARE)
    first, second = out["duplicates"][0]["copies"]
    by_name = {e["folder_id"]: e.get("select", e["name"]) for e in out["entries"]}
    assert (first["select"], second["select"]) == (by_name[hexfid(1)], by_name[hexfid(2)])
    for n, select in ((1, first["select"]), (2, second["select"]), (3, by_name[hexfid(3)]), (4, by_name[hexfid(4)])):
        job = await t.start(SHARE, "movie", select=[select])
        assert job["share_fids"] == [hexfid(10 + n)], select
    assert by_name[hexfid(3)] == hexfid(1) and by_name[hexfid(4)] == f"id:{hexfid(4)}"  # a plain name / not usable as one
    with pytest.raises(NotFoundError):  # an id without the prefix is a name, and no entry has it
        await t.start(SHARE, "movie", select=[hexfid(2)])


async def test_a_file_where_a_folder_has_to_be_is_a_conflict(env, monkeypatch):  # noqa: F811
    share(monkeypatch, [d(1, "x"), f(2, "x", 5)], {1: [f(11, "a.mkv")]})
    t = env.make()
    assert (await t.inspect(SHARE))["duplicates"][0]["conflict"] is True
    with pytest.raises(QuarkShareError, match="two entries named 'x'"):
        await t.start(SHARE, "movie")
    assert (await t.start(SHARE, "movie", select=["x/a.mkv"]))["file_count"] == 1


async def test_an_unusable_name_is_reported_and_refuses_only_a_save_that_holds_it(env, monkeypatch):  # noqa: F811
    share(monkeypatch, [f(1, "a\\b.mkv"), f(2, "c.mkv")])
    t = env.make()
    out = await t.inspect(SHARE)
    assert "unusable name" in out["refused"] and len(out["entries"]) == 2
    with pytest.raises(QuarkShareError, match="unusable name"):
        await t.start(SHARE, "movie")
    assert (await t.start(SHARE, "movie", select=["c.mkv"]))["file_count"] == 1


# ---- the caller hangs up ----


async def test_reading_stops_when_the_caller_is_gone(env, monkeypatch):  # noqa: F811
    monkeypatch.setattr(callwatch, "CALLER_POLL", 0.01)
    collection(monkeypatch, 100)
    t = env.make()
    slow(env, t, 0.01)

    async def gone():
        return listings(env) >= 5

    for call in (t.inspect(SHARE, gone=gone), t.start(SHARE, "movie", gone=gone)):
        env.quark.requests.clear()
        with pytest.raises(CallerGoneError, match="nothing was saved"):
            await call
        sent = len(env.quark.requests)
        await asyncio.sleep(0.1)
        assert len(env.quark.requests) == sent < 30
    assert env.jobs.all() == []


@pytest.fixture
def one_look(monkeypatch):
    """The watch looks once at the start and then not again: only the look right before the job is written is left."""
    monkeypatch.setattr(callwatch, "CALLER_POLL", 60)


async def nothing_happened(env):  # noqa: F811
    sent = len(env.quark.requests)
    await asyncio.sleep(0.1)
    assert len(env.quark.requests) == sent and env.jobs.all() == [] and env.quark.saves == [] and env.quark.dirs == {}


async def test_a_caller_gone_after_the_last_page_gets_no_job(env, one_look):  # noqa: F811
    """Review R1 #3: gone between the last page and the next look of the watch."""
    async def gone():
        return listings(env) >= 2  # the whole fixture share

    t = env.make()
    with pytest.raises(CallerGoneError):
        await t.submit(SHARE, "movie", gone=gone)
    assert listings(env) == 2 and not t._background
    await nothing_happened(env)


async def test_a_caller_gone_while_waiting_for_another_check_gets_no_job(env, monkeypatch):  # noqa: F811
    monkeypatch.setattr(callwatch, "CALLER_POLL", 0.01)
    hung_up = False

    async def gone():
        return hung_up

    t = env.make()
    async with t._capacity_lock:  # another transfer is being checked
        call = asyncio.create_task(t.submit(SHARE, "movie", gone=gone))
        await asyncio.sleep(0.1)
        assert not call.done() and listings(env) == 2
        hung_up = True
        with pytest.raises(CallerGoneError):  # it does not wait for the lock
            await asyncio.wait_for(call, 5)
    await nothing_happened(env)


@pytest.mark.parametrize("poll", [0.01, 60])
async def test_a_caller_gone_while_waiting_for_the_nas_pool_gets_no_job(env, monkeypatch, poll):  # noqa: F811
    """The pool lock is waited for in a worker thread, which cannot be cancelled: it looks again once it has the lock,
    whether the call was answered without it already (noticed while waiting) or not."""
    monkeypatch.setattr(callwatch, "CALLER_POLL", poll)
    hung_up = False

    async def gone():
        return hung_up

    t = env.make()
    with t._pool_lock:  # a download is being admitted
        call = asyncio.create_task(t.submit(SHARE, "movie", gone=gone))
        await asyncio.sleep(0.1)
        hung_up = True
        await asyncio.sleep(0.5)
        assert call.done() is (poll < 1)
    with pytest.raises(CallerGoneError):
        await asyncio.wait_for(call, 5)
    await nothing_happened(env)


def hanging(monkeypatch, target, name, when=lambda *a, **kw: True):
    """`target.name` hangs in its worker thread (a slow NAS) until the returned event is set."""
    real, go_on = getattr(target, name), threading.Event()

    def wrapper(*args, **kw):
        if when(*args, **kw):
            assert go_on.wait(20)
        return real(*args, **kw)

    monkeypatch.setattr(target, name, wrapper)
    return go_on


@pytest.mark.parametrize("read", ["quota", "earlier jobs", "holds"])
async def test_a_hanging_read_of_the_job_records_does_not_hold_up_the_answer(env, monkeypatch, read):  # noqa: F811
    """Review R5 #1: a thread cannot be stopped, but the call does not wait for it."""
    t = env.make()
    monkeypatch.setattr(callwatch, "CALL_LIMIT", 0.6)
    if read == "holds":  # the first look at the records in release_holds, not the ones before
        real, armed = t.release_holds, []

        async def release_holds():
            armed.append(1)
            return await real()

        monkeypatch.setattr(t, "release_holds", release_holds)
        go_on = hanging(monkeypatch, env.jobs, "all", lambda *a, **kw: bool(armed))
    else:
        go_on = hanging(monkeypatch, *((t.quota, "check") if read == "quota" else (t, "_earlier")))
    began = time.monotonic()
    try:
        with pytest.raises(CallTimeError):
            await t.submit(SHARE, "movie")
        assert time.monotonic() - began < 2
    finally:
        go_on.set()
    await asyncio.sleep(0.2)  # the thread returns now: nothing comes after it
    assert env.jobs.all() == [] and env.quark.saves == [] and not t._background and not t._capacity_lock.locked()


@pytest.mark.parametrize("when", ["before", "after"])
async def test_a_cancelled_request_leaves_no_job_that_nobody_runs(env, monkeypatch, when):  # noqa: F811
    """Review R5 #2: the request is cancelled while the worker thread is about to accept the job, or is writing it."""
    t = env.make()
    reached = threading.Event()
    target, name = (t, "_check_nas") if when == "before" else (env.jobs, "create")
    go_on = hanging(monkeypatch, target, name, lambda *a, **kw: reached.set() or True)
    call = asyncio.create_task(t.submit(SHARE, "movie"))
    await asyncio.to_thread(reached.wait, 5)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(call, 2)
    assert env.jobs.list()["total"] == 0  # nothing yet
    go_on.set()
    await asyncio.sleep(0.2)
    await t.wait_idle()
    if when == "before":
        assert env.jobs.all() == [] and env.quark.saves == []
    else:
        [job] = env.jobs.all()
        assert job["status"] == "downloaded", job["events"]


async def test_a_transfer_accepted_too_late_for_an_answer_goes_on(env, monkeypatch):  # noqa: F811
    """Review R6 #2: the job record is being written when the time for the answer is over."""
    import media_mcp.server as server_module

    monkeypatch.setattr(server_module, "caller_from_context", lambda ctx: test_acquire.MOUSE)
    monkeypatch.setattr(callwatch, "ANSWER_LIMIT", 0.5)
    t = env.make()
    mcp = server_module.build_server(env.settings, quark=t._quark, openlist=t._openlist, storage=t._storage, jobs=env.jobs,
                                     audit=env.audit)
    go_on = hanging(monkeypatch, env.jobs, "create")
    result = await mcp.call_tool("quark_share_save", {"share_url": SHARE, "type": "movie"})
    blocks = result[0] if isinstance(result, tuple) else result
    out = json.loads(next(b.text for b in blocks if getattr(b, "type", "") == "text"))
    assert out["status"] == "accepted" and out["still_running"] is True and env.jobs.all() == []
    go_on.set()
    for _ in range(300):
        await asyncio.sleep(0.01)
        if [j["status"] for j in env.jobs.all()] == ["downloaded"]:
            break
    assert env.jobs.get(out["job_id"])["status"] == "downloaded"
    flush_all()
    [line] = [r for r in env.audit.tail() if r["event"] == "quark_share_save"]
    assert (line["outcome"], line["job_id"]) == ("accepted", out["job_id"])


@pytest.mark.parametrize("slow_step", ["openlist", "capacity lock", "pool lock"])
async def test_the_last_steps_before_the_job_are_within_the_time_of_the_call(env, monkeypatch, slow_step):  # noqa: F811
    """Review R4: the share was read in time, then OpenList or another transfer takes too long."""
    t = env.make()
    if slow_step == "openlist":  # asked because an older job may still be copying
        env.jobs.create(type="movie", source="x", job_id="held")
        env.jobs.update("held", status="failed", backend="quark", nas_hold=True, copy_started=True, total_bytes=1)

        async def handler(request):
            await asyncio.sleep(5)

        t._openlist._transport = httpx.MockTransport(handler)
    before = env.jobs.all()
    monkeypatch.setattr(callwatch, "CALL_LIMIT", 0.6)
    lock = t._capacity_lock if slow_step == "capacity lock" else asyncio.Lock()
    began = time.monotonic()
    async with lock:
        if slow_step == "pool lock":
            t._pool_lock.acquire()
        try:
            with pytest.raises(CallTimeError, match="nothing was started, saved or moved"):
                await t.submit(SHARE, "movie")
            assert time.monotonic() - began < 2.5
        finally:
            if slow_step == "pool lock":
                t._pool_lock.release()
    await asyncio.sleep(0.2)  # the thread that waited for the pool has it now: it is too late to write the job
    assert env.jobs.all() == before and env.quark.saves == [] and not t._background


async def test_a_job_once_made_is_carried_out_even_if_the_caller_leaves(env, monkeypatch):  # noqa: F811
    monkeypatch.setattr(callwatch, "CALLER_POLL", 0.001)

    async def gone():
        return bool(env.jobs.all())

    t = env.make()
    job = await t.submit(SHARE, "movie", gone=gone)
    await t.wait_idle()
    assert env.jobs.get(job["id"])["status"] == "downloaded"


async def test_a_connected_caller_gets_results_and_plain_errors(env):  # noqa: F811
    async def here():
        return False

    async def broken():
        raise RuntimeError("no connection to ask")

    t = env.make()
    for gone in (here, broken):
        assert (await t.inspect(SHARE, gone=gone))["file_count"] == 2
        with pytest.raises(NotFoundError):  # not wrapped into an ExceptionGroup
            await t.start(SHARE, "movie", select=["nope"], gone=gone)


async def test_a_closed_connection_stops_the_tool(env, monkeypatch):  # noqa: F811
    """Over the real app: the HTTP client of a running quark_share_info disconnects."""
    monkeypatch.setattr(callwatch, "CALLER_POLL", 0.01)
    collection(monkeypatch, 100)

    async def handler(request):
        await asyncio.sleep(0.01)
        return env.quark.handler(request)

    settings = Settings(**{**env.settings.__dict__, "auth_mode": "router-header", "allowed_callers": {"sub-ci": "ci"}})
    app = create_app(settings, audit=env.audit, jobs=env.jobs,
                     quark=QuarkClient(open_auth(env.tokens, env.quark), transport=httpx.MockTransport(handler)))
    body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                       "params": {"name": "quark_share_info", "arguments": {"share_url": SHARE}}}).encode()
    headers = {"host": "t", "content-type": "application/json", "accept": "application/json, text/event-stream",
               "content-length": str(len(body)), "x-mcp-router-caller": "sub-ci"}
    scope = {"type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "POST", "scheme": "http",
             "path": "/mcp", "raw_path": b"/mcp", "query_string": b"", "root_path": "", "server": ("t", 80),
             "client": ("127.0.0.1", 1), "headers": [(k.encode(), v.encode()) for k, v in headers.items()]}
    hang_up = asyncio.Event()
    unread = [{"type": "http.request", "body": body, "more_body": False}]

    async def receive():
        if unread:
            return unread.pop()
        await hang_up.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        pass

    starlette = app.app
    async with starlette.router.lifespan_context(starlette):
        call = asyncio.create_task(app(scope, receive, send))
        for _ in range(500):
            if listings(env) >= 5 or call.done():
                break
            await asyncio.sleep(0.01)
        assert not call.done() and listings(env) >= 5
        hang_up.set()
        await asyncio.wait_for(call, 5)
        sent = len(env.quark.requests)
        await asyncio.sleep(0.1)
        assert len(env.quark.requests) == sent < 60  # 101 listings if it had gone on


# ---- NAS index folders ----


@pytest.mark.parametrize("n, inside", [(2, False), (21, True)])
async def test_an_index_folder_cannot_be_chosen_by_its_id(env, monkeypatch, n, inside):  # noqa: F811
    """Review R1 #4: @eaDir (or a folder in it) as the start folder: the same rule as from above, for every way in."""
    share(monkeypatch, [f(1, "a.mkv"), d(2, "@eaDir")], {
        2: [f(20, "film.mkv", 5000), d(21, "a.mkv")], 21: [f(211, "SYNOINDEX_MEDIA_INFO", 468)]})
    t = env.make()
    out = await t.inspect(SHARE)
    assert out["entries"][1] == {"name": "@eaDir", "is_dir": True, "size": 0, "not_saved": True}  # no id to choose
    assert "not a NAS index file" in out["refused"]
    link = f"{SHARE}#/list/share/{hexfid(n)}-x"
    message = "inside a NAS index folder" if inside else "is a NAS index folder"
    for way in (lambda: t.inspect(SHARE, folder_id=hexfid(n)), lambda: t.inspect(link),
                lambda: t.inspect(SHARE, folder_id=hexfid(n), cursor="1.0.0"),
                lambda: t.start(SHARE, "movie", folder_id=hexfid(n)), lambda: t.start(link, "movie"),
                lambda: t.start(SHARE, "movie", folder_id=hexfid(n), select=["film.mkv"]),
                lambda: t.start(SHARE, "movie", select=[f"id:{hexfid(2)}/film.mkv"]),
                lambda: t.start(SHARE, "movie", select=["@eaDir/film.mkv"])):
        with pytest.raises(MediaMCPError, match="NAS index folder"):
            await way()
    with pytest.raises(MediaMCPError, match=message):
        await t.start(link, "movie")
    assert env.jobs.all() == [] and env.quark.saves == []


async def test_a_start_folder_quark_does_not_place_is_not_saved(env, monkeypatch):  # noqa: F811
    layered(monkeypatch)
    env.quark.no_full_path = True
    t = env.make()
    out = await t.inspect(SHARE, folder_id=hexfid(11))
    assert out["file_count"] == 3 and "did not say where the start folder is" in out["refused"]
    with pytest.raises(QuarkShareError, match="did not say where the start folder is"):
        await t.start(SHARE, "tv", folder_id=hexfid(11))
    assert (await t.start(SHARE, "tv", select=["剧集/Show A"]))["file_count"] == 3  # from the top it is known


# ---- a transfer of a part ----


async def test_only_the_selected_part_is_saved_checked_and_cleaned_up(env, monkeypatch):  # noqa: F811
    layered(monkeypatch)
    files = {"剧集/Show A/Season 1/e01.mkv": 10, "剧集/Show A/Season 1/e02.mkv": 20, "电影/film.mkv": 50}
    openlist_shows_the_drive(env, files)
    t = env.make()
    job = await t.start(SHARE, "tv", select=["剧集/Show A/Season 1", "/电影/film.mkv"], caller="ci")
    assert (job["file_count"], job["total_bytes"]) == (3, 80)
    assert job["manifest"] == [{"path": p, "size": s} for p, s in sorted(files.items())]
    assert job["quark"]["select"] == ["剧集/Show A/Season 1", "电影/film.mkv"] and job["quark"]["pdir_fid"] == "0"
    assert job["share_fids"] == sorted(hexfid(n) for n in (1111, 1112, 21))

    done = await t.run(job["id"])
    assert done["status"] == "downloaded", done["error"]
    assert saved(env) == sorted(hexfid(n) for n in (1111, 1112, 21))  # nothing else of the share
    root = f"/media-mcp/{job['id']}"
    assert {p[len(root):] for p in env.quark.made if p.startswith(root)} == {
        "", "/剧集", "/剧集/Show A", "/剧集/Show A/Season 1", "/电影"}
    # the cleanup is the same as ever: checked against the NAS and the record of the save, only the job's own folder
    assert done["quark_cleanup"]["status"] == "done" and env.quark.trash == [root]
    assert done["quark"]["saved_listing"] is not None


async def test_a_nas_copy_that_misses_a_selected_file_keeps_the_drive_folder(env, monkeypatch):  # noqa: F811
    layered(monkeypatch)
    # as many files and bytes as selected, but not the selected ones
    openlist_shows_the_drive(env, {"剧集/Show A/Season 1/e01.mkv": 10, "剧集/Show A/Season 1/e03.mkv": 20})
    t = env.make()
    job = await t.start(SHARE, "tv", select=["剧集/Show A/Season 1"])
    done = await t.run(job["id"])
    # M-1024: matching totals do not make it downloaded
    assert done["status"] == "failed" and done["copy_rejected"] is True and "quark_cleanup" not in done
    assert "missing (剧集/Show A/Season 1/e02.mkv)" in done["error"] and env.quark.deletes == []


async def test_folder_id_saves_the_content_of_that_folder(env, monkeypatch):  # noqa: F811
    layered(monkeypatch)
    t = env.make()
    job = await t.start(SHARE, "tv", folder_id=hexfid(11))
    assert [m["path"] for m in job["manifest"]] == ["Season 1/e01.mkv", "Season 1/e02.mkv", "Season 2/e01.mkv"]
    env.jobs.update(job["id"], status="failed")
    part = await t.start(SHARE, "tv", folder_id=hexfid(11), select=["Season 2"])
    assert part["manifest"] == [{"path": "Season 2/e01.mkv", "size": 30}]


async def test_selecting_a_folder_and_something_in_it_counts_once(env, monkeypatch):  # noqa: F811
    layered(monkeypatch)
    for chosen in (["剧集/Show A/Season 1", "剧集"], ["剧集", "剧集/Show A/Season 1/e01.mkv"]):
        job = await env.make().start(SHARE, "tv", select=chosen)
        assert (job["file_count"], job["total_bytes"]) == (4, 100)
        env.jobs.update(job["id"], status="failed")


async def test_only_the_selected_part_counts_for_the_nas_space(env, monkeypatch):  # noqa: F811
    layered(monkeypatch)
    t = env.make_fixed(total=1000, free=70)
    with pytest.raises(CapacityError):
        await t.start(SHARE, "tv")
    assert (await t.start(SHARE, "tv", select=["电影"]))["total_bytes"] == 50


async def test_duplicates_are_the_selected_files(env, monkeypatch):  # noqa: F811
    layered(monkeypatch)
    t = env.make()
    first = await t.start(SHARE, "tv", select=["剧集/Show A/Season 1"])
    await t.start(SHARE, "tv", select=["剧集/Show A/Season 2"])  # another part of the same share
    for chosen in (["剧集/Show A/Season 1/e02.mkv"], ["剧集"], None):
        with pytest.raises(ConflictError, match="重复"):
            await t.start(SHARE, "tv", select=chosen)
    # the early check (nothing listed yet) does not take a part for the whole share, but the whole covers every part
    env.jobs.update(first["id"], status="done")
    assert live_duplicate(env.jobs, share=("abc123", hexfid(2))) is None
    assert live_duplicate(env.jobs, share=("abc123", "0")) is not None


async def test_executables_outside_the_selection_do_not_matter(env, monkeypatch):  # noqa: F811
    share(monkeypatch, [d(1, "Film"), d(2, "Tools")], {1: [f(11, "film.mkv")], 2: [f(21, "setup.exe")]})
    t = env.make()
    out = await t.inspect(SHARE)
    assert out["executables"] == ["Tools/setup.exe"] and "可执行文件" in out["refused"]
    for chosen in (None, ["Film", "Tools"]):
        with pytest.raises(MediaMCPError, match="可执行文件"):
            await t.start(SHARE, "movie", select=chosen)
    assert (await t.start(SHARE, "movie", select=["Film"]))["file_count"] == 1


@pytest.mark.parametrize("change, error", [
    ({1: [f(11, "film.mkv"), f(12, "new.mkv")]}, "changed after it was checked"),
    ({1: [f(13, "film.mkv")]}, "changed after it was checked"),  # same name and size, another file
    ({1: []}, "the share has no 'film.mkv'"),
])
async def test_a_selection_that_changed_before_the_save_saves_nothing(env, monkeypatch, change, error):  # noqa: F811
    root = [d(1, "Film"), d(2, "Other")]
    share(monkeypatch, root, {1: [f(11, "film.mkv")], 2: [f(21, "x.mkv")]})
    t = env.make()
    job = await t.start(SHARE, "movie", select=["Film/film.mkv"] if not change[1] else ["Film"])
    share(monkeypatch, root, change)
    out = await t.run(job["id"])
    assert out["status"] == "failed" and error in out["error"]
    assert env.quark.saves == [] and env.quark.dirs == {}


async def test_a_change_outside_the_selection_does_not_matter(env, monkeypatch):  # noqa: F811
    root = [d(1, "Film"), d(2, "Other")]
    share(monkeypatch, root, {1: [f(11, "film.mkv")], 2: [f(21, "x.mkv")]})
    openlist_shows_the_drive(env, {"Film/film.mkv": 10})
    t = env.make()
    job = await t.start(SHARE, "movie", select=["Film"])
    share(monkeypatch, root, {1: [f(11, "film.mkv")], 2: [f(21, "x.mkv"), f(22, "y.exe")]})
    assert (await t.run(job["id"]))["status"] == "downloaded"


@pytest.mark.parametrize("chosen, error, message", [
    (["Shw A"], NotFoundError, "similar there: Show A"),
    (["Show A/nope"], NotFoundError, "no 'nope' in Show A"),
    (["Show A/e01.mkv/x"], NotFoundError, "no 'x' in Show A/e01.mkv"),
    (["../Show A"], MediaMCPError, "not a path inside the share"),
    (["/"], MediaMCPError, "not a path inside the share"),
    (["@eaDir"], MediaMCPError, "NAS index folder"),
    ([f"p{i}" for i in range(101)], MediaMCPError, "at most 100"),
    (["Empty"], QuarkShareError, "contains no files"),
])
async def test_a_selection_that_names_nothing_usable_is_refused(env, monkeypatch, chosen, error, message):  # noqa: F811
    share(monkeypatch, [d(1, "Show A"), d(2, "Empty"), d(3, "@eaDir")], {1: [f(11, "e01.mkv")]})
    with pytest.raises(error, match=message):
        await env.make().start(SHARE, "tv", select=chosen)
    assert env.jobs.all() == []


async def test_a_part_too_big_to_check_in_one_call_is_refused_in_time(env, monkeypatch):  # noqa: F811
    collection(monkeypatch, 100)
    t = env.make(quark_check_timeout=0.3)
    slow(env, t, 0.02)
    began = time.monotonic()
    with pytest.raises(MediaMCPError, match="Save a smaller part.*folder_id / select"):
        await t.start(SHARE, "tv")
    assert time.monotonic() - began < 1.5 and env.jobs.all() == []
    assert (await t.start(SHARE, "tv", select=["Show 0007"]))["file_count"] == 1


# ---- search candidates ----


@pytest.fixture
def acq(tmp_path):
    return test_acquire.Env(tmp_path)


async def test_an_incomplete_preview_does_not_allow_an_automatic_save(acq, monkeypatch):
    collection(monkeypatch, 200)
    cid = acq.quark_candidate()
    out = await acq.acq.quark_info(candidate_id=cid, caller=test_acquire.MOUSE)
    assert out["complete"] is False and out["auto_save"]["allowed"] is False and "没列完" in out["auto_save"]["reason"]

    async def save(**kw):
        return await acq.acq.quark_save(candidate_id=cid, type="tv", caller=test_acquire.MOUSE, **kw)

    with pytest.raises(MediaMCPError, match="预览没列完"):
        await save(user_confirmed=False)
    # more names of the folder are no preview of what is in it
    assert "auto_save" not in await acq.acq.quark_info(candidate_id=cid, caller=test_acquire.MOUSE, cursor="3.0.100")
    # one folder, previewed completely: that folder may be saved, not another one or the whole share
    out = await acq.acq.quark_info(candidate_id=cid, caller=test_acquire.MOUSE, folder_id=hexfid(1003))
    assert out["complete"] is True and out["auto_save"]["allowed"] is True
    for other in ({}, {"folder_id": hexfid(1004)}, {"select": ["Show 0004"]}):
        with pytest.raises(MediaMCPError, match="预览的不是这次要存的目录"):
            await save(user_confirmed=False, **other)
    assert acq.jobs.all() == []
    first = await save(user_confirmed=False, folder_id=hexfid(1003))
    # the user picked another folder: not a duplicate of the first
    second = await save(user_confirmed=True, select=["Show 0004"])
    assert first["file_count"] == second["file_count"] == 1
    accepted = [a for a in acq.audit_events("quark_share_save") if a["outcome"] == "accepted"]
    assert accepted[0]["folder_id"] == hexfid(1003) and accepted[1]["select"] == ["Show 0004"]
    await acq.transfers_done()
    acq.jobs.update(first["job_id"], status="done")  # whatever became of it with the fake's NAS files
    with pytest.raises(ConflictError, match="重复"):
        await save(user_confirmed=True, select=["Show 0003"])


# ---- settings ----


def test_reading_limits_stay_below_the_callers_timeout():
    s = Settings.from_env({})
    assert (s.quark_preview_timeout, s.quark_preview_max_requests, s.quark_check_timeout) == (60, 150, 80)
    s = Settings.from_env({"QUARK_PREVIEW_TIMEOUT": "30", "QUARK_PREVIEW_MAX_REQUESTS": "40", "QUARK_CHECK_TIMEOUT": "100"})
    assert (s.quark_preview_timeout, s.quark_preview_max_requests, s.quark_check_timeout) == (30, 40, 100)
    for name in ("QUARK_PREVIEW_TIMEOUT", "QUARK_CHECK_TIMEOUT"):
        with pytest.raises(ValueError, match="120 s"):
            Settings.from_env({name: "110"})
