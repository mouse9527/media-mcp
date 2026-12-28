"""jellyfin_fetch_skip_times: only what has no skip time is fetched, and each outcome is told apart. Jellyfin with its TheIntroDB
plugin and TheIntroDB itself are faked at HTTP level; after every test no request may have deleted anything."""

import asyncio
import json

import httpx
import pytest

from media_mcp.audit import AuditLog
from media_mcp.auth import Caller
from media_mcp.config import Settings
from media_mcp.errors import BackendError, MediaMCPError, NotFoundError
from media_mcp.introdb import CannotAsk, IntroDBClient, media_query, segment_types
from media_mcp.jellyfin import JellyfinClient
from media_mcp.server import build_server
from media_mcp.skip_times import SkipTimes

CALLER = Caller(sub="sub-a", label="a")
SERIES, SEASON2, MOVIE = "a" * 32, "b" * 32, "c" * 32
SECOND = 10_000_000
INTRO = {"intro": [{"start_ms": 60_000, "end_ms": 150_000}]}
BOTH = {**INTRO, "credits": [{"start_ms": 1_300_000, "end_ms": None}]}
JF_TYPES = {"intro": "Intro", "recap": "Recap", "credits": "Outro", "preview": "Preview"}


def ep(number: int, season: int = 2) -> str:
    return f"{season:016x}{number:016x}"


def seg(kind="Intro", start=60, end=150):
    return {"Type": kind, "StartTicks": start * SECOND, "EndTicks": end * SECOND}


class World:
    """Jellyfin, its plugin and TheIntroDB. `db`: item id -> answer of TheIntroDB (dict = 200, int = that status, None = no
    connection); what is not in it is a 404."""

    def __init__(self):
        self.requests: list[httpx.Request] = []
        self.asked: list[dict[str, str]] = []
        self.items: dict[str, dict] = {
            SERIES: {"Id": SERIES, "Type": "Series", "Name": "Show", "ProviderIds": {"Tmdb": "1396"}, "Path": "/media/TV/Show"},
            SEASON2: {"Id": SEASON2, "Type": "Season", "Name": "Season 2", "SeriesId": SERIES, "IndexNumber": 2, "Path": "/media/TV/Show/2"},
            MOVIE: self._video(MOVIE, Type="Movie", Name="Film", ProviderIds={"Tmdb": "77"}, Path="/media/Movie/Film/f.mkv"),
        }
        self.segments: dict[str, list[dict]] = {}
        self.hidden: set[str] = set()  # items with times of a provider that is switched off: stored, but not listed
        self.db: dict[str, object] = {}
        self.headers: dict[str, str] = {}
        self.plugins: object = [{"Name": "TheIntroDB", "Status": "Active", "Version": "1.3.1.0"}]
        self.disabled: list[str] = []
        self.misses = {"old"}
        self.clear = lambda: httpx.Response(200, json={"ClearedEntries": len(self.misses)})
        self.unreadable: dict[str, int] = {}  # item id -> from which read of its times on they cannot be read
        self.reads: dict[str, int] = {}
        self.plugin_works = True
        self.on_read = lambda item_id, count: None

    @staticmethod
    def _video(item_id, **kw):
        return {"Id": item_id, "RunTimeTicks": 1400 * SECOND, "LocationType": "FileSystem", "MediaSources": [{"Id": item_id}], **kw}

    def episode(self, number, season=2, **kw):
        item_id = ep(number, season)
        self.items[item_id] = self._video(item_id, **{
            "Type": "Episode", "Name": f"Episode {number}", "SeriesId": SERIES, "SeriesName": "Show", "SeasonId": SEASON2 if season == 2 else "d" * 32,
            "ParentIndexNumber": season, "IndexNumber": number, "ProviderIds": {}, "Path": f"/media/TV/Show/{season}/{number}.mkv", **kw})
        return item_id

    # ---- requests seen ----

    def seen(self, method, part):
        return [r for r in self.requests if r.method == method and part in r.url.path]

    @property
    def refreshed(self):
        return [r.url.path.split("/")[2] for r in self.seen("POST", "/Refresh")]

    # ---- Jellyfin ----

    def jellyfin(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        path, q = request.url.path, request.url.params
        if path == "/Plugins":
            return httpx.Response(200, json=self.plugins)
        if path == "/Library/VirtualFolders":
            return httpx.Response(200, json=[
                {"Name": "TV", "Locations": ["/media/TV"], "LibraryOptions": {"DisabledMediaSegmentProviders": self.disabled}},
                {"Name": "Movies", "Locations": ["/media/Movie"], "LibraryOptions": {}}])
        if path == "/Items" and q.get("ids"):
            items = [self._with_flags(self.items[i]) for i in q["ids"].split(",") if i in self.items]
            return httpx.Response(200, json={"Items": items})
        if path == "/Items":
            items = [i for i in self.items.values() if i["Type"] == "Episode" and i["SeriesId"] == q["ParentId"]]
            return httpx.Response(200, json={"Items": [{k: v for k, v in i.items() if k != "MediaSources"} for i in items]})
        if path.startswith("/MediaSegments/"):
            item_id = path.rsplit("/", 1)[1]
            self.reads[item_id] = self.reads.get(item_id, 0) + 1
            self.on_read(item_id, self.reads[item_id])
            if self.reads[item_id] >= self.unreadable.get(item_id, 10**9):
                return httpx.Response(500)
            return httpx.Response(200, json={"Items": self.segments.get(item_id, [])})
        if path == "/Plugins/TheIntroDB/NotFoundCache/Clear" and request.method == "POST":
            resp = self.clear()
            if resp.status_code == 200:
                self.misses.clear()
            return resp
        if path.endswith("/Refresh") and request.method == "POST":
            self._plugin(path.split("/")[2])
            return httpx.Response(204)
        return httpx.Response(404)

    def _with_flags(self, item):
        """Each media source with HasSegments (every stored time counts) and Protocol, unless the test sets them."""
        if not item.get("MediaSources"):
            return item
        return {**item, "MediaSources": [
            {"Protocol": "File", "HasSegments": s.get("Id") in self.hidden or bool(self.segments.get(s.get("Id"))), **s}
            for s in item["MediaSources"]]}

    def _plugin(self, item_id):
        answer = self.db.get(item_id)
        if not self.plugin_works or self.misses or not isinstance(answer, dict) or self.segments.get(item_id):
            return
        self.segments[item_id] = [seg(JF_TYPES[k], s["start_ms"] // 1000, (s["end_ms"] or 1_400_000) // 1000)
                                  for k, stamps in answer.items() for s in stamps]

    # ---- TheIntroDB ----

    def introdb(self, request: httpx.Request) -> httpx.Response:
        assert request.method == "GET" and request.url.host == "api.theintrodb.org"
        q = dict(request.url.params)
        self.asked.append(q)
        item_id = ep(int(q["episode"]), int(q["season"])) if "episode" in q else MOVIE
        answer = self.db.get(item_id, 404)
        if answer is None:
            raise httpx.ConnectError("down")
        if isinstance(answer, int):
            return httpx.Response(answer, json={"error": "x"}, headers=self.headers)
        return httpx.Response(200, json=answer, headers=self.headers)


@pytest.fixture
def world():
    w = World()
    yield w
    for r in w.requests:
        assert r.method in ("GET", "POST"), (r.method, r.url.path)
        assert "/Segments" not in r.url.path  # /MediaSegments/{id} is only read
        if r.method == "POST":
            assert r.url.path.endswith("/Refresh") or r.url.path == "/Plugins/TheIntroDB/NotFoundCache/Clear"
        if r.url.path.endswith("/Refresh"):
            assert dict(r.url.params) == {"MetadataRefreshMode": "FullRefresh", "ImageRefreshMode": "None", "ReplaceAllMetadata": "false",
                                          "ReplaceAllImages": "false", "RegenerateTrickplay": "false"}
    assert len(w.seen("POST", "/Clear")) <= 1  # every test runs one task that gets that far


@pytest.fixture
def fetcher(world, tmp_path):
    def make(**kw):
        return SkipTimes(
            jellyfin=JellyfinClient("http://jf", "k", transport=httpx.MockTransport(world.jellyfin)),
            introdb=IntroDBClient(min_gap=0, transport=httpx.MockTransport(world.introdb)),
            audit=AuditLog(str(tmp_path)), state_dir=str(tmp_path), **{"poll": 0.001, "show_timeout": 0.1, "call_wait": 10, **kw})
    return make


async def run(fetcher, item_id=SERIES, season=None, episodes=None, **kw):
    out = await fetcher(**kw).start(item_id, season, episodes, caller=CALLER)
    assert out["status"] == "done", out
    counts = out["counts"]
    assert counts["pending"] == 0 and counts["total"] == sum(
        counts[k] for k in ("fetched", "not_in_theintrodb", "failed", "had_times_already"))
    return out


# ---------------------------------------------------------------- outcomes


async def test_a_season_with_every_outcome(world, fetcher):
    for n in range(1, 7):
        world.episode(n)
    world.episode(1, season=1)
    world.segments = {ep(1): [seg("Intro")], ep(2): [seg("Intro"), seg("Outro", 1300, 1400)]}
    world.db = {ep(1): BOTH, ep(3): BOTH, ep(5): 500, ep(6): {"intro": [{"start_ms": 0, "end_ms": 0}]}}
    before = json.dumps([world.segments[ep(1)], world.segments[ep(2)]])
    f = fetcher()
    out = await run(lambda: f, season=2)
    assert out["counts"] == {"total": 6, "fetched": 1, "not_in_theintrodb": 2, "failed": 1, "had_times_already": 2, "pending": 0}
    assert out["fetched"] == [{"episode": "S02E03", "times": ["intro 1:00-2:30", "credits 21:40-23:20"]}]
    assert out["not_in_theintrodb"] == ["S02E04", "S02E06"]  # 0-0 = confirmed that there is none
    assert out["failed"] == [{"why": "query_failed", "reason": "TheIntroDB answered with an error (HTTP 500)", "episodes": ["S02E05"]}]
    assert out["had_times_already"] == ["S02E01", "S02E02"]  # the first one has only an intro
    assert world.refreshed == [ep(3)]
    assert out["misses_cleared"]["entries"] == 1 and len(world.seen("POST", "/Clear")) == 1
    assert json.dumps([world.segments[ep(1)], world.segments[ep(2)]]) == before
    assert {q["episode"] for q in world.asked} == {"3", "4", "5", "6"}  # those with times are not even asked about
    lines = f._audit.tail()  # noqa: SLF001 - waits for what this one still writes
    assert [line["outcome"] for line in lines] == ["accepted", "finished"] and lines[1]["fetched"] == [ep(3)]


async def test_nothing_is_cleared_or_refreshed_when_theintrodb_has_nothing(world, fetcher):
    world.episode(1)
    out = await run(fetcher, item_id=ep(1))
    assert out["not_in_theintrodb"] == ["S02E01"] and "misses_cleared" not in out
    assert not [r for r in world.requests if r.method == "POST"]


async def test_times_of_another_version_keep_the_episode_untouched(world, fetcher):
    other = "e" * 32
    world.episode(1, MediaSources=[{"Id": ep(1)}, {"Id": other}])
    world.segments[other] = [seg("Outro", 1300, 1400)]
    world.db[ep(1)] = BOTH
    out = await run(fetcher, season=2)
    assert out["had_times_already"] == ["S02E01"] and world.refreshed == [] and world.asked == []


@pytest.mark.parametrize("version", [ep(1), "e" * 32])
async def test_times_jellyfin_does_not_list_count_too(world, fetcher, version):
    """Of a provider that was switched off: HasSegments is true, /MediaSegments is empty."""
    world.episode(1, MediaSources=[{"Id": ep(1)}, {"Id": "e" * 32}])
    world.hidden.add(version)
    world.db[ep(1)] = BOTH
    out = await run(fetcher, season=2)
    assert out["had_times_already"] == ["S02E01"] and world.asked == []
    assert not [r for r in world.requests if r.method == "POST"]  # nothing cleared, nothing refreshed


async def test_unlisted_times_that_appeared_meanwhile_count_too(world, fetcher):
    world.episode(1)
    world.db[ep(1)] = BOTH
    world.on_read = lambda item_id, count: world.hidden.add(item_id)  # after the first look
    out = await run(fetcher, season=2)
    assert out["had_times_already"] == ["S02E01"] and world.refreshed == []


async def test_times_that_appeared_meanwhile_are_left_alone(world, fetcher):
    world.episode(1)
    world.db[ep(1)] = BOTH

    def on_read(item_id, count):
        if count == 2:  # the look right before the refresh
            world.segments[item_id] = [seg("Intro", 5, 50)]

    world.on_read = on_read
    out = await run(fetcher, season=2)
    assert out["had_times_already"] == ["S02E01"] and world.refreshed == []


@pytest.mark.parametrize("from_read, why", [(1, "not_readable"), (2, "not_refreshed")])
async def test_what_cannot_be_read_is_not_touched(world, fetcher, from_read, why):
    world.episode(1), world.episode(2)
    world.db = {ep(1): BOTH, ep(2): INTRO}
    world.unreadable[ep(1)] = from_read
    out = await run(fetcher, season=2)
    assert [f["why"] for f in out["failed"]] == [why] and out["failed"][0]["episodes"] == ["S02E01"]
    assert [f["episode"] for f in out["fetched"]] == ["S02E02"] and world.refreshed == [ep(2)]


@pytest.mark.parametrize("sources", [None, [], [{"Path": "/x"}], [{"Id": "not-an-id"}],
                                     [{"Id": ep(1), "HasSegments": None}], [{"Id": ep(1), "Protocol": "Http"}]])
async def test_unknown_versions_are_not_touched(world, fetcher, sources):
    world.episode(1, MediaSources=sources)
    world.db[ep(1)] = BOTH
    out = await run(fetcher, season=2)
    assert out["failed"][0]["why"] == "not_readable" and world.refreshed == [] and world.asked == []


async def test_malformed_times_are_not_taken_for_none(world, fetcher):
    world.episode(1, MediaSources=[{"Id": ep(1), "HasSegments": False}])
    world.segments[ep(1)] = [{"Type": "Intro"}]
    out = await run(fetcher, season=2)
    assert out["failed"][0]["why"] == "not_readable" and world.asked == []


async def test_jellyfin_down_ends_the_task(world, fetcher):
    for n in range(1, 13):
        world.unreadable[world.episode(n)] = 1
    out = await run(fetcher, season=2)
    assert out["counts"]["failed"] == 12 and out["stopped"]["why"] == "not_readable" and sum(world.reads.values()) == 4


# ---------------------------------------------------------------- limits and errors of TheIntroDB


async def test_rate_limited_stops_and_keeps_what_was_done(world, fetcher):
    for n in range(1, 13):
        world.episode(n)
        world.db[ep(n)] = BOTH
    world.db[ep(8)] = 429
    world.headers = {"x-ratelimit-reset": "7"}
    f = fetcher()
    out = await f.start(SERIES, 2, None, caller=CALLER)
    assert out["counts"]["fetched"] == 6 and out["counts"]["failed"] == 6
    assert [x["why"] for x in out["failed"]] == ["rate_limited"] and out["stopped"]["retry_at"]
    assert len(world.asked) == 8 and world.refreshed == [ep(n) for n in range(1, 7)]  # asked once, not again
    # a new task before that time sends nothing either
    again = await f.start(ep(9), None, None, caller=CALLER)
    assert again["stopped"]["why"] == "rate_limited" and len(world.asked) == 8


async def test_part_of_the_daily_budget_is_left_to_the_plugin(world, fetcher):
    world.episode(1), world.episode(2)
    world.db = {ep(1): BOTH, ep(2): BOTH}
    world.headers = {"x-usagelimit-remaining": "150"}
    out = await run(fetcher, season=2)
    assert len(world.asked) == 1 and out["stopped"]["why"] == "rate_limited" and world.refreshed == []


async def test_a_window_nearly_used_up_is_waited_for(world):
    client = IntroDBClient(min_gap=0, transport=httpx.MockTransport(world.introdb))
    world.headers = {"x-ratelimit-remaining": "5", "x-ratelimit-reset": "9"}
    now = asyncio.get_running_loop().time()
    assert (await client.ask({"tmdb_id": "77"})).result == "none"
    assert 8 < client._next - now < 10  # noqa: SLF001


async def test_no_answer_ends_the_task(world, fetcher):
    for n in range(1, 11):
        world.db[world.episode(n)] = None
    out = await run(fetcher, season=2)
    assert len(world.asked) == 3 and out["counts"]["failed"] == 10 and out["stopped"]["why"] == "query_failed"
    assert not out["not_in_theintrodb"]


# ---------------------------------------------------------------- the plugin


@pytest.mark.parametrize("plugins, disabled, message", [
    ([], [], "not installed"),
    ([{"Name": "TheIntroDB", "Status": "Disabled"}], [], "not running"),
    ([{"Name": "TheIntroDB", "Status": "Active"}], ["TheIntroDB"], "switched off for the Jellyfin library TV"),
    ({"odd": 1}, [], "unexpected answer"),
])
async def test_without_the_plugin_nothing_is_started(world, fetcher, plugins, disabled, message):
    world.episode(1)
    world.plugins, world.disabled = plugins, disabled
    with pytest.raises(BackendError, match=message):
        await fetcher().start(SERIES, 2, None, caller=CALLER)
    assert world.asked == [] and world.refreshed == []


@pytest.mark.parametrize("answer", [httpx.Response(404), httpx.Response(200, json={"other": 1}), httpx.Response(200, json=[]),
                                    httpx.Response(200, text="<html>")])
async def test_changed_plugin_interface_is_reported(world, fetcher, answer):
    world.episode(1), world.episode(2)
    world.db = {ep(1): BOTH, ep(2): BOTH}
    world.clear = lambda: answer
    out = await run(fetcher, season=2)
    assert out["stopped"]["why"] == "plugin" and "interface may have changed" in out["failed"][0]["reason"]
    assert world.refreshed == [] and len(world.seen("POST", "/Clear")) == 1


async def test_times_that_do_not_come_are_no_success(world, fetcher):
    for n in range(1, 13):
        world.db[world.episode(n)] = BOTH
    world.plugin_works = False
    out = await run(fetcher, season=2)
    assert out["counts"]["failed"] == 12 and {f["why"] for f in out["failed"]} == {"not_confirmed"}
    assert len(world.refreshed) == 6 and out["stopped"]["why"] == "not_confirmed"  # the rest is not tried


async def test_kinds_jellyfin_did_not_store_are_named(world, fetcher):
    world.episode(1)
    world.db[ep(1)] = BOTH
    world._plugin = lambda item_id: world.segments.update({item_id: [seg("Intro")]})
    out = await run(fetcher, season=2, show_timeout=5)
    assert out["fetched"] == [{"episode": "S02E01", "times": ["intro 1:00-2:30"], "not_taken": ["credits"]}]


# ---------------------------------------------------------------- what is asked for


async def test_movie(world, fetcher):
    world.db[MOVIE] = {"credits": [{"start_ms": 1_300_000, "end_ms": None}]}
    out = await run(fetcher, item_id=MOVIE)
    assert out["fetched"] == [{"episode": "Film", "times": ["credits 21:40-23:20"]}]
    assert world.asked == [{"tmdb_id": "77", "duration_ms": "1400000"}]


async def test_named_episodes_and_the_ones_missing(world, fetcher):
    world.episode(1), world.episode(2), world.episode(3), world.episode(4, LocationType="Virtual")
    out = await run(fetcher, season=2, episodes=[2, 4])
    assert out["not_in_theintrodb"] == ["S02E02"] and out["not_in_library"] == ["S02E04"]


async def test_season_id_takes_its_episodes(world, fetcher):
    world.episode(1), world.episode(1, season=1)
    assert (await run(fetcher, item_id=SEASON2))["not_in_theintrodb"] == ["S02E01"]


@pytest.mark.parametrize("args, error", [
    (("nope", None, None), "item_id must be"), (("f" * 32, None, None), "not found"), ((SERIES, None, [1]), "needs season"),
    ((SERIES, 9, None), "seasons it has: 2"), ((SEASON2, 2, None), "only go with the id of a series"), ((MOVIE, 1, None), "only go with")])
async def test_bad_requests(world, fetcher, args, error):
    world.episode(1)
    with pytest.raises(MediaMCPError, match=error):
        await fetcher().start(*args, caller=CALLER)
    assert world.asked == [] and world.refreshed == []


# ---------------------------------------------------------------- background and restart


async def test_long_task_goes_on_and_survives_a_restart(world, fetcher):
    for n in range(1, 9):
        world.db[world.episode(n)] = BOTH
    gate = asyncio.Event()
    f = fetcher(call_wait=0.05)
    ask = f._introdb.ask  # noqa: SLF001

    async def slow(query):
        if query["episode"] == "7":
            await gate.wait()
        return await ask(query)

    f._introdb.ask = slow  # noqa: SLF001
    out = await f.start(SERIES, 2, None, caller=CALLER)
    while out["counts"]["fetched"] < 6:
        out = await f.look(out["task_id"])
    assert out["status"] == "running" and out["counts"]["pending"] == 2 and "only task_id" in out["next"]
    same = await f.start(SERIES, 2, None, caller=CALLER)
    assert same["task_id"] == out["task_id"]  # asked for again: the same task

    # another process only has the record
    cut = await fetcher().look(out["task_id"])
    assert cut["status"] == "cut_off" and cut["counts"]["fetched"] == 6 and "start it again" in cut["next"]

    gate.set()
    await f._runs[out["task_id"]]  # noqa: SLF001
    out = await f.look(out["task_id"])
    assert out["status"] == "done" and out["counts"]["fetched"] == 8
    assert (await fetcher().look(out["task_id"]))["status"] == "done"


async def test_results_told_within_a_batch_survive_a_restart(world, fetcher):
    """The first episode has its times, the second of the same batch is still waited for when media-mcp restarts."""
    world.db = {world.episode(1): BOTH, world.episode(2): BOTH}
    plugin = world._plugin
    world._plugin = lambda item_id: plugin(item_id) if item_id == ep(1) else None
    f = fetcher(call_wait=0.02, show_timeout=60)
    out = await f.start(SERIES, 2, None, caller=CALLER)
    while not out["counts"]["fetched"]:
        out = await f.look(out["task_id"])
    assert out["status"] == "running" and out["counts"]["pending"] == 1
    await f.shutdown()
    cut = await fetcher().look(out["task_id"])
    assert cut["status"] == "cut_off" and cut["fetched"] == out["fetched"] and cut["counts"] == out["counts"]


async def test_no_result_is_told_before_it_is_recorded(world, fetcher, monkeypatch):
    """Whatever the kind of result and wherever the task is: the record has at least what the answer says."""
    for n in range(1, 5):
        world.episode(n)
    world.segments[ep(1)] = [seg()]
    world.db = {ep(2): 500, ep(3): BOTH}
    f = fetcher(call_wait=0)
    ask = f._introdb.ask  # noqa: SLF001

    async def slow(query):
        await asyncio.sleep(0.02)
        return await ask(query)

    monkeypatch.setattr(f._introdb, "ask", slow)  # noqa: SLF001
    out = await f.start(SERIES, 2, None, caller=CALLER)
    seen = set()
    while True:
        assert "not_recorded" not in out
        kept = await fetcher().look(out["task_id"])
        assert all(kept["counts"][k] >= out["counts"][k] for k in ("fetched", "not_in_theintrodb", "failed", "had_times_already"))
        seen.add(out["counts"]["pending"])
        if out["status"] == "done":
            break
        await asyncio.sleep(0.005)
        out = await f.look(out["task_id"])
    assert len(seen) > 2


async def test_shutdown_ends_a_running_task(world, fetcher):
    world.db[world.episode(1)] = BOTH
    world.plugin_works = False
    f = fetcher(call_wait=0.05, show_timeout=60)
    out = await f.start(SERIES, 2, None, caller=CALLER)
    await asyncio.wait_for(f.shutdown(), 5)
    assert (await fetcher().look(out["task_id"]))["status"] == "cut_off"


async def test_a_failing_state_dir_does_not_stop_the_task(world, fetcher, monkeypatch):
    world.db[world.episode(1)] = BOTH
    f = fetcher()
    monkeypatch.setattr(f._records, "save", lambda task: (_ for _ in ()).throw(OSError("nas")))  # noqa: SLF001
    out = await f.start(SERIES, 2, None, caller=CALLER)
    assert out["counts"]["fetched"] == 1 and "cannot be looked up any more" in out["not_recorded"]


async def test_unknown_task(fetcher):
    with pytest.raises(NotFoundError, match="task 20260101-000000-abcdef not found"):
        await fetcher().look("20260101-000000-abcdef")


# ---------------------------------------------------------------- the query is the plugin's


def test_query_as_the_plugin_sends_it():
    item = {"ParentIndexNumber": 2, "IndexNumber": 3, "RunTimeTicks": 14_000_000_000, "ProviderIds": {"Tvdb": "55", "Imdb": "tt1"}}
    assert media_query(item, {"ProviderIds": {"Tvdb": "9", "Tmdb": "8"}, "DisplayOrder": "Alt-DVD"}) == {
        "tvdb_id": "9", "season": "2", "episode": "3", "mapping": "dvd", "tvdb_episode_id": "55", "duration_ms": "1400000"}
    assert media_query(item, {"ProviderIds": {"Tmdb": "8"}, "DisplayOrder": "aired"}) == {
        "tmdb_id": "8", "season": "2", "episode": "3", "duration_ms": "1400000"}
    assert media_query({**item, "RunTimeTicks": None}, {"ProviderIds": {}}) == {"imdb_id": "tt1", "season": "2", "episode": "3"}
    for bad_item, series in (({**item, "ProviderIds": {}}, {"ProviderIds": {}}), ({**item, "IndexNumber": None}, {"ProviderIds": {"Tmdb": "8"}}),
                             (item, {"ProviderIds": {"Tmdb": "8"}, "DisplayOrder": "dvd"}),
                             (item, {"ProviderIds": {"Tvdb": "9"}, "DisplayOrder": "storyArc"})):
        with pytest.raises(CannotAsk):
            media_query(bad_item, series)


def test_segments_the_plugin_would_store():
    assert segment_types({"intro": [{"start_ms": None, "end_ms": 9}, {"start_ms": 5, "end_ms": None}], "recap": None,
                          "credits": [{"start_ms": 5, "end_ms": None}, {"start_ms": None, "end_ms": None}],
                          "preview": [{"start_ms": 7, "end_ms": 7}]}, 100) == ["Intro", "Outro"]
    assert segment_types({"credits": [{"start_ms": 5, "end_ms": None}]}, 0) == []


# ---------------------------------------------------------------- the tool


async def test_tool_text_and_caller(tmp_path):
    mcp = build_server(Settings(storage_roots={"VideoStation": str(tmp_path), "share": str(tmp_path)}, state_dir=str(tmp_path)))
    tool = {t.name: t for t in await mcp.list_tools()}["jellyfin_fetch_skip_times"]
    assert set(tool.inputSchema["properties"]) == {"item_id", "season", "episodes", "task_id"}
    text = " ".join(tool.description.split())
    for phrase in ("Only episodes without any skip time are fetched", "neither updated nor completed", "do not measure, guess or enter times",
                   "What TheIntroDB does not have stays without", "It can only be cleared for the whole library", "never that TheIntroDB has nothing"):
        assert phrase in text, phrase
    with pytest.raises(Exception, match="no verified caller"):
        await mcp.call_tool("jellyfin_fetch_skip_times", {"item_id": SERIES})
