"""Skip times (intro, recap, credits, preview) from TheIntroDB for a series, season, episodes or movie the user names.

Jellyfin's TheIntroDB plugin does the fetching; this makes it look now and tells what came of it. Only what has no skip time at
all is touched. Many times in the library were corrected by hand and look like the plugin's own, so an episode with any time, in
any of its files, is left alone: Jellyfin refreshes the other versions of an episode along with it.

For each episode: does Jellyfin have a time -> does TheIntroDB have one (introdb.py) -> only then read Jellyfin once more, have it
refresh this one item (Jellyfin.refresh_missing) and read until the times are there. What cannot be read is not touched.

The plugin does not ask again for 14 days about what it did not find, so its list of these is cleared before the first refresh,
at most once per task. That list can only be cleared as a whole: the plugin's next library scan asks again about everything
without times. Nothing here deletes skip times.

A task runs in the background, one after the other (they share the request limits). The state is in memory and, for after a
restart, in `<state_dir>/skip_times/<task_id>.json`. A task a restart cut off is not picked up again: starting it anew skips what
has its times.
"""

from __future__ import annotations

import asyncio
import copy
import logging
import os
import time
from datetime import datetime, timezone
from typing import Any

import anyio

from .audit import AuditLog
from .auth import Caller
from .errors import BackendError, MediaMCPError, NotFoundError
from .introdb import CannotAsk, IntroDBClient, media_query
from .jellyfin import JellyfinClient, is_item_id
from .jobs import JobStore, new_job_id

log = logging.getLogger("media_mcp.skip_times")

EVENT = "jellyfin_fetch_skip_times"
CALL_WAIT = 80.0  # seconds a call waits for the task before it answers with what there is (callwatch.CALL_LIMIT is 115)
SAVE_WAIT = 10.0  # seconds a task waits for the NAS to take its record
CHUNK = 6  # episodes asked about before Jellyfin is asked to refresh the ones TheIntroDB has
READERS = 4  # episodes read from Jellyfin at once
GIVE_UP = 3  # failures of the same kind in a row that end a task
KEEP = 50  # finished tasks kept in memory

NAMES = {"Intro": "intro", "Recap": "recap", "Outro": "credits", "Preview": "preview"}

NEXT_RUNNING = ("not finished: it goes on in the background and what is done stays. Call this tool again with only task_id to see the "
                "rest (that call waits up to 80 s for the end); do not start it again")
NEXT_DONE = ("tell the user the numbers: fetched (with which times), not in TheIntroDB, failed (and why) and had times already (left as "
             "they are). failed does not mean that TheIntroDB has none")
NEXT_CUT_OFF = ("media-mcp was restarted meanwhile and does not go on with it. The results here stand; start it again for the pending "
                "ones, what has its times by now is skipped")


class _Stop(Exception):
    """Ends the task; every episode without a result fails with this reason."""

    def __init__(self, why: str, reason: str, retry_at: str = "") -> None:
        super().__init__(reason)
        self.stopped = {"why": why, "reason": reason, **({"retry_at": retry_at} if retry_at else {})}


class _Records(JobStore):
    """The task records, written like job records but in a folder of their own: they are no jobs."""

    def __init__(self, state_dir: str) -> None:
        super().__init__(state_dir)
        self._dir = os.path.join(state_dir, "skip_times")

    def save(self, task: dict[str, Any]) -> None:
        with self._lock:
            self._write(task)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _label(item: dict[str, Any]) -> str:
    season, episode = item.get("ParentIndexNumber"), item.get("IndexNumber")
    if item.get("Type") != "Episode" or season is None or episode is None:
        return str(item.get("Name") or item.get("Id"))
    end = item.get("IndexNumberEnd")
    return f"S{season:02d}E{episode:02d}" + (f"-E{end:02d}" if end and end > episode else "")


def _clock(ticks: Any) -> str:
    seconds = int(ticks) // 10_000_000
    hours, rest = divmod(seconds, 3600)
    return (f"{hours}:{rest // 60:02d}" if hours else f"{rest // 60}") + f":{rest % 60:02d}"


def _times(segments: list[dict[str, Any]]) -> list[str]:
    """e.g. ["intro 1:05-2:35", "credits 21:40-23:10"]"""
    return [f"{NAMES.get(str(s.get('Type')), str(s.get('Type')).lower())} {_clock(s['StartTicks'])}-{_clock(s['EndTicks'])}"
            for s in sorted(segments, key=lambda s: s["StartTicks"])]


def task_view(task: dict[str, Any], *, alive: bool) -> dict[str, Any]:
    """A task as the tool shows it."""
    results = task["results"]
    by: dict[str, list[dict[str, Any]]] = {}
    for r in results:
        by.setdefault(r["result"], []).append(r)
    failed: dict[tuple[str, str], list[str]] = {}
    for r in by.get("failed", []):
        failed.setdefault((r["why"], r["reason"]), []).append(r["episode"])
    finished = task["status"] == "done"
    return {
        "task_id": task["id"],
        "status": task["status"] if finished or alive else "cut_off",
        "item": task["item"],
        "counts": {
            "total": task["total"],
            "fetched": len(by.get("fetched", [])),
            "not_in_theintrodb": len(by.get("none", [])),
            "failed": len(by.get("failed", [])),
            "had_times_already": len(by.get("had", [])),
            "pending": task["total"] - len(results),
        },
        "fetched": [{k: r[k] for k in ("episode", "times", "not_taken") if r.get(k)} for r in by.get("fetched", [])],
        "not_in_theintrodb": [r["episode"] for r in by.get("none", [])],
        "failed": [{"why": why, "reason": reason, "episodes": names} for (why, reason), names in failed.items()],
        "had_times_already": [r["episode"] for r in by.get("had", [])],
        **{k: task[k] for k in ("not_in_library", "stopped", "misses_cleared") if task.get(k)},
        "started_at": task["created_at"],
        **({"finished_at": task["finished_at"]} if finished else {}),
        "next": NEXT_DONE if finished else NEXT_RUNNING if alive else NEXT_CUT_OFF,
    }


class SkipTimes:
    def __init__(self, *, jellyfin: JellyfinClient, introdb: IntroDBClient, audit: AuditLog, state_dir: str,
                 call_wait: float = CALL_WAIT, poll: float = 2.0, show_timeout: float = 90.0) -> None:
        self._jellyfin = jellyfin
        self._introdb = introdb
        self._audit = audit
        self._records = _Records(state_dir)
        self._call_wait = call_wait
        self._poll = poll
        self._show_timeout = show_timeout  # Jellyfin refreshes one item after the other: counted from the last one that came
        self._turn = asyncio.Lock()
        self._tasks: dict[str, dict[str, Any]] = {}
        self._runs: dict[str, asyncio.Task[None]] = {}
        self._saving: dict[str, asyncio.Task[None]] = {}
        self._saved: dict[str, dict[str, Any]] = {}  # each task as its record has it

    # ---- the tool ----

    async def start(self, item_id: str, season: int | None, episodes: list[int] | None, *, caller: Caller) -> dict[str, Any]:
        ends = time.monotonic() + self._call_wait
        item_id = (item_id or "").strip().replace("-", "").lower()
        asked = {"item_id": item_id, "season": season, "episodes": sorted(set(episodes or []))}
        who = {"caller": caller.sub, "caller_label": caller.label}
        try:
            for task_id, run in self._runs.items():
                if not run.done() and self._tasks[task_id]["asked"] == asked:
                    return await self._answer(task_id, ends)
            target, series, items, absent = await self._find(**asked)
        except MediaMCPError as exc:
            self._audit.write(event=EVENT, **who, **asked, outcome="refused", reason=str(exc))
            raise
        now = _now()
        task: dict[str, Any] = {
            "id": new_job_id(), "status": "queued", "asked": asked, **who, "created_at": now, "updated_at": now,
            "item": {"id": target["Id"], "type": target["Type"], "name": target.get("Name", ""),
                     **({"series": target["SeriesName"]} if target.get("SeriesName") else {}),
                     **({"season": season} if season is not None else {})},
            "total": len(items), "results": [], **({"not_in_library": absent} if absent else {}),
        }
        for old in [i for i, r in self._runs.items() if r.done()][:-KEEP]:
            for kept in (self._tasks, self._runs, self._saving, self._saved):
                kept.pop(old, None)
        self._tasks[task["id"]] = task
        self._runs[task["id"]] = asyncio.create_task(self._run(task, series, items))
        self._audit.write(event=EVENT, **who, **asked, outcome="accepted", task_id=task["id"], total=len(items))
        return await self._answer(task["id"], ends)

    async def look(self, task_id: str) -> dict[str, Any]:
        task_id = task_id.strip()
        if task_id in self._tasks:
            return await self._answer(task_id, time.monotonic() + self._call_wait)
        try:
            task = await anyio.to_thread.run_sync(self._records.get, task_id)
        except NotFoundError as exc:
            raise NotFoundError(f"task {task_id} not found") from exc
        except OSError as exc:
            raise BackendError(f"the record of task {task_id} cannot be read ({type(exc).__name__}); try again in a few minutes") from exc
        return task_view(task, alive=False)

    async def _answer(self, task_id: str, ends: float) -> dict[str, Any]:
        await asyncio.wait({self._runs[task_id]}, timeout=max(0.0, ends - time.monotonic()))
        task = self._tasks[task_id]
        if await self._save(task):  # before it is told: what the caller has seen is still there after a restart
            return task_view(self._saved[task_id], alive=True)
        return {**task_view(task, alive=True), "not_recorded": "the NAS did not take the record: if media-mcp restarts, these results cannot "
                                                               "be looked up any more. The times that were fetched stay in Jellyfin"}

    async def shutdown(self) -> None:
        runs = [r for r in self._runs.values() if not r.done()]
        for run in runs:
            run.cancel()
        await asyncio.gather(*runs, return_exceptions=True)

    # ---- what was asked for ----

    async def _find(self, item_id: str, season: int | None, episodes: list[int]
                    ) -> tuple[dict[str, Any], dict[str, Any] | None, list[dict[str, Any]], list[str]]:
        """The item, the series of its episodes (None for a movie), the episodes (or the movie) and the ones the library lacks."""
        if not is_item_id(item_id):
            raise MediaMCPError("item_id must be the Jellyfin id of a series, season, episode or movie (jellyfin_find shows it)")
        if episodes and season is None:
            raise MediaMCPError("episodes needs season")
        target = await self._item(item_id)
        kind = target.get("Type")
        if kind not in ("Series", "Season", "Episode", "Movie"):
            raise MediaMCPError(f"this is a {kind}; skip times are only fetched for a series, season, episode or movie")
        if kind != "Series" and season is not None:
            raise MediaMCPError("season and episodes only go with the id of a series")
        series: dict[str, Any] | None = None
        items, absent = [target], []
        if kind != "Movie":
            series = target if kind == "Series" else await self._item(str(target.get("SeriesId") or ""))
        if series is not None and kind != "Episode":
            there = [e for e in await self._jellyfin.episodes(str(series["Id"])) if e.get("LocationType") != "Virtual"]
            items = [e for e in there if (e.get("SeasonId") == target["Id"] if kind == "Season"
                                          else season is None or e.get("ParentIndexNumber") == season)]
            if episodes:
                def covers(e: dict[str, Any], number: int) -> bool:
                    first = e.get("IndexNumber")
                    return first is not None and first <= number <= (e.get("IndexNumberEnd") or first)

                absent = [f"S{season:02d}E{n:02d}" for n in episodes if not any(covers(e, n) for e in items)]
                items = [e for e in items if any(covers(e, n) for n in episodes)]
            if not items:
                seasons = sorted({e["ParentIndexNumber"] for e in there if e.get("ParentIndexNumber") is not None})
                raise NotFoundError(f"Jellyfin has no such episode of this series; seasons it has: {', '.join(map(str, seasons)) or 'none'}")
            items = list({e["Id"]: e for e in items}.values())
            items.sort(key=lambda e: (e.get("ParentIndexNumber") or 0, e.get("IndexNumber") or 0))
        problem = await self._jellyfin.introdb_problem(str(items[0].get("Path") or ""))
        if problem:
            raise BackendError(f"{problem}, so no skip times can be fetched. Nothing was changed")
        return target, series, items, absent

    async def _item(self, item_id: str) -> dict[str, Any]:
        found = [i for i in await self._jellyfin.with_versions([item_id]) if isinstance(i, dict)] if is_item_id(item_id) else []
        if len(found) != 1 or not is_item_id(str(found[0].get("Id") or "")):
            raise NotFoundError(f"Jellyfin item {item_id or '(no id)'} not found")
        return found[0]

    async def _state(self, item_id: str) -> tuple[dict[str, Any], bool]:
        """The item as it is now, and whether any of its files has a skip time. Raises when that is not certain."""
        item = await self._item(item_id)
        sources = item.get("MediaSources") or []
        # HasSegments counts every stored time; /MediaSegments leaves out those of a provider that is switched off or gone
        if any(s.get("HasSegments") is True for s in sources):
            return item, True
        versions = {str(s.get("Id") or "").replace("-", "").lower() for s in sources}
        if not versions or not all(is_item_id(v) for v in versions):
            raise BackendError("Jellyfin does not say which files it has")
        for version in {item_id.replace("-", "").lower(), *versions}:
            if await self._jellyfin.segments(version):
                return item, True
        # for anything but a local file Jellyfin 12.4 always says false
        if not all(s.get("HasSegments") is False and s.get("Protocol") == "File" for s in sources):
            raise BackendError("Jellyfin does not say for sure whether one of its files has times")
        return item, False

    # ---- the task ----

    async def _run(self, task: dict[str, Any], series: dict[str, Any] | None, items: list[dict[str, Any]]) -> None:
        async with self._turn:
            task["status"] = "running"
            await self._save(task)
            try:
                await self._work(task, series, items)
            except _Stop as stop:
                task["stopped"] = stop.stopped
            except Exception:
                log.exception("skip times task %s broke off", task["id"])
                task["stopped"] = {"why": "internal_error", "reason": "an internal error of media-mcp"}
            done = {r["id"] for r in task["results"]}
            for item in items:
                if item["Id"] not in done:
                    self._failed(task, item, task["stopped"]["why"], task["stopped"]["reason"])
            order = {item["Id"]: i for i, item in enumerate(items)}
            task["results"].sort(key=lambda r: order[r["id"]])
            task["status"], task["finished_at"] = "done", _now()
            await self._save(task)
        self._audit.write(event=EVENT, caller=task["caller"], caller_label=task["caller_label"], outcome="finished", task_id=task["id"],
                          **{k: task[k] for k in ("stopped", "misses_cleared") if task.get(k)},
                          counts=task_view(task, alive=True)["counts"],
                          fetched=[r["id"] for r in task["results"] if r["result"] == "fetched"])

    @staticmethod
    def _put(task: dict[str, Any], item: dict[str, Any], result: str, **more: Any) -> None:
        task["results"].append({"id": item["Id"], "episode": _label(item), "result": result, **more})

    def _failed(self, task: dict[str, Any], item: dict[str, Any], why: str, reason: str) -> None:
        self._put(task, item, "failed", why=why, reason=reason)

    async def _work(self, task: dict[str, Any], series: dict[str, Any] | None, items: list[dict[str, Any]]) -> None:
        empty = await self._without_times(task, items)
        await self._save(task)
        late: list[tuple[dict[str, Any], list[str]]] = []
        stop: _Stop | None = None
        try:
            await self._fetch(task, series, empty, late)
        except _Stop as exc:
            stop = exc
        for item, types in late:  # Jellyfin may have been busy with something else
            try:
                segments = await self._jellyfin.segments(item["Id"])
            except BackendError:
                segments = []
            if segments:
                self._fetched(task, item, types, segments)
            else:
                self._failed(task, item, "not_confirmed", "TheIntroDB has times and Jellyfin was asked to fetch them, but it does not show "
                                                          "them. They may still come; its plugin may also be limited or set to skip this")
        if stop is not None:
            raise stop

    async def _fetch(self, task: dict[str, Any], series: dict[str, Any] | None, empty: list[dict[str, Any]],
                     late: list[tuple[dict[str, Any], list[str]]]) -> None:
        """`late` gets the ones Jellyfin was asked to fetch and did not show in time."""
        silent = unseen = 0
        for at in range(0, len(empty), CHUNK):
            found: list[tuple[dict[str, Any], list[str]]] = []
            for item in empty[at : at + CHUNK]:
                try:
                    answer = await self._introdb.ask(media_query(item, series))
                except CannotAsk as exc:
                    self._failed(task, item, "cannot_be_asked", str(exc))
                    continue
                if answer.result == "limited":
                    raise _Stop("rate_limited", f"{answer.reason}; it was not fetched", answer.retry_at)
                silent = silent + 1 if answer.silent else 0
                if answer.result == "found":
                    found.append((item, answer.types))
                elif answer.result == "none":
                    self._put(task, item, "none")
                else:
                    self._failed(task, item, "query_failed", answer.reason)
                    if silent >= GIVE_UP:
                        raise _Stop("query_failed", "TheIntroDB does not answer; it was not fetched")
            asked = await self._refresh(task, found)
            missing = await self._wait_for(task, asked)
            late += missing
            unseen = unseen + len(missing) if len(missing) == len(asked) else 0
            await self._save(task)
            if unseen >= GIVE_UP:
                raise _Stop("not_confirmed", "Jellyfin fetched none of the ones before although TheIntroDB has them; it was not tried for these")

    async def _without_times(self, task: dict[str, Any], items: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Reads every item; the ones without any time, as Jellyfin has them now."""
        empty: list[dict[str, Any]] = []
        failures = 0
        for at in range(0, len(items), READERS):
            part = items[at : at + READERS]
            states = await asyncio.gather(*(self._state(i["Id"]) for i in part), return_exceptions=True)
            for item, state in zip(part, states):
                if isinstance(state, MediaMCPError):
                    self._failed(task, item, "not_readable", f"its present times cannot be read, so it was left alone: {state}")
                    failures += 1
                elif isinstance(state, BaseException):
                    raise state
                else:
                    failures = 0
                    if state[1]:
                        self._put(task, item, "had")
                    else:
                        empty.append(state[0])
            if failures >= GIVE_UP:
                raise _Stop("not_readable", "Jellyfin does not give the present times, so nothing was changed")
        return empty

    async def _refresh(self, task: dict[str, Any], found: list[tuple[dict[str, Any], list[str]]]) -> list[tuple[dict[str, Any], list[str]]]:
        """Has Jellyfin fetch these; the ones it accepted."""
        asked = []
        if found and "misses_cleared" not in task:
            task["misses_cleared"] = {"entries": None}  # before the request: without an answer it is not sent again either
            try:
                entries = await self._jellyfin.forget_introdb_misses()
            except BackendError as exc:
                raise _Stop("plugin", f"{exc}. Nothing was refreshed") from exc
            task["misses_cleared"] = {"entries": entries, "note": "of the whole library: the plugin's next scan asks TheIntroDB again about "
                                                                  "everything without times"}
        for item, types in found:
            try:
                now = await self._state(item["Id"])  # right before the refresh
                if now[1]:
                    self._put(task, item, "had")
                    continue
                await self._jellyfin.refresh_missing(item["Id"])
                asked.append((item, types))
            except MediaMCPError as exc:
                self._failed(task, item, "not_refreshed", f"TheIntroDB has times, but Jellyfin could not be read or asked to fetch them: {exc}")
        return asked

    async def _wait_for(self, task: dict[str, Any], asked: list[tuple[dict[str, Any], list[str]]]) -> list[tuple[dict[str, Any], list[str]]]:
        """Reads until the times are there; the ones that did not come."""
        waiting = {item["Id"]: (item, types) for item, types in asked}
        seen: dict[str, tuple[int, int]] = {}  # the plugin writes one after the other: how many there were, how often in a row
        ends = time.monotonic() + self._show_timeout
        while waiting and time.monotonic() < ends:
            await asyncio.sleep(self._poll)
            before = len(waiting)
            for item_id, (item, types) in list(waiting.items()):
                try:
                    segments = await self._jellyfin.segments(item_id)
                except BackendError:
                    continue
                count, times = seen.get(item_id, (0, 0))
                seen[item_id] = (len(segments), times + 1 if len(segments) == count else 1)
                if segments and (len(segments) >= len(types) or seen[item_id][1] >= 3):
                    self._fetched(task, item, types, segments)
                    del waiting[item_id]
            if len(waiting) < before:
                await self._save(task)
                ends = time.monotonic() + self._show_timeout
        return list(waiting.values())

    def _fetched(self, task: dict[str, Any], item: dict[str, Any], types: list[str], segments: list[dict[str, Any]]) -> None:
        have = {str(s.get("Type")) for s in segments}
        self._put(task, item, "fetched", times=_times(segments), not_taken=sorted({NAMES[t] for t in types if t not in have}))

    async def _save(self, task: dict[str, Any]) -> bool:
        """Whether the record on the NAS has the task as it is now (then so has `_saved`). A NAS that hangs or fails does not hold the
        task up: the state in memory counts until a restart."""
        task_id = task["id"]
        ends = time.monotonic() + SAVE_WAIT
        while (before := self._saving.get(task_id)) is not None and not before.done():  # one write at a time, the newest last
            await asyncio.wait({before}, timeout=max(0.0, ends - time.monotonic()))
            if not before.done() and time.monotonic() >= ends:
                return False
        if {**self._saved.get(task_id, {}), "updated_at": ""} == {**task, "updated_at": ""}:
            return True
        task["updated_at"] = _now()
        state = copy.deepcopy(task)

        async def write() -> None:
            try:
                await anyio.to_thread.run_sync(self._records.save, state)
                self._saved[task_id] = state
            except OSError as exc:
                log.warning("skip times task %s not recorded (%s)", task_id, type(exc).__name__)

        writing = self._saving[task_id] = asyncio.create_task(write())
        await asyncio.wait({writing}, timeout=SAVE_WAIT)
        return self._saved.get(task_id) is state
