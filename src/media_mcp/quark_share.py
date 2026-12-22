"""The folder tree of a Quark share (M-1025): a bounded preview, and reading only a selected part of it.

A collection share holds hundreds of folders, and Quark lists one folder (50 entries) per request, so listing all of it
takes minutes. Two ways of reading:

- `preview`: folder by folder from the top (breadth first), within a time and a request limit. It stops early once the
  folders still to be listed cannot fit into the requests left, so a big share answers right after its upper levels.
  Whatever it got is the result (`stopped` says why it is not everything); it only fails when not even the start
  folder could be read.
- `walk`: everything below the start folder, or only the entries named by `select`. Complete or an error: a transfer
  saves exactly what this returned.

Two entries of a share may have the same path. The preview reports them (`duplicates`); a walk refuses only when files
of the selected part would overwrite each other. Folders of the same name are saved into one folder, so nothing of
either is lost.

`select` items are paths below the start folder, "/" between the names. A name means every entry of that name; `id:<id>`
in its place picks one entry by its id. The two never mix: `id:...` is never compared with names (an entry whose name
starts with "id:" is selected by its id), and a name is never compared with ids.

NAS index folders (`storage.SYSTEM_DIRS`, e.g. `@eaDir`) are neither saved nor counted -- only when every file in them
is a NAS index file by exact name and place (`storage.is_nas_index_path`, M-996). That holds for the start folder too: it
is only known by its id, so Quark is asked where it is in the share (`full_path`, with the first page of its listing),
and a folder that is or lies in an index folder is refused.
"""

from __future__ import annotations

import bisect
import difflib
import hashlib
import re
from collections import deque
from dataclasses import dataclass
from typing import Any, Iterable

import anyio

from .errors import BackendError, MediaMCPError, NotFoundError, QuarkLoginError, QuarkShareError, QuarkUnavailableError
from .storage import is_nas_index_path, is_system_dir

MAX_SELECT = 100
SHOW = 200  # entries of the start folder in one answer
BY_ID = "id:"  # select: this prefix and an entry's id instead of its name


class StopReading(Exception):
    """A limit of the preview was reached; what was read so far is the result."""


def segment(name: str, fid: str, unique: bool) -> str:
    """How `select` names one entry of a folder: its name, or its id where the name does not say which one."""
    return name if unique and not name.startswith(BY_ID) else BY_ID + fid


@dataclass(frozen=True)
class Cursor:
    """Where the listing of a folder goes on: Quark's `page`, the place in it (`skip`), and how many entries the pages
    before it really held (`before`). The count is what makes the end certain: a page may come with fewer entries than
    asked for although more follow, so neither page numbers nor an empty page say that everything was seen."""

    page: int
    skip: int = 0
    before: int = 0

    def __str__(self) -> str:
        return f"{self.page}.{self.skip}.{self.before}"

    @classmethod
    def parse(cls, text: str, page_size: int) -> "Cursor":
        m = re.fullmatch(r"([0-9]{1,6})\.([0-9]{1,6})\.([0-9]{1,9})", text.strip())
        cursor = cls(*map(int, m.groups())) if m else cls(0)
        if cursor.page < 1 or cursor.skip >= page_size or cursor.before > (cursor.page - 1) * page_size:
            raise MediaMCPError(f"invalid cursor {text!r}; use next_cursor exactly as quark_share_info returned it")
        return cursor


class Node:
    """One entry of the share. `raw` = the entries of a folder as listed so far, `known` the same as nodes, `children`
    too, but only once the folder is listed completely."""

    def __init__(self, item: dict[str, Any], parent: "Node | None" = None) -> None:
        self.parent = parent
        self.fid = str(item["fid"])
        self.name = str(item.get("file_name") or "")
        self.is_dir = bool(item.get("dir"))
        self.size = int(item.get("size") or 0)
        self.token = item.get("share_fid_token", "")
        self.path = f"{parent.path}/{self.name}" if parent is not None and parent.path else self.name
        self.index = ""  # the enclosing NAS index folder, if any
        self.raw: list[dict[str, Any]] = []
        self.pages: list[int] = []  # how many entries were there before each page that was asked for
        self.total: int | None = None  # how many entries Quark says the folder has
        self.known: list[Node] = []
        self.children: list[Node] | None = None

    def cursor_at(self, i: int) -> Cursor:
        """Goes on with `raw[i]`, or with the first page not read yet when that is behind the end."""
        page = bisect.bisect_right(self.pages, i) - 1
        return Cursor(page + 1, i - self.pages[page], self.pages[page])

    def select(self) -> str:
        """The `select` path that names exactly this entry (ids where a name is not unique in its folder)."""
        if self.parent is None:
            return ""
        own = segment(self.name, self.fid, not any(s is not self and s.name == self.name for s in self.parent.known))
        above = self.parent.select()
        return f"{above}/{own}" if above else own


def parse_select(select: Iterable[str] | None) -> list[str]:
    """The selected paths, cleaned; [] = everything. Raises MediaMCPError for a path that cannot name an entry."""
    out: list[str] = []
    for raw in select or []:
        path = str(raw or "").strip("/")
        if not path or any(p in ("", ".", "..") for p in path.split("/")):
            raise MediaMCPError(f"select: {raw!r} is not a path inside the share")
        if path not in out:
            out.append(path)
    if len(out) > MAX_SELECT:
        raise MediaMCPError(f"select: at most {MAX_SELECT} entries at once; select their folder instead")
    return out


class ShareTree:
    """Reads a share from the start folder `ref.pdir_fid`. `client`: QuarkClient (share_token, share_list)."""

    def __init__(self, client: Any, ref: Any, stoken: str = "", *, max_entries: int, max_requests: int | None = None,
                 lenient: bool = False) -> None:
        self._client = client
        self._ref = ref
        self.stoken = stoken
        self._max_entries = max_entries
        self._max_requests = max_requests
        self._lenient = lenient  # preview: note what a save would refuse (`problems`) and go on
        self.root = Node({"fid": ref.pdir_fid, "dir": True})
        self.start: list[str] = []  # the names from the top of the share down to the start folder
        self.requests = 0
        self.entries = 0
        self.files: list[Node] = []
        self.dirs: list[Node] = []
        self.skipped: list[str] = []
        self.problems: list[str] = []
        self.pending: deque[Node] = deque()  # folders not listed yet
        self._taken: set[tuple[str, str]] = set()

    # ---- listing ----

    def _before_request(self, folder: Node, got: int, total: int | None) -> None:
        folder.total = total
        folder.pages.append(got)
        if self._max_requests is not None:
            if self.requests >= self._max_requests:
                raise StopReading("requests")
            # a folder with more entries than are ever counted: enough to show is enough
            if total is not None and total > self._max_entries and got >= SHOW:
                raise StopReading("entries")
        self.requests += 1

    async def children(self, folder: Node) -> list[Node]:
        """The entries of a folder (listed once)."""
        if folder.children is None:
            folder.raw, folder.pages = [], []
            await self._client.share_list(
                self._ref, self.stoken, folder.fid, into=folder.raw,
                on_path=self.check_start if folder is self.root and folder.fid != "0" else None,
                before_request=lambda got, total: self._before_request(folder, got, total))
            folder.children = folder.known = [Node(item, folder) for item in folder.raw]
        return folder.children

    def take_listed(self, folder: Node, raw: list[dict[str, Any]]) -> None:
        """Count entries of a folder that is not listed completely, without looking below them: whatever a preview shows
        or has seen is in what it says about files (archives, executables, sizes, duplicates)."""
        folder.known = [Node(item, folder) for item in raw]
        for node in folder.known:
            self.take(node)

    def check_start(self, full_path: Any) -> None:
        """The start folder's names from the share root down, as Quark reports them: not a NAS index folder and not in
        one. Its content alone would not show that (an id says nothing about the folders above)."""
        names = [e.get("file_name") if isinstance(e, dict) else None for e in full_path] if isinstance(full_path, list) else []
        if not names or not all(isinstance(n, str) and n for n in names) or full_path[-1].get("fid") != self.root.fid:
            self._problem("Quark did not say where the start folder is in the share, so it cannot be ruled out that it is "
                          "a NAS index folder; refusing to save it by folder_id / a sub-folder link. Select it by its path "
                          "from the top of the share instead (select)")
            return
        self.start = names
        index = next((n for n in names if is_system_dir(n)), None)
        if index is not None:
            raise MediaMCPError(f"{'/'.join(names)!r} is {'' if names[-1] == index else 'inside '}a NAS index folder; it is "
                                "never saved or counted")

    # ---- reading ----

    def _problem(self, message: str) -> None:
        if not self._lenient:
            raise QuarkShareError(message)
        self.problems.append(message)

    def take(self, node: Node) -> None:
        """Count one entry: a file, or a folder whose content is read next."""
        key = (node.fid, node.path)
        if key in self._taken:  # selected twice: by itself and with a folder above it
            return
        self._taken.add(key)
        self.entries += 1
        if self.entries > self._max_entries:
            if self._lenient:
                raise StopReading("entries")
            raise QuarkShareError(f"Quark: share has more than {self._max_entries} entries, refusing to save it in one "
                                  "job; save sub-folders of it instead (folder_id / select)")
        if not node.name or "/" in node.name or "\\" in node.name or node.name in (".", ".."):
            self._problem(f"Quark: the share holds an entry with an unusable name ({node.name!r})")
            return
        if node.parent is not None and node.parent.index:
            node.index = node.parent.index
        elif node.is_dir and is_system_dir(node.name):
            # a NAS index folder uploaded with the files (M-996): the NAS side (Storage.tree_stats) does not count
            # these folders, so they are not saved or counted here either -- but only once every file in it is
            # confirmed to be an index file; otherwise the share is refused
            self.skipped.append(node.path)
            node.index = node.path
        if node.is_dir:
            if not node.index:
                self.dirs.append(node)
            self.pending.append(node)
        elif not node.index:
            self.files.append(node)
        elif not is_nas_index_path(node.path[len(node.index) + 1:]):
            self._problem(
                f"Quark: the share holds {node.path!r} inside the NAS index folder {node.index!r}, but it is not a "
                "NAS index file; media-mcp never saves or counts that folder, so this file would be lost. "
                "Refusing to save the share; move the file out of that folder and share it again"
            )

    async def read(self) -> None:
        """List every pending folder and what is below it, upper levels first."""
        while self.pending:
            if self._max_requests is not None and len(self.pending) > self._max_requests - self.requests:
                raise StopReading("requests")  # cannot be completed: do not spend the rest on a part of it
            for child in await self.children(self.pending[0]):
                self.take(child)
            self.pending.popleft()

    async def choose(self, select: list[str]) -> None:
        """Take the selected entries only (each folder on the way is listed once)."""
        for path in select:
            level = [self.root]
            where = ""
            for part in path.split("/"):
                found: list[Node] = []
                names: list[str] = []
                for folder in level:
                    if not folder.is_dir:
                        continue
                    kids = await self.children(folder)
                    names += [k.name for k in kids]
                    if part.startswith(BY_ID):
                        found += [k for k in kids if k.fid == part[len(BY_ID):]]
                    else:
                        found += [k for k in kids if k.name == part]
                if not found:
                    near = difflib.get_close_matches(part, names, n=3, cutoff=0.5)
                    raise NotFoundError(
                        f"select: the share has no {part!r} in {where or 'the start folder'}"
                        + (f"; similar there: {', '.join(near)}" if near else "")
                        + ". Use the names exactly as quark_share_info shows them")
                if any(k.is_dir and is_system_dir(k.name) for k in found):
                    raise MediaMCPError(f"select: {part!r} is a NAS index folder; it is never saved")
                level = found
                where = f"{where}/{part}" if where else part
            for node in level:
                self.take(node)

    # ---- results ----

    def conflicts(self) -> list[str]:
        """The paths that would overwrite each other when saved into one tree: two files with one path, or a file where
        a folder of another file has to be."""
        files: set[str] = set()
        twice: set[str] = set()
        folders: set[str] = set()
        for f in self.files:
            (twice if f.path in files else files).add(f.path)
            parts = f.path.split("/")
            folders.update("/".join(parts[:i]) for i in range(1, len(parts)))
        return sorted(twice | (files & folders))

    def same_path(self, limit: int = 50) -> tuple[int, list[dict[str, Any]]]:
        """(how many paths more than one entry has, the first of them: {"path", "conflict", "copies": how to select
        each}); those that would overwrite each other first."""
        by_path: dict[str, list[Node]] = {}
        for node in [*self.dirs, *self.files]:
            by_path.setdefault(node.path, []).append(node)
        conflicts = set(self.conflicts())
        paths = sorted((p for p, nodes in by_path.items() if len(nodes) > 1), key=lambda p: (p not in conflicts, p))
        return len(paths), [
            {
                "path": path,
                "conflict": path in conflicts,
                "copies": [{"select": n.select(), "is_dir": n.is_dir, "size": n.size,
                            **({"folder_id": n.fid} if n.is_dir else {})} for n in by_path[path]],
            }
            for path in paths[:limit]
        ]

    def total_bytes(self) -> int:
        return sum(f.size for f in self.files)


def conflict_refusal(paths: list[str]) -> str:
    shown = ", ".join(repr(p) for p in paths[:10]) + (f" and {len(paths) - 10} more" if len(paths) > 10 else "")
    return (f"Quark: the share holds two entries named {shown}; saved together they would overwrite each other, "
            "refusing to save them. Select only one of each (select; quark_share_info lists them under duplicates)")


async def walk(client: Any, ref: Any, stoken: str, *, max_entries: int, select: Iterable[str] | None = None) -> dict[str, Any]:
    """Everything below the start folder, or only `select`, complete: the paths (`files`, to refuse executables,
    M-917), a `fingerprint` of the file list (paths + sizes + file ids), the top-level `entries`, and `dirs`: per
    share folder its relative `path`, `pdir_fid` and the files with their save ids, so the transfer saves exactly the
    files it checked, file by file. Two share folders with one path are two items of `dirs` (saved into one folder).
    Paths are always relative to the start folder, selected or not; `start` = its own names from the top of the share."""
    tree = ShareTree(client, ref, stoken, max_entries=max_entries)
    chosen = parse_select(select)
    if chosen:
        await tree.choose(chosen)
    else:
        tree.pending.append(tree.root)
    await tree.read()
    conflicts = tree.conflicts()
    if conflicts:
        raise QuarkShareError(conflict_refusal(conflicts))
    folders: dict[int, dict[str, Any]] = {}
    for node in [tree.root, *tree.dirs, *(f.parent or tree.root for f in tree.files)]:
        folders.setdefault(id(node), {"path": node.path, "pdir_fid": node.fid, "files": []})
    for f in tree.files:
        folders[id(f.parent)]["files"].append(
            {"name": f.name, "size": f.size, "fid": f.fid, "share_fid_token": f.token})
    listed = sorted(f"{f.path}\t{f.size}\t{f.fid}" for f in tree.files)
    return {
        "files": sorted(f.path for f in tree.files),
        "dirs": sorted(folders.values(), key=lambda d: d["path"]),
        "fingerprint": hashlib.sha256("\n".join(listed).encode("utf-8")).hexdigest(),
        "entries": [
            {"name": n.name, "is_dir": n.is_dir, "size": n.size, "fid": n.fid, "share_fid_token": n.token}
            for n in tree.root.children or []
        ],
        "file_count": len(tree.files),
        "total_bytes": tree.total_bytes(),
        "skipped_dirs": sorted(tree.skipped),
        "start": tree.start,
    }


async def preview(client: Any, ref: Any, *, timeout: float, max_requests: int, max_entries: int) -> tuple[ShareTree, str]:
    """(what could be read within the limits, "" when that is everything else why not: "time", "requests", "entries" or
    the error of a listing that failed). What was read stays, also a start folder read only in part (`root.raw` without
    `root.children`). Raises when not even its first page could be read."""
    tree = ShareTree(client, ref, max_entries=max_entries, max_requests=max_requests, lenient=True)
    tree.pending.append(tree.root)
    stopped = ""
    with anyio.move_on_after(timeout) as scope:
        try:
            tree.stoken = await client.share_token(ref)
            await tree.read()
        except StopReading as stop:
            stopped = str(stop)
        except QuarkLoginError:
            raise
        except BackendError as exc:
            if not tree.root.raw:
                raise
            stopped = str(exc)
    if scope.cancelled_caught:
        stopped = "time"
        if not tree.root.raw:
            raise QuarkUnavailableError(f"Quark did not list the share within {int(timeout)}s; try again later")
    if stopped and tree.pending and tree.pending[0].children is None:
        try:  # the folder that was being listed: its pages that did arrive
            tree.take_listed(tree.pending[0], tree.pending[0].raw)
        except StopReading:  # more entries than are ever counted
            pass
    return tree, stopped


async def entries_from(client: Any, ref: Any, cursor: Cursor, *, timeout: float, max_requests: int
                       ) -> tuple[list[dict[str, Any]], Cursor | None, str]:
    """(up to SHOW entries of the start folder from `cursor` on, where it goes on or None at the end, why it stopped
    early: as in `preview`), within the same limits. The end is only reported when it is certain: with a `_total` once
    that many entries really arrived, counting the pages before the cursor; without one at a short page, as in
    share_list. An empty page before that is an error. Whole pages that were read stay and the next cursor is always
    behind them, so going on makes progress. Raises when not even one page could be read."""
    got: list[dict[str, Any]] = []
    seen: set[str] = set()
    at = cursor  # the next page to read
    start = ShareTree(client, ref, max_entries=0, lenient=True)
    with anyio.move_on_after(timeout) as scope:
        try:
            stoken = await client.share_token(ref)
            for _ in range(max_requests):
                entries, total, full_path = await client.share_page(ref, stoken, at.page)
                if ref.pdir_fid != "0" and at is cursor:
                    start.check_start(full_path)
                arrived = at.before + len(entries)
                if total is not None and arrived > total:
                    raise BackendError(f"Quark: share listing holds more entries ({arrived}) than _total ({total}); it "
                                       "changed, list the folder from its start again")
                if total is not None and not entries and arrived < total:
                    raise BackendError(f"Quark: share listing ended before _total ({arrived} of {total} entries came); "
                                       "cannot confirm its contents")
                fids = {e["fid"] for e in entries}
                if fids & seen:
                    raise BackendError("Quark: share listing repeated an entry while paging (reordered); list the folder "
                                       "from its start again")
                seen |= fids
                new = entries[at.skip:]
                room = SHOW - len(got)
                got += new[:room]
                if len(new) > room:
                    return got, Cursor(at.page, at.skip + room, at.before), ""
                at = Cursor(at.page + 1, 0, arrived)
                if arrived == total or (total is None and len(entries) < client.page_size):
                    return got, None, ""
                if len(got) == SHOW:
                    return got, at, ""
        except QuarkLoginError:
            raise
        except BackendError as exc:
            if at is cursor:
                raise
            return got, at, str(exc)
    if scope.cancelled_caught:
        if at is cursor:
            raise QuarkUnavailableError(f"Quark did not list the share within {int(timeout)}s; try again later")
        return got, at, "time"
    return got, at, "requests"
