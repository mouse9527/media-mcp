"""Fixed Prowlarr / PanSou responses for the M-916 search tests (no network, no real service).

Shapes follow the upstream sources: Prowlarr `ReleaseResource` / `IndexerResource` /
`IndexerStatusResource` (Prowlarr.Api.V1), PanSou `model.Response{data: SearchResponse{merged_by_type}}`
and `model.CheckResponse{results: [CheckResult]}` (fish2018/pansou, model/response.go, model/check.go).
"""

from __future__ import annotations

import copy
import json

import httpx

from media_mcp.config import Settings
from media_mcp.pansou import PanSouClient
from media_mcp.prowlarr import ProwlarrClient
from media_mcp.search import CandidateStore, SearchService

PROWLARR_URL = "http://prowlarr.media.svc:9696"
KEY = "SECRET-PROWLARR-KEY-0123456789"
PANSOU_URL = "http://pansou.media.svc"

H1 = "1111111111111111111111111111111111111111"
H2 = "2222222222222222222222222222222222222222"
H3 = "3333333333333333333333333333333333333333"
H4 = "4444444444444444444444444444444444444444"

# GET /api/v1/indexer (trimmed: Prowlarr also sends fields, capabilities, ...)
INDEXERS = [
    {"id": 1, "name": "Nyaa.si", "definitionName": "nyaasi", "implementation": "Cardigann", "enable": True,
     "protocol": "torrent", "privacy": "public", "priority": 25, "appProfileId": 1, "tags": [], "fields": []},
    {"id": 2, "name": "The Pirate Bay", "definitionName": "thepiratebay", "implementation": "Cardigann",
     "enable": True, "protocol": "torrent", "privacy": "public", "priority": 25, "appProfileId": 1, "tags": []},
    {"id": 3, "name": "dmhy", "definitionName": "dmhy", "implementation": "Cardigann", "enable": True,
     "protocol": "torrent", "privacy": "public", "priority": 25, "appProfileId": 1, "tags": []},
    {"id": 4, "name": "Mikan", "definitionName": "mikan", "implementation": "Cardigann", "enable": True,
     "protocol": "torrent", "privacy": "public", "priority": 25, "appProfileId": 1, "tags": []},
    {"id": 5, "name": "ACG.RIP", "definitionName": "acgrip", "implementation": "Cardigann", "enable": True,
     "protocol": "torrent", "privacy": "public", "priority": 25, "appProfileId": 1, "tags": []},
    # not one of the five allowed sites: never queried, its results are dropped
    {"id": 6, "name": "1337x", "definitionName": "1337x", "implementation": "Cardigann", "enable": True,
     "protocol": "torrent", "privacy": "public", "priority": 25, "appProfileId": 1, "tags": []},
]
INDEXER_NAMES = {ix["id"]: ix["name"] for ix in INDEXERS}

# One full ReleaseResource as Prowlarr returns it from GET /api/v1/search.
NYAA_RELEASE = {
    "guid": "https://nyaa.si/view/1700001",
    "age": 14,
    "ageHours": 336.2,
    "ageMinutes": 20172.5,
    "size": 1450000000,
    "files": 1,
    "grabs": 5321,
    "indexerId": 1,
    "indexer": "Nyaa.si",
    "title": "[SubsPlease] Sousou no Frieren - 01 (1080p) [ABCD1234].mkv",
    "sortTitle": "subsplease sousou no frieren 01 1080p abcd1234 mkv",
    "imdbId": 0,
    "tmdbId": 0,
    "tvdbId": 0,
    "tvMazeId": 0,
    "publishDate": "2026-12-01T08:00:00Z",
    "downloadUrl": f"{PROWLARR_URL}/1/download?apikey={KEY}&link=bnlhYQ&file=Sousou",
    "infoUrl": "https://nyaa.si/view/1700001",
    "indexerFlags": [],
    "categories": [
        {"id": 5070, "name": "TV/Anime", "subCategories": []},
        {"id": 140679, "name": "Anime - English-translated", "subCategories": []},
    ],
    "magnetUrl": f"magnet:?xt=urn:btih:{H1}&dn=Sousou&tr=http%3A%2F%2Fnyaa.tracker.wf%3A7777%2Fannounce",
    "infoHash": H1,
    "seeders": 120,
    "leechers": 4,
    "protocol": "torrent",
    "fileName": "[SubsPlease] Sousou no Frieren - 01 (1080p) [ABCD1234].mkv.torrent",
}

MOVIE_CATS = [{"id": 2000, "name": "Movies", "subCategories": [{"id": 2040, "name": "Movies/HD"}]}]


def rel(indexer_id: int, title: str, *, size: int = 1450000000, seeders=None, leechers=None, info_hash: str = "",
        magnet: str | None = None, categories=None, published: str = "2026-12-01T08:00:00Z") -> dict:
    """A ReleaseResource from the template above, as `indexer_id` would report it."""
    r = copy.deepcopy(NYAA_RELEASE)
    r.update(
        guid=f"https://site{indexer_id}.example/view/{title}",
        indexerId=indexer_id,
        indexer=INDEXER_NAMES[indexer_id],
        title=title,
        sortTitle=title.lower(),
        size=size,
        seeders=seeders,
        leechers=leechers,
        infoHash=info_hash or None,
        magnetUrl=magnet if magnet is not None else (f"magnet:?xt=urn:btih:{info_hash}&dn=x" if info_hash else None),
        publishDate=published,
        downloadUrl=f"{PROWLARR_URL}/{indexer_id}/download?apikey={KEY}&link=abc&file=x",
        infoUrl=f"https://site{indexer_id}.example/view/1",
        fileName=f"{title}.torrent",
    )
    if categories is not None:
        r["categories"] = categories
    return r


class ProwlarrFake:
    def __init__(self, releases=None, *, indexers=None, statuses=None, search_status: int = 200) -> None:
        self.releases = releases or []
        self.indexers = INDEXERS if indexers is None else indexers
        self.statuses = statuses or []
        self.search_status = search_status
        self.requests: list[httpx.Request] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if request.headers.get("X-Api-Key") != KEY:
            return httpx.Response(401, json={"message": "Unauthorized"})
        if request.url.path == "/api/v1/indexer":
            return httpx.Response(200, json=self.indexers)
        if request.url.path == "/api/v1/indexerstatus":
            return httpx.Response(200, json=self.statuses)
        if request.url.path == "/api/v1/search":
            if self.search_status != 200:
                return httpx.Response(self.search_status, json={"message": "boom"})
            # returns every release, whatever indexerIds asked for: media-mcp must drop foreign ones itself
            return httpx.Response(200, json=self.releases)
        return httpx.Response(404)

    def client(self, key: str = KEY, url: str = PROWLARR_URL) -> ProwlarrClient:
        return ProwlarrClient(url, key, transport=httpx.MockTransport(self.handler))


def merged(links: list[dict]) -> dict:
    """PanSou GET /api/search?res=merge&cloud_types=quark response."""
    return {"code": 0, "message": "success", "data": {"total": len(links), "merged_by_type": {"quark": links}}}


def link(url: str, note: str, *, source: str = "tg:goodchannel", password: str = "",
         datetime: str = "2026-12-01T10:00:00Z") -> dict:
    return {"url": url, "password": password, "note": note, "datetime": datetime, "source": source,
            "images": ["https://cdn.example/poster.jpg"]}


HEALTH = {
    "status": "ok",
    "auth_enabled": False,
    "plugins_enabled": True,
    "plugin_count": 3,
    "plugins": ["labi", "zhizhen", "pansearch"],
    "channels": ["tgsearchers3", "Aliyun_4K_Movies"],
    "channels_count": 2,
    "liveness": {},
    "tg": {"reachable": True, "reason": "", "checked_at": "2026-12-15T02:00:00Z"},
}


class PanSouFake:
    def __init__(self, links=None, *, states=None, check_status: int = 200, search_body=None) -> None:
        self.links = links or []
        self.states = states or {}  # url -> state; default ok
        self.check_status = check_status
        self.search_body = search_body
        self.requests: list[httpx.Request] = []
        self.checked: list[dict] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if request.url.path == "/api/search":
            return httpx.Response(200, json=self.search_body if self.search_body is not None else merged(self.links))
        if request.url.path == "/api/check/links":
            if self.check_status != 200:
                return httpx.Response(self.check_status, json={"code": self.check_status, "message": "检测失败"})
            body = json.loads(request.content)
            self.checked.extend(body["items"])
            results = []
            for item in body["items"]:
                state = self.states.get(item["url"], "ok")
                results.append({
                    "disk_type": item["disk_type"],
                    "url": item["url"],
                    "normalized_url": item["url"],
                    "state": state,
                    "cache_hit": False,
                    "checked_at": 1765764000,
                    "expires_at": 1765767600,
                    "summary": {"ok": "链接有效", "bad": "链接失效", "locked": "需要提取码"}.get(state, "检测失败"),
                })
            return httpx.Response(200, json={"results": results})
        if request.url.path == "/api/health":
            return httpx.Response(200, json=HEALTH)
        return httpx.Response(404)

    def client(self, url: str = PANSOU_URL) -> PanSouClient:
        return PanSouClient(url, transport=httpx.MockTransport(self.handler))


def service(prowlarr: ProwlarrFake | None = None, pansou: PanSouFake | None = None, *, clock=None,
            prowlarr_client=None, pansou_client=None, **settings) -> SearchService:
    s = Settings(**settings)
    prowlarr = prowlarr or ProwlarrFake()
    pansou = pansou or PanSouFake()
    store = CandidateStore(s.search_candidate_ttl, clock=clock) if clock else None
    # clients are built from the settings (empty URL = source not configured), talking to the fakes
    return SearchService(
        s,
        prowlarr=prowlarr_client or ProwlarrClient(s.prowlarr_url, s.prowlarr_api_key,
                                                   transport=httpx.MockTransport(prowlarr.handler)),
        pansou=pansou_client or PanSouClient(s.pansou_url, s.pansou_token, transport=httpx.MockTransport(pansou.handler)),
        store=store,
    )
