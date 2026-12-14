import httpx
import pytest

from media_mcp.errors import BackendError, ConfigError, NotFoundError
from media_mcp.jellyfin import JellyfinClient, is_item_id

ITEM_ID = "0123456789abcdef0123456789abcdef"
MOVIE = {
    "Id": ITEM_ID,
    "Name": "Big Buck Bunny",
    "Type": "Movie",
    "ProductionYear": 2008,
    "Path": "/media/videostation/Movie/Big Buck Bunny (2008)/Big Buck Bunny (2008).mkv",
    "ProviderIds": {"Tmdb": "10378"},
    "Overview": "A rabbit.",
    "RunTimeTicks": 5_960_000_000,
    "MediaSources": [
        {
            "Path": "/media/videostation/Movie/x.mkv",
            "Container": "mkv",
            "Size": 1000,
            "MediaStreams": [
                {"Type": "Video", "Codec": "h264"},
                {"Type": "Subtitle", "Codec": "srt", "Language": "chi", "IsExternal": True, "DisplayTitle": "Chinese"},
            ],
        }
    ],
}


def make(api_key="k3y", seen=None):
    def handler(request: httpx.Request):
        if seen is not None:
            seen.append(request)
        if 'Token="k3y"' not in request.headers.get("Authorization", ""):
            return httpx.Response(401)
        assert request.url.path == "/Items"
        params = request.url.params
        if params.get("ids"):
            items = [MOVIE] if params["ids"] == ITEM_ID else []
        else:
            assert params["Recursive"] == "true"
            items = [MOVIE] if "bunny" in params["searchTerm"].lower() else []
        return httpx.Response(200, json={"Items": items, "TotalRecordCount": len(items)})

    return JellyfinClient("http://jf:8096", api_key, transport=httpx.MockTransport(handler))


async def test_find_by_title():
    seen = []
    out = await make(seen=seen).find("bunny")
    assert seen[0].headers["Authorization"].startswith("MediaBrowser ")
    assert "X-Emby-Token" not in seen[0].headers
    assert out["by_id"] is False and out["total"] == 1
    assert out["items"][0] == {
        "id": ITEM_ID,
        "name": "Big Buck Bunny",
        "type": "Movie",
        "year": 2008,
        "path": MOVIE["Path"],
        "provider_ids": {"Tmdb": "10378"},
    }


async def test_find_by_id_and_item():
    client = make()
    out = await client.find(ITEM_ID)
    assert out["by_id"] is True and out["items"][0]["name"] == "Big Buck Bunny"
    item = await client.item(ITEM_ID)
    assert item["runtime_seconds"] == 596
    streams = item["media_sources"][0]["streams"]
    assert streams[1] == {"type": "Subtitle", "codec": "srt", "language": "chi", "title": "Chinese", "is_external": True}


async def test_item_not_found_and_bad_id():
    client = make()
    with pytest.raises(NotFoundError):
        await client.item("ffffffffffffffffffffffffffffffff")
    with pytest.raises(BackendError):
        await client.item("../Users")


async def test_bad_key_and_missing_key():
    with pytest.raises(BackendError, match="401"):
        await make(api_key="wrong").find("bunny")
    with pytest.raises(ConfigError):
        await make(api_key="").find("bunny")


def test_is_item_id():
    assert is_item_id(ITEM_ID)
    assert is_item_id("01234567-89ab-cdef-0123-456789abcdef")
    assert not is_item_id("Big Buck Bunny")
