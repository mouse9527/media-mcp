"""M-936: the Quark cookie is read from OpenList's Quark (cookie) storage with the admin token, before every
Quark request. Error paths are told apart; the cookie and the admin token never reach outputs or logs."""

import logging

import httpx
import pytest
from quark_fakes import COOKIE, QUARK_MOUNT, SECRETS, FakeOpenListAdmin, FakeQuark, openlist_cookies, write_token

from media_mcp.errors import OpenListAdminError, QuarkLoginError, QuarkStorageError
from media_mcp.quark import QuarkClient, ShareRef


@pytest.fixture
def admin():
    return FakeOpenListAdmin()


@pytest.fixture
def token(tmp_path):
    return write_token(tmp_path)


def quark(cookies, fake=None):
    fake = fake or FakeQuark()
    return QuarkClient(cookies, poll_interval=0, task_timeout=5, transport=httpx.MockTransport(fake.handler)), fake


def no_secrets(text):
    for piece in SECRETS:
        assert piece not in text, piece


async def expect(cookies, error, match):
    """The cookie fetch fails with `error`; nothing is sent to Quark; the message is secret-free."""
    client, fake = quark(cookies)
    with pytest.raises(error, match=match) as exc:
        await client.share_token(ShareRef("abc123"))
    assert type(exc.value) is error
    assert fake.requests == []
    no_secrets(str(exc.value))
    return exc.value


# ---- happy paths: which storage ----


async def test_mount_path_is_resolved_once_then_read_by_id(admin, token):
    cookies = openlist_cookies(admin, token)
    assert await cookies.get() == COOKIE
    assert await cookies.get() == COOKIE
    paths = [r.url.path for r in admin.requests]
    # the list only finds the id; the cookie always comes from storage/get (the current database row)
    assert paths == ["/api/admin/storage/list", "/api/admin/storage/get", "/api/admin/storage/get"]


async def test_cookie_never_taken_from_the_list_snapshot(admin, token):
    """review R1 #1: OpenList's list rows can be older than the database (the driver wrote a new __puus
    while details were fetched); the cookie must come from storage/get."""
    admin.list_cookie = "__puus=stale-from-list"
    cookies = openlist_cookies(admin, token)
    assert await cookies.get() == COOKIE
    # also when the cached id disappeared and the mount is looked up again
    admin.quark_id = 8
    admin.cookie = "__puus=newest-in-db"
    assert await cookies.get() == "__puus=newest-in-db"
    assert all(r.method == "GET" and r.headers["Authorization"] for r in admin.requests)


async def test_storage_by_id_only(admin, token):
    cookies = openlist_cookies(admin, token, mount_path="", storage_id=3)
    assert await cookies.get() == COOKIE
    assert [r.url.path for r in admin.requests] == ["/api/admin/storage/get"]


async def test_storage_recreated_with_a_new_id_is_found_again_by_mount(admin, token):
    cookies = openlist_cookies(admin, token)
    assert await cookies.get() == COOKIE
    admin.quark_id = 7  # Owner deleted and re-added the Quark storage at the same mount path
    admin.cookie = "__puus=after-relogin"
    assert await cookies.get() == "__puus=after-relogin"


async def test_cached_id_now_used_by_another_storage(admin, token):
    cookies = openlist_cookies(admin, token)
    await cookies.get()
    admin.quark_id = 9
    admin.extra.append({"id": 3, "mount_path": "/other", "driver": "Quark", "disabled": False, "addition": "{}"})
    assert await cookies.get() == COOKIE  # not the cookie-less storage that took id 3


async def test_paged_storage_list(admin, token, monkeypatch):
    import media_mcp.quark_cookie as qc

    monkeypatch.setattr(qc, "LIST_PAGE", 1)
    assert await openlist_cookies(admin, token).get() == COOKIE
    assert [r.url.params["page"] for r in admin.requests if r.url.path.endswith("/list")] == ["1", "2", "3"]


# ---- OpenList unreachable / admin login failed ----


@pytest.mark.parametrize("failure", [httpx.ConnectError("refused"), httpx.ReadTimeout("slow")])
async def test_openlist_unreachable(admin, token, failure):
    admin.down = failure
    await expect(openlist_cookies(admin, token), OpenListAdminError, "OpenList unreachable")


async def test_proxy_answer_is_not_openlist(admin, token):
    admin.proxy_status = 502
    await expect(openlist_cookies(admin, token), OpenListAdminError, "OpenList unreachable .*HTTP 502")


@pytest.mark.parametrize("content", [None, "", "  \n", "two words"])
async def test_missing_or_malformed_admin_token(tmp_path, admin, content):
    path = tmp_path / "token"
    if content is not None:
        path.write_text(content)
    cookies = openlist_cookies(admin, path)
    assert cookies.configured() is False
    await expect(cookies, OpenListAdminError, "OpenList admin login failed")
    assert admin.requests == []  # never sent as guest (empty Authorization)


async def test_rejected_admin_token(tmp_path, admin):
    err = await expect(openlist_cookies(admin, write_token(tmp_path, "stale-admin-token-xyz")),
                       OpenListAdminError, "admin login failed: the admin token was rejected")
    assert "stale-admin-token-xyz" not in str(err)  # the fake echoes the token back; never copied


async def test_token_of_a_non_admin_user(tmp_path, admin):
    err = await expect(openlist_cookies(admin, write_token(tmp_path, "user-jwt-abc")),
                       OpenListAdminError, "not the OpenList admin token")
    assert "user-jwt-abc" not in str(err)


async def test_reset_admin_token_is_picked_up_without_restart(tmp_path, admin):
    path = write_token(tmp_path, "old-token")
    cookies = openlist_cookies(admin, path)
    with pytest.raises(OpenListAdminError):
        await cookies.get()
    write_token(tmp_path)  # Secret updated
    assert await cookies.get() == COOKIE


# ---- storage not configured / not found / wrong type ----


async def test_storage_not_configured(admin, token):
    cookies = openlist_cookies(admin, token, mount_path="", storage_id=0)
    assert cookies.configured() is False
    await expect(cookies, QuarkStorageError, "not configured .*does not guess")
    assert admin.requests == []


async def test_storage_not_found_by_mount(admin, token):
    admin.present = False
    await expect(openlist_cookies(admin, token), QuarkStorageError, f"not found in OpenList \\(mount {QUARK_MOUNT}\\)")


async def test_storage_not_found_by_id(admin, token):
    """OpenList's own "record not found" (code 500) = the storage does not exist."""
    await expect(openlist_cookies(admin, token, mount_path="", storage_id=42), QuarkStorageError, "not found .*id 42")


@pytest.mark.parametrize("config", [dict(mount_path="", storage_id=3), dict()])
async def test_openlist_server_error_is_not_storage_not_found(admin, token, config):
    """review R1 #3: any other code 500 (e.g. its database) is an OpenList failure, without its message."""
    admin.get_db_error = True
    err = await expect(openlist_cookies(admin, token, **config), OpenListAdminError, "OpenList server error")
    assert "database is locked" not in str(err) and "code 500" in str(err)


async def test_still_the_tv_storage(admin, token):
    admin.driver = "QuarkTV"
    err = await expect(openlist_cookies(admin, token), QuarkStorageError, "TV driver \\(QuarkTV\\)")
    assert "switch it to the cookie-based Quark storage" in str(err)
    assert "tv-refresh" not in str(err)


async def test_tv_storage_picked_by_id(admin, token):
    await expect(openlist_cookies(admin, token, mount_path="", storage_id=2, save_dir="/mouse/quarktv/media-mcp"),
                 QuarkStorageError, "TV driver")


@pytest.mark.parametrize("driver,shown", [("Local", "Local"), ("UC", "UC"), ("we ird\n<x>", "other")])
async def test_other_driver(admin, token, driver, shown):
    admin.driver = driver
    await expect(openlist_cookies(admin, token), QuarkStorageError, f"not a Quark \\(cookie\\) storage \\(driver {shown}\\)")


async def test_disabled_storage(admin, token):
    admin.disabled = True
    await expect(openlist_cookies(admin, token), QuarkStorageError, "disabled")


async def test_storage_must_hold_the_openlist_save_dir(admin, token):
    await expect(openlist_cookies(admin, token, save_dir="/mouse/quark2/media-mcp"), QuarkStorageError,
                 "does not hold QUARK_OPENLIST_SAVE_DIR")


async def test_mount_and_id_disagree(admin, token):
    await expect(openlist_cookies(admin, token, storage_id=1), QuarkStorageError, "disagree")


async def test_unreadable_addition(admin, token, monkeypatch):
    storages = admin.storages

    def broken():
        out = storages()
        out[-1]["addition"] = "{not json"
        return out

    monkeypatch.setattr(admin, "storages", broken)
    client, fake = quark(openlist_cookies(admin, token))
    with pytest.raises(Exception, match="addition"):
        await client.share_token(ShareRef("abc123"))
    assert fake.requests == []


# ---- cookie expired ----


async def test_expired_cookie_asks_to_log_in_again_in_openlist(admin, token):
    admin.cookie = "__puus=expired"
    client, fake = quark(openlist_cookies(admin, token))
    with pytest.raises(QuarkLoginError, match="请在 OpenList 里重新登录夸克") as exc:
        await client.share_token(ShareRef("abc123"))
    assert "no automatic re-login" in str(exc.value)
    assert len(fake.requests) == 1


# ---- no write-back, no leaks ----


async def test_cookies_quark_sets_are_neither_kept_nor_written_back(admin, token):
    fake = FakeQuark()
    inner = fake.handler

    def rotating(request):
        resp = inner(request)
        resp.headers["Set-Cookie"] = "__puus=rotated-by-quark; Path=/; HttpOnly"
        return resp

    client = QuarkClient(openlist_cookies(admin, token), poll_interval=0, transport=httpx.MockTransport(rotating))
    await client.share_token(ShareRef("abc123"))
    await client.share_token(ShareRef("abc123"))
    assert [r.headers["Cookie"] for r in fake.requests] == [COOKIE, COOKIE]  # always OpenList's value
    assert {r.method for r in admin.requests} == {"GET"}  # nothing written to OpenList
    assert all(r.url.path.startswith("/api/admin/storage/") for r in admin.requests)


async def test_nothing_secret_in_logs(admin, token, caplog):
    caplog.set_level(logging.DEBUG)
    cookies = openlist_cookies(admin, token)
    client, fake = quark(cookies)
    stoken = await client.share_token(ShareRef("abc123"))
    await client.share_walk(ShareRef("abc123"), stoken)
    admin.cookie = "__puus=ci-secret-puus-value-0001-expired"
    with pytest.raises(QuarkLoginError):
        await client.share_token(ShareRef("abc123"))
    write_token(token.parent, "ci-secret-admin-token-0003-old")
    with pytest.raises(OpenListAdminError):
        await cookies.get()
    no_secrets(caplog.text)
    assert "ci-secret-admin-token-0003-old" not in caplog.text


# ---- review R1 #2: OpenList must route the save folder to the selected storage ----


def mount(admin, path, sid, driver="Quark", disabled=False):
    admin.extra.append({"id": sid, "mount_path": path, "driver": driver, "disabled": disabled, "addition": "{}"})


@pytest.mark.parametrize(
    "other,save_dir",
    [
        ("/mouse/quark/media-mcp", "/mouse/quark/media-mcp"),  # mounted at the save dir itself
        ("/mouse/quark/media", "/mouse/quark/media/inbox"),  # a deeper mount above the save dir
        ("/mouse/quark.balance1", "/mouse/quark/media-mcp"),  # balance twin: copies go round-robin
    ],
)
async def test_save_dir_routed_to_another_storage_is_refused(admin, token, other, save_dir):
    mount(admin, other, 11)
    cookies = openlist_cookies(admin, token, save_dir=save_dir)
    with pytest.raises(QuarkStorageError, match="OpenList routes QUARK_OPENLIST_SAVE_DIR .* refusing before saving"):
        await cookies.verify_route()


@pytest.mark.parametrize("path,disabled", [("/mouse/quark/other", False), ("/mouse/quark/media-mcp", True),
                                           ("/mouse/quarkx", False), ("/", False)])
async def test_unrelated_or_disabled_mounts_do_not_matter(admin, token, path, disabled):
    mount(admin, path, 12, disabled=disabled)
    await openlist_cookies(admin, token).verify_route()


async def test_route_check_with_no_save_dir_configured_is_skipped(admin, token):
    await openlist_cookies(admin, token, save_dir="").verify_route()
    assert admin.requests == []


async def test_backslash_save_dir_is_refused_before_contacting_openlist(admin, token):
    """review R2: with /mouse/quark/media mounted, OpenList reads /mouse/quark/media\\inbox as
    /mouse/quark/media/inbox (another storage); the check must not pass it as a name below /mouse/quark."""
    mount(admin, "/mouse/quark/media", 11)
    cookies = openlist_cookies(admin, token, save_dir="/mouse/quark/media\\inbox")
    with pytest.raises(QuarkStorageError, match="not a plain OpenList path .*/mouse/quark/media/inbox"):
        await cookies.verify_route()
    assert admin.requests == []


@pytest.mark.parametrize("other", ["/mouse/quark\\media", "/mouse//quark/media/"])
async def test_mount_paths_from_openlist_are_read_like_openlist(admin, token, other):
    """A mount path OpenList stores unclean still routes as its cleaned form."""
    mount(admin, other, 11)
    cookies = openlist_cookies(admin, token, save_dir="/mouse/quark/media/inbox")
    with pytest.raises(QuarkStorageError, match="OpenList routes"):
        await cookies.verify_route()
