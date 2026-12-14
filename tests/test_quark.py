import httpx
import pytest
from quark_fakes import COOKIE, FakeQuark, err

from media_mcp.errors import BackendError, QuarkLoginError, QuarkQuotaError, QuarkShareError
from media_mcp.quark import QuarkClient, ShareRef, parse_share_url

COOKIE_PIECES = ("ci-secret-puus-value-0001", "ci-secret-pus-value-0002")


@pytest.fixture
def cookie_file(tmp_path):
    p = tmp_path / "cookie"
    p.write_text(COOKIE + "\n")
    return p


def client(fake, cookie_path):
    return QuarkClient(str(cookie_path), poll_interval=0, task_timeout=5, transport=httpx.MockTransport(fake.handler))


def assert_no_cookie(text):
    for piece in COOKIE_PIECES:
        assert piece not in text


# ---- share URL parsing ----


@pytest.mark.parametrize(
    "url,passcode,expected",
    [
        ("https://pan.quark.cn/s/abc123", "", ShareRef("abc123", "", "0")),
        ("https://pan.quark.cn/s/abc123?pwd=pw12", "", ShareRef("abc123", "pw12", "0")),
        ("https://pan.quark.cn/s/abc123?pwd=pw12", "zz99", ShareRef("abc123", "zz99", "0")),
        (
            "https://pan.quark.cn/s/abc123#/list/share/0123456789abcdef0123456789abcdef-Show",
            "",
            ShareRef("abc123", "", "0123456789abcdef0123456789abcdef"),
        ),
        ("  https://pan.quark.cn/s/abc123/  ", "", ShareRef("abc123", "", "0")),
    ],
)
def test_parse_share_url(url, passcode, expected):
    assert parse_share_url(url, passcode) == expected
    assert parse_share_url(url, passcode).public_url == "https://pan.quark.cn/s/abc123"


@pytest.mark.parametrize(
    "url",
    ["", "magnet:?xt=urn:btih:1", "https://evil.example/s/abc123", "https://pan.quark.cn/x/abc123", "https://pan.quark.cn/s/a..b",
     "file:///etc/passwd", "https://pan.quark.cn.evil.example/s/abc123"],
)
def test_parse_share_url_rejects(url):
    with pytest.raises(QuarkShareError):
        parse_share_url(url)


def test_parse_share_url_rejects_weird_passcode():
    with pytest.raises(QuarkShareError):
        parse_share_url("https://pan.quark.cn/s/abc123", "a b;c")


# ---- cookie handling ----


async def test_cookie_only_in_header(cookie_file):
    fake = FakeQuark()
    out = await client(fake, cookie_file).share_walk(ShareRef("abc123"), await client(fake, cookie_file).share_token(ShareRef("abc123")))
    assert out["file_count"] == 2 and out["total_bytes"] == 150
    assert_no_cookie(repr(out))
    for r in fake.requests:
        assert r.headers["Cookie"] == COOKIE  # read from the file, stripped of the trailing newline
        assert_no_cookie(str(r.url))
        assert_no_cookie(r.content.decode())


@pytest.mark.parametrize("content", [None, "", "   \n", "a=b\r\nX-Evil: 1"])
async def test_missing_or_malformed_cookie_is_a_login_error(tmp_path, content):
    path = tmp_path / "cookie"
    if content is not None:
        path.write_text(content)
    fake = FakeQuark()
    c = client(fake, path)
    assert c.cookie_configured() is False
    with pytest.raises(QuarkLoginError, match="log in"):
        await c.share_token(ShareRef("abc123"))
    assert fake.requests == []  # nothing sent without a usable cookie


async def test_expired_cookie_is_reported_once_without_relogin(tmp_path):
    path = tmp_path / "cookie"
    path.write_text("__puus=expired-cookie-value-9999")
    fake = FakeQuark()
    fake.echo_cookie = True  # even if Quark echoed the cookie back, it must not reach the message
    with pytest.raises(QuarkLoginError) as exc:
        await client(fake, path).share_token(ShareRef("abc123"))
    text = str(exc.value)
    assert "log in" in text and "no automatic re-login" in text
    assert "expired-cookie-value-9999" not in text
    assert len(fake.requests) == 1  # no retry, no login attempt


async def test_cookie_file_is_reread(tmp_path):
    path = tmp_path / "cookie"
    path.write_text("__puus=old-expired-value")
    fake = FakeQuark()
    c = client(fake, path)
    with pytest.raises(QuarkLoginError):
        await c.share_token(ShareRef("abc123"))
    path.write_text(COOKIE)  # Secret updated by the Owner, no restart
    assert await c.share_token(ShareRef("abc123")) == "st-ci-0001"


async def test_account_and_capacity(cookie_file):
    fake = FakeQuark()
    c = client(fake, cookie_file)
    assert await c.account() == {"logged_in": True}  # no nickname / personal data
    assert await c.capacity() == {"total_bytes": 1000, "used_bytes": 400, "free_bytes": 600}


# ---- error classification ----


async def test_share_errors(cookie_file):
    fake = FakeQuark()
    c = client(fake, cookie_file)
    with pytest.raises(QuarkShareError, match="share link unusable"):
        await c.share_token(ShareRef("gone99"))
    fake.passcode = "pw12"
    with pytest.raises(QuarkShareError, match="wrong passcode"):
        await c.share_token(ShareRef("abc123", "nope"))
    assert await c.share_token(ShareRef("abc123", "pw12")) == "st-ci-0001"


@pytest.mark.parametrize(
    "response",
    [
        err(400, 32003, "capacity limit[{0}]"),
        err(400, 41035, "转存文件大小超出会员限制"),
        err(400, 41000, "网盘容量不足"),
    ],
)
async def test_quota_errors_on_save(cookie_file, response):
    fake = FakeQuark()
    fake.save_error = response
    c = client(fake, cookie_file)
    ref = ShareRef("abc123")
    stoken = await c.share_token(ref)
    entries = (await c.share_walk(ref, stoken))["entries"]
    with pytest.raises(QuarkQuotaError, match="capacity / membership"):
        await c.save(ref, stoken, entries, "d-1")


async def test_unknown_error_says_api_may_have_changed(cookie_file):
    fake = FakeQuark()
    fake.token_error = err(500, 99999, "something new")
    with pytest.raises(BackendError, match="may have changed") as exc:
        await client(fake, cookie_file).share_token(ShareRef("abc123"))
    assert not isinstance(exc.value, (QuarkLoginError, QuarkQuotaError))


async def test_non_json_and_redirect(cookie_file):
    fake = FakeQuark()
    fake.token_error = httpx.Response(200, text="<html>login</html>")
    with pytest.raises(BackendError, match="non-JSON"):
        await client(fake, cookie_file).share_token(ShareRef("abc123"))
    fake.token_error = httpx.Response(302, headers={"Location": "https://pan.quark.cn/login"})
    with pytest.raises(QuarkLoginError):
        await client(fake, cookie_file).share_token(ShareRef("abc123"))


async def test_network_error_message_is_generic(cookie_file):
    def boom(request):
        raise httpx.ConnectError(f"cannot connect, headers were {request.headers}")

    c = QuarkClient(str(cookie_file), transport=httpx.MockTransport(boom))
    with pytest.raises(BackendError) as exc:
        await c.share_token(ShareRef("abc123"))
    assert str(exc.value) == "Quark: share token request failed (ConnectError)"
    assert exc.value.__cause__ is None and exc.value.__suppress_context__


async def test_server_message_echoing_cookie_is_redacted(cookie_file):
    fake = FakeQuark()
    fake.token_error = err(500, 1, f"bad request with cookie {COOKIE} see https://x.example/?t=1")
    with pytest.raises(BackendError) as exc:
        await client(fake, cookie_file).share_token(ShareRef("abc123"))
    assert_no_cookie(str(exc.value))
    assert "https://" not in str(exc.value)


# ---- drive side ----


async def test_save_flow(cookie_file):
    fake = FakeQuark()
    c = client(fake, cookie_file)
    ref = ShareRef("abc123")
    assert await c.find_dir("/media-mcp/job-1") is None
    fid = await c.mkdir("/media-mcp/job-1")
    assert await c.find_dir("/media-mcp/job-1") == fid
    assert await c.find_dir("/media-mcp") is not None
    stoken = await c.share_token(ref)
    entries = await c.share_list(ref, stoken)
    assert await c.save(ref, stoken, entries, fid) == ["task-1"]
    save = fake.saves[0]
    assert save["to_pdir_fid"] == fid and save["fid_list"] == ["f-dir", "f-a"] and save["fid_token_list"] == ["t-dir", "t-a"]
    assert fake.task_polls == 2  # polled until status 2


async def test_save_task_timeout(cookie_file):
    fake = FakeQuark()

    def always_running(request):
        if request.url.path == "/1/clouddrive/task":
            return httpx.Response(200, json={"status": 200, "code": 0, "data": {"status": 1}})
        return fake.handler(request)

    c = QuarkClient(str(cookie_file), poll_interval=0, task_timeout=0, transport=httpx.MockTransport(always_running))
    with pytest.raises(BackendError, match="did not finish"):
        await c.wait_task("task-x")


async def test_save_task_failure_state(cookie_file):
    def failing(request):
        if request.url.path == "/1/clouddrive/task":
            return httpx.Response(200, json={"status": 200, "code": 0, "data": {"status": 3, "message": "容量不足"}})
        return FakeQuark().handler(request)

    c = QuarkClient(str(cookie_file), poll_interval=0, transport=httpx.MockTransport(failing))
    with pytest.raises(QuarkQuotaError):
        await c.wait_task("task-x")


# ---- review R1: errors never carry upstream text, lookups never guess ----


@pytest.mark.parametrize(
    "task_body",
    [
        {"status": 200, "code": 0, "data": {"status": 3, "message": f"failed, request had cookie {COOKIE}"}},
        {"status": 200, "code": 0, "data": {"status": 3, "message": f"容量不足 {COOKIE}"}},
        {"status": 500, "code": 31001, "message": f"require login {COOKIE}"},
        {"status": 500, "code": f"{COOKIE}", "message": "x"},
    ],
)
async def test_task_failure_echoing_cookie_never_leaks(cookie_file, task_body):
    fake = FakeQuark()
    fake.task_error = httpx.Response(200, json=task_body)
    with pytest.raises(BackendError) as exc:
        await client(fake, cookie_file).wait_task("task-x")
    assert_no_cookie(str(exc.value))
    assert "__puus" not in str(exc.value)


async def test_upstream_message_is_never_copied(cookie_file):
    fake = FakeQuark()
    fake.token_error = err(500, 1, "some upstream text that should stay internal")
    with pytest.raises(BackendError) as exc:
        await client(fake, cookie_file).share_token(ShareRef("abc123"))
    assert "upstream text" not in str(exc.value)
    assert "status 500, code other" in str(exc.value)  # code 1 is not a locally known code


@pytest.mark.parametrize(
    "failure",
    [
        httpx.ReadTimeout("timed out"),
        err(500, 99999, "something new"),
        httpx.Response(200, json={"status": 200, "code": 0, "data": {"items": []}}),  # unknown shape
        httpx.Response(200, json={"status": 200, "code": 0, "data": {"list": []}, "metadata": {"_total": 3}}),  # short
    ],
)
async def test_find_dir_raises_instead_of_guessing(cookie_file, failure):
    fake = FakeQuark()
    fake.list_error = failure
    with pytest.raises(BackendError):
        await client(fake, cookie_file).find_dir("/media-mcp/job-1")


async def test_find_dir_pages_and_file_conflict(cookie_file):
    fake = FakeQuark()
    for i in range(120):  # more than two pages of siblings
        fake.dirs[f"/d{i:03d}"] = f"x-{i}"
    fake.dirs["/media-mcp"] = "m-1"
    c = client(fake, cookie_file)
    assert await c.find_dir("/media-mcp") == "m-1"
    assert await c.find_dir("/d119") == "x-119"
    assert await c.find_dir("/nope") is None


# ---- review R2 ----

SHORT = "Ab12Cd34"  # a short, plain-looking value an upstream could echo (e.g. part of a cookie)


@pytest.mark.parametrize(
    "task_body",
    [
        {"status": 200, "code": 0, "data": {"status": SHORT}},
        {"status": 200, "code": 0, "data": {"status": 99, "message": "x"}},
        {"status": SHORT, "code": SHORT, "message": "x"},
        {"status": 500, "code": SHORT, "message": "x"},
        {"status": 200, "code": 12345678, "message": "x"},
    ],
)
async def test_only_locally_known_status_values_are_shown(cookie_file, task_body):
    fake = FakeQuark()
    fake.task_error = httpx.Response(200, json=task_body)
    with pytest.raises(BackendError) as exc:
        await client(fake, cookie_file).wait_task("task-x")
    text = str(exc.value)
    assert SHORT not in text and "12345678" not in text and "99" not in text
    assert "other" in text


async def test_known_codes_are_still_shown(cookie_file):
    fake = FakeQuark()
    fake.save_error = err(400, 32003, "capacity limit")
    c = client(fake, cookie_file)
    ref = ShareRef("abc123")
    stoken = await c.share_token(ref)
    with pytest.raises(QuarkQuotaError, match="status 400, code 32003"):
        await c.save(ref, stoken, (await c.share_walk(ref, stoken))["entries"], "d-1")


def paged(pages):
    """MockTransport answering /file/sort and /sharepage/detail with the given pages (list of (items, total))."""

    def handler(request):
        path = request.url.path
        if path.endswith("/file/sort") or path.endswith("/sharepage/detail"):
            page = int(request.url.params["_page"])
            items, total = pages[min(page, len(pages)) - 1]
            return httpx.Response(200, json={"status": 200, "code": 0, "data": {"list": items}, "metadata": {"_total": total}})
        return FakeQuark().handler(request)

    return handler


def d(fid, name):
    return {"fid": fid, "file_name": name, "dir": True}


@pytest.mark.parametrize(
    "pages",
    [
        # page 2 repeats an fid (reordered while paging) and the count "reaches" _total
        [([d("f1", "a"), d("f2", "b")], 3), ([d("f2", "b")], 3)],
        # _total changes between pages
        [([d("f1", "a"), d("f2", "b")], 3), ([], 2)],
        # more entries than _total
        [([d("f1", "a"), d("f2", "b"), d("f3", "c")], 2)],
        # listing ends early
        [([d("f1", "a")], 3), ([], 3)],
    ],
)
async def test_unreliable_folder_listing_never_means_missing(cookie_file, pages):
    c = QuarkClient(str(cookie_file), transport=httpx.MockTransport(paged(pages)))
    with pytest.raises(BackendError):
        await c.find_dir("/media-mcp")  # "media-mcp" is in none of the pages: must raise, not return None


async def test_consistent_multi_page_listing_is_accepted(cookie_file):
    pages = [([d("f1", "a"), d("f2", "b")], 3), ([d("f3", "media-mcp")], 3)]
    c = QuarkClient(str(cookie_file), transport=httpx.MockTransport(paged(pages)))
    assert await c.find_dir("/media-mcp") == "f3"
    pages = [([d("f1", "a"), d("f2", "b")], 3), ([d("f3", "c")], 3)]
    c = QuarkClient(str(cookie_file), transport=httpx.MockTransport(paged(pages)))
    assert await c.find_dir("/media-mcp") is None


async def test_share_listing_rejects_repeated_entries(cookie_file):
    pages = [([d("f1", "a"), d("f2", "b")], 3), ([d("f2", "b")], 3)]
    c = QuarkClient(str(cookie_file), transport=httpx.MockTransport(paged(pages)))
    with pytest.raises(BackendError, match="repeated"):
        await c.share_list(ShareRef("abc123"), "st")
