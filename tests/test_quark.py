import json
import logging

import httpx
import pytest
from quark_fakes import (
    ACCESS, DEVICE, SECRETS, SIGN_REFUSED, FakeQuark, err, hexfid, ok, pan_err, pan_ok, quark_client, write_tokens,
)

from media_mcp.errors import BackendError, QuarkLoginError, QuarkQuotaError, QuarkShareError, QuarkUnavailableError
from media_mcp.quark import PAN_SHARE_DETAIL, PAN_SHARE_LIST, QuarkClient, ShareRef, _entry, parse_share_url
from media_mcp.quark_open import QuarkOpenAuth, TokenStore, envelope, pan_envelope


@pytest.fixture
def store(tmp_path):
    return write_tokens(tmp_path)


def client(fake, store, **kw):
    return quark_client(store, fake, **kw)


def assert_no_secret(text):
    for piece in SECRETS:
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


# ---- authorization (M-936: official Agent authorization) ----


async def test_requests_carry_the_token_in_query_and_bearer_header_only(store):
    fake = FakeQuark()
    c = client(fake, store)
    out = await c.share_walk(ShareRef("abc123"), await c.share_token(ShareRef("abc123")))
    await c.mkdir("/media-mcp/job-1")
    assert out["file_count"] == 2 and out["total_bytes"] == 150
    assert_no_secret(repr(out))
    for r in fake.requests:  # the fake refuses unsigned open-api requests and wrong tokens
        assert r.url.params["access_token"] == ACCESS and r.url.params["device_id"] == DEVICE
        assert r.headers["Authorization"] == f"Bearer {ACCESS}"  # like Quark's Agent CLI, on every request
        assert "Cookie" not in r.headers
        assert_no_secret(r.content.decode())


async def test_share_reading_goes_to_the_pan_host_like_quarks_cli(store):
    """quarkclouddrive 1.0.26 rewrites /open/v1/share/detail and /open/v1/share/page_detail to drive-pc.quark.cn
    and drops the x-pan signature there; everything else stays signed on open-api."""
    fake = FakeQuark()
    c = client(fake, store)
    ref = ShareRef("abc123")
    stoken = await c.share_token(ref)
    entries = await c.share_list(ref, stoken)
    await c.save(ref, stoken, entries, await c.mkdir("/media-mcp/job-1"))
    seen = [(r.method, r.url.host, r.url.path) for r in fake.requests]
    assert seen[:2] == [("POST", "drive-pc.quark.cn", PAN_SHARE_DETAIL), ("GET", "drive-pc.quark.cn", PAN_SHARE_LIST)]
    assert ("POST", "open-api-drive.quark.cn", "/open/v1/dir") in seen
    assert ("POST", "open-api-drive.quark.cn", "/open/v1/share/saveas") in seen
    assert ("POST", "open-api-drive.quark.cn", "/open/v1/task/query") in seen
    assert not [p for _, _, p in seen if p in ("/open/v1/share/detail", "/open/v1/share/page_detail")]
    for r in fake.requests:
        pan = r.url.host == "drive-pc.quark.cn"
        assert pan != ("x-pan-token" in r.headers) and pan != ("x-pan-client-id" in r.headers)
        assert (r.url.params.get("pr"), r.url.params.get("fr")) == (("ucpro", "third") if pan else (None, None))
    detail = fake.requests[0]
    assert json.loads(detail.content) == {"pwd_id": "abc123", "passcode": "", "page": 1, "size": 50, "force": 0}
    assert fake.requests[1].url.params["_fetch_share"] == "1" and fake.requests[1].url.params["stoken"] == "st-ci-0001"


def test_signed_share_detail_refused_by_open_api_says_signature_refused():
    """What production got from open-api (M-934): HTTP 400 with the envelope and errno 10001."""
    with pytest.raises(QuarkUnavailableError) as exc:
        envelope(httpx.Response(400, json=SIGN_REFUSED), "share token")
    text = str(exc.value)
    assert "签名被拒" in text and "errno 10001" in text and "HTTP 400" in text and "signature" in text
    assert "签名验证失败" not in text  # the upstream message is never copied


@pytest.mark.parametrize(
    "response,match",
    [
        (httpx.Response(503, json={"status": -1, "errno": 32003, "error_info": "x"}), r"HTTP 503 \(errno 32003\)"),
        (httpx.Response(429, json={"status": -1, "errno": 99999, "error_info": "x"}), r"HTTP 429 \(errno other\)"),
        (httpx.Response(400, json={"status": 0, "errno": 0, "data": {}}), r"HTTP 400 \(errno 0\)"),
        (httpx.Response(403, text="forbidden"), r"answered HTTP 403$"),
    ],
)
def test_non_200_without_a_classifiable_error_is_unavailable_with_its_errno(response, match):
    with pytest.raises(QuarkUnavailableError, match=match):
        envelope(response, "share save")


def test_non_200_envelope_with_an_error_is_returned_for_classification():
    body = envelope(httpx.Response(400, json={"status": -1, "errno": 41008, "error_info": "x"}), "share token")
    assert body["errno"] == 41008 and body["status"] == -1


async def test_non_200_share_error_is_classified_with_its_errno(store):
    fake = FakeQuark()
    fake.passcode = "pw12"  # the pan host answers HTTP 400, code 41008
    with pytest.raises(QuarkShareError, match=r"\[share token: errno 41008\]"):
        await client(fake, store).share_token(ShareRef("abc123", "nope"))
    fake.token_error = pan_err(32003, "capacity", http=400)
    with pytest.raises(QuarkQuotaError, match="errno 32003"):
        await client(fake, store).share_token(ShareRef("abc123", "pw12"))


@pytest.mark.parametrize(
    "body,expected",
    [
        ({"status": 200, "code": 0, "message": "ok", "data": {"a": 1}, "metadata": {"_total": 3}},
         {"status": 0, "errno": 0, "error_info": "", "data": {"a": 1}, "metadata": {"_total": 3}}),
        ({"status": 404, "code": 41006, "message": "gone", "data": None},
         {"status": -1, "errno": 41006, "error_info": "gone", "data": None}),
        ({"status": 0, "errno": 0, "data": {}}, {"status": 0, "errno": 0, "data": {}}),  # already an envelope
        ({"status": 200, "data": {}}, {"status": 200, "data": {}}),  # no code: left alone (refused later)
        ([1], [1]),
    ],
)
def test_pan_answer_is_converted_like_quarks_cli(body, expected):
    assert pan_envelope(body) == expected


async def test_pan_answer_without_envelope_is_unavailable(store):
    fake = FakeQuark()
    fake.token_error = httpx.Response(200, json={"status": 200, "message": "ok", "data": {}})  # no code
    with pytest.raises(QuarkUnavailableError, match="without the API envelope"):
        await client(fake, store).share_token(ShareRef("abc123"))


@pytest.mark.parametrize(
    "item,is_dir",
    [
        ({"fid": "f", "file_name": "a", "dir": True, "file_type": 0}, True),
        ({"fid": "f", "file_name": "a", "dir": False, "file_type": 1}, False),
        ({"fid": "f", "file_name": "a", "dir": False, "file_type": 0}, False),  # `dir` wins
        ({"fid": "f", "file_name": "a", "file_type": 3}, False),  # other kinds of file
        ({"fid": "f", "file_name": "a", "file_type": "0"}, True),
    ],
)
def test_share_entry_shapes(item, is_dir):
    assert _entry(item, "share")["dir"] is is_dir


@pytest.mark.parametrize(
    "item",
    [{"fid": "f", "file_name": "a"}, {"fid": "f", "file_name": "a", "file_type": -1},
     {"fid": "f", "file_name": "a", "file_type": "x"}, {"fid": "f", "file_name": "a", "file_type": "²"},
     {"fid": "f", "file_name": "a", "dir": "yes"}],
)
def test_unknown_share_entry_shapes_are_refused(item):
    with pytest.raises(BackendError, match="dir / file_type"):
        _entry(item, "share")


async def test_not_authorized_sends_nothing(tmp_path):
    fake = FakeQuark()
    c = client(fake, TokenStore(str(tmp_path / "quark-open" / "token.json")))
    assert c.authorized() is False
    with pytest.raises(QuarkLoginError, match="请 Owner 授权夸克一次") as exc:
        await c.share_token(ShareRef("abc123"))
    assert "media-mcp-quark-auth login" in str(exc.value)
    assert fake.requests == []


async def test_expired_access_token_is_rotated_once_and_persisted(store):
    fake = FakeQuark()
    fake.expire_access()  # the server no longer accepts ACCESS (expiry not yet visible locally)
    fake.valid_access = {"ci-secret-access-r1"}
    c = client(fake, store)
    assert await c.share_token(ShareRef("abc123")) == "st-ci-0001"
    assert fake.rotations == 1
    saved = store.load()
    assert saved.access_token == "ci-secret-access-r1" and saved.refresh_token == "ci-secret-refresh-r1"
    assert saved.device_id == DEVICE  # the rotate answer has no device_id: kept
    # later calls use the new token without rotating again
    await c.account()
    assert fake.rotations == 1
    assert fake.calls("/open/v1/user/info")[0].url.params["access_token"] == "ci-secret-access-r1"


async def test_access_token_about_to_expire_is_rotated_before_the_call(tmp_path):
    store = write_tokens(tmp_path, access_expires_at=1)  # long expired locally
    fake = FakeQuark()
    fake.valid_access = set()
    await client(fake, store).account()
    assert fake.rotations == 1
    assert [r.url.path for r in fake.requests] == ["/agent/v1/oauth/access_token/rotate", "/open/v1/user/info"]


async def test_revoked_authorization_asks_owner_to_authorize_again(store):
    fake = FakeQuark()
    fake.revoke()  # revoked in the Quark App: access and refresh tokens refused
    fake.echo_token = True  # even if Quark echoed the token back, it must not reach the message
    with pytest.raises(QuarkLoginError) as exc:
        await client(fake, store).share_token(ShareRef("abc123"))
    text = str(exc.value)
    assert "请 Owner 重新授权夸克" in text and "no automatic re-login" in text and "token refresh refused" in text
    assert_no_secret(text)
    # one call, one refresh attempt, no retry loop and no login attempt
    assert [r.url.path for r in fake.requests] == [PAN_SHARE_DETAIL, "/agent/v1/oauth/access_token/rotate"]
    assert store.load().access_token == ACCESS  # nothing overwritten


async def test_token_refused_again_after_rotation_is_not_retried(store):
    fake = FakeQuark()
    fake.expire_access()

    def never_accepted(request):
        resp = fake.answer(request)
        if request.url.path.startswith("/agent/"):
            fake.valid_access = set()  # the new token is refused too
        return resp

    t = httpx.MockTransport(never_accepted)
    c = QuarkClient(QuarkOpenAuth(store, transport=t), transport=t)
    with pytest.raises(QuarkLoginError, match="after refresh"):
        await c.account()
    assert fake.rotations == 1 and len(fake.calls("/open/v1/user/info")) == 2


async def test_expired_refresh_token_needs_no_request(tmp_path):
    store = write_tokens(tmp_path, access_expires_at=1, refresh_expires_at=2)
    fake = FakeQuark()
    with pytest.raises(QuarkLoginError, match="refresh token expired"):
        await client(fake, store).account()
    assert fake.requests == []


@pytest.mark.parametrize("content", ["", "{not json", "[]", '{"access_token": ""}', '{"access_token": "a b"}'])
async def test_unusable_token_file_is_a_login_error(tmp_path, content):
    store = write_tokens(tmp_path)
    with open(store.path, "w") as f:
        f.write(content)
    fake = FakeQuark()
    with pytest.raises(QuarkLoginError, match="请 Owner 重新授权夸克"):
        await client(fake, store).account()
    assert fake.requests == []


async def test_account_and_capacity(store):
    fake = FakeQuark()
    c = client(fake, store)
    assert await c.account() == {"logged_in": True}  # no nickname / personal data
    assert await c.capacity() == {"total_bytes": 1000, "used_bytes": 400, "free_bytes": 600}


async def test_no_token_in_debug_logs(store, caplog):
    caplog.set_level(logging.DEBUG)
    fake = FakeQuark()
    fake.expire_access()
    fake.valid_access = {"ci-secret-access-r1"}
    c = client(fake, store)
    await c.share_walk(ShareRef("abc123"), await c.share_token(ShareRef("abc123")))
    assert fake.rotations == 1
    assert_no_secret(caplog.text)


# ---- error classification ----


async def test_share_errors(store):
    fake = FakeQuark()
    c = client(fake, store)
    with pytest.raises(QuarkShareError, match="share link unusable"):
        await c.share_token(ShareRef("gone99"))
    fake.passcode = "pw12"
    with pytest.raises(QuarkShareError, match="wrong passcode"):
        await c.share_token(ShareRef("abc123", "nope"))
    assert await c.share_token(ShareRef("abc123", "pw12")) == "st-ci-0001"


@pytest.mark.parametrize(
    "response",
    [
        err(32003, "capacity limit[{0}]"),
        err(41000, "转存文件大小超出会员限制"),
        err(41000, "网盘容量不足"),
    ],
)
async def test_quota_errors_on_save(store, response):
    fake = FakeQuark()
    fake.save_error = response
    c = client(fake, store)
    ref = ShareRef("abc123")
    stoken = await c.share_token(ref)
    entries = (await c.share_walk(ref, stoken))["entries"]
    with pytest.raises(QuarkQuotaError, match="capacity / membership"):
        await c.save(ref, stoken, entries, "d-1")


async def test_unknown_error_says_api_may_have_changed(store):
    fake = FakeQuark()
    fake.token_error = err(99999, "something new")
    with pytest.raises(BackendError, match="may have changed") as exc:
        await client(fake, store).share_token(ShareRef("abc123"))
    assert not isinstance(exc.value, (QuarkLoginError, QuarkQuotaError, QuarkUnavailableError))


@pytest.mark.parametrize(
    "response,match",
    [
        (httpx.Response(200, text="<html>login</html>"), "non-JSON"),
        (httpx.Response(302, headers={"Location": "https://pan.quark.cn/login"}), "HTTP other"),
        (httpx.Response(502, text="bad gateway"), "HTTP 502"),
        (httpx.Response(200, json={"code": 0, "data": {}}), "without the API envelope"),
        (err(10001, "sign error"), "signature"),
    ],
)
async def test_api_unavailable(store, response, match):
    fake = FakeQuark()
    fake.token_error = response
    with pytest.raises(QuarkUnavailableError, match=match) as exc:
        await client(fake, store).share_token(ShareRef("abc123"))
    assert "Quark API unavailable" in str(exc.value)
    assert not isinstance(exc.value, QuarkLoginError)


async def test_network_error_message_is_generic(store):
    def boom(request):
        raise httpx.ConnectError(f"cannot connect to {request.url}")  # the URL carries the access token

    t = httpx.MockTransport(boom)
    c = QuarkClient(QuarkOpenAuth(store, transport=t), transport=t)
    with pytest.raises(QuarkUnavailableError) as exc:
        await c.share_token(ShareRef("abc123"))
    assert str(exc.value) == "Quark API unavailable: share token request failed (ConnectError)"
    assert exc.value.__cause__ is None and exc.value.__suppress_context__


async def test_server_message_echoing_token_is_never_copied(store):
    fake = FakeQuark()
    fake.token_error = err(1, f"bad request with access_token={ACCESS} see https://x.example/?t=1")
    with pytest.raises(BackendError) as exc:
        await client(fake, store).share_token(ShareRef("abc123"))
    assert_no_secret(str(exc.value))
    assert "https://" not in str(exc.value) and "errno other" in str(exc.value)


# ---- drive side ----


async def test_save_flow(store):
    fake = FakeQuark()
    c = client(fake, store)
    ref = ShareRef("abc123")
    fid = await c.mkdir("/media-mcp/job-1")
    assert fake.dirs == {"/media-mcp": hexfid(1), "/media-mcp/job-1": hexfid(2)} and fid == hexfid(2)
    assert await c.mkdir("/media-mcp/job-1") == fid  # the API reuses an existing folder (see quark_transfer)
    stoken = await c.share_token(ref)
    entries = await c.share_list(ref, stoken)
    assert [e["dir"] for e in entries] == [True, False]  # the pan host's `dir` flag
    assert await c.save(ref, stoken, entries, fid, pdir_fid="0") == ["task-1"]
    save = fake.saves[0]
    assert save == {"pwd_id": "abc123", "stoken": "st-ci-0001", "to_pdir_fid": fid,
                    "fid_list": ["f-dir", "f-a"], "fid_token_list": ["t-dir", "t-a"]}
    assert fake.task_polls == 2  # polled until status 2


async def test_save_calls_back_after_each_batch_task(store, monkeypatch):
    """M-994 review R4: after_batch runs once a batch's save task finished, before the next batch is sent."""
    import media_mcp.quark
    monkeypatch.setattr(media_mcp.quark, "SAVE_BATCH", 1)
    fake = FakeQuark()
    c = client(fake, store)
    ref = ShareRef("abc123")
    fid = await c.mkdir("/media-mcp/job-1")
    stoken = await c.share_token(ref)
    entries = await c.share_list(ref, stoken)
    seen = []

    async def after_batch(batch, saved, task_id):
        seen.append(([e["fid"] for e in batch], len(fake.saves), fake.task_polls, saved))
        assert task_id == f"task-{len(fake.saves)}"

    assert await c.save(ref, stoken, entries, fid, after_batch=after_batch) == ["task-1", "task-2"]
    # batch 1 seen after its task was done (2 polls) and before batch 2 was sent, with the fids the task named
    assert seen == [(["f-dir"], 1, 2, fake.save_tops["task-1"]), (["f-a"], 2, 4, fake.save_tops["task-2"])]
    assert all(len(s[3]) == 1 and len(s[3][0]) == 32 for s in seen)


@pytest.mark.parametrize("tops", [None, [], ["~enc|x"], "abc", [hexfid(1), hexfid(1)]])
async def test_save_task_that_does_not_name_each_saved_file_gives_none(store, tops):
    """Review R5: only exactly one distinct plain fid per saved entry counts as the task naming its files."""
    from media_mcp.quark import _saved_fids
    assert _saved_fids({"status": 2, "save_as": {"save_as_top_fids": tops}}, 2) is None
    assert _saved_fids({"status": 2}, 1) is None
    assert _saved_fids({"save_as": {"save_as_top_fids": [hexfid(1), hexfid(2)]}}, 2) == [hexfid(1), hexfid(2)]


async def test_file_info_reports_a_files_place_and_times(store):
    fake = FakeQuark()
    c = client(fake, store)
    await c.mkdir("/media-mcp/job-1")
    f = fake.put_file("/media-mcp/job-1/a.mkv", 100)
    info = await c.file_info(f)
    assert info["path"] == "/media-mcp/job-1/a.mkv" and info["is_dir"] is False and info["size"] == 100
    assert info["created_at"] == fake.created["/media-mcp/job-1/a.mkv"]


# ---- drive delete (M-994) ----


async def test_delete_by_plain_fid_and_its_task(store):
    fake = FakeQuark()
    c = client(fake, store)
    fid = await c.mkdir("/media-mcp/job-1")
    task_id = await c.submit_delete(fid)
    assert task_id == "del-1"
    assert fake.deletes == [{"action_type": 1, "fid_list": [fid], "exclude_fids": []}]
    assert fake.trash == ["/media-mcp/job-1"] and fake.dirs == {"/media-mcp": hexfid(1)}
    assert await c.wait_delete(task_id) == "done"
    assert [json.loads(r.content)["task_id"] for r in fake.calls("/open/v1/task/query")] == ["del-1"]
    fake.delete_task_status = 1
    assert await client(fake, store, task_timeout=0).wait_delete(task_id) == "running"
    fake.delete_task_status = 3
    assert await c.task_state(task_id) == "failed"
    fake.delete_task_status = 4
    assert await c.task_state(task_id) == "failed"


@pytest.mark.parametrize("status", [5, -1, 99])
async def test_task_status_not_known_to_end_a_task_is_unknown(store, status):
    """Review R3 #3: only 3 / 4 are failures; any other number says nothing certain."""
    fake = FakeQuark()
    fake.delete_task_status = status
    with pytest.raises(BackendError, match="unknown task status"):
        await client(fake, store).task_state("del-1")


async def test_delete_refusal_and_unclear_answers_are_told_apart(store):
    from media_mcp.errors import QuarkRefusedError, QuarkUnavailableError
    fake = FakeQuark()
    c = client(fake, store)
    fid = await c.mkdir("/media-mcp/job-1")
    fake.delete_error = err(41001, "refused")
    with pytest.raises(QuarkRefusedError):
        await c.submit_delete(fid)
    fake.delete_error = ok(None)  # success envelope without data: not a refusal
    with pytest.raises(BackendError) as exc:
        await c.submit_delete(fid)
    assert not isinstance(exc.value, QuarkRefusedError)
    fake.delete_error = httpx.Response(503, text="busy")
    with pytest.raises(QuarkUnavailableError):
        await c.submit_delete(fid)


async def test_delete_accepted_without_a_task_id_is_not_a_refusal(store):
    """Review R2 #3: a success answer without task_id -> None (it may still be carried out), never an error."""
    fake = FakeQuark()
    fake.delete_data = {"finish": False}
    c = client(fake, store)
    assert await c.submit_delete(await c.mkdir("/media-mcp/job-1")) is None


@pytest.mark.parametrize("data", [{"task_title": "删除文件"}, {"status": "2"}, {"status": None}, {"status": True}])
async def test_task_answer_without_a_status_is_unknown_not_failed(store, data):
    """Review R2 #3: no usable status says nothing about the task -> an error (unknown), not "failed"."""
    fake = FakeQuark()
    fake.delete_task_data = data
    c = client(fake, store)
    with pytest.raises(BackendError, match="without a status; its result is unknown"):
        await c.task_state("del-1")
    with pytest.raises(BackendError, match="without a status"):
        await c.wait_delete("del-1")


@pytest.mark.parametrize("fid", ["0", "", "d-1", "~enc|6Z1D", "A" * 32, hexfid(1) + "0", " " + hexfid(1), None])
async def test_drive_calls_refuse_anything_but_a_plain_fid(store, fid):
    fake = FakeQuark()
    c = client(fake, store)
    for call in (c.submit_delete, c.folder_info, c.list_folder):
        with pytest.raises(BackendError, match="refusing to"):
            await call(fid)
    assert fake.requests == []  # refused before any request


async def test_delete_refusal_is_an_error_without_secrets(store):
    fake = FakeQuark()
    fake.delete_error = err(41001, f"file not found {ACCESS}")
    with pytest.raises(BackendError) as exc:
        await client(fake, store).submit_delete(hexfid(9))
    assert_no_secret(str(exc.value))


@pytest.mark.parametrize("key", ["missing", "file_name"])  # production (M-997 / M-998) / Quark's Agent CLI
async def test_folder_info_reports_the_full_path(store, key):
    fake = FakeQuark()
    fake.full_path_key = key
    c = client(fake, store)
    fid = await c.mkdir("/来自：分享/media-mcp/job-1")
    assert await c.folder_info(fid) == {"path": "/来自：分享/media-mcp/job-1", "is_dir": True}
    [req] = fake.calls("/open/v1/file/info")
    assert req.method == "GET" and req.url.params["fid"] == fid and req.url.params["fetch_full_path"] == "1"


async def test_folder_info_reads_the_production_answer_shape(store):
    """M-994 / M-998: production file/info puts each ancestor's name under `missing`; null below the root."""
    fake = FakeQuark()
    c = client(fake, store)
    top = await c.mkdir("/来自：分享")
    fid = await c.mkdir("/来自：分享/media-mcp")
    answers = {}

    def production(path, d):
        answers[path] = d
        return d

    fake.info_override = production
    assert await c.folder_info(fid) == {"path": "/来自：分享/media-mcp", "is_dir": True}
    assert [{k: v for k, v in e.items() if k != "fid"} for e in answers["/来自：分享/media-mcp"]["full_path"]] == [
        {"missing": "来自：分享"}]
    assert await c.folder_info(top) == {"path": "/来自：分享", "is_dir": True}
    assert answers["/来自：分享"]["full_path"] is None
    fake.info_override = lambda path, d: {**d, "full_path": [{"file_name": "来自：分享", "missing": "来自：分享"}]}
    assert (await c.folder_info(fid))["path"] == "/来自：分享/media-mcp"  # both keys, the same name


async def test_folder_info_without_full_path_is_at_the_drive_root(store):
    """As Quark's CLI reads it: no full_path = directly below the drive root (a job folder never is)."""
    fake = FakeQuark()
    c = client(fake, store)
    fid = await c.mkdir("/media-mcp/job-1")
    fake.info_override = lambda path, d: {"filename": "job-1", "file_type": "0"}
    assert await c.folder_info(fid) == {"path": "/job-1", "is_dir": True}


@pytest.mark.parametrize("data", [
    {"full_path": []},  # no filename
    {"filename": "job-1", "full_path": [{"fid": "x"}]},  # an ancestor without a name
    {"filename": "job-1", "full_path": "media-mcp"},
    {"filename": "job-1", "full_path": ""},
    {"filename": "job-1", "full_path": [{"missing": ""}]},
    {"filename": "job-1", "full_path": [{"missing": None}]},
    {"filename": "job-1", "full_path": [{"missing": 3}]},
    {"filename": "job-1", "full_path": [{"missing": "a/b"}]},
    {"filename": "job-1", "full_path": [{"missing": ".."}]},
    {"filename": "job-1", "full_path": [{"file_name": "media-mcp", "missing": "other"}]},  # they disagree
    {"filename": "job-1", "full_path": ["media-mcp"]},
])
async def test_folder_info_without_a_checkable_path_is_an_error(store, data):
    fake = FakeQuark()
    c = client(fake, store)
    fid = await c.mkdir("/media-mcp/job-1")
    fake.info_override = lambda path, d: data
    with pytest.raises(BackendError, match="cannot confirm"):
        await c.folder_info(fid)


async def test_list_folder_pages_through_every_entry(store):
    fake = FakeQuark()
    c = client(fake, store)
    fid = await c.mkdir("/media-mcp/job-1")
    assert await c.list_folder(fid) == []  # empty: Quark sends only last_page
    await c.mkdir("/media-mcp/job-1/Show")
    for n in range(5):
        fake.files[f"/media-mcp/job-1/e{n}.mkv"] = n
    fake.list_page = 2
    entries = await c.list_folder(fid)
    assert sorted((e["name"], e["is_dir"], e["size"]) for e in entries) == [
        ("Show", True, 0), *[(f"e{n}.mkv", False, n) for n in range(5)]]
    bodies = [json.loads(r.content) for r in fake.calls("/open/v1/file/list")][1:]
    assert len(bodies) == 3 and "query_cursor" not in bodies[0]
    assert bodies[1]["query_cursor"] == {"version": "1", "token": "2"} and bodies[0]["parent_fid"] == fid


async def test_list_folder_keeps_what_tells_entries_apart(store):
    """Review R2 #1: Quark's created_at / updated_at / content_hash are kept; a replaced file differs there."""
    fake = FakeQuark()
    c = client(fake, store)
    fid = await c.mkdir("/media-mcp/job-1")
    fake.put_file("/media-mcp/job-1/a.mkv", 100)
    [first] = await c.list_folder(fid)
    assert first["name"] == "a.mkv" and first["size"] == 100 and first["content_hash"] == "h100"
    assert isinstance(first["created_at"], int) and first["updated_at"] == first["created_at"]
    assert "fid" not in first  # encrypted, changes on every call
    assert await c.list_folder(fid) == [first]  # the same entry lists the same
    fake.put_file("/media-mcp/job-1/a.mkv", 100)  # replaced: same name, same size
    [second] = await c.list_folder(fid)
    assert second["created_at"] != first["created_at"]
    fake.no_created_at = True
    assert (await c.list_folder(fid))[0]["created_at"] is None


@pytest.mark.parametrize("meta", [{"created_at": "1766000000000"}, {"updated_at": 1.5}, {"created_at": True}])
async def test_list_folder_with_unusable_times_is_an_error(store, meta):
    fake = FakeQuark()
    c = client(fake, store)
    fid = await c.mkdir("/media-mcp/job-1")
    fake.drive_list_error = ok({"file_list": [{"filename": "a", "file_type": "1", "size": 3, **meta}], "last_page": True})
    with pytest.raises(BackendError, match="created_at / updated_at"):
        await c.list_folder(fid)


@pytest.mark.parametrize("answer", [
    ok({"file_list": []}),  # no last_page
    ok({"file_list": [], "last_page": False}),  # not the last page, but no cursor
    ok({"file_list": [{"file_type": "1", "size": 3}], "last_page": True}),  # entry without a name
    ok({"file_list": [{"filename": "a", "file_type": "1", "size": "3"}], "last_page": True}),
])
async def test_list_folder_that_cannot_be_complete_is_an_error(store, answer):
    fake = FakeQuark()
    c = client(fake, store)
    fid = await c.mkdir("/media-mcp/job-1")
    fake.drive_list_error = answer
    with pytest.raises(BackendError, match="file/list"):
        await c.list_folder(fid)


async def test_save_without_share_fid_token_is_refused(store):
    fake = FakeQuark()
    c = client(fake, store)
    with pytest.raises(BackendError, match="share_fid_token"):
        await c.save(ShareRef("abc123"), "st", [{"fid": "f-a", "share_fid_token": ""}], "d-1")
    assert fake.saves == []


async def test_save_task_timeout(store):
    fake = FakeQuark()
    fake.task_error = ok({"status": 1})
    c = client(fake, store, task_timeout=0)
    with pytest.raises(BackendError, match="did not finish"):
        await c.wait_task("task-x")


async def test_save_task_failure_state(store):
    fake = FakeQuark()
    fake.task_error = ok({"status": 3, "message": "容量不足"})
    with pytest.raises(QuarkQuotaError):
        await client(fake, store).wait_task("task-x")


SHORT = "Ab12Cd34"  # a short, plain-looking value an upstream could echo


@pytest.mark.parametrize(
    "task_body",
    [
        {"status": 0, "errno": 0, "data": {"status": SHORT}},
        {"status": 0, "errno": 0, "data": {"status": 99, "message": f"x {ACCESS}"}},
        {"status": 1, "errno": SHORT, "error_info": "x"},
        {"status": 1, "errno": 12345678, "error_info": f"failed {ACCESS}"},
    ],
)
async def test_only_locally_known_values_are_shown(store, task_body):
    fake = FakeQuark()
    fake.task_error = httpx.Response(200, json=task_body)
    with pytest.raises(BackendError) as exc:
        await client(fake, store).wait_task("task-x")
    text = str(exc.value)
    assert SHORT not in text and "12345678" not in text and "99" not in text
    assert_no_secret(text)
    assert "other" in text


async def test_known_errnos_are_still_shown(store):
    fake = FakeQuark()
    fake.save_error = err(32003, "capacity limit")
    c = client(fake, store)
    ref = ShareRef("abc123")
    stoken = await c.share_token(ref)
    with pytest.raises(QuarkQuotaError, match="errno 32003"):
        await c.save(ref, stoken, (await c.share_walk(ref, stoken))["entries"], "d-1")


async def test_mkdir_without_fid_is_an_error(store):
    fake = FakeQuark()
    fake.dir_error = ok({})
    with pytest.raises(BackendError, match="no fid"):
        await client(fake, store).mkdir("/media-mcp/job-1")


# ---- share listing ----


def paged(pages):
    """MockTransport answering the share listing (pan host) with the given pages: (items, total or None)."""
    fake = FakeQuark()

    def handler(request):
        if request.url.path == PAN_SHARE_LIST:
            fake.requests.append(request)
            page = int(request.url.params["_page"])
            items, total = pages[min(page, len(pages)) - 1]
            extra = {} if total is None else {"metadata": {"_total": total}}
            return pan_ok({"list": items}, **extra)
        return fake.answer(request)

    return handler, fake


def d(fid, name):
    return {"fid": fid, "file_name": name, "file_type": "0"}


def paged_client(store, pages, page_size=None):
    handler, fake = paged(pages)
    t = httpx.MockTransport(handler)
    return QuarkClient(QuarkOpenAuth(store, transport=t), transport=t), fake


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
        # unknown entry shapes
        [([{"fid": "f1", "file_name": "a"}], None)],
        [([{"fid": "f1", "file_type": "0"}], None)],
        [([{"file_name": "a", "file_type": "1"}], None)],
        [({"list": "x"}, None)],
    ],
)
async def test_unreliable_share_listing_is_an_error(store, pages):
    c, _ = paged_client(store, pages)
    with pytest.raises(BackendError):
        await c.share_list(ShareRef("abc123"), "st")


async def test_share_listing_without_total_ends_at_a_short_page(store, monkeypatch):
    import media_mcp.quark as quark

    monkeypatch.setattr(quark, "PAGE_SIZE", 2)
    pages = [([d("f1", "a"), d("f2", "b")], None), ([{"fid": "f3", "filename": "c.mkv", "file_type": 1, "size": 5}], None)]
    c, fake = paged_client(store, pages)
    entries = await c.share_list(ShareRef("abc123"), "st")
    assert [(e["fid"], e["file_name"], e["dir"]) for e in entries] == [("f1", "a", True), ("f2", "b", True), ("f3", "c.mkv", False)]
    assert [r.url.params["_page"] for r in fake.requests] == ["1", "2"]


async def test_share_listing_rejects_repeated_entries_without_total(store, monkeypatch):
    import media_mcp.quark as quark

    monkeypatch.setattr(quark, "PAGE_SIZE", 2)
    c, _ = paged_client(store, [([d("f1", "a"), d("f2", "b")], None), ([d("f2", "b")], None)])
    with pytest.raises(BackendError, match="repeated"):
        await c.share_list(ShareRef("abc123"), "st")


async def test_share_listing_with_total(store):
    fake = FakeQuark()
    fake.share_total = True
    c = client(fake, store)
    ref = ShareRef("abc123")
    walk = await c.share_walk(ref, await c.share_token(ref))
    assert walk["file_count"] == 2


# ---- review R4 ----


@pytest.mark.parametrize("with_body", [True, False])
async def test_http_401_is_a_refused_token_not_an_unavailable_api(store, with_body):
    fake = FakeQuark()
    fake.refused_http, fake.refused_body = 401, with_body
    fake.expire_access()
    c = client(fake, store)
    assert await c.account() == {"logged_in": True}  # rotated once, then accepted
    assert fake.rotations == 1 and store.load().access_token == "ci-secret-access-r1"


async def test_http_401_after_refresh_asks_owner_to_authorize_again(store):
    fake = FakeQuark()
    fake.refused_http = 401
    fake.expire_access()

    def never_accepted(request):
        resp = fake.answer(request)
        if request.url.path.startswith("/agent/"):
            fake.valid_access = set()
        return resp

    t = httpx.MockTransport(never_accepted)
    c = QuarkClient(QuarkOpenAuth(store, transport=t), transport=t)
    with pytest.raises(QuarkLoginError, match="请 Owner 重新授权夸克") as exc:
        await c.account()
    assert "HTTP 401 after refresh" in str(exc.value)
    assert not isinstance(exc.value, QuarkUnavailableError)


async def test_pinned_calls_follow_rotation_but_stop_on_a_new_authorization(tmp_path):
    from media_mcp.quark import AUTH_CHANGED

    store = write_tokens(tmp_path)
    fake = FakeQuark()
    c = client(fake, store)
    async with c.pinned():
        fake.expire_access()
        await c.account()  # a rotation of the same authorization is fine
        assert fake.rotations == 1 and store.load().grant == "ci-grant-1"
        write_tokens(tmp_path, access_token="ci-secret-access-B", grant="ci-grant-2")  # Owner authorized again
        fake.valid_access.add("ci-secret-access-B")
        sent = len(fake.requests)
        with pytest.raises(QuarkLoginError) as exc:
            await c.mkdir("/media-mcp/job-1")
        assert str(exc.value) == AUTH_CHANGED
        assert len(fake.requests) == sent and fake.dirs == {}  # nothing sent with the new authorization
    await c.mkdir("/media-mcp/job-2")  # outside a job the current authorization is used
    assert fake.calls("/open/v1/dir")[-1].url.params["access_token"] == "ci-secret-access-B"


# ---- review R9: an explicit signature refusal wins over the HTTP 401 fallback ----

SIGN_REFUSED_401 = {"status": -1, "errno": 10001, "error_info": "签名验证失败，禁止访问"}


async def test_http_401_with_signature_errno_is_signature_refused_not_a_token_refresh(store):
    fake = FakeQuark()

    def handler(request):
        if request.url.path == "/open/v1/user/info":
            fake.requests.append(request)
            return httpx.Response(401, json=SIGN_REFUSED_401)
        return fake.handler(request)

    t = httpx.MockTransport(handler)
    c = QuarkClient(QuarkOpenAuth(store, transport=t), transport=t)
    with pytest.raises(QuarkUnavailableError, match=r"签名被拒 \(errno 10001, HTTP 401\)") as exc:
        await c.account()
    assert not isinstance(exc.value, QuarkLoginError)
    assert [r.url.path for r in fake.requests] == ["/open/v1/user/info"]  # no refresh, no retry
    assert fake.rotations == 0 and store.load().access_token == ACCESS


async def test_pan_http_401_with_signature_code_is_signature_refused(store):
    fake = FakeQuark()
    fake.token_error = pan_err(10001, "签名验证失败", http=401)
    with pytest.raises(QuarkUnavailableError, match=r"签名被拒 \(errno 10001, HTTP 401\)"):
        await client(fake, store).share_token(ShareRef("abc123"))
    assert [r.url.path for r in fake.requests] == [PAN_SHARE_DETAIL]
    assert fake.rotations == 0


@pytest.mark.parametrize(
    "response",
    [httpx.Response(401, text="Unauthorized"), httpx.Response(401, json={"status": -1, "errno": 11001, "error_info": "x"})],
)
async def test_http_401_without_signature_errno_still_refreshes_the_token(store, response):
    fake = FakeQuark()
    fake.expire_access()

    def handler(request):
        if request.url.path == "/open/v1/user/info" and fake.rotations == 0:
            fake.requests.append(request)
            return response
        return fake.handler(request)

    t = httpx.MockTransport(handler)
    c = QuarkClient(QuarkOpenAuth(store, transport=t), transport=t)
    assert await c.account() == {"logged_in": True}
    assert fake.rotations == 1
