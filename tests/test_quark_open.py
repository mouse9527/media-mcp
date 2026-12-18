"""M-936: the official Agent authorization (login command, token file, rotation). Fake API only."""

import asyncio
import hashlib
import io
import json
import os
import stat

import httpx
import pytest
from quark_fakes import ACCESS, AUTH_CODE, DEVICE, REFRESH, SECRETS, FakeQuark, err, open_auth, quark_client, write_tokens

from media_mcp import quark_open
from media_mcp.errors import QuarkLoginError, QuarkUnavailableError
from media_mcp.quark_open import QuarkOpenAuth, Tokens, TokenStore, authorize, sign, tokens_from_response


def assert_no_secret(text):
    for piece in SECRETS:
        assert piece not in text


def test_sign_matches_the_published_scheme():
    tm = "1700000000000"
    expected = hashlib.sha256(f"GET&/open/v1/user/info&{tm}&key".encode()).hexdigest()
    assert sign("GET", "/open/v1/user/info", tm, "key") == expected


def test_headers_carry_client_id_time_and_signature(tmp_path):
    auth = QuarkOpenAuth(TokenStore(str(tmp_path / "t.json")))
    h = auth.headers("POST", "/open/v1/dir")
    assert h["x-pan-client-id"] == "third_party_agent"
    assert h["x-pan-token"] == sign("POST", "/open/v1/dir", h["x-pan-tm"], quark_open.DEFAULT_SIGN_KEY)


def test_tokens_from_response_variants():
    t = tokens_from_response({"access_token": "a1", "expires_in": 7200}, now_ms=1_000)
    assert t.access_expires_at == 1_000 + 7_200_000 and t.refresh_token == ""
    prev = Tokens("a0", "r0", "dev", 5, 6)
    t = tokens_from_response({"access_token": "a1", "access_token_expired_at": 9}, previous=prev)
    assert (t.refresh_token, t.refresh_expires_at, t.device_id, t.access_expires_at) == ("r0", 6, "dev", 9)
    with pytest.raises(QuarkUnavailableError):
        tokens_from_response({"refresh_token": "r"})


def test_store_writes_0600_in_0700_dir_and_replaces_atomically(tmp_path):
    store = write_tokens(tmp_path)
    assert stat.S_IMODE(os.stat(store.path).st_mode) == 0o600
    assert stat.S_IMODE(os.stat(os.path.dirname(store.path)).st_mode) == 0o700
    store.save(Tokens("ci-secret-access-r9", "ci-secret-refresh-r9", DEVICE))
    assert store.load().access_token == "ci-secret-access-r9"
    assert sorted(os.listdir(os.path.dirname(store.path))) == ["token.json"]  # no temp files left
    assert stat.S_IMODE(os.stat(store.path).st_mode) == 0o600


def test_missing_store_is_not_authorized(tmp_path):
    store = TokenStore(str(tmp_path / "none" / "token.json"))
    assert store.load() is None and not store.exists()
    status = QuarkOpenAuth(store).status()
    assert status["authorized"] is False and "请 Owner 授权夸克一次" in status["error"]


def test_status_shows_expiry_never_tokens(tmp_path):
    store = write_tokens(tmp_path, access_expires_at=1_700_000_000_000, refresh_expires_at=1_702_592_000_000)
    status = QuarkOpenAuth(store).status()
    assert status == {"authorized": True, "access_expires_at": "2023-11-15 06:13 (Asia/Shanghai)",
                      "refresh_expires_at": "2023-12-15 06:13 (Asia/Shanghai)", "can_refresh": True}
    assert_no_secret(json.dumps(status))


async def test_concurrent_expired_calls_rotate_once(tmp_path):
    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.expire_access()
    c = quark_client(store, fake)
    await asyncio.gather(*(c.account() for _ in range(5)))
    assert fake.rotations == 1  # the others reuse the rotated token instead of rotating it away
    assert store.load().access_token == "ci-secret-access-r1"


async def test_two_processes_rotate_once(tmp_path):
    """Two QuarkOpenAuth objects (server + login command) share the file lock and re-read the file."""
    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.expire_access()
    a = quark_client(TokenStore(store.path), fake)
    b = quark_client(TokenStore(store.path), fake)
    await asyncio.gather(a.account(), b.account())
    assert fake.rotations == 1


async def test_token_replaced_on_disk_is_used_without_rotation(tmp_path):
    """The Owner authorized again (new file) while media-mcp ran: no restart, no rotation of the new token."""
    store = write_tokens(tmp_path, access_token="ci-secret-access-old")
    fake = FakeQuark()
    c = quark_client(store, fake)
    write_tokens(tmp_path)  # the new authorization
    await c.account()
    assert fake.rotations == 0
    assert fake.calls("/open/v1/user/info")[0].url.params["access_token"] == ACCESS


async def test_rotate_with_another_token_on_disk_keeps_it(tmp_path):
    store = write_tokens(tmp_path)
    fake = FakeQuark()
    auth = open_auth(store, fake)
    fresh = await auth.rotate("ci-secret-access-stale")  # someone already rotated that one away
    assert fresh.access_token == ACCESS and fake.requests == []


async def test_rotate_answer_without_refresh_keeps_the_old_one(tmp_path):
    store = write_tokens(tmp_path)

    def handler(request):
        return httpx.Response(200, json={"status": 0, "errno": 0, "data": {"access_token": "ci-secret-access-r5",
                                                                           "expires_in": 7200}})

    auth = QuarkOpenAuth(store, transport=httpx.MockTransport(handler))
    fresh = await auth.rotate(ACCESS)
    assert (fresh.access_token, fresh.refresh_token, fresh.device_id) == ("ci-secret-access-r5", REFRESH, DEVICE)
    assert store.load() == fresh


async def test_rotate_unavailable_is_not_a_login_error(tmp_path):
    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.rotate_error = httpx.Response(503, text="maintenance")
    with pytest.raises(QuarkUnavailableError, match="token refresh answered HTTP 503"):
        await open_auth(store, fake).rotate(ACCESS)
    assert store.load().access_token == ACCESS  # nothing overwritten, Owner not asked to re-authorize


# ---- the Owner's one-time authorization ----


async def test_login_flow_prints_url_and_never_tokens(tmp_path):
    store = TokenStore(str(tmp_path / "quark-open" / "token.json"))
    fake = FakeQuark()
    fake.pending_polls = 2
    out = io.StringIO()
    tokens = await authorize(open_auth(store, fake), out=out, poll_interval=0, timeout=5)
    text = out.getvalue()
    assert "https://b.quark.cn/agent-auth?page_code=pc-1" in text and "授权成功" in text
    assert "其他AI助手授权" in text  # where the Owner narrows or revokes the scope
    assert_no_secret(text)
    assert tokens.access_token == ACCESS and store.load() == tokens
    assert fake.aac_polls == 3
    paths = [r.url.path for r in fake.requests]
    assert paths[0] == "/agent/v1/get_authorize_page_url" and paths[-1] == "/agent/v1/oauth/agent_auth_code"
    # the authorization code only travels to Quark, never anywhere else
    assert fake.requests[-1].url.params["agent_auth_code"] == AUTH_CODE


async def test_login_with_code_prompt(tmp_path):
    store = TokenStore(str(tmp_path / "token.json"))
    fake = FakeQuark()
    out = io.StringIO()
    await authorize(open_auth(store, fake), out=out, code_prompt=lambda: AUTH_CODE)
    assert store.load().access_token == ACCESS
    assert [r.url.path for r in fake.requests] == ["/agent/v1/oauth/agent_auth_code"]
    assert_no_secret(out.getvalue())


async def test_login_code_refused(tmp_path):
    store = TokenStore(str(tmp_path / "token.json"))
    fake = FakeQuark()
    with pytest.raises(QuarkLoginError, match="refused"):
        await authorize(open_auth(store, fake), out=io.StringIO(), code_prompt=lambda: "ci-wrong-code")
    assert store.load() is None


async def test_login_times_out(tmp_path):
    store = TokenStore(str(tmp_path / "token.json"))
    fake = FakeQuark()
    fake.pending_polls = 10**6
    with pytest.raises(QuarkLoginError, match="not completed in time"):
        await authorize(open_auth(store, fake), out=io.StringIO(), poll_interval=0, timeout=0)
    assert store.load() is None


async def test_login_page_error(tmp_path):
    store = TokenStore(str(tmp_path / "token.json"))

    def handler(request):
        return err(10002, "client not allowed")

    with pytest.raises(QuarkUnavailableError, match="no authorization page"):
        await authorize(QuarkOpenAuth(store, transport=httpx.MockTransport(handler)), out=io.StringIO())


def test_cli_status_and_login(tmp_path, monkeypatch, capsys):
    token_file = tmp_path / "state" / "quark-open" / "token.json"
    monkeypatch.setenv("QUARK_TOKEN_FILE", str(token_file))
    assert quark_open.main(["status"]) == 0
    assert json.loads(capsys.readouterr().out)["authorized"] is False

    fake = FakeQuark()
    real_init = QuarkOpenAuth.__init__

    def with_fake(self, store, **kw):
        kw["transport"] = httpx.MockTransport(fake.handler)
        real_init(self, store, **kw)

    monkeypatch.setattr(QuarkOpenAuth, "__init__", with_fake)
    monkeypatch.setattr(quark_open.getpass, "getpass", lambda prompt: AUTH_CODE)
    assert quark_open.main(["login", "--code"]) == 0
    captured = capsys.readouterr()
    assert "授权成功" in captured.out
    assert_no_secret(captured.out + captured.err)
    assert quark_open.main(["status"]) == 0
    status = json.loads(capsys.readouterr().out)
    assert status["authorized"] is True and status["can_refresh"] is True
    # a second login with a used code fails cleanly, keeping the stored authorization
    assert quark_open.main(["login", "--code"]) == 1
    assert "失败" in capsys.readouterr().err
    assert TokenStore(str(token_file)).load().access_token == ACCESS


# ---- review R4 ----


def lock_is_free(store):
    import fcntl

    fd = os.open(store.lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except BlockingIOError:
        return False
    finally:
        os.close(fd)


async def wait_until(condition, timeout=5.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not condition():
        assert asyncio.get_running_loop().time() < deadline, "condition not reached"
        await asyncio.sleep(0.01)


@pytest.mark.parametrize("how", ["anyio", "native"])
async def test_cancelled_during_refresh_releases_the_lock_only_after_storing(tmp_path, how):
    """MCP cancels through its anyio cancel scope; Uvicorn shutdown cancels tasks natively (Task.cancel).
    Either way the caller stops waiting at once, and the refresh thread still stores the answer before
    it releases the lock."""
    import threading

    import anyio

    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.expire_access()
    fake.rotate_gate, fake.rotate_started = threading.Event(), threading.Event()
    if how == "anyio":
        scope = anyio.CancelScope()

        async def request():
            with scope:
                await quark_client(store, fake).account()

        task = asyncio.create_task(request())
    else:
        task = asyncio.create_task(quark_client(store, fake).account())
    await wait_until(fake.rotate_started.is_set)  # the refresh token is on the wire
    if how == "anyio":
        scope.cancel()
        await asyncio.wait_for(task, 1)
        assert scope.cancelled_caught
    else:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, 1)
    assert not lock_is_free(store)  # still held by the refresh thread
    assert store.load().access_token == ACCESS  # not stored yet
    fake.rotate_gate.set()
    await wait_until(lambda: lock_is_free(store))
    assert fake.rotations == 1
    assert store.load().access_token == "ci-secret-access-r1"  # stored before the lock was released
    # and the next call works with the stored pair, without another rotation
    fake.rotate_gate = None
    await quark_client(TokenStore(store.path), fake).account()
    assert fake.rotations == 1


async def test_cancelled_while_waiting_for_the_lock_never_takes_it_later(tmp_path):
    import fcntl

    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.expire_access()
    held = os.open(store.lock_path, os.O_RDWR | os.O_CREAT, 0o600)
    fcntl.flock(held, fcntl.LOCK_EX)  # another process (the login command) holds the lock
    task = asyncio.create_task(quark_client(store, fake).account())
    await asyncio.sleep(0.2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    os.close(held)  # the other process is done
    await asyncio.sleep(0.2)  # a leftover worker thread would grab the lock now
    assert lock_is_free(store)
    assert fake.rotations == 0


async def test_refresh_answered_with_http_401_asks_for_a_new_authorization(tmp_path):
    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.rotate_error = httpx.Response(401, text="Unauthorized")
    with pytest.raises(QuarkLoginError, match="请 Owner 重新授权夸克") as exc:
        await open_auth(store, fake).rotate(ACCESS)
    assert "HTTP 401" in str(exc.value)
    assert lock_is_free(store)


async def test_each_login_is_a_new_authorization_kept_through_rotation(tmp_path):
    store = TokenStore(str(tmp_path / "token.json"))
    fake = FakeQuark()
    first = await authorize(open_auth(store, fake), out=io.StringIO(), code_prompt=lambda: AUTH_CODE)
    assert len(first.grant) == 32
    fake.expire_access()
    await quark_client(store, fake).account()
    assert store.load().grant == first.grant  # rotation keeps the authorization id
    fake.code_used = False
    second = await authorize(open_auth(store, fake), out=io.StringIO(), code_prompt=lambda: AUTH_CODE)
    assert second.grant != first.grant
    assert "grant" not in QuarkOpenAuth(store).status()


def test_owner_command_names_the_cluster():
    assert "--context kubernetes-admin@kubernetes" in quark_open.AUTH_COMMAND
    assert quark_open.AUTH_COMMAND.startswith("ssh -t root@master ")
    assert quark_open.AUTH_COMMAND in quark_open.NOT_AUTHORIZED and quark_open.AUTH_COMMAND in quark_open.REAUTHORIZE


# ---- review R5 ----


async def test_stalled_token_storage_does_not_block_the_event_loop(tmp_path, monkeypatch):
    """The state volume is an NFS `hard` mount: a NAS stall while the refreshed tokens are written must
    stall only that request, not the event loop (/healthz, unrelated MCP requests, quark_status)."""
    import threading
    import time

    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.expire_access()
    entered, go = threading.Event(), threading.Event()
    real_save = TokenStore.save

    def stalled_save(self, tokens):
        entered.set()
        go.wait(3)  # the NAS does not answer
        real_save(self, tokens)

    monkeypatch.setattr(TokenStore, "save", stalled_save)
    started = time.monotonic()
    task = asyncio.create_task(quark_client(store, fake).account())
    while not entered.is_set():
        await asyncio.sleep(0.01)
    assert time.monotonic() - started < 2  # the loop kept running while the write hangs
    status = await quark_client(store, fake).auth_status()  # quark_status reads the file in a thread too
    assert status["authorized"] is True
    await asyncio.sleep(0.05)
    assert not task.done()  # still stuck in the write
    go.set()
    await asyncio.wait_for(task, 5)
    assert store.load().access_token == "ci-secret-access-r1" and lock_is_free(store)


# ---- review R6 ----


async def test_native_cancel_with_concurrent_reauthorization_keeps_the_new_authorization(tmp_path, monkeypatch):
    """Quark answered the refresh, the write has not finished, the caller is cancelled natively, and the
    Owner authorizes again at that moment: the login waits for the lock, so the refresh result never
    overwrites the new authorization."""
    import threading

    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.expire_access()
    entered, go = threading.Event(), threading.Event()
    real_save = TokenStore.save

    def slow_refresh_save(self, tokens):
        if tokens.access_token.startswith("ci-secret-access-r"):  # the refresh result, not the login
            entered.set()
            assert go.wait(10)
        real_save(self, tokens)

    monkeypatch.setattr(TokenStore, "save", slow_refresh_save)
    task = asyncio.create_task(quark_client(store, fake).account())
    await wait_until(entered.is_set)
    task.cancel()  # native cancellation, as at Uvicorn shutdown
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(task, 1)
    assert not lock_is_free(store)  # the refresh thread still holds the lock while it writes
    login = asyncio.create_task(authorize(open_auth(TokenStore(store.path), fake), out=io.StringIO(),
                                          code_prompt=lambda: AUTH_CODE))
    await asyncio.sleep(0.2)
    assert not login.done()  # the Owner's login waits for the lock
    go.set()
    new = await asyncio.wait_for(login, 5)
    final = store.load()
    assert final == new and final.access_token == ACCESS and final.grant != "ci-grant-1"
    assert fake.rotations == 1 and lock_is_free(store)


def test_shutdown_cancellation_still_stores_the_refresh(tmp_path):
    """`asyncio.run` cancels every remaining task on exit (Uvicorn shutdown). The refresh thread is not a
    task: it finishes, stores the answer, then releases the lock."""
    import threading

    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.expire_access()
    fake.rotate_gate, fake.rotate_started = threading.Event(), threading.Event()

    async def server():
        asyncio.get_running_loop().create_task(quark_client(store, fake).account())
        while not fake.rotate_started.is_set():
            await asyncio.sleep(0.01)
        # return with the request still running: asyncio.run cancels it

    asyncio.run(server())
    assert store.load().access_token == ACCESS and not lock_is_free(store)
    fake.rotate_gate.set()
    refresh = [t for t in threading.enumerate() if t.name == "quark-token-refresh"]
    assert refresh and not refresh[0].daemon  # the interpreter waits for it at exit
    refresh[0].join(5)
    assert store.load().access_token == "ci-secret-access-r1" and lock_is_free(store)


# ---- review R7 ----


def failing_thread_start(monkeypatch, names, times):
    """Thread.start raises "can't start new thread" for threads with these names, `times` times."""
    import threading

    real_start = threading.Thread.start
    failures = {"left": times, "seen": 0}

    def start(self):
        if self.name in names and failures["left"] > 0:
            failures["left"] -= 1
            failures["seen"] += 1
            raise RuntimeError("can't start new thread")
        return real_start(self)

    monkeypatch.setattr(threading.Thread, "start", start)
    return failures


async def test_refresh_thread_that_cannot_start_releases_the_lock(tmp_path, monkeypatch):
    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.expire_access()
    failures = failing_thread_start(monkeypatch, {"quark-token-refresh"}, 1)
    with pytest.raises(QuarkUnavailableError, match="token refresh could not start"):
        await quark_client(store, fake).account()
    assert failures["seen"] == 1 and fake.rotations == 0
    assert lock_is_free(store)
    assert store.load().access_token == ACCESS  # nothing changed, nothing spent
    # resources are back: the next refresh and the Owner's login both get the lock
    await quark_client(store, fake).account()
    assert fake.rotations == 1 and store.load().access_token == "ci-secret-access-r1"
    fake.code_used = False
    tokens = await asyncio.wait_for(
        authorize(open_auth(store, fake), out=io.StringIO(), code_prompt=lambda: AUTH_CODE), 5)
    assert store.load() == tokens and lock_is_free(store)


async def test_lock_release_retries_until_a_thread_can_start(tmp_path, monkeypatch):
    """No thread at all for a while (not even to close the lock): the close is retried from a loop timer,
    never on the event loop itself, and the lock is free once a thread can start again."""
    store = write_tokens(tmp_path)
    lock = quark_open.LockFile(store)
    assert lock.try_lock() and not lock_is_free(store)
    monkeypatch.setattr(quark_open, "LOCK_RETRY", 0.01)
    failures = failing_thread_start(monkeypatch, {"quark-token-unlock"}, 3)
    quark_open.close_in_background(lock)
    assert not lock_is_free(store)  # nothing closed synchronously on the loop
    await wait_until(lambda: lock.closed)
    assert failures["seen"] == 3 and lock_is_free(store)


async def test_refresh_answered_http_401_with_signature_errno_is_signature_refused(tmp_path):
    """Review R9: a new authorization cannot fix a signature; the Owner is not asked to re-authorize."""
    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.rotate_error = httpx.Response(401, json={"status": -1, "errno": 10001, "error_info": "签名验证失败"})
    with pytest.raises(QuarkUnavailableError, match=r"token refresh 签名被拒 \(errno 10001, HTTP 401\)") as exc:
        await open_auth(store, fake).rotate(ACCESS)
    assert not isinstance(exc.value, QuarkLoginError) and "重新授权" not in str(exc.value)
    assert store.load().access_token == ACCESS
    assert lock_is_free(store)


async def test_expired_call_whose_refresh_is_signature_refused_stops_there(tmp_path):
    store = write_tokens(tmp_path)
    fake = FakeQuark()
    fake.expire_access()
    fake.rotate_error = httpx.Response(401, json={"status": -1, "errno": 10001, "error_info": "签名验证失败"})
    with pytest.raises(QuarkUnavailableError, match="签名被拒"):
        await quark_client(store, fake).account()
    assert [r.url.path for r in fake.requests] == ["/open/v1/user/info", "/agent/v1/oauth/access_token/rotate"]
    assert fake.rotations == 0
