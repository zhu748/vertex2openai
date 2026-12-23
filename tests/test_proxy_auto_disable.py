"""Offline tests for runtime proxy auto-disable and binding fallback transitions."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from types import SimpleNamespace

import httpx
import pytest

import proxy_failover
import runtime_state
from first_reply import FirstReplyTimeout
from impersonate import open_upstream_client
from proxy_failover import FailoverSDKClient, ProxyChain, classify_proxy_failure
from proxy_pool import ProxyPool, account_ref
from proxy_resolver import ProxyResolveError
from response_validation import AntiTruncationError, IncompleteResponseError, ToolStreamError
from routes.proxy_api import Binding, EditNode, PoolSettings
from upstreams import cookie_transport


@pytest.fixture
def env(tmp_path, monkeypatch):
    monkeypatch.setattr(runtime_state, "STATE_FILE", str(tmp_path / "web_state.json"))
    state = runtime_state.AppState()
    state.initialize_proxy_pool()
    monkeypatch.setattr(runtime_state, "app_state", state)
    state.set_express_keys(
        [{"key": f"k-{i}", "project_id": "proj"} for i in range(4)]
    )
    state.set_cookie_accounts(
        [{"id": f"c-{i}", "cookie": f"SAPISID=t-{i}; SID=s", "project_id": "proj"} for i in range(2)]
    )
    pool = ProxyPool(state)
    return state, pool


def _add_nodes(pool, uris):
    from routes.proxy_api import AddNodes

    snap = pool.snapshot()
    return pool.change("add", AddNodes(revision=snap["revision"], text="\n".join(uris)))


def _bind(pool, refs, mode, node=""):
    snap = pool.snapshot()
    return pool.change("bind", Binding(revision=snap["revision"], refs=refs, mode=mode, node=node))


def _binding_of(state, row):
    return state.committed_state.get("proxy_bindings", {}).get(account_ref(row))


def _node_of(pool, node_id):
    return next(n for n in pool.snapshot()["nodes"] if n["id"] == node_id)


def test_fixed_to_random_to_pool_chained_in_single_request(env, monkeypatch):
    state, pool = env
    snap = _add_nodes(pool, ["http://a.invalid:80", "http://b.invalid:80", "http://c.invalid:80"])
    a_id, b_id, c_id = snap["order"]
    rec = state.get_express_keys()[0]
    _bind(pool, [account_ref(rec)], "fixed", a_id)
    # Deterministic random selection picks B when A is disabled.
    monkeypatch.setattr("proxy_pool.secrets.choice", lambda choices: choices[0])

    hits = []

    async def op(raw, resolved):
        hits.append(raw)
        if raw.startswith("http://a.invalid"):
            raise httpx.ConnectError("refused")
        if raw.startswith("http://b.invalid"):
            return httpx.Response(502)
        return httpx.Response(200)

    resp = asyncio.run(ProxyChain(rec).run(op))
    assert resp.status_code == 200
    assert hits == ["http://a.invalid:80", "http://b.invalid:80", "http://c.invalid:80"]
    assert not _node_of(pool, a_id)["enabled"] and _node_of(pool, a_id)["auto_disabled"]
    assert _node_of(pool, a_id)["disabled_reason"] == "ConnectError"
    assert not _node_of(pool, b_id)["enabled"] and _node_of(pool, b_id)["auto_disabled"]
    assert _node_of(pool, b_id)["disabled_reason"] == "HTTP 502"
    assert _node_of(pool, c_id)["enabled"]
    # fixed(A) -> random(B) -> pool
    assert _binding_of(state, rec) is None
    assert ProxyChain(rec).candidates == ("http://c.invalid:80",)
    state.reload()
    assert not _node_of(pool, a_id)["enabled"] and not _node_of(pool, b_id)["enabled"]
    assert _binding_of(state, rec) is None


def test_fixed_failure_switches_to_random_and_persists(env, monkeypatch):
    state, pool = env
    snap = _add_nodes(pool, ["http://a.invalid:80", "http://b.invalid:80", "http://c.invalid:80"])
    a_id, b_id, c_id = snap["order"]
    rec = state.get_express_keys()[0]
    _bind(pool, [account_ref(rec)], "fixed", a_id)
    monkeypatch.setattr("proxy_pool.secrets.choice", lambda choices: c_id)

    hits = []

    async def op(raw, resolved):
        hits.append(raw)
        if raw.startswith("http://a.invalid"):
            return httpx.Response(407)
        return httpx.Response(200)

    resp = asyncio.run(ProxyChain(rec).run(op))
    assert resp.status_code == 200
    assert hits == ["http://a.invalid:80", "http://c.invalid:80"]
    assert not _node_of(pool, a_id)["enabled"]
    assert _node_of(pool, a_id)["disabled_reason"] == "HTTP 407"
    assert _binding_of(state, rec) == {"mode": "random", "node": c_id}
    assert ProxyChain(rec).candidates == ("http://c.invalid:80",)
    state.reload()
    assert _binding_of(state, rec) == {"mode": "random", "node": c_id}


def test_random_failure_disables_node_and_switches_to_pool(env):
    state, pool = env
    snap = _add_nodes(pool, ["http://a.invalid:80", "http://b.invalid:80", "http://c.invalid:80"])
    a_id, b_id, _ = snap["order"]
    rec = state.get_express_keys()[0]
    _bind(pool, [account_ref(rec)], "fixed", b_id)
    # Manually mark as random bound to B via direct state mutation matching pool schema.
    with state.write_transaction() as commit:
        state.live_state["proxy_bindings"][account_ref(rec)] = {"mode": "random", "node": b_id}
        commit()

    hits = []

    async def op(raw, resolved):
        hits.append(raw)
        if raw.startswith("http://b.invalid"):
            raise httpx.RemoteProtocolError("drop")
        return httpx.Response(200)

    resp = asyncio.run(ProxyChain(rec).run(op))
    assert resp.status_code == 200
    assert hits == ["http://b.invalid:80", "http://a.invalid:80"]
    assert not _node_of(pool, b_id)["enabled"] and _node_of(pool, b_id)["auto_disabled"]
    assert _binding_of(state, rec) is None
    assert ProxyChain(rec).candidates == ("http://a.invalid:80", "http://c.invalid:80")


def test_last_node_failure_never_implicitly_falls_back_to_direct(env):
    state, pool = env
    snap = _add_nodes(pool, ["http://only.invalid:80"])
    only_id = snap["order"][0]
    fixed_rec, rand_rec = state.get_express_keys()[:2]
    _bind(pool, [account_ref(fixed_rec)], "fixed", only_id)
    with state.write_transaction() as commit:
        state.live_state["proxy_bindings"][account_ref(rand_rec)] = {"mode": "random", "node": only_id}
        commit()

    async def fail_conn(raw, resolved):
        raise httpx.ConnectError("dead")

    with pytest.raises(httpx.ConnectError):
        asyncio.run(ProxyChain(fixed_rec).run(fail_conn))
    assert not _node_of(pool, only_id)["enabled"]
    # fixed -> waiting-for-assignment random(node="")
    assert _binding_of(state, fixed_rec) == {"mode": "random", "node": ""}
    # random -> pool (no enabled nodes, so ProxyChain raises rather than direct)
    assert _binding_of(state, rand_rec) is None
    with pytest.raises(ProxyResolveError):
        ProxyChain(fixed_rec)
    with pytest.raises(ProxyResolveError):
        ProxyChain(rand_rec)


def test_explicit_direct_step_is_only_used_after_random_switches_to_pool(env):
    state, pool = env
    snap = _add_nodes(pool, ["http://only.invalid:80"])
    only_id = snap["order"][0]
    pool.change("settings", PoolSettings(revision=snap["revision"], order=[only_id, "direct"]))
    fixed_rec, rand_rec = state.get_express_keys()[:2]
    _bind(pool, [account_ref(fixed_rec)], "fixed", only_id)
    with state.write_transaction() as commit:
        state.live_state["proxy_bindings"][account_ref(rand_rec)] = {"mode": "random", "node": only_id}
        commit()

    hits = []

    async def op(raw, resolved):
        hits.append(raw)
        if raw == "direct":
            return httpx.Response(200)
        raise httpx.ConnectError("dead")

    resp = asyncio.run(ProxyChain(rand_rec).run(op))
    assert resp.status_code == 200 and hits == ["http://only.invalid:80", "direct"]
    assert _binding_of(state, rand_rec) is None
    # Fixed account became paused waiting-for-assignment, NOT direct.
    assert _binding_of(state, fixed_rec) == {"mode": "random", "node": ""}


def test_cascade_and_manual_disable_distinction(env, monkeypatch):
    state, pool = env
    snap = _add_nodes(pool, ["http://a.invalid:80", "http://b.invalid:80"])
    a_id, b_id = snap["order"]
    k0, k1, k2 = state.get_express_keys()[:3]
    _bind(pool, [account_ref(k0), account_ref(k1)], "fixed", a_id)
    with state.write_transaction() as commit:
        state.live_state["proxy_bindings"][account_ref(k2)] = {"mode": "random", "node": a_id}
        commit()

    # Manual disable preserves bindings untouched.
    pool.change("edit", EditNode(revision=pool.snapshot()["revision"], enabled=False), a_id)
    assert _binding_of(state, k0) == {"mode": "fixed", "node": a_id}
    assert _binding_of(state, k2) == {"mode": "random", "node": a_id}
    assert "auto_disabled" not in _node_of(pool, a_id)

    # Re-enable and trigger runtime failure on k0 -> cascades to k0, k1, k2.
    pool.change("edit", EditNode(revision=pool.snapshot()["revision"], enabled=True), a_id)
    monkeypatch.setattr("proxy_pool.secrets.choice", lambda choices: b_id)

    async def op(raw, resolved):
        return httpx.Response(504 if raw.startswith("http://a.invalid") else 200)

    assert asyncio.run(ProxyChain(k0).run(op)).status_code == 200
    assert not _node_of(pool, a_id)["enabled"] and _node_of(pool, a_id)["auto_disabled"]
    assert _binding_of(state, k0) == {"mode": "random", "node": b_id}
    assert _binding_of(state, k1) == {"mode": "random", "node": b_id}
    assert _binding_of(state, k2) is None


def test_stale_failure_does_not_disable_edited_or_manually_disabled_node(env):
    state, pool = env
    snap = _add_nodes(pool, ["http://a.invalid:80", "http://b.invalid:80"])
    a_id, b_id = snap["order"]
    rec = state.get_express_keys()[0]
    _bind(pool, [account_ref(rec)], "fixed", a_id)
    stale_chain = ProxyChain(rec)
    pool.change("edit", EditNode(revision=pool.snapshot()["revision"], text="http://a-new.invalid:80"), a_id)

    async def op(raw, resolved):
        raise httpx.ConnectError("old node died")

    with pytest.raises(httpx.ConnectError):
        asyncio.run(stale_chain.run(op))
    # Edited node remains enabled and binding untouched.
    assert _node_of(pool, a_id)["enabled"]
    assert _binding_of(state, rec) == {"mode": "fixed", "node": a_id}
    assert stale_chain.stale_for(rec) is False


def test_concurrent_failures_on_same_node_disable_once_and_both_fail_over(env):
    state, pool = env
    snap = _add_nodes(pool, ["http://a.invalid:80", "http://b.invalid:80"])
    a_id, b_id = snap["order"]
    k0, k1 = state.get_express_keys()[:2]
    _bind(pool, [account_ref(k0), account_ref(k1)], "fixed", a_id)
    chain0, chain1 = ProxyChain(k0), ProxyChain(k1)

    def run_sync(chain):
        def op(raw, resolved):
            if raw.startswith("http://a.invalid"):
                raise httpx.ConnectError("down")
            return raw

        return chain.run_sync(op)

    with ThreadPoolExecutor(2) as ex:
        results = list(ex.map(run_sync, [chain0, chain1]))
    assert results == ["http://b.invalid:80", "http://b.invalid:80"]
    assert not _node_of(pool, a_id)["enabled"] and _node_of(pool, a_id)["auto_disabled"]
    assert _binding_of(state, k0) == {"mode": "random", "node": b_id}
    assert _binding_of(state, k1) == {"mode": "random", "node": b_id}


def test_non_proxy_errors_and_suppressed_callers_never_disable(env):
    state, pool = env
    snap = _add_nodes(pool, ["http://a.invalid:80", "http://b.invalid:80"])
    a_id, _ = snap["order"]
    rec = state.get_express_keys()[0]
    _bind(pool, [account_ref(rec)], "fixed", a_id)

    for err, status, hint, disable_status in [
        (FirstReplyTimeout("timeout", seconds=1.0), None, None, True),
        (AntiTruncationError("truncated"), None, None, True),
        (ToolStreamError("bad tool"), None, None, True),
        (httpx.PoolTimeout("busy"), None, None, True),
        (httpx.ReadTimeout("slow model"), None, None, True),
        (httpx.WriteTimeout("slow write"), None, None, True),
        (ProxyResolveError("cancelled", retry_new_port=False, node_failure=False), None, None, True),
        (None, 503, None, True),
        (None, 429, None, True),
        (None, 401, None, True),
        (None, 502, "5", True),
        (None, 502, None, False),
    ]:
        failure = classify_proxy_failure(err, status=status, retry_after=hint, disable_on_status=disable_status)
        assert not failure.disable_reason, (err, status, hint, disable_status)

    # HTTP 503 still switches within a multi-candidate chain without disabling A.
    async def op_503(raw, resolved):
        return httpx.Response(503 if raw.startswith("http://a.invalid") else 200)

    pool_rec = state.get_express_keys()[1]
    assert asyncio.run(ProxyChain(pool_rec).run(op_503)).status_code == 200
    assert _node_of(pool, a_id)["enabled"]

    # Suppressed auto_disable=False (image_processing / model_loader) switches without disabling.
    chain = ProxyChain(pool_rec, auto_disable=False)

    def op_fail(raw, resolved):
        if raw.startswith("http://a.invalid"):
            raise httpx.ConnectError("dead mirror")
        return "ok"

    assert chain.run_sync(op_fail) == "ok"
    assert _node_of(pool, a_id)["enabled"]

    # In-band GraphQL 502 inside HTTP 200 does not disable proxy node.
    err_kind, err_obj = cookie_transport._stream_error_event(
        {"code": 502, "message": "upstream graphql error"},
        SimpleNamespace(headers={}),
        has_content=False,
        got_finish=False,
    )
    assert err_kind == "retryable_error" and err_obj.http_status_error is False
    assert not proxy_failover.ProxyChain(rec).advance(
        None, status=err_obj.status_code, disable_on_status=err_obj.http_status_error
    )
    assert _node_of(pool, a_id)["enabled"]

    # Persistence failure logs warning and still fails over in-request.
    with pytest.MonkeyPatch.context() as m:
        m.setattr(state, "_write_snapshot", lambda _: (_ for _ in ()).throw(OSError("disk full")))
        chain_disk = ProxyChain(pool_rec)
        assert chain_disk.run_sync(op_fail) == "ok"
        assert _node_of(pool, a_id)["enabled"]


def test_real_proxy_http_407_disables_and_migrates_via_http_client_and_sdk(env):
    @contextmanager
    def proxy_server(status):
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = b'{"ok":true}'
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
            t = Thread(target=server.serve_forever, daemon=True)
            t.start()
            try:
                yield f"http://127.0.0.1:{server.server_port}"
            finally:
                server.shutdown()
                t.join(timeout=2)

    state, pool = env
    state.update_settings({"cookie_impersonate": "off"})
    with proxy_server(407) as bad_url, proxy_server(200) as good_url:
        snap = _add_nodes(pool, [bad_url, good_url])
        bad_id, good_id = snap["order"]
        cookie_rec = state.get_cookie_accounts()[0]
        _bind(pool, [account_ref(cookie_rec)], "fixed", bad_id)

        async def run_http():
            async with open_upstream_client(
                {"timeout": httpx.Timeout(2), "trust_env": False, "_proxy_chain": ProxyChain(cookie_rec)}
            ) as client:
                return await client.post("http://unused.invalid/test", json={})

        assert asyncio.run(run_http()).status_code == 200
        assert not _node_of(pool, bad_id)["enabled"]
        assert _binding_of(state, cookie_rec) == {"mode": "random", "node": good_id}

        # Re-enable bad node and verify SDK failover also disables and switches fixed->random.
        pool.change("edit", EditNode(revision=pool.snapshot()["revision"], enabled=True), bad_id)
        key_rec = state.get_express_keys()[0]
        _bind(pool, [account_ref(key_rec)], "fixed", bad_id)

        def sdk_factory(raw, resolved):
            async def gen(**kwargs):
                if raw == bad_url:
                    raise httpx.ConnectError("sdk proxy down")
                return "sdk-ok"

            return SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(generate_content=gen)))

        async def run_sdk():
            facade = FailoverSDKClient(ProxyChain(key_rec), sdk_factory)
            return await facade.generate_content()

        assert asyncio.run(run_sdk()) == "sdk-ok"
        assert not _node_of(pool, bad_id)["enabled"]
        assert _binding_of(state, key_rec) == {"mode": "random", "node": good_id}


def test_manual_random_bind_resamples_disabled_node(env, monkeypatch):
    state, pool = env
    snap = _add_nodes(pool, ["http://a.invalid:80", "http://b.invalid:80"])
    a_id, b_id = snap["order"]
    rec = state.get_express_keys()[0]
    ref = account_ref(rec)
    with state.write_transaction() as commit:
        state.live_state["proxy_bindings"] = {ref: {"mode": "random", "node": a_id}}
        commit()
    # Manually disable A; saving random mode must pick an enabled node instead of keeping A.
    pool.change("edit", EditNode(revision=pool.snapshot()["revision"], enabled=False), a_id)
    monkeypatch.setattr("proxy_pool.secrets.choice", lambda choices: choices[0])
    _bind(pool, [ref], "random")
    assert _binding_of(state, rec) == {"mode": "random", "node": b_id}
    # Disabling the only remaining enabled node makes saving random fail explicitly.
    pool.change("edit", EditNode(revision=pool.snapshot()["revision"], enabled=False), b_id)
    with pytest.raises(ValueError, match="没有可分配的启用节点"):
        _bind(pool, [ref], "random")


def test_express_key_proxy_validation_error_has_single_prefix(env, monkeypatch):
    import console_auth
    import main
    from fastapi.testclient import TestClient
    from routes import credentials_api

    state, _ = env
    monkeypatch.setattr(credentials_api, "app_state", state)
    token = console_auth.issue_session()
    client = TestClient(main.app)
    client.cookies.set(console_auth.AUTH_COOKIE, token)
    try:
        resp = client.post(
            "/api/express-keys",
            json={"keys": [{"key": "AIzaTestKey123456", "proxy_fallback": "yes"}]},
        )
        assert resp.status_code == 400
        err = resp.json()["error"]
        assert err.count("第 1 个 Key") == 1
        assert "proxy_fallback" in err
        assert "专属代理格式不合法" not in err
    finally:
        client.close()
        console_auth.revoke_session(token)


def test_paused_cookie_is_neither_advertised_nor_reselected(env, monkeypatch):
    from catalog_availability import CatalogAvailability
    from models import OpenAIRequest
    from upstreams import cookie_proxy

    state, pool = env
    state.set_channel_mode("web_proxy")
    state.set_project_id("legacy")
    monkeypatch.setattr("credential_manager.app_state", state)
    monkeypatch.setattr(cookie_proxy, "app_state", state)
    records = state.get_cookie_accounts()
    a, _ = _add_nodes(pool, ["http://a.invalid:80", "http://b.invalid:80"])["order"]
    _bind(pool, [account_ref(r) for r in records], "fixed", a)
    model = "gemini-3.6-flash"
    request = OpenAIRequest(model=model, messages=[])
    keys = SimpleNamespace(get_total_keys=lambda: 0)

    def toggle(enabled):
        pool.change("edit", EditNode(revision=pool.snapshot()["revision"], enabled=enabled), a)
        return CatalogAvailability.read(state, keys)

    catalog = toggle(False)
    result = cookie_proxy._cookie_credentials(request, None)
    assert result.status_code == 401
    assert not catalog.supports_translated(model)
    assert not catalog.native_methods(model)

    assert toggle(True).supports_translated(model)
    record = cookie_proxy._cookie_credentials(request, None)
    assert record["project_id"] == "proj"
    assert record["id"] in {r["id"] for r in records}
    assert ProxyChain(record).candidates == ("http://a.invalid:80",)


def test_local_502_does_not_move_or_disable_a_node(env):
    state, pool = env
    a, _ = _add_nodes(pool, ["http://a.invalid:80", "http://b.invalid:80"])["order"]
    record = state.get_express_keys()[0]
    _bind(pool, [account_ref(record)], "fixed", a)
    before = pool.snapshot()["revision"]
    calls = []

    async def invalid_content(raw, resolved):
        calls.append(raw)
        raise IncompleteResponseError("invalid SSE")

    with pytest.raises(IncompleteResponseError):
        asyncio.run(ProxyChain(record).run(invalid_content))
    assert calls == ["http://a.invalid:80"]
    state.reload()
    assert pool.snapshot()["revision"] == before
    assert _binding_of(state, record) == {"mode": "fixed", "node": a}


@pytest.mark.parametrize("stream", [False, True])
def test_cancel_during_failure_write_releases_acquired_response(env, monkeypatch, stream):
    from proxy_failover import FailoverHTTPClient

    state, pool = env
    _add_nodes(pool, ["http://a.invalid:80", "http://b.invalid:80"])
    chain = ProxyChain(state.get_express_keys()[0])
    release = Event()
    calls, closed = [], []

    async def run():
        loop = asyncio.get_running_loop()
        started, closing, finish = asyncio.Event(), asyncio.Event(), asyncio.Event()

        def write(*args):
            loop.call_soon_threadsafe(started.set)
            assert release.wait(5)

        monkeypatch.setattr(proxy_failover, "_record_failure_for_target", write)

        async def close():
            closed.append(True)
            closing.set()
            await finish.wait()

        async def get(*args):
            calls.append(True)
            return SimpleNamespace(status_code=502, headers={}, aclose=close)

        @asynccontextmanager
        async def opened():
            try:
                yield await get()
            finally:
                await close()

        async def request():
            if stream:
                client = FailoverHTTPClient(chain, lambda *_: SimpleNamespace(stream=opened))
                async with client.stream():
                    pytest.fail("failed response must not be delivered")
            else:
                await chain.run(get)

        task = asyncio.create_task(request())
        try:
            await asyncio.wait_for(started.wait(), 2)
            task.cancel()
            await asyncio.wait_for(closing.wait(), 2)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
            finish.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 2)
            assert len(calls) == len(closed) == 1
            assert chain.index == 0
        finally:
            release.set()
            finish.set()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())
