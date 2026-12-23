"""Offline regression checks for sticky proxy routing and atomic management writes."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import console_auth
import credential_manager
import express_key_manager
import main
import pytest
import runtime_state
from fastapi.testclient import TestClient
from proxies.protocols import ProxyResolveError
from proxy_failover import ProxyChain
from proxy_pool import ProxyPool, account_ref
from routes import credentials_api, proxy_api, system_api


@pytest.fixture
def pool(tmp_path, monkeypatch):
    monkeypatch.setattr(runtime_state, "STATE_FILE", str(tmp_path / "web_state.json"))
    state = runtime_state.AppState()
    state.initialize_proxy_pool()
    for mod in (
        runtime_state,
        credential_manager,
        express_key_manager,
        credentials_api,
        proxy_api,
        system_api,
    ):
        monkeypatch.setattr(mod, "app_state", state)
    state.set_express_keys(
        [{"key": f"test-secret-{i}", "project_id": "project"} for i in range(5)]
    )
    state.set_cookie_accounts(
        [
            {
                "id": f"id-{i}",
                "cookie": f"SAPISID=test-{i}; SID=secret",
                "project_id": "project",
            }
            for i in range(5)
        ]
    )
    token = console_auth.issue_session()
    client = TestClient(main.app)
    client.cookies.set(console_auth.AUTH_COOKIE, token)
    try:
        yield client, state
    finally:
        client.close()
        console_auth.revoke_session(token)


def read(client):
    response = client.get("/api/proxies")
    assert response.status_code == 200, response.text
    assert response.headers["cache-control"] == "no-store"
    return response.json()


def change(client, path="/api/proxies", method="POST", status=200, **kwargs):
    kwargs.setdefault("revision", read(client)["revision"])
    response = client.request(method, path, json=kwargs)
    assert response.status_code == status, response.text
    return response.json()


def add(client, count=3):
    return change(
        client,
        text="\n".join(
            f"http://user:test-secret@proxy{i}.invalid:8888#P{i}" for i in range(count)
        ),
    )


def mapping(data):
    return {a["ref"]: a["node"] for a in data["accounts"]}


def assign(client, **kwargs):
    plan = change(client, "/api/proxies/preview", **kwargs)
    return change(
        client,
        "/api/proxies/apply",
        revision=plan["revision"],
        plan=plan["plan"],
        **kwargs,
    )


def test_persist_reload_rotate_reorder_then_delete_only_reassigns_affected(
    pool, monkeypatch
):
    client, state = pool
    data = add(client)
    ids = [n["id"] for n in data["nodes"]]
    counter = iter(ids * 4)
    monkeypatch.setattr("proxy_pool.secrets.choice", lambda choices: next(counter))
    refs = list(mapping(data))
    before = mapping(assign(client, refs=refs))
    assert list(before.values()) == (ids * 4)[:10]
    monkeypatch.setattr(
        "proxy_pool.secrets.choice", lambda _: pytest.fail("unexpected assignment")
    )
    for _ in range(2):
        assert mapping(ProxyPool(runtime_state.AppState()).snapshot()) == before
        state.reload()
    assert state.update_cookie_account_cookie("id-0", "SAPISID=rotated; SID=new")
    state.set_express_keys(list(reversed(state.get_express_keys())))
    state.set_cookie_accounts(list(reversed(state.get_cookie_accounts())))
    change(client, text="socks5://extra.invalid:1080")
    change(client, "/api/proxies/" + ids[0], "PATCH", name="rename")
    change(client, method="PATCH", order=read(client)["order"][::-1])
    change(client, "/api/proxy-bindings", "PATCH", refs=refs, mode="random")
    change(client, "/api/proxies/preview", refs=refs, status=400)
    assert mapping(read(client)) == before
    for row in [*state.get_express_keys(), *state.get_cookie_accounts()]:
        node_id = before[account_ref(row)]
        assert ProxyChain(row).candidates == (
            state.committed_state["proxy_pool"][node_id]["uri"],
        )
    monkeypatch.setattr("proxy_pool.secrets.choice", lambda choices: choices[0])
    after = mapping(assign(client, delete_id=ids[1]))
    for ref, node in before.items():
        assert after[ref] == (ids[0] if node == ids[1] else node)
    assert mapping(ProxyPool(runtime_state.AppState()).snapshot()) == after
    assert len(runtime_state.get_effective_proxy_urls()) == 3


def test_last_node_never_becomes_direct_even_with_global_fallback(pool):
    client, state = pool
    data = add(client, 1)
    key = data["nodes"][0]["id"]
    refs = list(mapping(data))
    change(client, method="PATCH", order=[key, "direct"])
    assign(client, refs=refs)
    for enabled in (False, True):
        result = change(client, "/api/proxies/" + key, "PATCH", enabled=enabled)
        assert set(mapping(result).values()) == {key}
        assert bool(main.app.state.express_key_manager.get_records()) is enabled
        assert (
            bool(credential_manager.credential_manager.get_cookie_record()) is enabled
        )
        if not enabled:
            with pytest.raises(ProxyResolveError):
                ProxyChain(state.get_express_keys()[0])
            assert not state.get_cookie_dispatch_account("id-0")
    data = assign(client, delete_id=key)
    assert all(a["mode"] == "random" and not a["node"] for a in data["accounts"])
    state.reload()
    for row in [*state.get_express_keys(), *state.get_cookie_accounts()]:
        with pytest.raises(ProxyResolveError):
            ProxyChain(row)
    new = add(client, 1)["nodes"][0]["id"]
    assert set(mapping(read(client)).values()) == {""}
    assert set(mapping(assign(client, refs=refs)).values()) == {new}


def test_fixed_and_direct_survive_credential_edits(pool):
    client, state = pool
    data = add(client)
    key = data["nodes"][0]["id"]
    row = state.get_express_keys()[0]
    ref = account_ref(row)
    change(client, "/api/proxy-bindings", "PATCH", refs=[ref], mode="fixed", node=key)
    change(client, "/api/proxies/preview", delete_id=key, status=400)
    change(client, "/api/express-keys", keys=[dict(row, proxy="http://stale.invalid:90")], status=409)
    state.set_express_keys([dict(row, note="changed")])
    assert mapping(read(client))[ref] == key
    changed = dict(state.get_express_keys()[0], key="edited")
    state.set_express_keys([changed])
    assert mapping(read(client))[ref] == key
    for mode, expected in (("direct", ["direct"]), ("pool", runtime_state.get_effective_proxy_urls())):
        change(client, "/api/proxy-bindings", "PATCH", refs=[ref], mode=mode)
        assert runtime_state.get_effective_proxy_uris_for_account(changed) == expected
    state.set_express_keys([])
    assert ref not in state.committed_state["proxy_bindings"]


def test_new_credentials_default_to_pool_and_accept_draft_choices(pool):
    client, state = pool
    key = add(client)["order"][0]
    state.set_express_keys([
        {"key": "new"},
        {"key": "direct", "proxy_choice": "direct"},
        {"key": "legacy", "proxies": ["http://legacy.invalid:90"]},
        {"key": "once", "proxy_choice": "random"},
    ])
    state.set_cookie_accounts([
        {"cookie": "SID=B; SAPISID=A", "proxy_choice": "fixed", "proxy_node": key},
        {"cookie": "SID=C; SAPISID=B"},
    ])
    accounts = read(client)["accounts"]
    assert [a["mode"] for a in accounts] == ["pool", "direct", "fixed", "random", "fixed", "pool"]
    assert accounts[4]["node"] == key
    assert accounts[2]["node"] == read(client)["order"][-1]
    assert accounts[3]["node"]
    assert ProxyChain(state.get_express_keys()[2]).candidates == ("http://legacy.invalid:90",)


def test_preview_conflicts_failed_writes_and_atomic_retry(pool, monkeypatch):
    client, state = pool
    first = add(client)
    refs = list(mapping(first))
    preview = change(client, "/api/proxies/preview", refs=refs)
    assert read(client) == first
    change(
        client, "/api/proxies/apply", refs=refs, plan={refs[0]: "invalid"}, status=409
    )
    assert read(client) == first
    payload = dict(refs=refs, revision=preview["revision"], plan=preview["plan"])
    with monkeypatch.context() as m:

        def fail(_):
            raise OSError("disk full")

        m.setattr(state, "_write_snapshot", fail)
        change(client, "/api/proxies/apply", status=503, **payload)
    assert read(client) == first
    with ThreadPoolExecutor(2) as workers:

        def submit(_):
            return client.post("/api/proxies/apply", json=payload).status_code

        assert sorted(workers.map(submit, range(2))) == [200, 409]
    assert mapping(read(client)) == preview["plan"]
    assert mapping(ProxyPool(runtime_state.AppState()).snapshot()) == preview["plan"]


def test_redaction_auth_and_saved_probe(pool):
    client, state = pool
    # Entering TestClient itself runs the full lifespan and shuts down shared
    # proxy managers and background tasks when this auth check finishes.
    with closing(TestClient(main.app)) as anonymous:
        assert anonymous.get("/api/proxies").status_code == 401
        assert anonymous.post("/api/proxies", json={"revision": ""}).status_code == 401
    data = change(client, text="http://alice:test-secret@127.0.0.1:9999")
    assert (
        "test-secret" not in str(data)
        and "SAPISID" not in str(data)
        and "alice" not in str(data)
    )
    key = data["nodes"][0]["id"]
    ref = data["accounts"][0]["ref"]
    bound = change(
        client, "/api/proxy-bindings", "PATCH", refs=[ref], mode="fixed", node=key
    )
    for payload in ({"node_id": key}, {"ref": ref}):
        result = change(client, "/api/proxy/test", **payload)
        assert result["code"] == "private_address_blocked"
    assert read(client) == bound
    change(client, text="direct", status=400)
    assert read(client) == bound
    assert state.get_express_keys()[0]["key"] == "test-secret-0"


def test_order_edit_enable_delete_and_no_implicit_direct(pool):
    client, state = pool
    first, second = add(client, 2)["order"]
    change(client, text="direct", status=400)
    change(client, text="http://user:test-secret@proxy0.invalid:8888#same", status=400)
    link = change(client, method="PATCH", order=[first, second, "direct"])
    reorder = change(client, method="PATCH", order=[second, first, "direct"])
    assert link["revision"] != reorder["revision"]
    change(client, method="PATCH", order=[first, second], revision=link["revision"], status=409)
    change(client, method="PATCH", order=[first], status=400)
    change(client, "/api/proxies/" + second, "PATCH", text="http://new.invalid:8123")
    assert runtime_state.get_effective_proxy_urls()[0] == "http://new.invalid:8123"
    change(client, "/api/proxies/" + second, "PATCH", enabled=False)
    assert runtime_state.get_effective_proxy_urls()[-1] == "direct"
    assign(client, delete_id=second)
    change(client, method="PATCH", order=[first])
    change(client, "/api/proxies/" + first, "PATCH", enabled=False)
    with pytest.raises(ProxyResolveError):
        ProxyChain()
    assert system_api._healthz_payload()["proxy"]["blocked"]
    assert not main.app.state.express_key_manager.get_records()
    assert not state.get_cookie_dispatch_account("id-0")


def test_saved_proxy_probe_hits_only_bound_server_and_never_sends_google_credentials(
    pool, monkeypatch
):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread

    captured = []

    class Proxy(BaseHTTPRequestHandler):
        status = 403

        def do_GET(self):
            captured.append((self.path, self.headers))
            self.send_response(self.status)
            self.send_header("Content-Length", "0")
            self.end_headers()

    client, state = pool
    with ThreadingHTTPServer(("127.0.0.1", 0), Proxy) as server:
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            monkeypatch.setattr(
                system_api, "PROXY_TEST_TARGET", "http://fixture.invalid/check"
            )
            state.update_settings(
                {"proxy_test_allow_private": True}
            )
            data = change(client, text=f"http://127.0.0.1:{server.server_port}")
            ref = data["accounts"][0]["ref"]
            before = assign(client, refs=[ref])
            for status, ok in [(403, True), (407, False), (502, False)]:
                Proxy.status = status
                result = change(client, "/api/proxy/test", ref=ref)
                assert result["status_code"] == status and result["ok"] is ok
                assert result["via_proxy"] and result["latency_ms"] >= 0
                assert read(client) == before
            assert len(captured) == 3
            for target, headers in captured:
                assert target == "http://fixture.invalid/check"
                assert not any(
                    headers.get(name)
                    for name in ("Cookie", "Authorization", "x-goog-api-key")
                )
        finally:
            server.shutdown()
            worker.join(timeout=2)
