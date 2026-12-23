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


def _setup_mixed_modes(client, state, monkeypatch):
    data = add(client, 3)
    n0, n1, n2 = data["order"]
    refs = [a["ref"] for a in data["accounts"][:5]]
    r_fixed, r_rand_active, r_rand_paused, r_pool, r_direct = refs
    change(client, "/api/proxy-bindings", "PATCH", refs=[r_fixed], mode="fixed", node=n0)
    change(client, "/api/proxy-bindings", "PATCH", refs=[r_direct], mode="direct")
    with state.write_transaction() as commit:
        state.live_state["proxy_bindings"][r_rand_active] = {"mode": "random", "node": n0}
        state.live_state["proxy_bindings"][r_rand_paused] = {"mode": "random", "node": ""}
        commit()
    monkeypatch.setattr("proxy_pool.secrets.choice", lambda choices: choices[-1])
    return (n0, n1, n2), {
        "fixed": r_fixed,
        "rand_active": r_rand_active,
        "rand_paused": r_rand_paused,
        "pool": r_pool,
        "direct": r_direct,
    }


def _modes_map(data):
    return {a["ref"]: (a["mode"], a["node"]) for a in data["accounts"]}


@pytest.mark.parametrize("target_mode", ["fixed", "random", "pool", "direct"])
def test_batch_bind_matrix_across_binding_modes(pool, monkeypatch, target_mode):
    client, state = pool
    (n0, _n1, n2), refs = _setup_mixed_modes(client, state, monkeypatch)
    kwargs = {"refs": list(refs.values()), "mode": target_mode}
    if target_mode == "fixed":
        kwargs["node"] = n2
    after = _modes_map(change(client, "/api/proxy-bindings", "PATCH", **kwargs))
    if target_mode == "fixed":
        assert all(after[r] == ("fixed", n2) for r in refs.values())
    elif target_mode == "pool":
        assert all(after[r] == ("pool", "") for r in refs.values())
        assert not any(r in state.committed_state["proxy_bindings"] for r in refs.values())
    elif target_mode == "direct":
        assert all(after[r] == ("direct", "") for r in refs.values())
    else:
        # Existing enabled random pins remain sticky; other modes sample an enabled node.
        assert after[refs["rand_active"]] == ("random", n0)
        for label in ("fixed", "rand_paused", "pool", "direct"):
            assert after[refs[label]] == ("random", n2)


@pytest.mark.parametrize(
    ("path", "method", "payload_fn"),
    [
        ("/api/proxy-bindings", "PATCH", lambda ids, refs: {"refs": [], "mode": "pool"}),
        (
            "/api/proxy-bindings",
            "PATCH",
            lambda ids, refs: {"refs": [refs[0], "missing:ref"], "mode": "direct"},
        ),
        (
            "/api/proxy-bindings",
            "PATCH",
            lambda ids, refs: {"refs": [refs[0]], "mode": "fixed", "node": ids[2]},
        ),
        (
            "/api/proxy-bindings",
            "PATCH",
            lambda ids, refs: {"refs": [refs[0]], "mode": "fixed", "node": "no-such-node"},
        ),
        (
            "/api/proxies",
            "POST",
            lambda ids, refs: {
                "text": "\n".join(f"http://b{i}.invalid:8080" for i in range(201))
            },
        ),
        (
            "/api/proxies",
            "POST",
            lambda ids, refs: {
                "text": "http://a.invalid:8080\nhttp://b.invalid:8080",
                "name": "batch-name",
            },
        ),
        (
            "/api/proxies",
            "POST",
            lambda ids, refs: {
                "text": "http://fresh.invalid:8080\nftp://bad.invalid:21"
            },
        ),
        (
            "/api/proxies",
            "POST",
            lambda ids, refs: {"text": "http://user:test-secret@proxy0.invalid:8888"},
        ),
        ("EDIT", "PATCH", lambda ids, refs: {"name": "   "}),
        (
            "EDIT",
            "PATCH",
            lambda ids, refs: {"text": "http://a.invalid:80\nhttp://b.invalid:80"},
        ),
        (
            "EDIT",
            "PATCH",
            lambda ids, refs: {"text": "http://user:test-secret@proxy1.invalid:8888"},
        ),
    ],
)
def test_batch_validation_errors_do_not_leak_drafts(pool, path, method, payload_fn):
    client, state = pool
    data = add(client, 3)
    ids = data["order"]
    refs = [a["ref"] for a in data["accounts"]]
    change(client, "/api/proxies/" + ids[2], "PATCH", enabled=False)
    baseline = read(client)
    target = "/api/proxies/" + ids[0] if path == "EDIT" else path
    change(client, target, method, status=400, **payload_fn(ids, refs))
    assert read(client) == baseline
    # An unrelated committed write must not flush a rejected draft.
    state.update_settings({"request_timeout_seconds": 321})
    state.reload()
    assert read(client) == baseline


def test_batch_preview_and_apply_matrix_across_binding_modes(pool, monkeypatch):
    client, state = pool
    (n0, n1, n2), refs = _setup_mixed_modes(client, state, monkeypatch)
    # Duplicate refs are deduplicated; only pool and paused random pins are targeted.
    preview = change(
        client,
        "/api/proxies/preview",
        refs=[
            refs["fixed"],
            refs["rand_active"],
            refs["rand_paused"],
            refs["pool"],
            refs["pool"],
            refs["direct"],
        ],
    )
    assert set(preview["plan"]) == {refs["rand_paused"], refs["pool"]}
    assert not preview["empties_pool"]

    # Tampered plans conflict without mutating bindings.
    before = read(client)
    for bad_plan in (
        {refs["pool"]: n2},
        {**preview["plan"], refs["fixed"]: n2},
        {refs["rand_paused"]: n2, refs["pool"]: "missing"},
    ):
        change(
            client,
            "/api/proxies/apply",
            revision=preview["revision"],
            refs=list(refs.values()),
            plan=bad_plan,
            status=409,
        )
        assert read(client) == before

    # Deleting a node fails while any manual fixed binding still pins it.
    change(client, "/api/proxies/preview", delete_id=n0, status=400)
    # Re-pinning the fixed account off n0 lets delete migrate only random pins on n0.
    change(client, "/api/proxy-bindings", "PATCH", refs=[refs["fixed"]], mode="fixed", node=n1)
    delete_preview = change(client, "/api/proxies/preview", delete_id=n0)
    assert set(delete_preview["plan"]) == {refs["rand_active"]}
    after = _modes_map(
        change(
            client,
            "/api/proxies/apply",
            revision=delete_preview["revision"],
            delete_id=n0,
            plan=delete_preview["plan"],
        )
    )
    assert after[refs["fixed"]] == ("fixed", n1)
    assert after[refs["rand_active"]] == ("random", n2)
    assert after[refs["rand_paused"]] == ("random", "")
    assert after[refs["pool"]] == ("pool", "")
    assert after[refs["direct"]] == ("direct", "")


@pytest.mark.parametrize(
    "scenario",
    ["bind_vs_bind", "disable_vs_fix", "delete_vs_fix", "auto_disable_vs_fix"],
)
def test_concurrent_pool_mutations_preserve_invariants(pool, monkeypatch, scenario):
    from threading import Barrier

    client, state = pool
    data = add(client, 2)
    n0, n1 = data["order"]
    rev = data["revision"]
    refs = [a["ref"] for a in data["accounts"][:2]]
    version0 = data["nodes"][0]["version"]
    if scenario == "delete_vs_fix":
        with state.write_transaction() as commit:
            state.live_state["proxy_bindings"][refs[1]] = {"mode": "random", "node": n0}
            commit()
        rev = read(client)["revision"]
    monkeypatch.setattr("proxy_pool.secrets.choice", lambda choices: choices[0])
    gate = Barrier(2)

    def bind_fix():
        gate.wait()
        return client.patch(
            "/api/proxy-bindings",
            json={"revision": rev, "refs": refs, "mode": "fixed", "node": n0},
        ).status_code

    if scenario == "bind_vs_bind":
        def other():
            gate.wait()
            return client.patch(
                "/api/proxy-bindings",
                json={"revision": rev, "refs": refs, "mode": "direct"},
            ).status_code
    elif scenario == "disable_vs_fix":
        def other():
            gate.wait()
            return client.patch(
                "/api/proxies/" + n0,
                json={"revision": rev, "enabled": False},
            ).status_code
    elif scenario == "delete_vs_fix":
        def other():
            gate.wait()
            return client.post(
                "/api/proxies/apply",
                json={"revision": rev, "delete_id": n0, "plan": {refs[1]: n1}},
            ).status_code
    else:
        def other():
            gate.wait()
            return ProxyPool(state).disable_failed(
                n0,
                version0,
                ref=refs[0],
                expected_binding={"mode": "pool", "node": ""},
                reason="connect_timeout",
            )["disabled"]

    with ThreadPoolExecutor(2) as workers:
        f1 = workers.submit(bind_fix)
        f2 = workers.submit(other)
        r1, r2 = f1.result(), f2.result()

    snap = read(client)
    modes = _modes_map(snap)
    if scenario == "auto_disable_vs_fix":
        assert r1 in (200, 409)
        assert r2 is True
        node = next(n for n in snap["nodes"] if n["id"] == n0)
        assert node["enabled"] is False and node["auto_disabled"] is True
        assert all(m != ("fixed", n0) for m in modes.values())
    else:
        assert sorted((r1, r2)) == [200, 409]
        if scenario == "bind_vs_bind":
            assert len({modes[r] for r in refs}) == 1
        elif scenario == "delete_vs_fix":
            if n0 not in snap["order"]:
                assert all(node != n0 for _, node in modes.values())
            else:
                assert all(modes[r] == ("fixed", n0) for r in refs)
        else:
            node = next(n for n in snap["nodes"] if n["id"] == n0)
            if not node["enabled"]:
                assert all(m != ("fixed", n0) for m in modes.values())
            else:
                assert all(modes[r] == ("fixed", n0) for r in refs)
