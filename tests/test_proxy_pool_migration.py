"""Offline upgrades, authentication-sensitive deduplication and real hot switching."""

import asyncio
import json
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import config
import httpx
import pytest
import runtime_state
from credential_config import parse_cookie_records, parse_key_records
from proxy_failover import ProxyChain
from proxy_pool import ProxyPool, account_ref
from routes.proxy_api import Binding, EditNode, PoolSettings


@pytest.fixture
def disk(tmp_path, monkeypatch):
    path = tmp_path / "web_state.json"
    monkeypatch.setattr(runtime_state, "STATE_FILE", str(path))
    monkeypatch.setattr(config, "PROXY_URLS", None)
    monkeypatch.setattr(config, "PROXY_URL", None)
    monkeypatch.setattr(config, "ENV_EXPRESS_KEYS", [])
    monkeypatch.setattr(config, "ENV_COOKIE_ACCOUNTS", [])
    return path


def boot(monkeypatch):
    state = runtime_state.AppState()
    monkeypatch.setattr(runtime_state, "app_state", state)
    state.initialize_proxy_pool()
    return state


def test_upgrade_is_atomic_and_preserves_explicit_choices(disk, monkeypatch):
    a, b, c = "http://proxy.invalid:80", "socks5://u:p@b.invalid:1080", "socks5://u:q@b.invalid:1080"
    old = {
        "settings": {"proxy_urls": [a, b, "direct"], "proxy_url": a, "retry_max": 6},
        "proxy_pool": {"id-b": {"uri": b + "#B", "enabled": True, "name": "B", "version": "v"}},
        "proxy_global_refs": ["", "", ""],
        "proxy_bindings": {"key:known": {"mode": "fixed", "node": "id-b"},
                           "cookie:one": {"mode": "global", "node": ""}},
        "express_keys_initialized": True, "cookie_accounts_initialized": True,
        "express_keys": [{"key": "existing", "proxy_ref": "key:known", "proxy": a},
                         {"key": "custom", "proxies": [c, a], "proxy_fallback": True},
                         {"key": "plain"}],
        "cookie_accounts": [{"id": "one", "cookie": "SID=1", "proxy": c},
                            {"id": "two", "cookie": "SID=2", "proxy": "direct"}],
    }
    disk.write_text(json.dumps(old))
    state = runtime_state.AppState()
    monkeypatch.setattr(runtime_state, "app_state", state)
    preview = state.initialize_proxy_pool(preview=True)
    assert preview["added"] == 2 and preview["shared"] == 1
    assert json.loads(disk.read_text()) == state.committed_state == old
    with monkeypatch.context() as m:
        def fail(snapshot):
            raise OSError("disk full")
        m.setattr(state, "_write_snapshot", fail)
        with pytest.raises(runtime_state.StatePersistenceError):
            state.initialize_proxy_pool()
    assert json.loads(disk.read_text()) == state.live_state == state.committed_state == old
    assert state.initialize_proxy_pool() == preview
    backup = next(disk.parent.glob("web_state.json.pre-pool-*"))
    assert json.loads(backup.read_text()) == old and backup.stat().st_mode & 0o077 == 0
    snapshot = state.committed_state
    assert snapshot["settings"] == {"retry_max": 6}
    assert "proxy_global_refs" not in snapshot
    assert all("proxies" not in row and "proxy" not in row and "proxy_fallback" not in row
               for row in snapshot["express_keys"] + snapshot["cookie_accounts"])
    assert "proxy_urls" not in state.get_settings()
    assert "u:p" not in str(ProxyPool(state).snapshot())
    assert snapshot["proxy_order"][1] == "id-b"
    fixed, custom, plain = state.get_express_keys()
    following, direct = state.get_cookie_accounts()
    assert ProxyChain(fixed).candidates == (b + "#B",)
    assert ProxyChain(custom).candidates == (c,)
    assert ProxyChain(plain).candidates == ProxyChain(following).candidates == (a, b + "#B", "direct", c)
    assert ProxyChain(direct).candidates == ("direct",)
    with pytest.raises(ValueError):
        state.update_settings({"proxy_urls": [c]})
    assert boot(monkeypatch).committed_state == snapshot


def test_explicit_empty_and_invalid_inputs_are_not_overwritten(disk, monkeypatch):
    monkeypatch.setattr(config, "PROXY_URL", "http://env.invalid:80")
    monkeypatch.setattr(config, "ENV_EXPRESS_KEYS", [{"key": "removed", "proxy": "http://deleted.invalid:80"}])
    old = {"settings": {"proxy_urls": []}, "express_keys_initialized": True, "express_keys": []}
    disk.write_text(json.dumps(old))
    state = boot(monkeypatch)
    assert not state.get_express_keys() and not state.committed_state["proxy_order"]
    assert ProxyChain().candidates == ("direct",)
    for urls in (["http://broken.invalid:99999"], [f"http://n{i}.invalid:80" for i in range(513)]):
        old["settings"]["proxy_urls"] = urls
        disk.write_text(json.dumps(old))
        with pytest.raises(ValueError):
            boot(monkeypatch)
        assert json.loads(disk.read_text()) == old


@contextmanager
def local_proxy(label, hits, status):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            hits.append(label)
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}"
        finally:
            server.shutdown()
            thread.join(timeout=2)


def test_environment_binding_real_requests_hot_switch_and_restart(disk, monkeypatch):
    hits = []
    with local_proxy("A", hits, 502) as a, local_proxy("B", hits, 200) as b:
        monkeypatch.setattr(config, "PROXY_URLS", json.dumps([a, b]))
        monkeypatch.setattr(config, "ENV_EXPRESS_KEYS", parse_key_records(f"first,{a},second"))
        monkeypatch.setattr(config, "ENV_COOKIE_ACCOUNTS", parse_cookie_records(
            json.dumps([f"SID=foo; SAPISID=bar,{b}", {"cookie": "SID=b", "proxies": [a, b]}])))
        state = boot(monkeypatch)
        pool = ProxyPool(state)
        first, second = state.get_express_keys()
        cookie, multi = state.get_cookie_accounts()
        a_id, b_id = pool.snapshot()["order"]
        assert ProxyChain(cookie).candidates == (b,)
        assert ProxyChain(multi).candidates == (a,)
        assert ProxyChain(second).candidates == (a, b)

        async def get(raw, resolved):
            async with httpx.AsyncClient(proxy=resolved, trust_env=False) as client:
                return await client.get("http://offline.invalid/check")

        def send(chain, expected, status=200):
            hits.clear()
            assert asyncio.run(chain.run(get)).status_code == status
            assert hits == expected

        send(ProxyChain(second), ["A", "B"])
        # 502 auto-disables A and migrates fixed bindings (first, multi) to random(B).
        snap = pool.snapshot()
        node_a = next(n for n in snap["nodes"] if n["id"] == a_id)
        assert not node_a["enabled"] and node_a["auto_disabled"]
        assert node_a["disabled_reason"] == "HTTP 502"
        by_ref = {a["ref"]: a for a in snap["accounts"]}
        assert by_ref[account_ref(first)]["mode"] == "random"
        assert by_ref[account_ref(first)]["node"] == b_id
        assert by_ref[account_ref(multi)]["mode"] == "random"
        assert by_ref[account_ref(multi)]["node"] == b_id
        send(ProxyChain(second), ["B"])
        # Re-enabling A clears auto-disable metadata and lets manual bind test snapshot isolation.
        pool.change("edit", EditNode(revision=pool.snapshot()["revision"], enabled=True), a_id)
        node_a = next(n for n in pool.snapshot()["nodes"] if n["id"] == a_id)
        assert node_a["enabled"] and "auto_disabled" not in node_a
        pool.change("bind", Binding(revision=pool.snapshot()["revision"], refs=[account_ref(first)],
                                    mode="fixed", node=a_id))
        active = ProxyChain(first)
        pool.change("bind", Binding(revision=pool.snapshot()["revision"], refs=[account_ref(first)],
                                    mode="fixed", node=b_id))
        # active still holds A (v2), while first was manually rebound to B (not migrated).
        send(active, ["A"], 502)
        send(ProxyChain(first), ["B"])
        state = boot(monkeypatch)
        pool = ProxyPool(state)
        send(ProxyChain(state.get_express_keys()[0]), ["B"])
        pool.change("edit", EditNode(revision=pool.snapshot()["revision"], enabled=True), a_id)
        pool.change("settings", PoolSettings(revision=pool.snapshot()["revision"], order=[b_id, a_id]))
        send(ProxyChain(second), ["B"])
        pool.change("bind", Binding(revision=pool.snapshot()["revision"], refs=[account_ref(first)],
                                    mode="pool"))
        pool.change("edit", EditNode(revision=pool.snapshot()["revision"], enabled=False), b_id)
        send(ProxyChain(first), ["A"], 502)
        state = boot(monkeypatch)
        assert ProxyPool(state).snapshot()["accounts"][0]["mode"] == "pool"
        assert not state.get_cookie_dispatch_account(cookie["id"])


def test_encrypted_upgrade_protects_both_files(disk, monkeypatch):
    pytest.importorskip("cryptography")
    import state_crypto

    monkeypatch.setenv("STATE_ENCRYPTION_KEY", "test-migration-only")
    old = {"settings": {"proxy_url": "http://username:private-pass@proxy.invalid:80"}}
    disk.write_text(json.dumps(state_crypto.encrypt_state_json(old)))
    state = boot(monkeypatch)
    backup, = disk.parent.glob("web_state.json.pre-pool-*")
    for file, expected in [(backup, old), (disk, state.committed_state)]:
        raw = file.read_text()
        assert "private-pass" not in raw
        assert state_crypto.decrypt_state_json(json.loads(raw)) == expected
    assert boot(monkeypatch).committed_state == state.committed_state


def test_waiting_probe_reads_latest_binding_and_skips_deleted_key(disk, monkeypatch):
    import express_key_probe as probe

    a, b = "http://a.invalid:80", "http://b.invalid:80"
    monkeypatch.setattr(config, "PROXY_URLS", json.dumps([a, b]))
    monkeypatch.setattr(config, "ENV_EXPRESS_KEYS", parse_key_records(f"first,{a},removed,{a}"))
    state = boot(monkeypatch)
    monkeypatch.setattr(probe, "app_state", state)
    pool = ProxyPool(state)
    first, removed = state.get_express_keys()
    observed = []

    async def capture(chain, send):
        observed.append(chain.candidates)
        return httpx.Response(404, text="projects/queued-project/locations/global")

    async def run():
        gate = asyncio.Semaphore(0)
        monkeypatch.setattr(probe, "_probe_semaphore", gate)
        monkeypatch.setattr(ProxyChain, "run", capture)
        tasks = [asyncio.create_task(probe.probe_project_id(r["key"])) for r in [first, removed]]
        await asyncio.sleep(0)
        snap = pool.snapshot()
        pool.change("bind", Binding(revision=snap["revision"], refs=[account_ref(first)],
                                    mode="fixed", node=snap["order"][1]))
        state.set_express_keys([first])
        gate.release()
        switched, deleted = await asyncio.gather(*tasks)
        assert switched[0] == "queued-project" and deleted[0] is None
        assert observed == [(b,)]

    asyncio.run(run())


def test_disabled_pool_blocks_background_traffic(disk, monkeypatch):
    import image_processing
    import model_loader

    monkeypatch.setattr(config, "PROXY_URL", "http://a.invalid:80")
    state = boot(monkeypatch)
    pool = ProxyPool(state)
    snap = pool.snapshot()
    pool.change("edit", EditNode(revision=snap["revision"], enabled=False), snap["order"][0])

    def no_connection(*args, **kwargs):
        pytest.fail("disabled nodes must not fall back to direct")

    monkeypatch.setattr(ProxyChain, "run", no_connection)
    monkeypatch.setattr(ProxyChain, "run_sync", no_connection)
    assert asyncio.run(model_loader.fetch_and_parse_models_config()) is None
    assert image_processing.fetch_remote_media("https://offline.invalid/image.png") is None
