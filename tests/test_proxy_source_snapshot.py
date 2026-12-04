"""A hot edit cannot reduce a global proxy list to an invented singleton."""
import json

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

import image_processing
from proxy_config import ProxyFormatError
from proxy_failover import ProxyChain
from routes import system_api
import runtime_state


A, B, OLD = (f"http://{name}.invalid:8080" for name in ("first", "second", "old"))


def state_with(tmp_path, monkeypatch, settings):
    disk = tmp_path / "state.json"
    disk.write_text(json.dumps({"settings": settings}))
    monkeypatch.setattr(runtime_state, "STATE_FILE", str(disk))
    state = runtime_state.AppState()
    monkeypatch.setattr(runtime_state, "app_state", state)
    monkeypatch.setattr(runtime_state.app_config, "PROXY_URLS", [OLD])
    return state


def publish_after_first_read(monkeypatch, obj, name, state):
    read = getattr(obj, name)
    published = False

    def read_then_commit(*args, **kwargs):
        nonlocal published
        result = read(*args, **kwargs)
        if not published:
            published = True
            state.update_settings({"proxy_urls": [A, B]})
        return result

    monkeypatch.setattr(obj, name, read_then_commit)


@pytest.mark.parametrize(("stored", "expected"), [
    ({}, [OLD]), ({"proxy_url": B}, [B]), ({"proxy_urls": None, "proxy_url": B}, [B]),
    ({"proxy_urls": [], "proxy_url": B}, []), ({"proxy_urls": [B, OLD]}, [B, OLD]),
])
def test_health_uses_one_committed_proxy_source(tmp_path, monkeypatch, stored, expected):
    state = state_with(tmp_path, monkeypatch, stored)
    monkeypatch.setattr(system_api, "app_state", state)
    monkeypatch.setattr(system_api, "is_authenticated", lambda _: True)
    publish_after_first_read(monkeypatch, state, "get_raw_stored_setting", state)
    app = FastAPI()
    app.include_router(system_api.router)
    with TestClient(app) as client:
        for urls in (expected, [A, B]):
            reply = client.get("/healthz")
            assert reply.status_code == 200
            assert reply.json()["proxy"]["urls"] == urls


def test_unbound_image_keeps_explicit_direct_across_hot_edit(tmp_path, monkeypatch):
    state = state_with(tmp_path, monkeypatch, {"proxy_urls": []})
    publish_after_first_read(monkeypatch, image_processing, "get_effective_proxy_urls", state)
    seen = []

    def image(_url, _timeout, proxy, *, deadline):
        seen.append(proxy)
        return b"fixture", "image/png"

    monkeypatch.setattr(image_processing, "_fetch_remote_image_once", image)
    for _ in range(2):
        assert image_processing.fetch_remote_image("https://images.invalid/item") == (b"fixture", "image/png")
    assert seen == ["", A]


@pytest.mark.parametrize("settings", [{"proxy_urls": "["}, {"proxy_url": "["},
                                      {"proxy_urls": None, "proxy_url": "["}, {}])
@pytest.mark.parametrize(("record", "expected"), [
    ({"proxies": [A, B], "proxy_fallback": False}, (A, B)),
    ({"proxy": "直连"}, ("direct",)), ({"proxies": ["direct"], "proxy": A}, ("direct",)),
    (None, None), ({"proxies": [], "proxy": A, "proxy_fallback": False}, None),
    ({"proxies": [A]}, None), ({"proxies": [A, "direct"]}, None),
])
def test_chain_validates_only_its_selected_sources(tmp_path, monkeypatch, settings, record, expected):
    # Both saved shapes and the environment can supply a global list. Invalid
    # selected globals must still fail before resolution; no inferred direct.
    state_with(tmp_path, monkeypatch, settings)
    monkeypatch.setattr(runtime_state.app_config, "PROXY_URLS", "[")
    if expected is None:
        with pytest.raises(ProxyFormatError):
            ProxyChain(record)
    else:
        assert ProxyChain(record).candidates == expected
