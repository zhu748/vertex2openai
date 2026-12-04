"""Catalog state may reflect either committed setup, but not a combination that never existed."""

import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from catalog_availability import CatalogAvailability
from routes import gemini_native, models_api
import runtime_state
import translated_catalog


MODEL = "gemini-fixture"


@pytest.mark.parametrize(("protocol", "reachable"), [
    ("openai", True), ("anthropic", True), ("gemini", True), ("openai", False), ("anthropic", False)])
@pytest.mark.parametrize("listing", [False, True], ids=["retrieve", "list"])
def test_routing_through_concurrent_commits(tmp_path, monkeypatch, protocol, reachable, listing):
    store = tmp_path / "settings.json"
    monkeypatch.setattr(runtime_state, "STATE_FILE", str(store))
    store.write_text(json.dumps({"upstream_mode": "web_proxy", "cookie_accounts": [],
                                 "settings": {"cross_channel_fallback": reachable}}))
    state = runtime_state.AppState()
    model = "endpoints/catalog-fixture" if protocol == "gemini" else MODEL
    for module in (models_api, translated_catalog, gemini_native):
        monkeypatch.setattr(module, "app_state", state)
        monkeypatch.setattr(module, "get_express_models", AsyncMock(return_value=[model]))
    app = FastAPI()
    app.state.express_key_manager = SimpleNamespace(get_total_keys=lambda: int(reachable))
    for router, auth in ((models_api.router, models_api.get_models_api_key),
                         (gemini_native.router, gemini_native.get_gemini_auth)):
        app.include_router(router)
        app.dependency_overrides[auth] = lambda: "offline"

    @app.exception_handler(models_api.ClaudeAPIError)
    async def typed_error(_, exc):
        return exc.response

    def observe(client):
        route = "/v1beta/models" if protocol == "gemini" else "/v1/models"
        reply = client.get(route if listing else route + "/" + model,
                           headers={"anthropic-version": "2023-06-01"} if protocol == "anthropic" else {})
        # Native always retains countTokens in this key-enabled case. Generation
        # must not transiently disappear from supportedGenerationMethods.
        if protocol == "gemini":
            assert reply.status_code == 200
            row = (next(r for r in reply.json()["models"] if r["name"] == "models/" + model)
                   if listing else reply.json())
            assert "countTokens" in row["supportedGenerationMethods"]
            return "generateContent" in row["supportedGenerationMethods"]
        if listing:
            assert reply.status_code == 200
            return any(row["id"] == model for row in reply.json()["data"])
        if reply.status_code == 404:
            if protocol == "anthropic":
                assert reply.json()["error"]["type"] == "not_found_error"
            else:
                assert "does not exist" in reply.json()["detail"]
            return False
        assert reply.status_code == 200 and reply.json()["id"] == model
        return True

    started, release = Event(), Event()

    def cut_after(read):
        def get(*args, **kwargs):
            result = read(*args, **kwargs)
            if not started.is_set():
                started.set()
                assert release.wait(5)
            return result
        return get

    # Block only the reader, after its first state read. Both writes and control
    # requests must complete without waiting for a held reader lock.
    with TestClient(app) as client, TestClient(app) as control:
        assert observe(control) == reachable
        reader = "get_catalog_routing_inputs" if hasattr(state, "get_catalog_routing_inputs") else "get_channel_mode"
        monkeypatch.setattr(state, reader, cut_after(getattr(state, reader)))
        with ThreadPoolExecutor(1) as worker:
            pending = worker.submit(observe, client)
            try:
                assert started.wait(5)
                state.set_channel_mode("api_key")
                assert observe(control) == reachable
                if reachable and protocol != "gemini":
                    state.update_settings({"cross_channel_fallback": False})
                else:
                    state.set_cookie_accounts([{"id": "row", "cookie": "offline", "project_id": "other"}])
                assert observe(control) == reachable
            finally:
                release.set()
            assert pending.result(5) == reachable


@pytest.mark.parametrize("mode", ["api_key", "web_proxy", "mixed"])
@pytest.mark.parametrize("fallback", [False, True])
@pytest.mark.parametrize("keys", [0, 1])
def test_projection_matches_getter_only_adapter(tmp_path, monkeypatch, mode, fallback, keys):
    store = tmp_path / "state.json"
    monkeypatch.setattr(runtime_state, "STATE_FILE", str(store))
    manager = SimpleNamespace(get_total_keys=lambda: keys)
    model = "projects/legacy/locations/global/publishers/google/models/" + MODEL
    first = {"id": "row", "cookie": "offline-catalog-a", "enabled": True, "project_id": ""}
    for rows in ([], [first], [dict(first, enabled=False)], [dict(first, project_id=" legacy ")],
                 [first, dict(first, id="row2", cookie="offline-catalog-b", project_id="other")]):
        store.write_text(json.dumps({"upstream_mode": mode, "google_project_id": " legacy ",
                                     "settings": {"cross_channel_fallback": fallback}, "cookie_accounts": rows}))
        state = runtime_state.AppState()
        adapter = SimpleNamespace(**{key: getattr(state, key) for key in
                                     ("get_channel_mode", "get_setting", "get_cookie_accounts", "get_project_id")})
        expected = CatalogAvailability.read(adapter, manager)
        actual = CatalogAvailability.read(state, manager)
        assert actual == expected
        for ident in (MODEL, model, model.replace("legacy", "other")):
            assert actual.supports_translated(ident) == expected.supports_translated(ident)
            assert actual.native_methods(ident) == expected.native_methods(ident)


@pytest.mark.parametrize("raw", [
    {}, {"use_web_proxy": True}, {"upstream_mode": "unknown", "use_web_proxy": False},
    {"google_cookie": "offline-single", "google_project_id": None},
    {"google_cookie": "offline-single", "google_project_id": " legacy "},
    {"cookie_accounts": None, "google_project_id": " legacy "},
    {"cookie_accounts": ["offline-row"], "google_project_id": ["not-a-project"]},
    {"cookie_accounts": ["offline-row"], "google_project_id": 17},
    {"cookie_accounts": ["offline-row"], "google_project_id": "   "},
    {"cookie_accounts": [None, False, "", {}, {"cookie": 23, "enabled": 0}]},
    {"settings": {"cross_channel_fallback": []}, "cookie_accounts": []},
    {"settings": {"cross_channel_fallback": {"legacy": 1}}, "cookie_accounts": []},
    {"cookie_accounts": [{"cookie": "offline-row", "proxies": [None]}]},
])
def test_legacy_and_malformed_projection_parity(tmp_path, monkeypatch, raw):
    store = tmp_path / "state.json"
    monkeypatch.setattr(runtime_state, "STATE_FILE", str(store))
    for key, value in (("GOOGLE_PROJECT_ID", "env-scope"), ("UPSTREAM_MODE", "web_proxy"),
                       ("GOOGLE_COOKIES", None), ("GOOGLE_COOKIE", "offline-env-row")):
        monkeypatch.setattr(runtime_state.app_config, key, value)
    store.write_text(json.dumps(raw))
    state = runtime_state.AppState()
    adapter = SimpleNamespace(**{key: getattr(state, key) for key in
                                 ("get_channel_mode", "get_setting", "get_cookie_accounts", "get_project_id")})
    manager = SimpleNamespace(get_total_keys=lambda: 1)
    from proxy_config import ProxyFormatError
    def outcome(view):
        try:
            return CatalogAvailability.read(view, manager)
        except ProxyFormatError as exc:
            return type(exc), exc.args
    assert outcome(state) == outcome(adapter)
