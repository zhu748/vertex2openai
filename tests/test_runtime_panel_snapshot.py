"""The authenticated runtime panel must describe one durable configuration."""
from concurrent.futures import ThreadPoolExecutor
import json
from threading import Event

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from credential_config import mask_cookie
from routes import settings_api
import runtime_state


PATH = "/api/settings/runtime"
ROW = {"id": "demo", "cookie": "demo=offline-placeholder", "project_id": "row-project"}


def mount(tmp_path, monkeypatch, raw):
    disk = tmp_path / "state.json"
    disk.write_text(json.dumps(raw))
    monkeypatch.setattr(runtime_state, "STATE_FILE", str(disk))
    state = runtime_state.AppState()
    monkeypatch.setattr(settings_api, "app_state", state)
    app = FastAPI()
    app.include_router(settings_api.router)
    app.dependency_overrides[settings_api.require_auth] = lambda: True
    return state, app


def read(client):
    reply = client.get(PATH)
    assert reply.status_code == 200 and reply.headers["cache-control"] == "no-store"
    assert ROW["cookie"] not in reply.text
    return reply.json()


@pytest.mark.parametrize("edit", ["add", "remove", "legacy-project"])
def test_panel_describes_a_state_that_was_committed(tmp_path, monkeypatch, edit):
    start_mode, end_mode = ("web_proxy", "api_key") if edit == "remove" else ("api_key", "web_proxy")
    start_rows, end_rows = ([ROW], []) if edit == "remove" else ([], [ROW])
    state, app = mount(tmp_path, monkeypatch, {
        "upstream_mode": start_mode, "google_project_id": "legacy-project", "cookie_accounts": start_rows})
    started, release = Event(), Event()
    # Stop just after a state lock has been released. On the old path,
    # both accounts -> mode and mode -> fallback project were split reads.
    legacy_read = "get_channel_mode" if edit == "legacy-project" else "get_cookie_accounts"
    first = "get_runtime_panel_summary" if hasattr(state, "get_runtime_panel_summary") else legacy_read
    read_first = getattr(state, first)

    def hold(*args, **kwargs):
        value = read_first(*args, **kwargs)
        if not started.is_set():
            started.set()
            assert release.wait(5)
        return value

    with TestClient(app) as inflight, TestClient(app) as control:
        before = read(control)
        monkeypatch.setattr(state, first, hold)
        with ThreadPoolExecutor(1) as worker:
            pending = worker.submit(read, inflight)
            try:
                assert started.wait(5)
                if edit == "legacy-project":
                    state.set_channel_mode(end_mode)
                    middle = read(control)
                    state.set_project_id("new-legacy-project")
                else:
                    state.set_cookie_accounts(end_rows)
                    middle = read(control)
                    state.set_channel_mode(end_mode)
                after = read(control)
            finally:
                release.set()
            assert pending.result(5) in (before, middle, after)


@pytest.mark.parametrize(("raw", "active_cookie", "project", "counts"), [
    ({"cookie_accounts": []}, "", "env-project", (0, 0)),
    ({"cookie_accounts": [dict(ROW, enabled=False)], "google_project_id": " legacy "}, "", " legacy ", (1, 0)),
    ({"google_cookie": ROW["cookie"], "google_project_id": " legacy "}, ROW["cookie"], "legacy", (1, 1)),
    ({"cookie_accounts": [dict(ROW, enabled=False), dict(ROW, id="first", cookie="first=fixture", project_id=""),
                          dict(ROW, id="last", project_id="other")], "google_project_id": "legacy"},
     "first=fixture", "", (3, 2)),
    ({"cookie_accounts": [None, "", {}, " single=fixture; second=fixture "]},
     "single=fixture; second=fixture", "", (1, 1)),
    ({"cookie_accounts": [], "google_project_id": {"older": [1]}}, "", {"older": [1]}, (0, 0)),
])
@pytest.mark.parametrize(("mode_fields", "mode"), [
    ({}, "mixed"), ({"use_web_proxy": True}, "web_proxy"),
    ({"upstream_mode": "old", "use_web_proxy": False}, "api_key"),
])
def test_panel_keeps_wire_shape_and_first_enabled_semantics(tmp_path, monkeypatch, raw, active_cookie, project,
                                                            counts, mode_fields, mode):
    monkeypatch.setattr(runtime_state.app_config, "UPSTREAM_MODE", "mixed")
    monkeypatch.setattr(runtime_state.app_config, "GOOGLE_PROJECT_ID", "env-project")
    _, app = mount(tmp_path, monkeypatch, {**raw, **mode_fields})
    with TestClient(app) as client:
        assert read(client) == {
            "use_web_proxy": mode == "web_proxy", "mode": mode,
            "cookie_accounts": dict(zip(("total", "enabled"), counts, strict=True)),
            "google_cookie": mask_cookie(active_cookie), "google_cookie_configured": bool(active_cookie),
            "google_project_id": project,
        }
