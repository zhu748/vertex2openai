"""A guarded Console edit compares the last-seen JSON value, not Python's bool-as-int."""

import json

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from console_auth import require_auth
from routes import settings_api
import runtime_state


GLOBAL = "/api/settings"
MODELS = "/api/model-overrides"
BASE = "comparison-fixture"
ALIAS = BASE + "-search"
MODEL = f"{MODELS}/{ALIAS}"
NUM = "default_temperature"
FLAG = "inject_prefill_for_image"


@pytest.fixture
def editor(tmp_path, monkeypatch):
    store = tmp_path / "settings.json"
    monkeypatch.setattr(runtime_state, "STATE_FILE", str(store))
    app = FastAPI()
    app.include_router(settings_api.router)
    app.dependency_overrides[require_auth] = lambda: True
    with TestClient(app) as client:
        def seed(settings):
            store.write_text(json.dumps({"settings": settings}), encoding="utf-8")
            monkeypatch.setattr(settings_api, "app_state", runtime_state.AppState())
            return client, store
        yield seed


@pytest.mark.parametrize("action", ["global", "model", "inherit", "reset"])
@pytest.mark.parametrize(("key", "first", "winner", "value", "status"), [
    (NUM, True, 1, 0.5, 409), (NUM, False, 0, 0.5, 409),
    (FLAG, 1, True, False, 409), (FLAG, 0, False, True, 409),
    (NUM, 1.0, 1, 0.5, 200), (NUM, -0.0, 0, 0.5, 200),
])
def test_compare_at_admission_preserves_a_concurrent_valid_save(editor, action, key, first, winner, value, status):
    # The first value may come from a legacy state; both subsequent writes go through normal validation.
    client, store = editor({key: first, "model_overrides": {ALIAS: {key: first}}})
    is_global = action == "global"
    url = GLOBAL if is_global else MODEL
    snapshot = client.get(GLOBAL).json() if is_global else client.get(MODELS).json()[ALIAS]
    assert type(snapshot[key]) is type(first) and snapshot[key] == first
    winning = client.post(url, json={key: winner})
    assert winning.status_code == 200, winning.text
    accepted = winning.json()[key] if is_global else winning.json()["saved_override"][key]
    assert type(accepted) is type(winner) and accepted == winner
    before = store.read_bytes()

    guard = {key: {"present": True, "value": snapshot[key]}}
    if action == "reset":
        response = client.request("DELETE", url, json={"expected_override": snapshot})
    else:
        changes = {"_inherit": [key]} if action == "inherit" else {key: value}
        response = client.post(url, json={**changes, "_expected": guard})
    assert response.status_code == status, response.text
    disk = runtime_state.AppState()
    rows = disk.get_saved_model_overrides()
    if status == 409:
        assert response.json()["field"] == (ALIAS if action == "reset" else key)
        assert store.read_bytes() == before
        saved = disk.get_setting(key) if is_global else rows[ALIAS][key]
        assert type(saved) is type(winner) and saved == winner
    elif action in ("inherit", "reset"):
        assert ALIAS not in rows
    else:
        assert (disk.get_setting(key) if is_global else rows[ALIAS][key]) == value


@pytest.mark.parametrize(("expected", "status"), [
    ({"second": [{"leaf": 1}, 0], "first": None}, 409),  # nested boolean is not one
    ({"second": [{"leaf": True}, False], "first": None}, 409),  # signed zero is not false
    ({"second": [0, {"leaf": True}], "first": None}, 409),  # ordered array
    ({"second": [{"leaf": True}, 0]}, 409),  # null is not absence
    ({"second": [{"leaf": True}, 0], "first": None}, 200),  # key order and number spelling
])
def test_reset_compares_nested_legacy_json_without_erasing_fallback(editor, expected, status):
    original = {"first": None, "second": [{"leaf": True}, -0.0]}
    client, store = editor({"model_overrides": {BASE: {NUM: 1.5}, ALIAS: {NUM: original}}})
    before = store.read_bytes()
    response = client.request("DELETE", MODEL, json={"expected_override": {NUM: expected}})
    assert response.status_code == status, response.text
    disk = runtime_state.AppState()
    if status == 409:
        assert response.json()["field"] == ALIAS and store.read_bytes() == before
        assert ALIAS in disk.get_saved_model_overrides()
    else:
        assert disk.get_saved_model_overrides() == {BASE: {NUM: 1.5}}
        effective, owns = disk.get_model_settings_with_owner(ALIAS)
        assert effective[NUM] == 1.5 and not owns
