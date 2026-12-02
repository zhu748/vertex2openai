"""Guarded settings receipts must reflect the winning content and model ownership."""

from concurrent.futures import ThreadPoolExecutor
import json
from threading import Event

from fastapi.testclient import TestClient
import pytest

import console_auth
import main
from routes import settings_api
import runtime_state


BASE_MODEL = "receipt-fixture"
ALIAS = BASE_MODEL + "-search"
GLOBAL_URL = "/api/settings"
MODEL_URL = "/api/model-overrides/" + ALIAS
KEY = "default_max_tokens"


@pytest.fixture
def editor(tmp_path, monkeypatch):
    store = tmp_path / "state.json"
    store.write_text(json.dumps({"settings": {
        KEY: 23, "retry_max": 5, "default_temperature": 1.0,
        "model_overrides": {BASE_MODEL: {KEY: 211}, ALIAS: {KEY: 3}},
    }}), encoding="utf-8")
    monkeypatch.setattr(runtime_state, "STATE_FILE", str(store))
    state = runtime_state.AppState()
    monkeypatch.setattr(settings_api, "app_state", state)
    token = console_auth.issue_session()
    client = TestClient(main.app)
    try:
        client.cookies.set(console_auth.AUTH_COOKIE, token)
        yield client, state, store
    finally:
        client.close()
        console_auth.revoke_session(token)


def _reload_before_save(editor, monkeypatch, method, url, payload, change):
    client, state, store = editor
    entered, release = Event(), Event()
    save = state._save

    def before_io(seq, snapshot):
        entered.set()
        assert release.wait(5)
        return save(seq, snapshot)

    monkeypatch.setattr(state, "_save", before_io)
    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(client.request, method, url, json=payload)
        try:
            assert entered.wait(5)
            winning = json.loads(store.read_text(encoding="utf-8"))
            change(winning["settings"])
            store.write_text(json.dumps(winning), encoding="utf-8")
            state.reload()
        finally:
            release.set()
        return pending.result(5)


@pytest.mark.parametrize("per_model", [False, True], ids=["global", "model"])
@pytest.mark.parametrize(("winner", "guarded", "status"), [
    pytest.param(True, True, 409, id="legacy-boolean"),
    pytest.param(1, True, 200, id="exact-match"),
    pytest.param(True, False, 200, id="unguarded"),
])
def test_guarded_receipt_distinguishes_a_legacy_boolean_from_requested_integer(
    editor, monkeypatch, per_model, winner, guarded, status,
):
    payload = {KEY: 1}
    if guarded:
        payload["_expected"] = {KEY: {"present": True, "value": 3 if per_model else 23}}

    def change(settings):
        row = settings["model_overrides"][ALIAS] if per_model else settings
        row[KEY] = winner

    response = _reload_before_save(editor, monkeypatch, "POST", MODEL_URL if per_model else GLOBAL_URL,
                                   payload, change)
    disk = runtime_state.AppState()
    saved = disk.get_saved_model_overrides()[ALIAS][KEY] if per_model else disk.get_setting(KEY)
    assert type(saved) is type(winner) and saved == winner
    assert response.status_code == status, response.text
    if status == 409:
        assert response.json()["field"] == (ALIAS if per_model else KEY)
    else:
        body = response.json()
        value = (body["saved_override"] if per_model else body)[KEY]
        assert type(value) is type(winner) and value == winner


@pytest.mark.parametrize("guarded", [True, False], ids=["guarded", "unguarded"])
def test_global_receipt_does_not_confuse_an_implicit_default_with_an_explicit_write(editor, monkeypatch, guarded):
    key = "retry_max"
    payload = {key: 10}
    if guarded:
        payload["_expected"] = {key: {"present": True, "value": 5}}

    def change(settings):
        del settings[key]

    response = _reload_before_save(editor, monkeypatch, "POST", GLOBAL_URL, payload, change)
    disk = runtime_state.AppState()
    assert disk.get_setting(key) == 10 and disk.get_raw_stored_setting(key) is None
    assert response.status_code == (409 if guarded else 200), response.text
    if guarded:
        assert response.json()["field"] == key
    else:
        assert response.json()[key] == 10


@pytest.mark.parametrize("method", ["POST", "DELETE"], ids=["inherit", "reset"])
@pytest.mark.parametrize(("retained", "guarded", "status"), [
    pytest.param(True, True, 409, id="retained-empty-row"),
    pytest.param(False, True, 200, id="actual-removal"),
    pytest.param(True, False, 200, id="unguarded"),
])
def test_guarded_removal_distinguishes_an_empty_row_from_no_row(editor, monkeypatch, method, retained,
                                                              guarded, status):
    payload = {"_inherit": [KEY]} if method == "POST" else None
    if guarded:
        if method == "POST":
            payload["_expected"] = {KEY: {"present": True, "value": 3}}
        else:
            payload = {"expected_override": {KEY: 3}}

    def change(settings):
        rows = settings["model_overrides"]
        if retained:
            rows[ALIAS] = {}
        else:
            del rows[ALIAS]

    response = _reload_before_save(editor, monkeypatch, method, MODEL_URL, payload, change)
    disk = runtime_state.AppState()
    rows = disk.get_saved_model_overrides()
    assert rows == ({BASE_MODEL: {KEY: 211}, ALIAS: {}} if retained else {BASE_MODEL: {KEY: 211}})
    effective, owns = disk.get_model_settings_with_owner(ALIAS)
    assert (effective[KEY], owns) == ((23, True) if retained else (211, False))
    assert response.status_code == status, response.text
    if status == 409:
        assert response.json()["field"] == ALIAS
    else:
        assert response.json() == {"status": "success", "model": ALIAS, "override": {}, "saved_override": {}}


def test_guard_admission_still_accepts_the_editors_json_number(editor):
    client, state, _ = editor
    assert type(state.get_setting("default_temperature")) is float
    response = client.post(GLOBAL_URL, json={
        "default_temperature": 0.5,
        "_expected": {"default_temperature": {"present": True, "value": 1}},
    })
    assert response.status_code == 200, response.text
    assert response.json()["default_temperature"] == 0.5


@pytest.mark.parametrize(("winning_order", "guarded", "status"), [
    pytest.param(("a", "x", "c"), True, 409, id="changed-fallback"),
    pytest.param(("a", "c", "b"), True, 409, id="reordered-fallbacks"),
    pytest.param(None, True, 409, id="only-implicit-list"),
    pytest.param(("a", "b", "c"), True, 200, id="canonical-order"),
    pytest.param(("a", "x", "c"), False, 200, id="unguarded-winner"),
])
def test_legacy_proxy_receipt_requires_its_explicit_ordered_list(editor, monkeypatch, winning_order, guarded, status):
    _, state, _ = editor
    old = "http://old.example:80"
    state.update_settings({"proxy_url": old})
    # The singular input accepts multiple lines and normalizes ports and duplicates.
    requested = ("a",) if winning_order is None else ("a", "b", "c", "b")
    payload = {"proxy_url": "\n".join(f"http://{name}.example" for name in requested)}
    if guarded:
        payload["_expected"] = {"proxy_url": {"present": True, "value": old}}
    first = "http://a.example:80"
    winners = [f"http://{name}.example:80" for name in winning_order] if winning_order is not None else None

    def change(settings):
        settings["proxy_url"] = first
        if winners is None:
            del settings["proxy_urls"]
        else:
            settings["proxy_urls"] = winners

    response = _reload_before_save(editor, monkeypatch, "POST", GLOBAL_URL, payload, change)
    disk = runtime_state.AppState()
    monkeypatch.setattr(runtime_state, "app_state", disk)
    assert disk.get_raw_stored_setting("proxy_url") == first
    assert disk.get_raw_stored_setting("proxy_urls") == winners
    assert runtime_state.get_effective_proxy_urls() == (winners if winners is not None else [first])
    assert response.status_code == status, response.text
    if status == 409:
        assert response.json()["field"] == "proxy_url"
    else:
        assert (response.json()["proxy_url"], response.json()["proxy_urls"]) == (first, winners)
