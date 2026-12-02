"""Per-revision model settings: owned public trees, small request views and commit races."""
import copy
import gc
import json
import weakref
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest
import runtime_state


@pytest.fixture
def state(tmp_path, monkeypatch):
    path = tmp_path / "state.json"
    path.write_text(json.dumps({"settings": {
        "retry_max": 7,
        "proxy_url": "http://legacy.example",
        "hide_thoughts": True,
        "anti_truncation_mode": "both",
        "prefill_instruction": {"legacy": ["original"]},
        "model_overrides": {
            "target": {"default_temperature": {"legacy": [1]}, "future_field": {"values": [2]}},
            "other": {"default_max_tokens": 2048},
            "gemini-3.5-flash-lite": {"default_top_p": None},
        },
    }}))
    monkeypatch.setattr(runtime_state, "STATE_FILE", str(path))
    return runtime_state.AppState()


def test_full_and_lean_views_are_detached_on_cold_and_warm_reads(state):
    for _ in range(2):
        full = state.get_effective_settings("target")
        lean, exact = state.get_model_settings_with_owner("target")
        assert type(full) is type(lean) is dict
        assert exact and "model_overrides" not in lean
        assert lean == {k: v for k, v in full.items() if k != "model_overrides"}
        assert lean["proxy_urls"] == ["http://legacy.example:80"]
        assert lean["native_thinking_mode"] == "off" and lean["anti_truncation_mode"] == "off"
        assert full["model_overrides"]["other"] == {"default_max_tokens": 2048}
        assert "future_field" not in lean and full["model_overrides"]["target"]["future_field"] == {"values": [2]}
        for view in (full, lean):
            assert view["prefill_instruction"] == {"legacy": ["original"]}
            assert view["default_temperature"] == {"legacy": [1]}
            view["proxy_urls"].clear()
            view["prefill_instruction"]["legacy"].clear()
            view["default_temperature"]["legacy"].clear()
            view["retry_max"] = 99
        full["model_overrides"]["target"]["future_field"]["values"].clear()
        full["model_overrides"]["other"].clear()
    assert state.get_model_settings("gemini-3.5-flash-lite-search")["anti_truncation_mode"] == "both"
    assert state.get_settings()["model_overrides"]["other"] == {"default_max_tokens": 2048}


def test_explicit_base_stays_authoritative_detached_and_outside_live_cache(state):
    base = {"anti_truncation_mode": "both", "extra": {"items": [1]},
            "model_overrides": {"target": {"default_max_tokens": [10]}, "other": {"future": [11]}}}
    original = copy.deepcopy(base)
    assert state.get_model_settings("target")["default_max_tokens"] is None
    keys = list(state._effective_cache)
    full = state.get_effective_settings("target", base)
    full["model_overrides"]["other"]["future"].clear()
    full["extra"]["items"].clear()
    full["default_max_tokens"].clear()
    lean, exact = state.get_model_settings_with_owner("target", base)
    assert exact and lean == {"anti_truncation_mode": "off", "extra": {"items": [1]}, "default_max_tokens": [10]}
    lean["default_max_tokens"].clear()
    lean["extra"]["items"].clear()
    assert state.get_model_settings("target-search", base)["default_max_tokens"] == [10]
    assert list(state._effective_cache) == keys and base == original
    assert state.get_effective_settings("target", {}) == {"anti_truncation_mode": "off"}


def test_lean_supplied_base_does_not_copy_unrelated_rows_and_preserves_row_presence(state):
    class Unrelated(dict):
        def __deepcopy__(self, memo):
            pytest.fail("copied an unrelated row into a model policy")

    base = {"default_top_p": 0.5, "model_overrides": {"elsewhere": Unrelated(), "target": {"default_top_p": None}}}
    search = "target-search"
    for row, exact, top_p in [([], False, None), ({}, True, 0.5), ({"unknown": True}, True, 0.5),
                              ({"default_top_p": 0}, True, 0)]:
        base["model_overrides"][search] = row
        view, owned = state.get_model_settings_with_owner(search, base)
        assert (owned, view["default_top_p"]) == (exact, top_p)
        assert "model_overrides" not in view and "unknown" not in view


def test_many_cold_keys_share_one_lazy_base_with_bounded_fifo_deltas(state, monkeypatch):
    merges = 0
    merge = state._merged_settings

    def count(snapshot):
        nonlocal merges
        merges += 1
        return merge(snapshot)

    monkeypatch.setattr(state, "_merged_settings", count)
    keys = [f"model-{i}" for i in range(540)]
    with ThreadPoolExecutor(8) as workers:
        assert set(workers.map(lambda k: state.get_model_settings(k)["retry_max"], keys[:16])) == {7}
    for k in keys[16:]:
        state.get_model_settings(k)
    assert merges == 1 and len(state._effective_cache) == 512
    assert not (set(keys[:28]) & state._effective_cache.keys())
    assert state.get_effective_settings(keys[0])["retry_max"] == 7
    assert merges == 1 and len(state._effective_cache) == 512

    state.set_model_override("target", {"first_reply_timeout_seconds": 2})
    assert not state._effective_cache and merges == 1  # no eager base built by save
    assert state.get_model_settings("target")["first_reply_timeout_seconds"] == 2
    assert merges == 2
    with monkeypatch.context() as scoped:
        def fail(_snapshot):
            raise OSError("offline write failure")
        scoped.setattr(state, "_write_snapshot", fail)
        with pytest.raises(runtime_state.StatePersistenceError):
            state.update_settings({"retry_max": 9})
    assert state.get_model_settings("after-failure")["retry_max"] == 7 and merges == 2
    state.reload()
    assert merges == 2 and not state._effective_cache
    assert state.get_model_settings(keys[0])["retry_max"] == 7 and merges == 3


def test_unrelated_commit_keeps_base_but_not_the_obsolete_whole_state(state):
    class Snapshot(dict):
        pass

    state._committed = Snapshot(state._committed)
    old = weakref.ref(state._committed)
    state.get_model_settings("target")
    cache = state._effective_cache
    state.set_channel_mode("mixed")   # swaps the whole state but does not change settings
    assert state._effective_cache is cache and "target" in cache
    gc.collect()
    assert old() is None


def test_blocked_old_merge_cannot_stall_or_replace_new_revision(state, monkeypatch):
    original = state._committed
    blocked, release = Event(), Event()
    merge = state._merged_settings

    def gated(snapshot):
        if snapshot is original:
            blocked.set()
            assert release.wait(5)
        return merge(snapshot)

    monkeypatch.setattr(state, "_merged_settings", gated)
    with ThreadPoolExecutor(3) as pool:
        old = pool.submit(state.get_model_settings_with_owner, "new")
        try:
            assert blocked.wait(3)
            pool.submit(state.set_model_override, "new", {"default_max_tokens": 42}).result(3)
            latest, owns = pool.submit(state.get_model_settings_with_owner, "new").result(3)
            assert owns and latest["default_max_tokens"] == 42
        finally:
            release.set()
        previous, owned_before_save = old.result(3)
    assert not owned_before_save and previous["default_max_tokens"] is None
    assert state.get_model_settings_with_owner("new") == (latest, True)
    assert state.get_model_settings("new-search")["default_max_tokens"] == 42


@pytest.mark.parametrize(("per_model", "field", "wire_key", "previous", "saved"), [
    (True, "default_max_tokens", "max_output_tokens", True, 1),
    (False, "default_temperature", "temperature", 1, 1.0),
    (True, "default_top_p", "top_p", -0.0, 0.0),
])
def test_console_saves_distinct_json_values_to_warm_and_cold_model_policies(
    tmp_path, monkeypatch, per_model, field, wire_key, previous, saved
):
    import generation_config
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from models import OpenAIRequest
    from routes import settings_api

    model = "gemini-2.5-flash"
    path = tmp_path / "state.json"
    start = {"sampling_policy": "allowed"}
    if per_model:
        start["model_overrides"] = {model: {field: previous}}
    else:
        start[field] = previous
    path.write_text(json.dumps({"settings": start}), encoding="utf-8")
    monkeypatch.setattr(runtime_state, "STATE_FILE", str(path))
    state = runtime_state.AppState()
    monkeypatch.setattr(settings_api, "app_state", state)
    monkeypatch.setattr(generation_config, "app_state", state)
    endpoint = f"/api/model-overrides/{model}" if per_model else "/api/settings"
    app = FastAPI()
    app.include_router(settings_api.router)
    app.dependency_overrides[settings_api.require_auth] = lambda: True

    # Python equates these pairs; the JSON we promised to serve does not.
    literal = json.dumps(saved)
    assert previous == saved and json.dumps(previous) != literal
    assert json.dumps(state.get_model_settings(model)[field]) == json.dumps(previous)
    with TestClient(app) as client:
        receipt = client.post(endpoint, json={field: saved})
        assert receipt.status_code == 200, receipt.text
        body = receipt.json()
        assert json.dumps((body["saved_override"] if per_model else body)[field]) == literal
        disk = json.loads(path.read_text())["settings"]
        assert json.dumps((disk["model_overrides"][model] if per_model else disk)[field]) == literal
        for target in (model, model + "-search"):
            assert json.dumps(state.get_model_settings(target)[field]) == literal
            full = state.get_effective_settings(target)
            assert json.dumps(full[field]) == literal
            if per_model:
                assert json.dumps(full["model_overrides"][model][field]) == literal
            generated = generation_config.create_generation_config(OpenAIRequest(model=target, messages=[]))
            assert json.dumps(generated[wire_key]) == literal
        current = state._effective_cache
        assert client.post(endpoint, json={field: saved}).status_code == 200
        assert state._effective_cache is current  # an exactly identical save still stays warm


def test_settings_comparison_does_not_block_readers_or_write_on_failure(state, monkeypatch):
    comparing, release = Event(), Event()

    def blocked_comparison(_before, _after):
        comparing.set()
        assert release.wait(5)
        raise ValueError("offline comparison failed")

    writes = []
    monkeypatch.setattr(runtime_state, "_same_settings_tree", blocked_comparison)
    monkeypatch.setattr(state, "_write_snapshot", writes.append)
    with ThreadPoolExecutor(2) as pool:
        change = pool.submit(state.update_settings, {"retry_max": 9})
        try:
            assert comparing.wait(3)
            assert pool.submit(state.get_model_settings, "target").result(3)["retry_max"] == 7
        finally:
            release.set()
        with pytest.raises(runtime_state.StatePersistenceError):
            change.result(3)
    assert not writes and state.get_setting("retry_max", committed=False) == 7
