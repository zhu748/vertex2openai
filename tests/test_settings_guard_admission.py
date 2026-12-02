"""Skip the global settings admission merge only for absent or plain empty guards."""
import json
from unittest.mock import Mock

import pytest
import runtime_state


@pytest.fixture
def state(tmp_path, monkeypatch):
    path = tmp_path / "state.json"
    path.write_text(json.dumps({"settings": {
        "hide_thoughts": True, "proxy_url": "http://legacy.example", "retry_max": 2,
        "model_overrides": {"fixture": {"default_max_tokens": 9}},
    }}))
    monkeypatch.setattr(runtime_state, "STATE_FILE", str(path))
    return runtime_state.AppState()


@pytest.mark.parametrize("expected", [None, {}], ids=["absent", "empty"])
def test_no_expected_fields_only_merge_the_detached_receipt(state, monkeypatch, expected):
    merged = []
    merge = state._merged_settings

    def observed(snapshot):
        merged.append(snapshot)
        return merge(snapshot)

    monkeypatch.setattr(state, "_merged_settings", observed)
    receipt, changed = state.update_settings_with_changes({"retry_max": 3}, ("retry_max",), expected=expected)
    assert len(merged) == 1 and merged[0] is state._committed
    assert changed and receipt["retry_max"] == 3
    receipt["model_overrides"]["fixture"]["default_max_tokens"] = 99
    assert state.get_saved_model_overrides()["fixture"] == {"default_max_tokens": 9}


@pytest.mark.parametrize(("key", "effective", "desired"), [
    ("proxy_urls", ["http://legacy.example:80"], ["http://new.example:80"]),
    ("native_thinking_mode", "off", "console"),
])
def test_populated_guard_compares_effective_legacy_values(state, key, effective, desired):
    with pytest.raises(runtime_state.SettingsConflictError) as failure:
        state.update_settings({key: desired}, expected={key: {"present": False}})
    assert failure.value.field == key
    assert state.get_raw_stored_setting(key) is None
    receipt = state.update_settings({key: desired}, expected={key: {"present": True, "value": effective}})
    assert receipt[key] == desired


def test_empty_guard_still_checks_accepted_value_after_a_superseding_reload(state, monkeypatch):
    save = state._save

    def reload_before_save(seq, snapshot):
        state.reload()  # The durable value (2) supersedes the pending edit (3).
        return save(seq, snapshot)

    monkeypatch.setattr(state, "_save", reload_before_save)
    with pytest.raises(runtime_state.SettingsConflictError) as failure:
        state.update_settings({"retry_max": 3}, expected={})
    assert failure.value.field == "retry_max"
    assert state.get_setting("retry_max") == 2


@pytest.mark.parametrize("expected", [False, 0, []], ids=["boolean", "number", "list"])
def test_malformed_falsy_guard_fails_before_any_write(state, monkeypatch, expected):
    write = Mock()
    monkeypatch.setattr(state, "_write_snapshot", write)
    with pytest.raises(AttributeError, match="items"):
        state.update_settings({"retry_max": 3}, expected=expected)
    write.assert_not_called()
    assert state.get_setting("retry_max", committed=False) == 2


def test_falsy_populated_mapping_still_checks_its_fields(state):
    class FalsyExpectation(dict):
        def __bool__(self):
            return False

    expected = FalsyExpectation(retry_max={"present": True, "value": 1})
    with pytest.raises(runtime_state.SettingsConflictError) as failure:
        state.update_settings({"retry_max": 3}, expected=expected)
    assert failure.value.field == "retry_max"
    assert state.get_setting("retry_max", committed=False) == 2
