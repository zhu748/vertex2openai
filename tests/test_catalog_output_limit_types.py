"""Malformed Boolean ceilings are absent, not 1 or an explicit reset to null."""
import pytest

import model_capabilities as mc
import model_loader


@pytest.mark.parametrize(("value", "effective"), [
    (True, 4096), (False, 4096), (None, None), (1, 1), ("1", 1), (77, 77), ("77", 77),
])
def test_invalid_model_ceiling_preserves_category_and_real_stream(monkeypatch, value, effective):
    model = "gemini-4-hydrogen"
    catalog = model_loader._normalize_models_config({
        "categories": [{"models": [model], "capabilities": {"max_nonstream_output_tokens": 4096}}],
        "model_capabilities": {model: {"max_nonstream_output_tokens": value}},
    })
    monkeypatch.setattr(model_loader, "_model_cache", catalog)
    monkeypatch.setattr(mc, "_profile_cache", {})
    assert mc.capabilities_summary(model)["max_nonstream_output_tokens"] == effective
    assert mc.clamp_max_output_tokens(model, 80000, False) == (effective or 80000)
    assert mc.clamp_max_output_tokens(model, 80000, True) == 80000


def test_boolean_category_cannot_override_family_even_after_a_catalog_merge(monkeypatch):
    model = "gemini-4-hydrogen"
    local = model_loader._normalize_models_config({
        "categories": [{"models": [model], "capabilities": {
            "max_nonstream_output_tokens": True, "supports_search": False}}],
    })
    remote = model_loader._normalize_models_config({"models": [model]})
    monkeypatch.setattr(model_loader, "_model_cache", model_loader._merge_models_config(remote, local))
    monkeypatch.setattr(mc, "_profile_cache", {})
    capability = mc.capabilities_summary(model)
    assert capability["supports_search"] is False
    assert capability["max_nonstream_output_tokens"] == 65536
