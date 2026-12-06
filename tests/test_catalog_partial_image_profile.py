"""Catalog-only image flags/whitelists must not force unadvertised provider options."""

import pytest

import model_capabilities as mc
import model_loader
from generation_config import create_generation_config
from models import OpenAIMessage, OpenAIRequest
from request_validation import validate_openai_request
from routes.console_lab import LabBody, _prepare
from schema_validation import SchemaValidationError
from upstreams.cookie_native import native_request_to_variables
from upstreams.cookie_request import build_request_body


@pytest.mark.parametrize(("capability", "expected"), [
    ({}, {}),
    ({"image_sizes": [], "image_aspect_ratios": ["  "]}, {}),
    ({"image_sizes": ["1K"]}, {"imageSize": "1K"}),
    ({"image_aspect_ratios": ["4:3"]}, {"aspectRatio": "4:3"}),
    ({"image_sizes": ["2K"], "image_aspect_ratios": ["4:3"]},
     {"imageSize": "2K", "aspectRatio": "4:3"}),
])
def test_catalog_image_fields_are_independent(monkeypatch, capability, expected):
    model = "gemini-4-illustrator"
    catalog = model_loader._normalize_models_config({"categories": [{
        "id": "visual", "models": [model], "capabilities": {"is_image": True, **capability},
    }]})
    monkeypatch.setattr(model_loader, "_model_cache", catalog)
    monkeypatch.setattr(mc, "_profile_cache", {})
    prompt = "Draw a postcard --ar 4:3"
    request = OpenAIRequest(model=model, messages=[OpenAIMessage(role="user", content=prompt)])
    settings = {"image_size": "2K"}
    express = create_generation_config(request, settings=settings, sampling={})
    cookie = build_request_body("fixture-project", model, request, settings=settings)["variables"]["generationConfig"]
    assert express["response_modalities"] == cookie["responseModalities"] == ["TEXT", "IMAGE"]
    if expected:
        assert express["image_config"].model_dump(by_alias=True, exclude_none=True) == expected
        assert cookie["imageConfig"] == expected
    else:
        assert "image_config" not in express and "imageConfig" not in cookie
    _, _, inspect, _ = _prepare(LabBody(model=model, prompt=prompt))
    assert inspect["payload"]["image_config"] == {
        "image_size": expected.get("imageSize"), "aspect_ratio": expected.get("aspectRatio"),
    }


def test_empty_catalog_lists_do_not_clear_a_known_image_family(monkeypatch):
    model = "gemini-3.1-flash-image"
    catalog = model_loader._normalize_models_config({"models": [model], "model_capabilities": {
        model: {"is_image": True, "image_sizes": [], "image_aspect_ratios": []},
    }})
    monkeypatch.setattr(model_loader, "_model_cache", catalog)
    monkeypatch.setattr(mc, "_profile_cache", {})
    request = OpenAIRequest(model=model, messages=[OpenAIMessage(role="user", content="postcard --ar 4:3")])
    assert mc.resolve_image_size(model, request, {}) == "1K"
    assert mc.resolve_aspect_ratio(model, request, {}) == "4:3"


@pytest.mark.parametrize("model", ["gemini-2.5-illustrator", "gemini-3.1-illustrator", "gemini-4-illustrator"])
@pytest.mark.parametrize("policy", ["auto", "allowed", "deprecated"])
def test_catalog_image_ignores_text_sampling_on_both_routes(monkeypatch, model, policy):
    catalog = model_loader._normalize_models_config({"categories": [{
        "id": "visual", "models": [model], "capabilities": {"is_image": True, "sampling_deprecated": False},
    }]})
    monkeypatch.setattr(model_loader, "_model_cache", catalog)
    monkeypatch.setattr(mc, "_profile_cache", {})
    request = OpenAIRequest(model=model, messages=[OpenAIMessage(role="user", content="postcard")],
                            temperature=0.3, top_p=0.7, top_k=7, seed=21, n=1, max_tokens=8192, stop=["END"])
    settings = {"sampling_policy": policy, "default_max_tokens": 456}
    summary = mc.capabilities_summary(model, settings)
    assert summary["sampling"] == [] and summary["sampling_advice"] is None
    express = create_generation_config(request, settings=settings, sampling=settings)
    cookie = build_request_body("fixture-project", model, request, settings=settings)["variables"]["generationConfig"]
    assert express["response_modalities"] == cookie["responseModalities"] == ["TEXT", "IMAGE"]
    assert mc.SAMPLING_KEYS.isdisjoint(express)
    native_fields = {"temperature": 0.3, "topP": 0.7, "topK": 7, "seed": 21,
                     "candidateCount": 1, "maxOutputTokens": 8192, "stopSequences": ["END"]}
    assert native_fields.keys().isdisjoint(cookie)
    native = native_request_to_variables({"contents": [{"role": "user", "parts": [{"text": "postcard"}]}],
                                          "generationConfig": native_fields}, model, "fixture-project")
    assert native_fields.keys().isdisjoint(native["generationConfig"])
    request.n = 2
    with pytest.raises(SchemaValidationError, match="does not support n > 1"):
        validate_openai_request(request)
