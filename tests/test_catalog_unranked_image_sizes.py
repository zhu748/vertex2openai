"""Do not invent 1K when the catalog advertises only unranked image tiers."""

import pytest

import model_capabilities as mc
import model_loader
from generation_config import create_generation_config
from models import OpenAIMessage, OpenAIRequest
from routes.console_lab import LabBody, _prepare
from upstreams.cookie_request import build_request_body


@pytest.mark.parametrize(("tiers", "requested", "expected"), [
    (["8K"], None, None), (["8K"], "4K", None), (["8K"], "8k", "8K"),
    (["8K", "16K"], None, None), (["8K", "2K"], None, "2K"),
    (["8K", "2K"], "4K", "2K"), (["8K", "2K"], "8K", "8K"),
])
def test_catalog_unranked_default_but_explicit_or_ranked_match_preserved(monkeypatch, tiers, requested, expected):
    model = "gemini-4-illustrator"
    catalog = model_loader._normalize_models_config({"models": [model], "model_capabilities": {
        model: {"is_image": True, "image_sizes": tiers, "image_aspect_ratios": ["4:3"]},
    }})
    monkeypatch.setattr(model_loader, "_model_cache", catalog)
    monkeypatch.setattr(mc, "_profile_cache", {})
    prompt = "postcard --ar 4:3"
    extra = {"image_size": requested} if requested else {}
    req = OpenAIRequest(model=model, messages=[OpenAIMessage(role="user", content=prompt)], **extra)
    express = create_generation_config(req, settings={}, sampling={})
    cookie = build_request_body("local-project", model, req, settings={})["variables"]["generationConfig"]
    wanted = {"aspectRatio": "4:3"}
    if expected:
        wanted["imageSize"] = expected
        assert expected in tiers
    assert express["image_config"].model_dump(by_alias=True, exclude_none=True) == cookie["imageConfig"] == wanted
    if not requested:
        _, _, inspected, _ = _prepare(LabBody(model=model, prompt=prompt))
        assert inspected["payload"]["image_config"] == {"image_size": expected, "aspect_ratio": "4:3"}
