"""Model discovery for the OpenAI and Anthropic compatibility interfaces."""

from collections.abc import Iterable, Iterator

from catalog_availability import CatalogAvailability
from claude_protocol import (
    CANONICAL_CLAUDE_MODELS, anthropic_models_payload, is_claude_catalog_alias_target, resolve_claude_model,
)
from model_capabilities import split_model_alias
from model_catalog import catalog_variant_ids
from model_loader import get_express_models
from model_settings import ModelSettingsBase
from runtime_state import app_state


def translated_variants(models: Iterable[str], availability: CatalogAvailability,
                        settings_base: dict) -> Iterator[tuple[str, str]]:
    """Use one settings projection for an entire list or retrieval request."""
    settings = ModelSettingsBase(settings_base)
    for model in models:
        if availability.supports_translated(model):
            plain_id, _ = split_model_alias(model)
            # Catalog aliases read per-model fields only. Unmatched rows must
            # not inherit the global anti-truncation mode or copy unrelated settings.
            policy = settings.select(plain_id.strip()).fields
            for variant in catalog_variant_ids(model, policy):
                yield model, variant


async def available_models() -> list[str]:
    """An unavailable catalog leaves Claude alias resolution on its existing defaults."""
    try:
        return list(await get_express_models() or [])
    except Exception:
        return []


def reachable_alias_candidates(models: list[str], availability: CatalogAvailability) -> list[str]:
    return [model for model in models if isinstance(model, str)
            and is_claude_catalog_alias_target(model) and availability.supports_translated(model)]


async def anthropic_models_data(express_key_manager) -> dict:
    availability = CatalogAvailability.read(app_state, express_key_manager)
    if not availability.has_translated_route:
        return anthropic_models_payload([], [], alias_targets={})
    models = await available_models()
    candidates = reachable_alias_candidates(models, availability)
    targets = ({alias: resolve_claude_model(alias, candidates)[1] for alias in CANONICAL_CLAUDE_MODELS}
               if candidates else {})
    variants = [variant for _, variant in translated_variants(models, availability, app_state.get_settings())]
    return anthropic_models_payload(models, variants, alias_targets=targets)
