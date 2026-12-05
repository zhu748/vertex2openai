"""Model discovery for the OpenAI and Anthropic compatibility interfaces."""

from collections.abc import Callable, Iterable, Iterator, Mapping

from catalog_availability import CatalogAvailability
from claude_protocol import (
    CANONICAL_CLAUDE_MODELS, anthropic_models_payload, canonical_claude_targets,
    is_claude_catalog_alias_target, resolve_claude_model,
)
from model_capabilities import split_model_alias
from model_catalog import catalog_id_needs_settings, catalog_variant_ids
from model_loader import get_express_models
from model_settings import ModelSettingsBase
from runtime_state import app_state


def _root_variants(model: str, settings: ModelSettingsBase) -> list[str]:
    plain_id, _ = split_model_alias(model)
    # Catalog aliases read per-model fields only, never the global mode.
    return catalog_variant_ids(model, settings.select(plain_id.strip()).fields)


def translated_variants(models: Iterable[str], availability: CatalogAvailability,
                        settings_base: dict) -> Iterator[tuple[str, str]]:
    """Publish reachable variants in catalog order with one settings projection."""
    settings = ModelSettingsBase(settings_base)
    for model in models:
        if availability.supports_translated(model):
            for variant in _root_variants(model, settings):
                yield model, variant


def exact_translated_root(models: Iterable[str], availability: CatalogAvailability, model_id: str,
                          get_settings: Callable[[], dict]) -> str | None:
    # Published variants only append to the configured root. A prefix alone
    # does not establish eligibility or prove the variant is actually listed.
    possible = [root for root in models if model_id.startswith(root)]
    settings = None
    for root in possible:
        if not availability.supports_translated(root):
            continue
        if settings is None:
            # Even a settings-gated ID cannot own an unreachable catalog row.
            settings = ModelSettingsBase(get_settings() if catalog_id_needs_settings(model_id) else {})
        if model_id in _root_variants(root, settings):
            return root
    return None


async def available_models() -> list[str]:
    """An unavailable catalog leaves Claude alias resolution on its existing defaults."""
    try:
        return list(await get_express_models() or [])
    except Exception:
        return []


def reachable_alias_candidates(models: list[str], availability: CatalogAvailability) -> list[str]:
    return [model for model in models if isinstance(model, str)
            and is_claude_catalog_alias_target(model) and availability.supports_translated(model)]


def _alias_targets(models: list[str], availability: CatalogAvailability, alias: str | None = None) -> dict[str, str]:
    candidates = reachable_alias_candidates(models, availability)
    if not candidates:
        return {}
    if alias is None:
        return canonical_claude_targets(candidates)
    return {alias: resolve_claude_model(alias, candidates)[1]}


async def anthropic_models_data(express_key_manager, *, model_id: str | None = None,
                                page_query: Mapping[str, str] | None = None) -> dict:
    availability = CatalogAvailability.read(app_state, express_key_manager)
    if not availability.has_translated_route:
        return anthropic_models_payload([], [], alias_targets={}, page_query=page_query)
    models = await available_models()
    if model_id is None:
        targets = _alias_targets(models, availability)
        variants = [variant for _, variant in translated_variants(models, availability, app_state.get_settings())]
    elif model_id in CANONICAL_CLAUDE_MODELS:
        # Only a reachable chat target publishes this alias, even if a raw
        # catalog row has the same name. Never fall back to that raw row.
        targets = _alias_targets(models, availability, model_id)
        variants = []
    else:
        targets = {}
        # Explicit targets and variants need no raw rows in the renderer.
        # Exhausting the iterator releases the full catalog before policy is copied.
        roots = iter(models)
        models = []
        root = exact_translated_root(roots, availability, model_id, app_state.get_settings)
        variants = [model_id] if root is not None else []
    return anthropic_models_payload(models, variants, alias_targets=targets, page_query=page_query)
