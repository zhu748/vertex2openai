"""Model directory variants shared by all API protocols.

Pure rules: callers supply effective settings; this module owns no runtime
state, HTTP client, synthetic transport decoder, or response delivery.
"""

from model_capabilities import (
    SUFFIX_MODES,
    get_profile,
    image_size_variant_ids,
    split_model_alias,
    supports_transport,
)
from model_resource import model_id_for_policy


def listed_suffixes(model: str, settings: dict) -> tuple[str, ...]:
    """Only per-model settings publish aliases; a plain ID never opts in."""
    selected = settings.get("anti_truncation_mode", "off")
    if selected == "off":
        return ()
    name, _ = split_model_alias(model)
    if name.lower().endswith("-search") or not supports_transport(name):
        return ()
    return tuple(suffix for suffix, mode in SUFFIX_MODES.items()
                 if suffix != "-antitruncation" and selected in (mode, "both"))


def search_variant_available(model_id: str) -> bool:
    """Search aliases are available for Gemini text models across all protocols.

    Capability profiles also recognize image families without 'image' in their
    names (for example nano-banana); checking a substring alone misses them.
    """
    lowered = model_id_for_policy(model_id).lower()
    if "gemini" not in lowered or lowered.endswith("-search"):
        return False
    return not get_profile(lowered)["is_image"]


def catalog_id_needs_settings(model_id: str) -> bool:
    """Only synthetic IDs can change membership or ownership with per-model policy."""
    return split_model_alias(model_id)[1] is not None


def catalog_variant_ids(model_id: str, settings: dict) -> list[str]:
    """Expand OpenAI/Anthropic IDs using the model's effective settings.

    Plain entries publish standard variants plus enabled synthetic transports.
    An explicit synthetic alias is published only when its mode is enabled.
    """
    plain_id, mode = split_model_alias(model_id)
    available = listed_suffixes(plain_id, settings)
    if mode is not None:
        return [model_id] if f"-antitruncation-{mode}" in available else []
    return [*standard_variant_ids(model_id),
            *(f"{model_id}{suffix}" for suffix in available)]


def standard_variant_ids(model_id: str) -> list[str]:
    """Base/search/image variants accepted by all three protocols."""
    ids = [model_id]
    if search_variant_available(model_id):
        ids.append(f"{model_id}-search")
    ids.extend(f"{model_id}{suffix}" for suffix in image_size_variant_ids(model_id))
    return ids


def native_catalog_ids(raw_models: list[str], *, exact_id: str | None = None) -> list[str]:
    """Native requests publish configured roots and their standard variants."""
    if exact_id is not None:
        # Variants only append to a root. A prefix alone is not membership;
        # unlike translated catalogs, native entries have no first-owner field.
        return [exact_id] if any(exact_id.startswith(root) and exact_id in standard_variant_ids(root)
                                 for root in raw_models) else []
    return list(dict.fromkeys(
        candidate for model_id in sorted(raw_models)
        for candidate in standard_variant_ids(model_id)
    ))
