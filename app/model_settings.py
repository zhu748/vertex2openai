"""Resolve model settings and cache projections within a committed settings revision."""

import copy
import threading
from collections.abc import Callable, Iterator
from typing import NamedTuple

import config as app_config
from model_capabilities import _strip_known_suffixes
from model_resource import model_id_for_policy


def model_override_lookup_keys(key: str) -> Iterator[str]:
    """Exact key first, then normalized alias and typed resource fallbacks."""
    yield key
    stripped = _strip_known_suffixes(key)
    if stripped != key:
        yield stripped
    if (leaf := model_id_for_policy(key)) != key:
        yield leaf
        if (stripped_leaf := _strip_known_suffixes(leaf)) != leaf:
            yield stripped_leaf


_SCALAR_TYPES = frozenset((type(None), bool, int, float, str))


def _nested_keys(values: dict) -> tuple:
    # Legacy disk imports and in-process callers can supply structured values
    # even for normally scalar settings. Never lend one of them to a request.
    return tuple(k for k, v in values.items() if type(v) not in _SCALAR_TYPES)


class ModelOverlay(NamedTuple):
    fields: dict
    nested: tuple
    exact: bool


_INHERITED = ModelOverlay({}, (), False)


class ModelSettingsBase:
    """One private settings tree. Publish only owned dicts, never these references."""

    def __init__(self, settings: dict):
        # A legacy global anti-truncation value must not publish aliases for
        # every model. Only a matching model row (including built-ins) may do so.
        self.full = dict(settings, anti_truncation_mode="off")
        self.globals = self.full.copy()
        self.overrides = self.globals.pop("model_overrides", None) or {}
        self.nested = _nested_keys(self.globals)

    def select(self, key: str) -> ModelOverlay:
        for candidate in model_override_lookup_keys(key):
            row = self.overrides.get(candidate)
            if isinstance(row, dict):  # An empty or unknown-fields-only row still owns this key.
                fields = {k: row[k] for k in app_config.PER_MODEL_KEYS if k in row}
                return ModelOverlay(fields, _nested_keys(fields), candidate == key)
        return _INHERITED

    def project(self, overlay: ModelOverlay) -> dict:
        # Copy only the globals and this model's fields. Neither work nor the
        # size of the result should depend on the number of unrelated rows.
        result = self.globals.copy()
        for k in self.nested:
            result[k] = copy.deepcopy(result[k])
        result.update(overlay.fields)
        for k in overlay.nested:
            result[k] = copy.deepcopy(result[k])
        return result

    def settings_for(self, model: str) -> dict:
        return self.project(self.select(model.strip()))


class ModelSettingsRevision:
    """A lazy base and bounded per-key deltas, not a retained AppState/credential snapshot."""

    def __init__(self):
        self.lock = threading.Lock()
        self.base: ModelSettingsBase | None = None
        self.cache: dict[str, ModelOverlay] = {}

    def lookup(self, key: str, committed: dict, merge: Callable[[dict], dict]) -> tuple[ModelSettingsBase, ModelOverlay]:
        # Only readers of this revision share this lock. A writer/reload can
        # publish a new revision while the old merge runs; the old reader
        # finishes with its old view, without ever filling the new cache.
        with self.lock:
            if self.base is None:
                self.base = ModelSettingsBase(merge(committed))
            overlay = self.cache.get(key)
            if overlay is None:
                overlay = self.base.select(key)
                if len(self.cache) >= 512:
                    self.cache.pop(next(iter(self.cache)))
                self.cache[key] = overlay
            return self.base, overlay


def model_override_receipt(model_name: str, saved: dict) -> dict:
    """A single model's effective defaults and the fields actually owned by its editor."""
    own = saved if isinstance(saved, dict) else {}
    builtin = app_config.DEFAULT_SETTINGS["model_overrides"].get(model_name.strip(), {})
    return {"override": copy.deepcopy({**builtin, **own}), "saved_override": copy.deepcopy(own)}
