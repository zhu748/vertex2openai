"""设置读写与每模型覆盖的 AppState 方法组（自 runtime_state.AppState 拆出）。

设置冲突判定（CAS 修订）与编辑器值比较的纯函数随组迁移；
SettingsConflictError 在此定义并由 runtime_state 重导出。
"""
import copy
import math

import config as app_config
from model_settings import ModelOverlay, ModelSettingsBase, model_override_receipt
from proxy_config import parse_proxy_list
from logger import log


class SettingsConflictError(ValueError):
    def __init__(self, field):
        self.field = field
        super().__init__(f"{field} 已被另一页面修改，请重新加载后检查草稿再保存。")

def _saved_model_map(state: dict) -> dict:
    settings = state.get("settings")
    overrides = settings.get("model_overrides") if isinstance(settings, dict) else None
    return overrides if isinstance(overrides, dict) else {}

def _same_editor_value(left: object, right: object) -> bool:
    """JSON editor baselines distinguish booleans, not int/float or signed zero."""
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(_same_editor_value(v, right[k]) for k, v in left.items())
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(_same_editor_value(a, b) for a, b in zip(left, right, strict=False))
    return isinstance(left, bool) == isinstance(right, bool) and left == right

def _check_expected_settings(current, expected):
    if expected is None:
        return
    for key, snapshot in expected.items():
        present = key in current
        if present != snapshot["present"] or (present and not _same_editor_value(current[key], snapshot.get("value"))):
            raise SettingsConflictError(key)

def same_settings_tree(before, after) -> bool:
    """Exact durable JSON equality for caches and receipts, not editor CAS."""
    if before is after:
        return True
    if type(before) is not type(after):
        return False
    if isinstance(before, dict):
        # JSON object keys are strings; changing their order is not a settings edit.
        return len(before) == len(after) and all(
            same_settings_tree(v, after.get(k, _MISSING_SETTING)) for k, v in before.items())
    if isinstance(before, (list, tuple)):
        return len(before) == len(after) and all(same_settings_tree(a, b) for a, b in zip(before, after, strict=False))
    if isinstance(before, float):
        if before == after == 0.0:
            return math.copysign(1.0, before) == math.copysign(1.0, after)
        if math.isnan(before):
            return math.isnan(after)  # unchanged values in legacy files
    return before == after

_MISSING_SETTING = object()


class SettingsMixin:
    def get_settings(self, *, committed=True) -> dict:
        """完整设置（内置默认 + 持久化覆盖），保证所有键都存在；返回深拷贝。"""
        with self._lock:
            return self._merged_settings(self._committed if committed else self._state)

    @staticmethod
    def _merged_settings(state: dict) -> dict:
        merged = copy.deepcopy(app_config.DEFAULT_SETTINGS)
        stored = state.get("settings")
        if isinstance(stored, dict):
            for k, v in stored.items():
                if k in merged:
                    if k == "model_overrides":
                        # Saved model settings override individual built-in
                        # fields. A legacy override map (or an unrelated
                        # sampling override) must not erase model defaults.
                        if isinstance(v, dict):
                            for model, override in v.items():
                                if isinstance(override, dict):
                                    merged[k].setdefault(model, {}).update(copy.deepcopy(override))
                    else:
                        if k == "meow_wrap_enabled" and not isinstance(v, bool):
                            continue
                        if k == "meow_wrap_deep_think" and not isinstance(v, bool):
                            continue
                        if k == "meow_wrap_custom_persona" and not isinstance(v, str):
                            continue
                        merged[k] = copy.deepcopy(v)
            if "proxy_urls" not in stored and "proxy_url" in stored:
                merged["proxy_urls"] = parse_proxy_list(stored["proxy_url"])
            # Migrate legacy switches before model overrides are applied.
            # An explicitly saved modern mode always wins, including request.
            if "native_thinking_mode" not in stored:
                if stored.get("hide_thoughts"):
                    merged["native_thinking_mode"] = "off"
                elif stored.get("thinking_force_console"):
                    merged["native_thinking_mode"] = "console"
        if "proxy_order" in state:
            merged.pop("proxy_url", None)
            merged.pop("proxy_urls", None)
        return merged

    @staticmethod
    def _setting_from(state, key, default=None):
        stored = state.get("settings")
        value = (stored.get(key, app_config.DEFAULT_SETTINGS.get(key, default))
                 if isinstance(stored, dict) else app_config.DEFAULT_SETTINGS.get(key, default))
        # Fast scalar path for hot runtime controls; never lend a mutable tree.
        return value if value is None or isinstance(value, (str, int, float, bool)) else copy.deepcopy(value)

    def get_setting(self, key: str, default=None, *, committed=True):
        with self._lock:
            return self._setting_from(self._committed if committed else self._state, key, default)

    def get_committed_setting(self, key: str, default=None):
        """Live runtime control; never expose a draft awaiting disk I/O."""
        with self._lock:
            return self._setting_from(self._committed, key, default)

    def get_committed_settings(self, *keys: str, when_enabled: str | None = None) -> dict:
        """Read one durable view; a disabled feature need not copy its other fields."""
        with self._lock:
            if when_enabled is not None and not self._setting_from(self._committed, when_enabled):
                return {}
            return {key: self._setting_from(self._committed, key) for key in keys}

    def get_raw_stored_setting(self, key: str, default=None, *, fallback_key: str | None = None):
        """只取**用户在控制台持久化保存过**的原始值。

        指定旧字段时，仅在新值缺失或为 None 时，从同一已提交版本读取旧值。

        与 get_setting 的区别：get_setting 在“从未保存过”时会落回
        DEFAULT_SETTINGS（其初始值可能来自环境变量），无法区分
        “保存为空”和“从未保存”。出站代理必须区分这两种情况：
        用户清空代理保存 = 明确要直连，绝不能被环境变量 PROXY_URL 抢回。
        从未保存过（返回 default/None）= 跟随环境变量初始值。
        """
        with self._lock:
            stored = self._committed.get("settings")
            if not isinstance(stored, dict):
                return default
            if fallback_key is not None and stored.get(key) is None:
                key = fallback_key
            return copy.deepcopy(stored[key]) if key in stored else default

    def update_settings(self, patch: dict, *, expected=None) -> dict:
        """合并更新设置，只接受已知键，返回更新后的完整设置。"""
        updated, _ = self.update_settings_with_changes(patch, (), expected=expected)
        return updated

    def update_settings_with_changes(self, patch: dict, watch, *, expected=None) -> tuple[dict, bool]:
        """Compare selected settings at serialized admission and durable completion."""
        if not isinstance(patch, dict):
            return self.get_settings(), False
        # Return this write's durable view, never a subsequently staged draft.
        saved = []
        with self._write_transaction(on_saved=saved.append) as commit:
            # Only None and a plain empty dict are guaranteed to have no checks.
            if expected is not None and (type(expected) is not dict or expected):
                _check_expected_settings(self.get_settings(committed=False), expected)
            previous = self.get_committed_settings(*watch) if watch else {}
            current = self._state.get("settings")
            current = dict(current) if isinstance(current, dict) else {}
            accepted = []
            for k, v in patch.items():
                if k in app_config.DEFAULT_SETTINGS and k != "model_overrides":
                    # 深拷贝入参：写侧存引用、读侧深拷贝的不对称会让复用可变
                    # dict/list 的调用方静默污染内存态（不触发落盘），防御性
                    # 对齐读侧口径（2026-10 补齐）。
                    current[k] = copy.deepcopy(v)
                    accepted.append(k)
            if "proxy_urls" in patch or "proxy_url" in patch:
                proxies = parse_proxy_list(patch.get("proxy_urls") if "proxy_urls" in patch else patch["proxy_url"])
                if "proxy_order" in self._state:
                    raise ValueError("代理已统一到代理池，请刷新页面并在代理管理中操作。")
                current["proxy_urls"] = proxies
                current["proxy_url"] = proxies[0] if proxies else ""
            intended = {key: current[key] for key in accepted} if expected is not None else {}
            self._state["settings"] = current
            commit()
        applied = saved[0]
        stored = applied.get("settings")
        # If a reload won before I/O, a guarded edit may acknowledge only the
        # actual accepted values (including canonicalized proxies). Defaults
        # in the merged response do not stand in for explicitly saved fields.
        for key, value in intended.items():
            if (not isinstance(stored, dict)
                    or not same_settings_tree(stored.get(key, _MISSING_SETTING), value)):
                raise SettingsConflictError(key)
        # A legacy-only edit writes the entire fallback order, not just its first-entry alias.
        if ("proxy_url" in intended and "proxy_urls" not in intended
                and not same_settings_tree(stored.get("proxy_urls", _MISSING_SETTING), current["proxy_urls"])):
            raise SettingsConflictError("proxy_url")
        updated = self._merged_settings(applied)
        log.info(f"[状态管理器] 已更新 {len(accepted)} 项运行时设置。")
        return updated, any(updated[key] != value for key, value in previous.items())


class ModelOverridesMixin:
    def get_model_overrides(self) -> dict:
        """Model-specific built-ins plus saved field overrides, matching execution/UI."""
        return self.get_settings()["model_overrides"]

    def get_saved_model_overrides(self) -> dict:
        """User-owned fields only; distinguish inheritance from built-in defaults."""
        with self._lock:
            return copy.deepcopy(_saved_model_map(self._committed))

    def get_model_editor_settings(self) -> tuple[dict, dict]:
        """Capabilities and both override maps must describe the same durable settings."""
        with self._lock:
            return self.get_settings(committed=True), copy.deepcopy(_saved_model_map(self._committed))

    def get_model_override_receipt(self, model_name: str) -> dict:
        with self._lock:
            saved = _saved_model_map(self._committed).get(model_name.strip(), {})
            return model_override_receipt(model_name, saved)

    def set_model_override(self, model_name: str, patch: dict, *, inherit=(), expected=None) -> dict:
        """Existing in-process callers expect just the merged override map."""
        return self.save_model_override(model_name, patch, inherit=inherit, expected=expected)["override"]

    def save_model_override(self, model_name: str, patch: dict, *, inherit=(), expected=None) -> dict:
        model_name = (model_name or "").strip()
        if not model_name or not isinstance(patch, dict):
            return model_override_receipt("", {})
        clean = {k: v for k, v in patch.items() if k in app_config.PER_MODEL_KEYS}
        applied = []
        with self._write_transaction(on_saved=applied.append) as commit:
            settings = self._state.get("settings")
            settings = dict(settings) if isinstance(settings, dict) else {}
            overrides = settings.get("model_overrides")
            overrides = dict(overrides) if isinstance(overrides, dict) else {}
            previous = overrides.get(model_name)
            previous = dict(previous) if isinstance(previous, dict) else {}
            _check_expected_settings(previous, expected)
            # Removal is explicit: null remains a valid 'do not inject' value.
            for key in inherit:
                if key in app_config.PER_MODEL_KEYS:
                    previous.pop(key, None)
            previous.update(copy.deepcopy(clean))
            if previous:
                overrides[model_name] = previous
            else:
                overrides.pop(model_name, None)
            settings["model_overrides"] = overrides
            self._state["settings"] = settings
            commit()
        saved_rows = _saved_model_map(applied[0])
        saved_row = saved_rows.get(model_name, {})
        receipt = model_override_receipt(model_name, saved_row)
        if expected is not None:
            # The public receipt flattens absent and empty rows, but an empty
            # row still owns its key and prevents selecting a fallback.
            matches = same_settings_tree(saved_row, previous) if previous else model_name not in saved_rows
        else:
            matches = receipt["saved_override"] == previous
        if not matches:
            # Explicit reload won before I/O. Keep the editor's draft and require
            # a fresh comparison instead of acknowledging a write that never landed.
            raise SettingsConflictError(model_name)
        log.info(f"[状态管理器] 已保存模型 {model_name} 的专属参数（{len(clean)} 项）。")
        return receipt

    def clear_model_override(self, model_name: str, *, expected: dict | None = None) -> bool:
        model_name = (model_name or "").strip()
        applied = []
        with self._write_transaction(on_saved=applied.append) as commit:
            settings = self._state.get("settings")
            overrides = settings.get("model_overrides") if isinstance(settings, dict) else None
            # A whole-model reset must also notice fields *added* after the
            # editor loaded. Compare user-owned values, not merged defaults.
            saved = overrides.get(model_name, {}) if isinstance(overrides, dict) else {}
            if expected is not None and not _same_editor_value(saved, expected):
                raise SettingsConflictError(model_name)
            if not isinstance(overrides, dict) or model_name not in overrides:
                return False
            overrides.pop(model_name, None)
            settings["model_overrides"] = overrides
            self._state["settings"] = settings
            commit()
        saved_rows = _saved_model_map(applied[0])
        retained = model_name in saved_rows if expected is not None else bool(saved_rows.get(model_name))
        if retained:
            raise SettingsConflictError(model_name)
        log.info(f"[状态管理器] 已清除模型 {model_name} 的专属参数。")
        return True

    def _model_view(self, model_name: str, base: dict | None) -> tuple[ModelSettingsBase, ModelOverlay]:
        key = (model_name or "").strip()
        if base is not None:
            # Catalog loops own one coherent settings snapshot; don't consult
            # (or seed) the live cache with values from that caller's snapshot.
            supplied = ModelSettingsBase(base)
            return supplied, supplied.select(key)
        with self._lock:
            revision, committed = self._model_settings_revision, self._committed
        return revision.lookup(key, committed, self._merged_settings)

    def get_model_settings(self, model_name: str, base: dict | None = None) -> dict:
        """Detached runtime policy: global settings + the first matching row, without the override catalog."""
        settings, overlay = self._model_view(model_name, base)
        return settings.project(overlay)

    def get_model_settings_with_owner(self, model_name: str, base: dict | None = None) -> tuple[dict, bool]:
        """A policy and its exact-row ownership from the same snapshot (qualified Search)."""
        settings, overlay = self._model_view(model_name, base)
        return settings.project(overlay), overlay.exact

    def get_effective_settings(self, model_name: str, base: dict | None = None) -> dict:
        """Complete caller-owned settings, including all override rows. Runtime callers need only get_model_settings."""
        settings, overlay = self._model_view(model_name, base)
        return copy.deepcopy(settings.full | overlay.fields)
