"""全局设置、模型专属设置与能力摘要。"""

import asyncio
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel
from starlette.convertors import PathConvertor, register_url_convertor

import config
import model_capabilities as mc
from model_catalog import catalog_variant_ids
from console_auth import require_auth
from keepalive import keepalive_service
from model_loader import get_express_models, get_models_config
from model_resource import parse_google_model_resource
from model_settings import ModelSettingsBase, model_override_lookup_keys, model_override_receipt
from runtime_state import app_state, SettingsConflictError
from request_connection import BodyTooLargeError
from request_ingress import IngressError
from settings_validation import validate_global_settings_patch, validate_settings_patch


router = APIRouter()


class _ConsoleModelIDConvertor(PathConvertor):
    # Unlike :path, leave an empty ID and a bare ID's trailing slash to
    # Starlette's existing matching/redirect logic. Capture a nested ID's
    # trailing slash so it cannot redirect to a different configured key.
    regex = r"[^/]+(?:/[^/].*)?"


register_url_convertor("console_model_id", _ConsoleModelIDConvertor())


def _model_scope_editable(name: str) -> bool:
    # 已配置的普通名称和 Google 模型资源可编辑；其他斜线标识仅查看能力。
    return "/" not in name or parse_google_model_resource(name) is not None


async def _require_editable_model(model_name: str) -> None:
    # ASGI has already decoded the request path. Never unquote again or use
    # the leaf as a write key. Keep arbitrary bare IDs for legacy clients;
    # a literal %2F spelling is allowed only if configured as its own ID.
    if not _model_scope_editable(model_name):
        raise HTTPException(404, "Not Found")
    if "/" not in model_name and "%2f" not in model_name.lower():
        return
    if model_name not in await get_express_models():
        raise HTTPException(404, "Not Found")


def _expected_settings(patch, keys):
    expected = patch.get("_expected")
    if "_expected" not in patch:
        return None
    if not isinstance(expected, dict) or set(expected) != set(keys):
        raise ValueError("_expected 必须包含本次修改的每个字段。")
    for snapshot in expected.values():
        if (not isinstance(snapshot, dict) or type(snapshot.get("present")) is not bool
                or (snapshot["present"] and "value" not in snapshot)):
            raise ValueError("_expected 字段必须包含 present 布尔值与已存在字段的 value。")
    return expected


def _settings_conflict(exc):
    return JSONResponse(status_code=409, content={"error": str(exc), "field": exc.field})


class ModeSetting(BaseModel):
    mode: Literal["api_key", "web_proxy", "mixed"]


@router.get("/api/settings/runtime")
async def get_runtime_settings(_auth: bool = Depends(require_auth)):
    return JSONResponse(content=app_state.get_runtime_panel_summary(), headers={"Cache-Control": "no-store"})


@router.post("/api/settings/mode")
async def set_settings_mode(setting: ModeSetting, _auth: bool = Depends(require_auth)):
    mode = await asyncio.to_thread(app_state.set_channel_mode, setting.mode)
    if mode != setting.mode:
        return JSONResponse(status_code=409, content={"error": "通道模式已由另一项更改更新。", "mode": mode},
                            headers={"Cache-Control": "no-store"})
    return JSONResponse(content={"status": "success", "mode": mode}, headers={"Cache-Control": "no-store"})


@router.get("/api/settings")
async def get_settings_api(_auth: bool = Depends(require_auth)):
    return JSONResponse(content=app_state.get_settings(), headers={"Cache-Control": "no-store"})


@router.post("/api/settings")
async def update_settings_api(request: Request, _auth: bool = Depends(require_auth)):
    try:
        patch = await request.json()
    except (BodyTooLargeError, IngressError):
        raise
    except Exception:
        return JSONResponse(status_code=400, content={"error": "请求体必须是合法 JSON 对象。"})
    if not isinstance(patch, dict):
        return JSONResponse(status_code=400, content={"error": "请求体必须是 JSON 对象。"})
    error = validate_global_settings_patch(patch)
    if error:
        return JSONResponse(status_code=400, content=error)
    refresh_keys = {"cookie_auto_refresh", "cookie_refresh_interval_seconds"} & set(patch)
    refresh_changed = False
    try:
        expected = _expected_settings(patch, set(patch) & (set(config.DEFAULT_SETTINGS) - {"model_overrides"}))
        if refresh_keys:
            updated, refresh_changed = await asyncio.to_thread(
                app_state.update_settings_with_changes, patch, refresh_keys, expected=expected)
        else:
            updated = await asyncio.to_thread(app_state.update_settings, patch, expected=expected)
    except SettingsConflictError as exc:
        return _settings_conflict(exc)
    except ValueError as exc:
        return JSONResponse(status_code=400, content={"error": str(exc)})
    if refresh_changed:
        from cookie_refresh import notify_settings_changed
        notify_settings_changed()
    if {"keepalive_url", "keepalive_interval", "keepalive_allow_private"} & patch.keys():
        # 保活配置热更新：立即按新配置重启任务（清空 URL 即停止），无需重启服务。
        await keepalive_service.restart()
    return JSONResponse(content=updated, headers={"Cache-Control": "no-store"})


@router.get("/api/capabilities")
async def get_capabilities_api(_auth: bool = Depends(require_auth)):
    try:
        models = await get_express_models()
    except Exception:
        models = []
    # 能力摘要要反映该模型生效的采样策略，否则控制台提示与实际下发不一致
    # （设置基底只取一次：旧实现每个模型都全量 deepcopy 整个设置树）
    settings_base, saved_overrides = app_state.get_model_editor_settings()
    # 能力与实测目录只读取相关设置，避免每个模型复制代理池等全局列表。
    # 仍沿用同一快照的首个匹配覆盖记录，与生成请求的设置解析顺序一致。
    projection = ModelSettingsBase({
        "sampling_policy": settings_base.get("sampling_policy"),
        "anti_truncation_mode": settings_base.get("anti_truncation_mode", "off"),
        "model_overrides": settings_base.get("model_overrides"),
    })
    caps, lab_variants = {}, {}
    for model in models:
        settings = projection.settings_for(model)
        caps[model] = mc.capabilities_summary(model, settings)
        lab_variants[model] = catalog_variant_ids(model, settings)
    # 附带各模型是否已有专属参数覆盖，供前端标示
    overrides = settings_base["model_overrides"]
    # Fallback keys are presentation metadata, not owned override records.
    # The browser can recompute the effective display after saves/reset using
    # the same first-existing-record order, without changing CAS baselines.
    override_fallbacks = {}
    for m, capability in caps.items():
        if not _model_scope_editable(m):
            capability["settings_read_only"] = True
        elif fallbacks := list(model_override_lookup_keys(m))[1:]:
            override_fallbacks[m] = fallbacks
    categories = (await get_models_config()).get("categories", []) if models else []
    return JSONResponse(content={"models": models, "categories": categories, "lab_variants": lab_variants, "capabilities": caps, "overrides": overrides,
                                 "saved_overrides": saved_overrides,
                                 "override_fallbacks": override_fallbacks,
                                 "builtin_overrides": config.DEFAULT_SETTINGS["model_overrides"]},
                        headers={"Cache-Control": "no-store"})


@router.get("/api/model-overrides")
async def list_model_overrides(_auth: bool = Depends(require_auth)):
    return JSONResponse(content=app_state.get_model_overrides(), headers={"Cache-Control": "no-store"})


@router.post("/api/model-overrides/{model_name:console_model_id}")
async def save_model_override(model_name: str, request: Request, _auth: bool = Depends(require_auth)):
    await _require_editable_model(model_name)
    try:
        patch = await request.json()
    except (BodyTooLargeError, IngressError):
        raise
    except Exception:
        return JSONResponse(status_code=400, content={"error": "请求体必须是合法 JSON 对象。"})
    if not isinstance(patch, dict):
        return JSONResponse(status_code=400, content={"error": "请求体必须是 JSON 对象。"})
    # Explicit removals preserve the existing flat patch API and null semantics.
    inherit = patch.get("_inherit", [])
    if (not isinstance(inherit, list)
            or any(not isinstance(k, str) or k not in config.PER_MODEL_KEYS for k in inherit)
            or any(k in patch for k in inherit)):
        return JSONResponse(status_code=400, content={"error": "继承字段必须是合法模型参数，且不能同时赋值。"})
    # 模型专属键同样做类型/枚举校验（与全局设置共用一套规则）
    verr = validate_settings_patch(patch, keys_scope=set(config.PER_MODEL_KEYS))
    if verr:
        return JSONResponse(status_code=400, content={"error": verr["error"], "field": verr["field"]})
    # 空/全未知键的 patch 不落盘：validate_settings_patch 对 scope 外的键
    # 静默跳过，旧实现仍会执行 set_model_override——为从未设置过的模型创建
    # 空 override 条目，控制台徽标误显示「已有覆盖」且只能靠 DELETE 清除
    # （2026-10 修复）。保持 200 语义不变（既有契约：全未知键返回成功、
    # 不写入），仅消除幽灵条目。
    clean = {k: v for k, v in patch.items() if k in config.PER_MODEL_KEYS}
    try:
        expected = _expected_settings(patch, set(clean) | set(inherit))
    except ValueError as exc:
        return JSONResponse(status_code=400, content={"error": str(exc)})
    try:
        if clean or inherit:
            receipt = await asyncio.to_thread(app_state.save_model_override, model_name, clean,
                                              inherit=inherit, expected=expected)
        else:
            receipt = app_state.get_model_override_receipt(model_name)
    except SettingsConflictError as exc:
        return _settings_conflict(exc)
    return JSONResponse(content={"status": "success", "model": model_name, **receipt})


class ModelOverrideReset(BaseModel):
    expected_override: dict


@router.delete("/api/model-overrides/{model_name:console_model_id}")
async def delete_model_override(model_name: str, _auth: bool = Depends(require_auth), body: ModelOverrideReset | None = None):
    await _require_editable_model(model_name)
    # No body retains the legacy unconditional API; a supplied object must
    # contain the complete loaded baseline, even when there were no overrides.
    try:
        ok = await asyncio.to_thread(app_state.clear_model_override, model_name,
                                     expected=body.expected_override if body is not None else None)
    except SettingsConflictError as exc:
        return _settings_conflict(exc)
    return JSONResponse(
        content={
            "status": "success" if ok else "not_found",
            "model": model_name,
            # Both success and not_found left no owned fields at the reset's
            # commit point. Do not read another writer's post-reset overrides.
            **model_override_receipt(model_name, {}),
        }
    )
