import httpx
import asyncio
import json
import re
import time
from collections import OrderedDict
from functools import lru_cache
from pathlib import Path
from typing import Any, List, Optional, TypedDict, NotRequired

import config as app_config
from proxy_failover import ProxyChain
from proxy_resolver import ProxyResolveError
from express_fingerprint import build_direct_headers
from http_io import read_limited_bytes
from proxy_tls import build_httpx_proxy
from capability_overrides import set_override_source
from retry_policy import retry_after_seconds
from logger import log

class ModelCategory(TypedDict):
    label: str
    models: list[str]
    id: NotRequired[str]
    capabilities: NotRequired[dict[str, Any]]


class ModelCatalog(TypedDict):
    models: list[str]
    categories: NotRequired[list[ModelCategory]]
    capability_overrides: NotRequired[dict[str, dict[str, Any]]]
    default_capabilities: NotRequired[dict[str, Any]]


_model_cache: Optional[ModelCatalog] = None
_cache_lock = asyncio.Lock()
_next_refresh_allowed = 0.0
_refresh_task: Optional[asyncio.Task] = None
# A custom catalog or mirror may set its own wait. Do not carry that wait onto
# unrelated URLs, nor retain unbounded configuration history across source changes.
_MAX_SOURCE_ADVISORIES = 32
_source_retry_deadlines: dict[str, float] = {}
_source_validators: OrderedDict[str, tuple[str, ModelCatalog]] = OrderedDict()
MODELS_REFRESH_SECONDS = 60
MODELS_FAILURE_REFRESH_SECONDS = 15
MAX_MODELS_CONFIG_BYTES = 1024 * 1024
MODELS_FETCH_TIMEOUT_SECONDS = 20.0
DEFAULT_MODELS_CONFIG_URL = "https://raw.githubusercontent.com/zhu748/vertex2openai/main/vertexModels.json"
GITHUB_MODELS_CONFIG_URL = "https://api.github.com/repos/zhu748/vertex2openai/contents/vertexModels.json?ref=main"
FALLBACK_MODELS_CONFIG_URLS = [
    GITHUB_MODELS_CONFIG_URL,
    "https://cdn.jsdelivr.net/gh/zhu748/vertex2openai@main/vertexModels.json",
]

_LOCAL_MODEL_FILE_CANDIDATES = [
    Path.cwd() / "vertexModels.json",
    Path(__file__).resolve().parent / "vertexModels.json",
    Path(__file__).resolve().parent.parent / "vertexModels.json",
]


def _clean_capabilities_dict(raw: object) -> dict[str, Any]:
    if not isinstance(raw, dict):
        return {}
    capabilities = {}
    if isinstance(raw.get("thinking_levels"), list):
        levels = [level.strip().lower() for level in raw["thinking_levels"]
                  if isinstance(level, str) and level.strip()]
        if levels:
            capabilities["thinking_levels"] = list(dict.fromkeys(levels))
    if "max_nonstream_output_tokens" in raw:
        value = raw["max_nonstream_output_tokens"]
        if value is None:
            capabilities["max_nonstream_output_tokens"] = None
        elif not isinstance(value, bool):  # A JSON switch is not a one-token ceiling.
            try:
                token_limit = int(value)
                if token_limit > 0:
                    capabilities["max_nonstream_output_tokens"] = token_limit
            except (TypeError, ValueError):
                pass
    for key in ("supports_search", "supports_stream_fc_args", "requires_user_last_turn", "is_image",
                "sampling_deprecated"):
        if type(raw.get(key)) is bool:
            capabilities[key] = raw[key]
    for key in ("image_sizes", "image_aspect_ratios"):
        values = raw.get(key)
        if isinstance(values, list):
            cleaned = list(dict.fromkeys(value.strip() for value in values
                                         if isinstance(value, str) and value.strip()))
            if cleaned:
                capabilities[key] = cleaned
    if isinstance(raw.get("family"), str) and raw["family"].strip():
        capabilities["family"] = raw["family"].strip().lower()
    return capabilities


def _merge_capabilities(base: dict[str, Any], update: dict[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    merged.update(update)
    return merged


def _normalize_models_config(data: object) -> ModelCatalog | None:
    if not isinstance(data, dict):
        return None

    raw_groups = data.get("categories")
    categories = []
    assigned: set[str] = set()
    capability_overrides: dict[str, dict[str, Any]] = {}
    ordered_models = []
    for index, group in enumerate(raw_groups if isinstance(raw_groups, list) else ()):
        if not isinstance(group, dict) or not isinstance(group.get("models"), list):
            continue
        group_id = group.get("id")
        group_id = group_id.strip() if isinstance(group_id, str) and group_id.strip() else f"group-{index + 1}"
        label = group.get("label")
        label = label.strip() if isinstance(label, str) and label.strip() else group_id
        names = list(dict.fromkeys(name.strip() for name in group["models"]
                                   if isinstance(name, str) and name.strip()))
        if names:
            category_capabilities = _clean_capabilities_dict(group.get("capabilities"))
            unique_names = [name for name in names if name not in assigned]
            if unique_names:
                category = {"id": group_id[:120], "label": label[:120], "models": unique_names}
                if category_capabilities:
                    category["capabilities"] = category_capabilities
                categories.append(category)
                assigned.update(unique_names)
                ordered_models.extend(unique_names)
                if category_capabilities:
                    for name in unique_names:
                        key = name.lower()
                        capability_overrides[key] = _merge_capabilities(
                            capability_overrides.get(key, {}), category_capabilities)

    raw_models = data.get("models")
    if not isinstance(raw_models, list):
        raw_models = data.get("vertex_express_models")
    if not isinstance(raw_models, list) and not categories:
        return None
    if isinstance(raw_models, list):
        for name in raw_models:
            if isinstance(name, str) and name.strip() and name.strip() not in assigned:
                normalized = name.strip()
                ordered_models.append(normalized)
                assigned.add(normalized)
    raw_per_model = data.get("model_capabilities") or data.get("capability_overrides")
    if isinstance(raw_per_model, dict):
        for model, raw_capabilities in raw_per_model.items():
            if not isinstance(model, str) or not model.strip():
                continue
            cleaned = _clean_capabilities_dict(raw_capabilities)
            if cleaned:
                key = model.strip().lower()
                capability_overrides[key] = _merge_capabilities(capability_overrides.get(key, {}), cleaned)
    defaults = _clean_capabilities_dict(data.get("default_capabilities"))
    result: ModelCatalog = {"models": ordered_models}
    if categories:
        result["categories"] = categories
    if capability_overrides:
        result["capability_overrides"] = capability_overrides
    if defaults:
        result["default_capabilities"] = defaults
    return result


def _merge_models_config(remote: ModelCatalog, local: ModelCatalog) -> ModelCatalog:
    """Keep local ordering and category ownership while merging remote catalog additions."""
    local_categories = local.get("categories", [])
    local_assigned = {name for category in local_categories for name in category["models"]}
    categories: dict[str, dict[str, Any]] = {}
    order: list[str] = []
    for category in local_categories:
        category_id = category["id"]
        categories[category_id] = dict(category, models=list(category["models"]))
        order.append(category_id)
    for category in remote.get("categories", []):
        category_id = category["id"]
        remote_names = [name for name in category["models"] if name not in local_assigned]
        if category_id in categories:
            current = categories[category_id]
            current["models"] = list(dict.fromkeys((*current["models"], *remote_names)))
            if category.get("capabilities"):
                current["capabilities"] = _merge_capabilities(
                    category["capabilities"], current.get("capabilities", {}))
        elif remote_names:
            categories[category_id] = dict(category, models=remote_names)
            order.append(category_id)

    merged_categories = [categories[category_id] for category_id in order if categories[category_id]["models"]]
    models = list(dict.fromkeys(
        [name for category in merged_categories for name in category["models"]]
        + remote.get("models", []) + local.get("models", [])))
    overrides: dict[str, dict[str, Any]] = {}
    for source in (remote, local):
        for model, capabilities in source.get("capability_overrides", {}).items():
            overrides[model] = _merge_capabilities(overrides.get(model, {}), capabilities)
    merged: ModelCatalog = {"models": models}
    if merged_categories:
        merged["categories"] = merged_categories
    if overrides:
        merged["capability_overrides"] = overrides
    defaults = _merge_capabilities(remote.get("default_capabilities", {}), local.get("default_capabilities", {}))
    if defaults:
        merged["default_capabilities"] = defaults
    return merged


def _load_local_models_config() -> ModelCatalog:
    for local_file in dict.fromkeys(_LOCAL_MODEL_FILE_CANDIDATES):
        try:
            if not local_file.exists():
                continue
            data = json.loads(local_file.read_text(encoding="utf-8"))
            normalized = _normalize_models_config(data)
            if normalized and normalized["models"]:
                log.info(f"[模型配置] 已使用本地模型配置文件：{local_file}。")
                return normalized
            log.warn(f"[模型配置] 本地模型配置为空或结构无效，尝试下一份：{local_file}。")
        except (OSError, ValueError, TypeError, RecursionError) as exc:
            log.warn(f"[模型配置] 读取本地模型配置失败，尝试下一份 {local_file}：{exc}")
    searched = ", ".join(str(path) for path in _LOCAL_MODEL_FILE_CANDIDATES)
    log.error(f"[模型配置] 没有可用的本地 vertexModels.json，已检查：{searched}")
    return {"models": []}


def _model_sources() -> tuple[str, ...]:
    primary = app_config.MODELS_CONFIG_URL or DEFAULT_MODELS_CONFIG_URL
    if primary != DEFAULT_MODELS_CONFIG_URL:
        return (primary,)
    return tuple(dict.fromkeys((primary, *FALLBACK_MODELS_CONFIG_URLS)))


@lru_cache(maxsize=_MAX_SOURCE_ADVISORIES)
def _source_key(url: str) -> str | None:
    # While all sources are held every catalog read checks this gate, not just
    # each hourly refresh. Normalize configured spellings once, within a bound.
    try:
        target = httpx.URL(url)
        # The fragment is not sent. Keep the entire wire path and query, and
        # treat a default port or an implicit "/" like the actual request.
        return str(target.copy_with(raw_path=target.raw_path, fragment=None))
    except httpx.InvalidURL:
        return None  # Keep the existing request-layer handling of a malformed URL.


def _source_ready(url: str, now: float) -> bool:
    if _source_retry_deadlines and (key := _source_key(url)) in _source_retry_deadlines:
        if _source_retry_deadlines[key] > now:
            return False
        del _source_retry_deadlines[key]
    return True


def _remember_source_wait(url: str, delay: float) -> None:
    key = _source_key(url)
    if key is None:
        return
    now = time.monotonic()
    for expired in [source for source, stop in _source_retry_deadlines.items() if stop <= now]:
        del _source_retry_deadlines[expired]
    previous = _source_retry_deadlines.pop(key, now)
    _source_retry_deadlines[key] = max(previous, now + delay)
    if len(_source_retry_deadlines) > _MAX_SOURCE_ADVISORIES:
        del _source_retry_deadlines[next(iter(_source_retry_deadlines))]


def _refresh_due() -> bool:
    now = time.monotonic()
    return now >= _next_refresh_allowed and (
        not _source_retry_deadlines or any(_source_ready(url, now) for url in _model_sources()))


class _SourceDeferred(Exception):
    """A catalog source's own wait is not a failed outbound proxy."""


async def _fetch_source(url, options, headers):
    advised = None
    key = _source_key(url)
    cached = _source_validators.get(key)
    headers = dict(headers)
    if url == GITHUB_MODELS_CONFIG_URL:
        headers["accept"] = "application/vnd.github.raw+json"
    if cached:
        headers["if-none-match"] = cached[0]
    try:
        async with httpx.AsyncClient(**options) as client:
            # Resolution or another in-flight fetch may have installed a wait.
            if not _source_ready(url, time.monotonic()):
                raise _SourceDeferred("上游仍要求等待")
            async with client.stream("GET", url, headers=headers) as response:
                if response.status_code == 304 and cached:
                    if _source_validators.get(key) is cached:
                        _source_validators.move_to_end(key)
                    log.info("[模型配置] 远程模型配置未变更（HTTP 304）。")
                    return cached[1]
                if response.status_code in (429, 503):
                    delay = retry_after_seconds(response.headers.get("retry-after"))
                    if delay:
                        # Headers are authoritative even if releasing this response fails.
                        _remember_source_wait(url, delay)
                        advised = _SourceDeferred(f"HTTP {response.status_code}，已按 Retry-After 暂停该来源")
                        raise advised
                response.raise_for_status()
                data = json.loads(await read_limited_bytes(response, MAX_MODELS_CONFIG_BYTES))
                catalog = _normalize_models_config(data)
                etag = (response.headers or {}).get("etag")
                if key is not None and catalog and catalog["models"]:
                    _source_validators.pop(key, None)
                    if etag:
                        _source_validators[key] = (etag, catalog)
                        if len(_source_validators) > _MAX_SOURCE_ADVISORIES:
                            _source_validators.popitem(last=False)
                return catalog
    except Exception as exc:
        if advised is not None and exc is not advised:
            # A teardown transport error must not turn an advised source into
            # an immediate retry on another exit. Caller cancellation still wins.
            raise advised from exc
        raise


async def fetch_and_parse_models_config() -> ModelCatalog | None:
    client_args = {"timeout": 20.0, "trust_env": False}
    if app_config.SSL_CERT_FILE:
        client_args["verify"] = app_config.SSL_CERT_FILE
    try:
        chain = ProxyChain()
        chain.auto_disable = False
    except ProxyResolveError as exc:
        log.warn(f"[模型配置] {exc} 保留当前模型缓存。")
        return None
    fp_headers = build_direct_headers()
    for index, url in enumerate(_model_sources(), start=1):
        if not _source_ready(url, time.monotonic()):
            continue
        log.info(f"[模型配置] 正在获取远程模型配置（第 {index} 个地址）：{url}")
        try:
            async def fetch(raw, resolved, url=url):  # B023：默认参数绑定循环变量（同迭代调用，防延迟绑定回归）
                options = dict(client_args)
                if resolved:
                    options["proxy"] = build_httpx_proxy(resolved, verify=app_config.SSL_CERT_FILE or True)
                return await _fetch_source(url, options, fp_headers)
            async with asyncio.timeout(MODELS_FETCH_TIMEOUT_SECONDS):
                normalized = await chain.run(fetch)
            if normalized and normalized["models"]:
                merged = _merge_models_config(normalized, _load_local_models_config())
                category_count = len(merged.get("categories", []))
                log.info(f"[模型配置] 远程模型配置加载成功，合并后共 {len(merged['models'])} 个模型和 "
                      f"{category_count} 个分类。")
                return merged
            log.warn(f"[模型配置] 远程模型配置为空或结构无效，准备尝试下一个地址：{url}")
        except (httpx.HTTPStatusError, _SourceDeferred) as exc:
            detail = str(exc) if isinstance(exc, _SourceDeferred) else f"HTTP {exc.response.status_code}"
            log.warn(f"[模型配置] 远程模型配置地址返回 {detail}，准备尝试下一个地址：{url}")
        except httpx.RequestError as exc:
            log.warn(f"[模型配置] 获取远程模型配置失败，准备尝试下一个地址。网络错误：{exc}")
        except json.JSONDecodeError as exc:
            log.warn(f"[模型配置] 远程模型配置不是有效 JSON，准备尝试下一个地址。解析错误：{exc}")
        except Exception as exc:
            log.warn(f"[模型配置] 加载远程模型配置时出现异常，准备尝试下一个地址：{exc}")
    log.warn("[模型配置] 所有远程地址都不可用，保留当前模型缓存。")
    return None



def _current_capability_overrides() -> dict[str, dict[str, Any]]:
    """供 model_capabilities 取按模型能力覆盖：清单已装载读缓存，否则读本地清单。"""
    catalog = _model_cache if _model_cache is not None else _with_default_capabilities(_load_local_models_config())
    return catalog.get("capability_overrides", {})


def _with_default_capabilities(catalog: ModelCatalog) -> ModelCatalog:
    defaults = catalog.get("default_capabilities")
    if not defaults:
        return catalog
    older_names = {"gemini-image", "gemini-live", "gemini-pro", "gemini-flash", "gemini-embedding"}
    overrides = {key: defaults for model in catalog["models"]
                 if re.fullmatch(r"gemini-[a-z]+", key := model.lower()) and key not in older_names}
    return {**catalog, "capability_overrides": {**overrides, **catalog.get("capability_overrides", {})}}


# 两个模块互不导入，经 capability_overrides 的来源登记衔接（避免循环依赖）。
set_override_source(_current_capability_overrides)


async def get_models_config() -> ModelCatalog:
    global _model_cache
    if _model_cache is not None:
        return _model_cache
    async with _cache_lock:
        if _model_cache is None:
            log.info("[模型配置] 缓存为空，正在初始化模型列表。")
            _model_cache = _with_default_capabilities(_load_local_models_config())
    return _model_cache


async def get_express_models() -> List[str]:
    config = await get_models_config()
    schedule_models_refresh()
    return list(config.get("models", []))


async def refresh_models_config_cache() -> bool:
    global _model_cache, _next_refresh_allowed
    async with _cache_lock:
        if not _refresh_due():
            return bool(_model_cache)
        log.info("[模型配置] 正在刷新模型配置缓存。")
        try:
            new_config = await fetch_and_parse_models_config()
        except Exception as exc:
            log.warn(f"[模型配置] 刷新失败，保留当前缓存：{type(exc).__name__}: {exc}")
            new_config = None
        ok = bool(new_config and new_config.get("models"))
        _next_refresh_allowed = time.monotonic() + (
            MODELS_REFRESH_SECONDS if ok else MODELS_FAILURE_REFRESH_SECONDS)
        if ok:
            new_config = _with_default_capabilities(new_config)
            if new_config != _model_cache:
                _model_cache = new_config
                from model_capabilities import clear_profile_cache
                clear_profile_cache()
            log.info("[模型配置] 模型配置缓存刷新成功。")
            return True
        log.error("[模型配置] 模型配置缓存刷新失败。")
        return False


def schedule_models_refresh() -> None:
    """统一所有模型列表入口的后台刷新；请求直接使用当前缓存。"""
    global _refresh_task
    if not _refresh_due():
        return
    if _refresh_task is None or _refresh_task.done():
        _refresh_task = asyncio.create_task(refresh_models_config_cache())


async def close_models_refresh() -> None:
    global _refresh_task, _next_refresh_allowed
    if _refresh_task is not None:
        if not _refresh_task.done():
            _refresh_task.cancel()
        await asyncio.gather(_refresh_task, return_exceptions=True)
        _refresh_task = None
    _next_refresh_allowed = 0.0
    _source_retry_deadlines.clear()
    _source_validators.clear()
    _source_key.cache_clear()
