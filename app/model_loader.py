import httpx
import asyncio
import json
import time
from functools import lru_cache
from pathlib import Path
from typing import List, Dict, Optional

import config as app_config
from proxy_failover import ProxyChain
from express_fingerprint import build_direct_headers
from http_io import read_limited_bytes
from proxy_tls import build_httpx_proxy
from retry_policy import retry_after_seconds

_model_cache: Optional[Dict[str, List[str]]] = None
_cache_lock = asyncio.Lock()
_next_refresh_allowed = 0.0
_refresh_task: Optional[asyncio.Task] = None
# A custom catalog or mirror may set its own wait. Do not carry that wait onto
# unrelated URLs, nor retain unbounded configuration history across source changes.
_MAX_SOURCE_ADVISORIES = 32
_source_retry_deadlines: dict[str, float] = {}
MAX_MODELS_CONFIG_BYTES = 1024 * 1024
MODELS_FETCH_TIMEOUT_SECONDS = 20.0
DEFAULT_MODELS_CONFIG_URL = "https://raw.githubusercontent.com/zhu748/vertex2openai/main/vertexModels.json"
FALLBACK_MODELS_CONFIG_URLS = [
    "https://cdn.jsdelivr.net/gh/zhu748/vertex2openai@main/vertexModels.json",
]

_LOCAL_MODEL_FILE_CANDIDATES = [
    Path.cwd() / "vertexModels.json",
    Path(__file__).resolve().parent / "vertexModels.json",
    Path(__file__).resolve().parent.parent / "vertexModels.json",
]


def _normalize_models_config(data: object) -> Optional[Dict[str, List[str]]]:
    if not isinstance(data, dict):
        return None

    models = data.get("models")
    if isinstance(models, list):
        return {"models": list(dict.fromkeys(model.strip() for model in models
                                             if isinstance(model, str) and model.strip()))}

    legacy_express_models = data.get("vertex_express_models")
    if isinstance(legacy_express_models, list):
        return _normalize_models_config({"models": legacy_express_models})

    return None


def _load_local_models_config() -> Dict[str, List[str]]:
    for local_file in dict.fromkeys(_LOCAL_MODEL_FILE_CANDIDATES):
        try:
            if not local_file.exists():
                continue
            data = json.loads(local_file.read_text(encoding="utf-8"))
            normalized = _normalize_models_config(data)
            if normalized and normalized["models"]:
                print(f"📦 [模型配置] 已使用本地模型配置文件：{local_file}。")
                return normalized
            print(f"⚠️ [模型配置] 本地模型配置为空或结构无效，尝试下一份：{local_file}。")
        except Exception as exc:
            print(f"⚠️ [模型配置] 读取本地模型配置失败，尝试下一份 {local_file}：{exc}")
    searched = ", ".join(str(path) for path in _LOCAL_MODEL_FILE_CANDIDATES)
    print(f"❌ [模型配置] 没有可用的本地 vertexModels.json，已检查：{searched}")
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
    try:
        async with httpx.AsyncClient(**options) as client:
            # Resolution or another in-flight fetch may have installed a wait.
            if not _source_ready(url, time.monotonic()):
                raise _SourceDeferred("上游仍要求等待")
            async with client.stream("GET", url, headers=headers) as response:
                if response.status_code in (429, 503):
                    delay = retry_after_seconds(response.headers.get("retry-after"))
                    if delay:
                        # Headers are authoritative even if releasing this response fails.
                        _remember_source_wait(url, delay)
                        advised = _SourceDeferred(f"HTTP {response.status_code}，已按 Retry-After 暂停该来源")
                        raise advised
                response.raise_for_status()
                return json.loads(await read_limited_bytes(response, MAX_MODELS_CONFIG_BYTES))
    except Exception as exc:
        if advised is not None and exc is not advised:
            # A teardown transport error must not turn an advised source into
            # an immediate retry on another exit. Caller cancellation still wins.
            raise advised from exc
        raise


async def fetch_and_parse_models_config() -> Optional[Dict[str, List[str]]]:
    client_args = {"timeout": 20.0, "trust_env": False}
    if app_config.SSL_CERT_FILE:
        client_args["verify"] = app_config.SSL_CERT_FILE
    chain = ProxyChain()
    fp_headers = build_direct_headers()
    for index, url in enumerate(_model_sources(), start=1):
        if not _source_ready(url, time.monotonic()):
            continue
        print(f"🌐 [模型配置] 正在获取远程模型配置（第 {index} 个地址）：{url}")
        try:
            async def fetch(raw, resolved, url=url):  # B023：默认参数绑定循环变量（同迭代调用，防延迟绑定回归）
                options = dict(client_args)
                if resolved:
                    options["proxy"] = build_httpx_proxy(resolved, verify=app_config.SSL_CERT_FILE or True)
                return await _fetch_source(url, options, fp_headers)
            async with asyncio.timeout(MODELS_FETCH_TIMEOUT_SECONDS):
                normalized = _normalize_models_config(await chain.run(fetch))
            if normalized and normalized["models"]:
                print(f"✅ [模型配置] 远程模型配置加载成功，共 {len(normalized['models'])} 个模型。")
                return normalized
            print(f"⚠️ [模型配置] 远程模型配置为空或结构无效，准备尝试下一个地址：{url}")
        except (httpx.HTTPStatusError, _SourceDeferred) as exc:
            detail = str(exc) if isinstance(exc, _SourceDeferred) else f"HTTP {exc.response.status_code}"
            print(f"⚠️ [模型配置] 远程模型配置地址返回 {detail}，准备尝试下一个地址：{url}")
        except httpx.RequestError as exc:
            print(f"⚠️ [模型配置] 获取远程模型配置失败，准备尝试下一个地址。网络错误：{exc}")
        except json.JSONDecodeError as exc:
            print(f"⚠️ [模型配置] 远程模型配置不是有效 JSON，准备尝试下一个地址。解析错误：{exc}")
        except Exception as exc:
            print(f"⚠️ [模型配置] 加载远程模型配置时出现异常，准备尝试下一个地址：{exc}")
    print("⚠️ [模型配置] 所有远程地址都不可用，保留当前模型缓存。")
    return None


async def get_models_config() -> Dict[str, List[str]]:
    global _model_cache
    if _model_cache is not None:
        return _model_cache
    async with _cache_lock:
        if _model_cache is None:
            print("📦 [模型配置] 缓存为空，正在初始化模型列表。")
            _model_cache = _load_local_models_config()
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
        print("🔄 [模型配置] 正在刷新模型配置缓存。")
        try:
            new_config = await fetch_and_parse_models_config()
        except Exception as exc:
            print(f"⚠️ [模型配置] 刷新失败，保留当前缓存：{type(exc).__name__}: {exc}")
            new_config = None
        ok = bool(new_config and new_config.get("models"))
        _next_refresh_allowed = time.monotonic() + (3600 if ok else 300)
        if ok:
            _model_cache = new_config
            print("✅ [模型配置] 模型配置缓存刷新成功。")
            return True
        print("❌ [模型配置] 模型配置缓存刷新失败。")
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
    _source_key.cache_clear()
