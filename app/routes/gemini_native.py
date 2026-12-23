"""Gemini 原生 API 格式透传路由（/v1beta & /v1 双前缀）。

为什么需要它：本服务此前只暴露 OpenAI 兼容接口（/v1/chat/completions），
而 Gemini 原生生态（Google AI SDK、Cherry Studio、LobeChat、各种支持
Gemini 直连的客户端）说的是另一套协议：

    POST /v1beta/models/{model}:generateContent      （非流式）
    POST /v1beta/models/{model}:streamGenerateContent?alt=sse （SSE 流式）
    POST /v1beta/models/{model}:countTokens
    GET  /v1beta/models                              （模型列表）

本模块默认把这些端点按原协议透传到 Gemini Express（api_key）。
仅显式强制思考档位、命名变体或上游缺签兜底有局部改写；
tools / function calling / safetySettings / cachedContent / responseSchema
等字段是否可用取决于上游模型与端点；
认证从本服务 Key 替换为 Express Key。

实现要点：
- 认证兼容三种原生写法：Authorization: Bearer、x-goog-api-key、?key=
  （值必须等于本服务的 API_KEY，否则 401）。
- Key 池轮询/随机、location 钉定、出站代理全部复用现有 Express 通道逻辑。
- 模型路径拼接对齐 SDK 的 t_model()：完整资源路径（projects/ 等开头）
  原样透传，不再叠加 publishers 前缀（旧版双重前缀会让上游直接返回
  404 空 body，客户端只能显示 Unknown error: 404）。
- 上游 URL 钉 v1beta1（SDK 在 vertex 模式的真实默认 api_version；写死
  v1 会让流式请求拿到非 SSE 载荷，客户端无限转圈且无任何报错）。
- 出站可观测性：上游响应摘要日志（状态码 + content-type，
  debug_outbound 时附完整 URL）、SSE 形态异常告警、流式转发完成/中止日志。
- 上游响应（含错误）状态码与 body 原样转发；流式以原始字节流转发 SSE。
- 429/5xx 按控制台次数与间隔重新选 Key 重试，单 Key / 池轮转后仍可重试；钉定路径失败
  （404 Publisher model not found / 403 requires billing）自动退回
  裸模型名重试一次，与 OpenAI 兼容通道的 fallback 行为对齐。
- 模型列表用内部模型清单映射成 Gemini 原生格式（models/get 也支持）。

通道选择（尊重控制台的通道模式开关）：api_key / mixed 模式下有 Express Key 时**字节级
透传**（上述保真要点全部成立）；没有 Key 但配置了 Cookie 账号时，generateContent /
streamGenerateContent 改走 Cookie 通道**协议级桥接**（upstreams/cookie_native.py：原生
JSON → batchGraphql 转码、响应重组回原生形状，countTokens / embedContent 不支持）。
web_proxy（Cookie 模式）下即使同时存在 Express Key，generateContent /
streamGenerateContent 也优先走 Cookie 桥接（旧实现只看"有没有 Key"，Cookie 模式被
Key 霸占）；Cookie 桥接不支持的操作在有 Key 时回退 Key 透传。两者皆无时返回明确错误。
"""

import time
import json
from dataclasses import dataclass
from typing import Callable
from urllib.parse import parse_qs, quote

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from fastapi.responses import Response
from starlette.requests import ClientDisconnect

from admission import GenerationCapacityError, ManagedStreamingResponse
from auth import get_gemini_auth
from catalog_availability import CatalogAvailability, NativeMethods
from catalog_pagination import CatalogPageError, gemini_model_page
from protocol_errors import NativeAPIError as NativeAPIError, google_error_body, native_error as _native_error
from express_fingerprint import sdk_label
from logger import log, stats
from native_thinking import forced_native_generation, native_generation_fields, rewrite_native_generation
from model_loader import get_express_models
from retry_policy import note_retry_deadline
from request_connection import ClientConnection, LocalDisconnectJSONResponse
from request_errors import MAX_GENERATION_BODY_BYTES, declared_body_exceeds
from request_tracking import configure as track_configure
from runtime_state import app_state
from schema_validation import SchemaValidationError
from native_sse import prepare_sse
from streaming import StreamDeadlineExceeded, close_stream_response, response_before_deadline
from upstream_errors import extract_upstream_error
from resumable import (image_bypass_enabled, request_timeout_seconds, resume_intent, ResumeRequestError,
                       is_enabled as resumable_enabled)
router = APIRouter()

# 支持透传的 :action 后缀
_SUPPORTED_ACTIONS = {"generateContent", "streamGenerateContent", "countTokens", "embedContent"}

# 透传请求体体积上限：原始 bytes 在解析、指纹、重试全程被持有，不设限
# 等于允许认证后的内存放大。32MiB 远大于任何正常请求（含数张 4K 图的
# base64）；先查 Content-Length 头再复查实际长度（防谎报头的绕过）。
MAX_NATIVE_BODY_BYTES = MAX_GENERATION_BODY_BYTES  # QUA-P3-1：单一来源别名

# ============================================================
# 透传依赖：目录 / 变体 / URL 层在 upstreams/native_catalog.py，
# 透传编排引擎在 upstreams/native_passthrough.py；本模块只保留鉴权、
# 端点装配与 models 路由。
# ============================================================
from model_catalog import native_catalog_ids
from native_sdk_view import escape_sdk_json, sdk_native_data_only_view
from upstreams.native_catalog import (
    native_model_entry,
    split_model_action,
    strip_image_size_variant,
    strip_search_variant,
)
from upstreams.native_passthrough import (
    native_expects_one_candidate,
    native_replay_fingerprint,
    native_setup_error_body,
    passthrough_request,
    resumable_native,
)


async def _run_direct(request: Request, operation, *, watch_peer: bool = True,
                      deadline_response: Callable[[str], Response] | None = None):
    """Direct JSON/array setup follows the client up to its response handoff."""
    deadline = note_retry_deadline(request, time.monotonic() + request_timeout_seconds())

    async def execute():
        return await response_before_deadline(operation, deadline, clock=time.monotonic)

    connection = ClientConnection.for_request(request) if watch_peer else None
    try:
        if connection is None:
            return await execute()
        return await connection.while_connected(execute, discard=close_stream_response)
    except StreamDeadlineExceeded as exc:
        message = str(exc)
        return _native_error(504, message) if deadline_response is None else deadline_response(message)
    except ClientDisconnect:
        message = "客户端已断开连接，请求已取消。"
        # An adapter can raise ClientDisconnect while the actual peer is still live.
        # A later loss before ASGI dispatch must not reclassify that selected error.
        if connection is None or not connection.disconnected:
            return _native_error(499, message, "CANCELLED")
        return LocalDisconnectJSONResponse(connection, status_code=499, content=google_error_body(499, message))


def _direct_sender(request: Request, response):
    # Bind the final ASGI sender, including slow SSE setup wrappers. A replay
    # reader must never attach its connection to the independently owned pump.
    if isinstance(response, ManagedStreamingResponse):
        response.client_connection = ClientConnection.for_request(request)
    return response


def _python_sdk_error_first(request: Request) -> bool:
    # Keep the legacy bare label rule. Only the known pinned usage labels use
    # the stricter reader matcher for slow-setup diagnostic presentation.
    label = sdk_label()
    return (any(label in request.headers.get(name, "").split()
                for name in ("x-goog-api-client", "user-agent"))
            or sdk_native_data_only_view(request, usage_labels_only=True))


async def _run_express_sse(request: Request, operation: Callable) -> Response:
    local_deadline = None
    deadline_message = ""

    def deadline_response(message: str) -> Response:
        nonlocal local_deadline, deadline_message
        local_deadline = _native_error(504, message)
        deadline_message = message
        return local_deadline

    def setup_deadline_message(result: Response) -> str | None:
        # Never infer a local deadline from an upstream HTTP 504 or its body.
        return deadline_message if local_deadline is not None and result is local_deadline else None

    async def execute():
        # prepare_sse owns setup through sender handoff, even for repeated alt values.
        return await _run_direct(request, operation, watch_peer=False, deadline_response=deadline_response)

    def error_body(result):
        if isinstance(result, Exception):
            code, message = extract_upstream_error(result)
            return _native_error(code, message).body
        if 400 <= result.status_code <= 599:
            return native_setup_error_body(result)
        try:
            if json.loads(result.body).get("error"):
                return result.body
        except (ValueError, TypeError, AttributeError):
            pass
        code = result.status_code if result.status_code >= 400 else 502
        return _native_error(code, f"上游返回非 SSE 响应（HTTP {result.status_code}）。").body

    # Only the slow path emits this JSON inside SSE; a fast HTTP error stays raw.
    def stream_error(result):
        body = error_body(result)
        return escape_sdk_json(body) if sdk_native_data_only_view(request) else body

    return await prepare_sse(execute, request, stream_error, stats.add_error,
                             error_first=_python_sdk_error_first(request), setup_deadline_message=setup_deadline_message,
                             setup_connection=ClientConnection.for_request(request))


def _prepare_native_search_alias(model_id: str, action: str, parsed: dict,
                                 raw_body: bytes) -> tuple[str, bytes]:
    from model_catalog import search_variant_available

    base_probe = model_id[: -len("-search")]
    if not search_variant_available(base_probe):
        raise SchemaValidationError(f"模型 {base_probe} 不支持 -search 变体（仅 Gemini 文本模型支持）。")
    model_id, rebuilt = strip_search_variant(model_id, action, parsed, raw=raw_body)
    if rebuilt is None:
        return model_id, raw_body
    log.info(f"[Gemini 透传] {model_id} | -search 变体：已注入 google_search 工具"
          "（body 最小重组；普通模型仍字节级透传）。")
    return model_id, rebuilt


def _prepare_native_thinking(request: Request, requested_model: str, model_id: str,
                             action: str, explicit: bool, raw_body: bytes, parsed: dict) -> bytes:
    if explicit or action not in ("generateContent", "streamGenerateContent"):
        return raw_body
    result = forced_native_generation(model_id, app_state.get_model_settings(requested_model), parsed)
    if result is not None:
        key, cfg = result
        raw_body = rewrite_native_generation(raw_body, key, cfg, has_members=bool(parsed), parsed_root=parsed)
        parsed[key] = cfg
    if hasattr(request, "scope"):
        state = request.scope.setdefault("state", {})
        state["native_thinking_forced"] = result is not None
        state["native_generation_fields"] = native_generation_fields(parsed, forced=result is not None)
    return raw_body


def _usage_tail_request(body: dict) -> bool:
    """Only an omitted count or literal parsed integer 1 proves this exception.

    Do not reuse the more permissive protojson/refusal rule: a nonintegral
    decimal on the wire may have rounded to the float 1.0 during json.loads.
    """
    configs = [body[k] for k in ("generationConfig", "generation_config") if k in body]
    if not configs:
        return True
    if len(configs) != 1 or not isinstance(configs[0], dict):
        return False
    counts = [configs[0][k] for k in ("candidateCount", "candidate_count") if k in configs[0]]
    return not counts or (len(counts) == 1 and type(counts[0]) is int and counts[0] == 1)


async def passthrough_endpoint(model_action: str, request: Request,
                              _auth: str = Depends(get_gemini_auth)):
    """Gemini 原生透传处理，同一个函数注册到 /v1beta 与 /v1 两个前缀。

    注：POST /v1/models/{model}:generateContent 与 OpenAI 端点的
    GET /v1/models 不冲突（方法与路径均不同）；而 Gemini 原生的
    GET /v1/models 模型列表**只注册 /v1beta 前缀**——/v1/models 是
    OpenAI 生态的既有格式，不能破坏。
    """
    checked = await _validate_native_request(model_action, request)
    if isinstance(checked, JSONResponse):
        return checked
    model, action, raw_body, parsed = checked
    del checked  # 元组会延长解析树的生命周期；派发前必须释放（见 native_request_lifetime 测试）

    prepared = await _prepare_native_call(request, _auth, model, action, raw_body, parsed)
    if not isinstance(prepared, _NativeCall):
        return prepared
    call = prepared
    bridged = await _maybe_bridge_cookie(request, call, parsed)
    if bridged is not None:
        return bridged

    if call.is_stream and not call.explicit and hasattr(request, "scope"):
        state = request.scope.setdefault("state", {})
        state["native_single_candidate"] = native_expects_one_candidate(parsed)
        state["native_usage_tail"] = _usage_tail_request(parsed)
    # Express dispatch and its retries use the final wire bytes.
    # The original-input replay call.fingerprint is already computed.
    parsed = None
    track_configure(model=call.requested_model, protocol="gemini", channel="express", stream=call.is_stream,
                    mode="stream" if call.is_stream else "json")
    if not call.explicit:
        log.info(f"[Gemini 透传] {call.model}:{call.action} | {'流式' if call.is_stream else '非流式'}"
              f" | 原生协议透传（Express 通道）")
    try:
        if call.explicit:
            return _native_error(409, "当前请求不支持续传；如需重新生成，请移除续传 ID 与游标。")
        if call.buffer_allowed:
            return await resumable_native(request, _auth, call.model, call.action, call.query, call.raw_body,
                                           fingerprint=call.fingerprint)
        def operation():
            return passthrough_request(request, call.model, call.action, call.query, call.raw_body)

        response = (await _run_express_sse(request, operation)
                    if call.sse else await _run_direct(request, operation))
        return _direct_sender(request, response)
    except ResumeRequestError as exc:
        return _native_error(exc.code, str(exc))
    except TimeoutError as exc:
        return _native_error(504, str(exc)[:1024] or "上游响应超时。")
    except GenerationCapacityError as exc:
        return _native_error(503, str(exc))
    except Exception as exc:
        code, message = extract_upstream_error(exc)
        return _native_error(code, message[:1024])


async def _validate_native_request(model_action: str, request: Request) -> Response | tuple[str, str, bytes, dict]:
    """路径、模型名、操作名与请求体的基础校验；返回错误响应，或 (model, action, raw_body, parsed)。"""
    model, action = split_model_action(model_action)
    if not model:
        return _native_error(400, "模型名不能为空。")
    # 路径归一化逃逸加固（2026-11 S-1）：本端点对模型段是全路径透传，
    # httpx 会做路径归一化——模型名里的 ../ 或 ./ 分段会让持 Key 用户
    # 把请求逃逸到 aiplatform.googleapis.com 的其他资源路径。显式拒绝
    # 点分段；服务端自生成的 location 钉定路径不受影响。
    if any(segment in ("", ".", "..") for segment in model.split("/")):
        return _native_error(
            400, "模型名不能包含点分段（./ 或 ../）或空路径段。"
        )
    if action not in _SUPPORTED_ACTIONS:
        return _native_error(
            404,
            f"Unsupported method :{action or '(empty)'}。支持的操作："
            + ", ".join(sorted(_SUPPORTED_ACTIONS)) + "。",
            status_detail="NOT_FOUND",
        )

    # body 校验必须是合法 JSON 对象（Gemini 请求全是 JSON 对象），
    # 但**转发原始字节**而不是解析重组——客户端的 SDK 把 body 序列化
    # 成什么样（分隔符、键序、空白），上游收到的就是什么样，与
    # “客户端直连 Google”的形态完全一致（反代最忌讳的就是重组后的
    # body 与自称的 SDK 形态对不上号）。
    # 体积上限：解析、指纹、重试全程持有原始 bytes，不设限等于允许
    # 认证后的内存放大（32MiB 远大于任何正常请求，含数张 4K 图）。
    declared_length = request.headers.get("content-length", "")
    if declared_body_exceeds(declared_length, MAX_NATIVE_BODY_BYTES):
        return _native_error(413, f"请求体超过 {MAX_NATIVE_BODY_BYTES // (1024 * 1024)}MiB 上限。")
    raw_body = await request.body()
    if len(raw_body) > MAX_NATIVE_BODY_BYTES:
        return _native_error(413, f"请求体超过 {MAX_NATIVE_BODY_BYTES // (1024 * 1024)}MiB 上限。")
    try:
        parsed = json.loads(raw_body)
    except (ValueError, RecursionError):
        return _native_error(400, "请求体必须是 JSON 对象（Gemini 原生格式）。")
    if not isinstance(parsed, dict):
        return _native_error(400, "请求体必须是 JSON 对象（Gemini 原生格式）。")
    return model, action, raw_body, parsed


@dataclass
class _NativeCall:
    """`_prepare_native_call` 的产物：别名改写与续传意图解析完成后的一次原生调用参数。"""

    model: str
    action: str
    requested_model: str
    raw_body: bytes
    query: str
    is_stream: bool
    sse: bool
    requested: bool
    explicit: bool
    buffer_allowed: bool
    fingerprint: str | None

    def release_body(self) -> None:
        """Cookie 桥接只使用已校验的解析树；改写产生的整块请求体在 I/O 前释放。"""
        self.raw_body = b""


async def _prepare_native_call(request: Request, auth: str, model: str, action: str,
                               raw_body: bytes, parsed: dict) -> Response | _NativeCall:
    """-search / 分辨率后缀改写、思考策略改写与续传意图解析；允许续传时先尝试回放已保留的生成。"""
    # -search 变体（与 OpenAI / Claude 端点对齐；目录也列出这些变体）：
    # 剥后缀 + 注入 google_search 工具。监控按客户端原始请求名记录。
    requested_model = model
    # Scope is an address, not a capability (an ordinary text model may
    # live in e.g. projects/image-studio). Resolve aliases only on its ID.
    scope, sep, model_id = model.rpartition("/")
    if model_id.lower().endswith("-search"):
        try:
            model_id, raw_body = _prepare_native_search_alias(model_id, action, parsed, raw_body)
        except SchemaValidationError as exc:
            return _native_error(400, str(exc))

    # 生图分辨率后缀变体（-1k/-2k/-4k/-512，目录已列出）：剥后缀 +
    # 注入 imageConfig.imageSize。与 -search 互斥（生图无 -search 变体），
    # 二者尾部形态不同不会同时命中。仅生图档案生效，文本模型名原样透传。
    from model_capabilities import image_resolution_suffix
    if image_resolution_suffix(model_id)[1]:
        try:
            model_id, rebuilt = strip_image_size_variant(model_id, action, parsed, raw=raw_body)
        except SchemaValidationError as exc:
            return _native_error(400, str(exc))
        if rebuilt is not None:
            raw_body = rebuilt
            del rebuilt
            log.info(f"[Gemini 透传] {model_id} | 分辨率后缀变体：已注入"
                  " imageConfig.imageSize（body 最小重组；普通模型仍字节级透传）。")

    model = scope + sep + model_id  # retain the full resource when dispatching upstream

    # Preserve the normalized provider query in the original replay
    # fingerprint. Credentials and replay cursors are not provider options.
    qp = [(k, v) for k, v in request.query_params.multi_items() if k not in ("key", "resume_from")]
    query = "&".join(f"{quote(k, safe='')}={quote(v, safe='')}" for k, v in qp)
    is_stream = action == "streamGenerateContent"
    sse = is_stream and "sse" in parse_qs(query).get("alt", [])
    try:
        requested, explicit = resume_intent(request, default_on=False)
    except ResumeRequestError as exc:
        return _native_error(exc.code, str(exc))
    if requested and not sse:
        return _native_error(400, "原生续传需要 streamGenerateContent?alt=sse。")

    buffer_allowed = requested and resumable_enabled() and not image_bypass_enabled(model_id)
    fingerprint = None
    if buffer_allowed:
        # A cursor or eligible retry of a retained generation needs no live
        # provider. A miss does not reserve anything or redirect fresh work.
        # Alias/console rewrites are provider details, not retry identity.
        # Request.body() returns the original cached bytes without a read or copy.
        fingerprint = native_replay_fingerprint(requested_model, action, query, await request.body())
        replay = await resumable_native(request, auth, model, action, query, raw_body,
                                         fingerprint=fingerprint, allow_admit=False)
        if replay is not None:
            track_configure(model=requested_model, protocol="gemini", channel="express", stream=True,
                            mode="stream")
            return replay

    try:
        raw_body = _prepare_native_thinking(request, requested_model, model_id, action, explicit, raw_body, parsed)
    except SchemaValidationError as exc:
        return _native_error(400, str(exc))
    if len(raw_body) > MAX_NATIVE_BODY_BYTES:
        return _native_error(413, f"请求体超过 {MAX_NATIVE_BODY_BYTES // (1024 * 1024)}MiB 上限。")
    return _NativeCall(
        model=model, action=action, requested_model=requested_model, raw_body=raw_body, query=query, is_stream=is_stream, sse=sse,
        requested=requested, explicit=explicit, buffer_allowed=buffer_allowed, fingerprint=fingerprint,
    )


async def _maybe_bridge_cookie(request: Request, call: "_NativeCall", parsed: dict) -> Response | None:
    """通道选择：Cookie 模式或无 Key 部署把生成类操作交给 Cookie 协议桥；其余情况返回 None 继续 Express 透传。"""
    # 通道选择（尊重控制台的通道模式开关，与 chat_api 的选路语义对齐）：
    # - web_proxy（Cookie 模式）：配置了 Cookie 账号就走 Cookie 通道**协议级桥接**
    #   （cookie_native：原生 JSON → batchGraphql 转码，响应重组回原生形状），
    #   **即使同时配置了 Express Key 也不再霸占该端点**（旧实现只看"有没有 Key"，
    #   只要存在任意 Key 就字节级透传，Cookie 模式形同虚设）。Cookie 桥接不支持
    #   的操作（countTokens 等）在没有更优解时才回退 Key 透传。
    # - api_key / mixed：有 Key 优先字节级透传（最保真）；没有 Key 但配了
    #   Cookie 时回退 Cookie 桥接——旧实现在此直接 403，导致仅配 Cookie 的
    #   部署无法使用 Gemini 原生生态客户端。
    model, action, requested_model = call.model, call.action, call.requested_model
    is_stream, explicit = call.is_stream, call.explicit
    if not explicit:
        # getattr 防御：单测的 SimpleNamespace 可能不带 app。
        express_manager = getattr(getattr(request, "app", None), "state", None)
        manager = getattr(express_manager, "express_key_manager", None)
        from credential_manager import credential_manager
        # Unknown pool (early startup/test stub) retains the old passthrough path.
        has_keys = manager is None or manager.get_total_keys() > 0
        mode = app_state.get_channel_mode()
        if not has_keys or mode == "web_proxy":
            has_cookie = manager is not None and credential_manager.has_cookie_record()
            if has_cookie and action in ("generateContent", "streamGenerateContent"):
                from upstreams.cookie_native import handle_native_request
                track_configure(model=requested_model, protocol="gemini", channel="cookie",
                                stream=is_stream, mode="stream" if is_stream else "json")
                log.info(f"[Gemini 透传] {requested_model}:{action} | {'流式' if is_stream else '非流式'}"
                      f" | Cookie 通道协议级桥接（{mode} 模式）")
                # The bridge only needs the validated tree. A rewrite may
                # have produced another whole body, unused during I/O.
                call.release_body()
                response = await _run_direct(request, lambda: handle_native_request(
                    request, model, action, parsed, requested_model=requested_model),
                    watch_peer=not (is_stream and request.query_params.get("alt") == "sse"))
                return _direct_sender(request, response)
            if has_cookie and not has_keys:
                # Cookie 模式 / 无 Key 部署：桥接不支持的明确报错（不要静默换通道）。
                return _native_error(
                    400,
                    f"Cookie 通道暂不支持 :{action}（上游 batchGraphql 无对应操作），"
                    "请配置 Express API Key 使用该操作。",
                    "INVALID_ARGUMENT")
            if not has_keys:
                return _native_error(
                    403,
                    "该端点需要至少一个 Express API Key（字节级透传）或一个启用的 Cookie 账号"
                    "（协议级桥接，仅 generateContent / streamGenerateContent）。"
                    "请在控制台「通道与凭证」页配置，或设环境变量 VERTEX_EXPRESS_API_KEY / GOOGLE_COOKIE。",
                    status_detail="PERMISSION_DENIED",
                )
            # Cookie 桥接不支持该操作但有 Key，仍可用 Express 透传。
    return None




for _prefix in ("/v1beta", "/v1"):
    router.add_api_route(
        f"{_prefix}/models/{{model_action:path}}",
        passthrough_endpoint,
        methods=["POST"],
        name=f"gemini_native_passthrough{_prefix.replace('/', '_')}",
    )


async def _catalog_methods(request: Request, *, exact_id: str | None = None) -> dict[str, NativeMethods]:
    availability = CatalogAvailability.read(app_state, request.app.state.express_key_manager)
    if not (availability.native_count_tokens or availability.native_cookie_projects):
        return {}
    return {model: methods for model in native_catalog_ids(await get_express_models(), exact_id=exact_id)
            if (methods := availability.native_methods(model))}


@router.get("/v1beta/models")
async def native_list_models(fastapi_request: Request,
                             _auth: str = Depends(get_gemini_auth)):
    """把内部模型清单映射成 Gemini 原生 models.list 响应。

    与 OpenAI /v1/models、Anthropic 目录同源：裸模型 + -search 变体
    （透传侧 _strip_search_variant 会剥后缀并注入 google_search 工具，
    目录与实际能力一致）。抗截断后缀仍仅限 OpenAI 兼容端点。
    """
    methods_by_id = await _catalog_methods(fastapi_request)
    try:
        page, token = gemini_model_page(methods_by_id, getattr(fastapi_request, "query_params", {}))
    except CatalogPageError as exc:
        return _native_error(400, str(exc), "INVALID_ARGUMENT")
    result = {"models": [native_model_entry(mid, methods=methods_by_id[mid]) for mid in page]}
    if token:
        result["nextPageToken"] = token
    return result


@router.get("/v1beta/models/{model_action:path}")
async def native_get_model(model_action: str, fastapi_request: Request,
                           _auth: str = Depends(get_gemini_auth)):
    # Use the same per-model methods as native_list_models.
    # The SDK sends the exact name from models.list. The route already
    # consumes its outer "models/" prefix; any remaining one is part of the
    # configured ID and cannot be stripped as it is on generation paths.
    _, _, suffix = model_action.partition(":")
    action = suffix.strip()
    if action:
        return _native_error(400, f"GET 不支持 :{action}，请用 POST。")
    methods_by_id = await _catalog_methods(fastapi_request, exact_id=model_action)
    if methods := methods_by_id.get(model_action):
        return native_model_entry(model_action, methods=methods)
    return _native_error(404, f"Model {model_action} not found.", status_detail="NOT_FOUND")

