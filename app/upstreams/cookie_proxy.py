"""Cookie 通道调用编排：凭证装配、请求校验与交付路径分发。

请求构造由 cookie_request 负责，响应解析由 cookie_response 负责，
四条交付路径（真流式 / 非流式整取 / 生图假流式 / 缓冲假流式）的实现
自 2026-11 P2-2 起在 cookie_delivery（本模块保留每请求上下文类
CookieGeneration、装配函数与路由适配器）。
"""

import time
import uuid
from dataclasses import dataclass, field
import config as app_config
import model_capabilities as mc
from anti_truncation import TextTransport, prepare_transport
from fastapi import Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from models import OpenAIRequest
from request_tracking import configure as track_configure
from runtime_state import app_state
from schema_validation import SchemaValidationError
from signature_destination import publisher_destination, studio_model_resource
from upstream_errors import create_openai_error_response
from upstreams.base import BaseUpstream
from channel_capabilities import (CookieModelScopeError, cookie_feature_error, cookie_model_id, cookie_model_scope,
                                  cookie_settings_model)
from credential_config import credential_target
from credential_manager import credential_manager
from proxy_failover import ProxyChain
from request_validation import validate_openai_request
from upstreams.cookie_request import (
    classify_tool_traffic,
    is_forced_builtin_search,
    search_suffix_has_priority,
    text_sampling_settings,
)
from cookie_auth import build_headers
from upstreams.request_preparation import prepare_messages
from retry_policy import get_retry_settings
from upstreams.cookie_delivery import (
    deliver_buffered_frames,
    deliver_collect_response,
    deliver_image_frames,
    deliver_stream_frames,
)
from upstreams.cookie_transport import cookie_generation_client_options
from usage import wants_usage
from logger import log


@dataclass(kw_only=True)
class CookieGeneration:
    """One request's credential snapshot and explicit delivery state.

    No state is shared across requests. Each delivery method owns and closes
    its upstream iterator/task; retries retain the same credentials and body cache.
    """

    request_obj: OpenAIRequest
    fastapi_request: Request
    record: dict | None
    account_id: str
    cookie_str: str
    project_id: str
    base_model_name: str
    model_display: str
    response_id: str
    client_kwargs: dict
    retry_max: int
    backoff_sec: float
    jitter_sec: float
    start_time: float
    prefill_text: str
    prefill_active: bool
    force_builtin_search: bool
    native_custom_tools: bool
    text_transport: TextTransport | None
    strip_thoughts: bool
    want_usage: bool
    cookie_debug: bool
    is_stream: bool
    is_image: bool
    resolved_thinking: dict | None = None
    sampling_settings: dict | None = None
    response_created: int = field(init=False)
    signature_destination: bytes = field(init=False)

    def __post_init__(self) -> None:
        # The attempt timer can restart on retry; the OpenAI completion cannot.
        self.response_created = int(self.start_time)
        # Proxy or native-tool fallback never changes this generation's
        # Studio host, project, region or upstream model resource.
        self.signature_destination = publisher_destination(studio_model_resource(
            self.project_id, mc.strip_image_resolution_suffix(self.base_model_name)))

    async def response(self) -> Response:
        """按请求形态分发到 cookie_delivery 的四条交付路径。"""
        if self.is_stream and self.is_image:
            return StreamingResponse(
                deliver_image_frames(self), media_type="text/event-stream"
            )
        if self.is_stream:
            return StreamingResponse(
                deliver_stream_frames(self), media_type="text/event-stream"
            )
        if self.request_obj.stream:
            return StreamingResponse(
                deliver_buffered_frames(self), media_type="text/event-stream"
            )
        return await deliver_collect_response(self)


def _get_cookie_string() -> str:
    return app_state.get_google_cookie() or ""


def _get_project_id() -> str:
    return app_state.get_project_id() or ""


def _cookie_credentials(
    request_obj: OpenAIRequest, credential_record: dict | None
) -> tuple[dict | None, str, str, str] | JSONResponse:
    """校验凭据与 Project ID（_prepare_cookie_generation 第 1–2 步）。

    返回 (record, cookie_str, project_id, account_id)；校验失败返回 400/401 JSONResponse。
    """
    scope = cookie_model_scope(request_obj.model)
    try:
        record = credential_record or credential_manager.get_cookie_record(scope=scope)
    except CookieModelScopeError as exc:
        return JSONResponse(status_code=400, content=create_openai_error_response(
            400, str(exc), "invalid_request_error"))
    # For a full resource, do not resurrect a different row through a separate
    # legacy read if the credential snapshot has no enabled account.
    cookie_str = record["cookie"] if record else ""
    if record is None and scope is None:
        cookie_str = _get_cookie_string()
    if not cookie_str:
        return JSONResponse(
            status_code=401,
            content=create_openai_error_response(
                401,
                (
                    "未配置 Google Cookie。\n"
                    "请在大盘控制台中粘贴 Cookie 和 Project ID，\n"
                    "或设置环境变量 GOOGLE_COOKIE 和 GOOGLE_PROJECT_ID。"
                ),
                "auth_error",
            ),
        )

    project_id = record["project_id"] if record else _get_project_id()
    track_configure(project_id=project_id, credential_target=credential_target("cookie", record))
    if not project_id:
        return JSONResponse(
            status_code=400,
            content=create_openai_error_response(
                400,
                (
                    "未配置 Google Cloud Project ID。\n"
                    "请在大盘中填写，或设置环境变量 GOOGLE_PROJECT_ID。\n"
                    "可从 Studio URL 中获取：...?project=YOUR_PROJECT_ID"
                ),
                "config_error",
            ),
        )

    # 认证头包含实时时间戳、每次出站都重算；这里只做一次字段校验。
    if not build_headers(cookie_str):
        return JSONResponse(
            status_code=401,
            content=create_openai_error_response(
                401,
                (
                    "Cookie 中未找到 SAPISID，无法计算认证头。\n"
                    "请确保 Cookie 来自已登录的 console.cloud.google.com 页面。"
                ),
                "auth_error",
            ),
        )

    # 账号健康隔离钩子：鉴权类失败累计冷却、成功清零（credential_manager）。
    account_id = (record or {}).get("id", "")
    return record, cookie_str, project_id, account_id


def _tool_selection(request_obj: OpenAIRequest) -> tuple[bool, bool, bool, bool, bool]:
    """决定内建搜索与自定义函数的取舍并打印说明（_prepare_cookie_generation 第 2.5 步）。

    返回 (force_builtin_search, search_selected, native_custom_tools, forced_search, has_tools)。
    """
    _tool_info = classify_tool_traffic(request_obj.messages, request_obj.tools)
    force_builtin_search = bool(_tool_info["builtin_search"])
    _forced_search = is_forced_builtin_search(request_obj)
    search_selected = _forced_search or search_suffix_has_priority(request_obj)
    native_custom_tools = bool(_tool_info["custom_names"] or _tool_info["history"]) and not search_selected
    if (force_builtin_search or search_selected) and _tool_info["custom_names"]:
        if search_selected:
            log.info(
                "🔎 [Studio 搜索] batchGraphql 不支持内建搜索与自定义函数混用；"
                "本轮按搜索后缀或显式选择优先搜索，仅启用 googleSearch，跳过可选自定义函数。"
            )
        else:
            log.warn(
                "⚠️ [Studio] batchGraphql 不支持内建搜索与自定义函数混用；本轮优先启用自定义函数，忽略搜索声明。"
            )
    elif force_builtin_search:
        log.info("[Studio] 请求声明了搜索类工具，已映射为 Studio 内建 googleSearch。")
    if _tool_info["custom_names"] and not search_selected:
        log.info(
            f"🛠️ [Studio] 原生函数调用：{'、'.join(_tool_info['custom_names'][:5])}"
            f"{' 等' if len(_tool_info['custom_names']) > 5 else ''}。"
        )
    has_tools = bool(_tool_info["declared"] or _tool_info["history"])
    return force_builtin_search, search_selected, native_custom_tools, _forced_search, has_tools


def _prepare_cookie_generation(
    request_obj: OpenAIRequest, fastapi_request: Request, credential_record: dict | None
) -> CookieGeneration | JSONResponse:
    """Validate credentials and snapshot model/delivery settings before streaming."""
    track_configure(mode="stream" if request_obj.stream else "json", channel="cookie")
    try:
        validate_openai_request(request_obj)
        error = cookie_feature_error(request_obj, structured_output=app_state.get_setting("cookie_structured_output", False))
        if error:
            raise SchemaValidationError(error)
    except SchemaValidationError as exc:
        # 统一错误形状：message/type/code/param 四字段，与 Express 通道及
        # OpenAI SDK 重试逻辑的读取口径一致（旧实现缺 code/param）。
        return JSONResponse(
            status_code=400,
            content=create_openai_error_response(
                400, str(exc), "invalid_request_error"
            ),
        )

    credentials = _cookie_credentials(request_obj, credential_record)
    if isinstance(credentials, JSONResponse):
        return credentials
    record, cookie_str, project_id, account_id = credentials

    force_builtin_search, search_selected, native_custom_tools, _forced_search, has_tools = _tool_selection(request_obj)

    # ===== 3. 解析模型名 =====
    model_display = request_obj.model
    base_model_name, _ = mc.split_model_alias(model_display)
    try:
        base_model_name = cookie_model_id(base_model_name, project_id)
        base_model_name, is_grounded_search = mc.translated_model_and_search(base_model_name)
        if not base_model_name:
            raise SchemaValidationError("模型名称不能为空。")
    except SchemaValidationError as exc:
        return JSONResponse(status_code=400, content=create_openai_error_response(
            400, str(exc), "invalid_request_error"))
    # Persist the parsed selection for every delivery/retry path. Inspecting the
    # raw request model later misses whitespace and combined transport aliases.
    force_builtin_search = force_builtin_search or is_grounded_search or _forced_search

    _profile = mc.get_profile(base_model_name)
    _inj_settings = app_state.get_model_settings(cookie_settings_model(model_display, project_id, base_model_name))
    request_obj, prefill_text, prefill_active = prepare_messages(
        request_obj,
        _profile,
        _inj_settings,
        has_tools=has_tools,
    )

    request_obj, text_transport = prepare_transport(
        request_obj,
        base_model_name,
        _inj_settings,
        search=force_builtin_search,
        prefill=prefill_active or bool(prefill_text),
    )

    # ===== 4. HTTP 客户端配置 =====
    # One account snapshot binds Cookie, project and proxy chain for this
    # generation. The transport tries dedicated candidates before globals.
    client_kwargs = cookie_generation_client_options(ProxyChain(record))

    # 重试配置（控制台可调）；语义与 Express 通道统一：总尝试次数 = retry_max + 1
    # 间隔为固定值 + 抖动（backoff ± jitter/2，不随次数放大）
    retry_max, backoff_sec, jitter_sec = get_retry_settings()

    buffer_text = not _profile["is_image"] and (
        (text_transport and text_transport.mode == "nonstream")
        or app_state.get_setting("fake_streaming", app_config.FAKE_STREAMING_ENABLED)
    )
    is_stream = request_obj.stream and not buffer_text
    start_time = time.time()
    response_id = f"chatcmpl-studio-{int(start_time)}-{uuid.uuid4().hex[:8]}"
    want_usage = wants_usage(request_obj)
    cookie_debug = bool(
        app_state.get_setting("debug_outbound", False)
        or app_state.get_setting("cookie_debug", False)
    )

    # batchGraphql(Studio) 会忽略 includeThoughts=false（真机验证），因此当解析出的思考配置
    # 要求不回传思考时，由本通道在响应侧主动剥离思考块，生图同样适用。
    # Bind only the resolved decision: the body may be built after a console edit.
    thinking = mc.resolve_thinking(base_model_name, request_obj, _inj_settings, prefill_active=prefill_active)
    # The Claude translator is the final filter for an explicit disabled
    # request. Keep the original internal Part topology until that stage:
    # stripping a signed thinking Part here would leave an opaque slot and
    # prevent the translator from proving an otherwise valid tool batch.
    strip_thoughts = bool(
        thinking.get("mode") and not thinking.get("include_thoughts", True) and not request_obj._claude_disable_thinking
    )
    if strip_thoughts and cookie_debug:
        log.info(
            "🔎 [Studio 调试] 已启用响应侧思考剥离（batchGraphql 不支持 includeThoughts=false）。"
        )

    # 打印请求日志
    msg_count = len(request_obj.messages)
    log.info(
        f"→ [Studio] {base_model_name} | {msg_count} 条消息 | {'流式' if is_stream else '非流式'}"
    )

    is_image = _profile["is_image"]
    track_configure(
        mode="fake_stream"
        if request_obj.stream and (buffer_text or is_image)
        else "stream"
        if request_obj.stream
        else "json",
        thinking_level=thinking.get("level"),
    )

    return CookieGeneration(
        request_obj=request_obj,
        fastapi_request=fastapi_request,
        record=record,
        account_id=account_id,
        cookie_str=cookie_str,
        project_id=project_id,
        base_model_name=base_model_name,
        model_display=model_display,
        response_id=response_id,
        client_kwargs=client_kwargs,
        retry_max=retry_max,
        backoff_sec=backoff_sec,
        jitter_sec=jitter_sec,
        start_time=start_time,
        prefill_text=prefill_text,
        prefill_active=prefill_active,
        force_builtin_search=force_builtin_search,
        native_custom_tools=native_custom_tools,
        text_transport=text_transport,
        strip_thoughts=strip_thoughts,
        resolved_thinking=thinking,
        sampling_settings=None if is_image else text_sampling_settings(_inj_settings),
        want_usage=want_usage,
        cookie_debug=cookie_debug,
        is_stream=is_stream,
        is_image=is_image,
    )


class CookieProxyUpstream(BaseUpstream):
    """OpenAI adapter for Cookie batchGraphql generation."""

    async def chat_completions(
        self,
        request_obj: OpenAIRequest,
        fastapi_request: Request,
        *,
        credential_record: dict=None,
    ) -> Response:
        prepared = _prepare_cookie_generation(
            request_obj, fastapi_request, credential_record
        )
        if isinstance(prepared, JSONResponse):
            return prepared
        return await prepared.response()
