"""Express（SDK）通道管线：调用编排、响应转换与 OpenAI 流式输出。

原 app/api_helpers.py 本体（2026-11 P2-3 归位）：与 cookie 家族对称地住在
upstreams/ 下；兼容 re-export 层已于 2026-12 删除。patch seam（stats /
wait_for_retry / timeout_seconds / track_configure 等）一律打到本模块。
"""

import asyncio
import gc
import inspect
import json
import time
import uuid
from contextlib import aclosing, suppress
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Callable, Dict, Iterator, List, Optional

import config as app_config
import model_capabilities as mc
from anti_truncation import TextTransport, buffered_sse, supports_argument_stream
from anti_truncation_tag_stop import STOP_USAGE_WAIT_SECONDS
from express_endpoint import available_express_model_path, is_location_pin_failure
from fastapi.responses import JSONResponse, Response, StreamingResponse
from first_reply import (
    FirstReplyGuard,
    FirstReplyTimeout,
    sdk_has_reply,
    timed_call,
    timeout_seconds,
)
from google.genai import types
from google.genai.errors import APIError

# 引入报错重试统计器
from logger import log, stats
from json_encoding import LargeJSONResponse, StructuredCompletion
from wire_size import serialized_utf8_size
from media_tasks import prompt_needs_media_pool, run_media_task
from message_processing import (
    GIANT_CONTENT_THRESHOLD,
    convert_to_openai_format,
)
from models import OpenAIMessage, OpenAIRequest, wants_json_output
from proxy_failover import FailoverSDKClient
from signature_destination import UNQUALIFIED, note_accepted_destination, sdk_destination
from signature_origin import observe_stream_origin, publish_completed_origins, publish_stream_origins
from signature_replay import SDKSignatureReplay
from request_tracking import (
    current_trace,
    retry_expedited,
    attempt_started_at,
    record_usage,
    upstream_attempt,
    upstream_chunk,
)
from request_tracking import (
    configure as track_configure,
)
from response_validation import (
    IncompleteResponseError,
    PendingMetadataGate,
    has_finish_reason,
    require_complete_response,
    require_unblocked_response,
    responses_prompt_block_reason,
    sdk_function_call,
    validate_generation_finish_reason,
)
from retry_policy import (
    advisory_fits,
    advisory_headers,
    exception_retry_after,
    exception_retry_delay,
    get_retry_settings,
    is_auth_or_billing_error,
    is_retryable_exception,
    response_requests_delay,
    wait_for_retry,
)
from runtime_state import app_state
from schema_validation import SchemaValidationError
from sdk_stream import open_sdk_stream, read_sdk_response
from tool_stream import ToolStreamAssembler
from streaming import DONE_FRAME, HEARTBEAT_FRAME, MAX_ERROR_MESSAGE_CHARS
from streaming import disconnected as _request_disconnected
from upstream_errors import (
    adapt_thinking_config,
    create_openai_error_response,
    error_status,
    extract_upstream_error,
    sdk_error_message,
)
# express_response 的转换件：build_chunk_payload / chunk_openai_response_dict_for_sse /
# iter_giant_chunk_payload 同时是测试经本模块访问的入口，其余为本文件自用。
from upstreams.express_response import (  # noqa: F401
    ChoicePrefills,
    ToolCallIndexer,
    build_chunk_payload,
    chunk_openai_response_dict_for_sse,
    prepend_prefill,
    completed_response_needs_media_pool,
    is_gemini_response_valid,
    sdk_fragment_summary,
    responses_sdk_source,
    iter_giant_chunk_payload,
)
from usage import make_usage_chunk, map_usage, merge_usage_metadata, usage_snapshot_unchanged, wants_usage


async def _cancel_attribution(request: Any) -> str:
    """CancelledError 的归因文案（REQ-P3-4）：区分 ASGI 断连与服务端取消。

    取消来源有三类：客户端断开、服务停机排空（lifespan 取消后台泵）、
    续传超窗 / 请求超时取消（resumable cancel_generation）。旧实现
    一律打印「客户端已断开」，停机与超窗场景的归因会误导排障——
    本项目日志是主要排障手段。
    """
    if await _request_disconnected(request):
        return "客户端已断开"
    return "任务被服务端取消（非客户端断开：可能为服务停机排空或续传超窗/请求超时取消）"


def _can_immediately_unpin(error: Exception) -> bool:
    # Like native REST, only a 403/404 can identify a rejected region.
    # The SDK also raises APIError for a non-200 success or redirect, which
    # is not an error status for the shared classifier. Keep text-only adapters.
    code = error_status(error)
    if code is None and isinstance(error, APIError) and type(error.code) is int and 100 <= error.code < 400:
        code = error.code
    return (code in (None, 403, 404) and is_location_pin_failure(error)
            and not response_requests_delay(getattr(error, "response", None)))


def _pin_failure_fallback(fallback_model: str, error: Exception, get_fallback_client: Optional[Callable]):
    """location 钉定路径失败的统一退回（真流式与非流式共用同一句提示）。

    返回 (裸模型名, 普通客户端)；调用方需自行保证仅在尚未输出内容时才走到这里。
    """
    log.info(
        f"↩️ [上游端点] 钉定路径调用失败（{str(error)[:80]}），"
        f"已退回默认路由 {fallback_model} 重试一次。"
        "如持续出现，请确认「通道与凭证」里的 Project ID 属于该 API Key 且已开启计费，"
        "或把「标准模式 location」设为“默认（后端自选）”。"
    )
    log.info("ℹ️ [流量等级] 回退默认路由已使用普通请求。")
    return fallback_model, get_fallback_client()


def _record_usage(resp: Any) -> dict:
    """记录 token 用量，并打印上游实际返回的流量等级。

    返回完整 map_usage 结果（含 prompt_tokens_details / completion_tokens_details
    细分字段，供响应体透传——Claude 侧映射 cache_read_input_tokens 与
    output_tokens_details.thinking_tokens 依赖这两个细节）。
    """
    usage_metadata = getattr(resp, "usage_metadata", None)
    traffic_type = (
        getattr(usage_metadata, "traffic_type", None) if usage_metadata else None
    )
    if traffic_type:
        value = getattr(traffic_type, "value", None) or str(traffic_type)
        print(f"🚦 [流量等级] 上游实际 traffic_type={value}")

    usage = map_usage(usage_metadata)
    record_usage(usage)
    p_tk, c_tk = usage["prompt_tokens"], usage["completion_tokens"]
    stats.add_tokens(p_tk, c_tk)
    if p_tk or c_tk:
        print(
            f"💰 [算力消耗统计] 提示词: {p_tk} | 思考与生成: {c_tk} | 总计: {usage['total_tokens']} Tokens"
        )
    return usage


def _failed_pin_key(model: str, pin_route_identity: Optional[Callable[[], object]]) -> str | tuple[object, str]:
    # Compatibility callers without a route identity keep their old path-only behavior.
    return model if pin_route_identity is None else (pin_route_identity(), model)


def _call_retry_factory(factory: Callable, error: Optional[Exception]):
    """调用重试目标工厂；兼容旧的无参工厂（测试桩等），仅在工厂声明接受 error 时传递。

    坏凭证（鉴权/欠费）需要随错误一起交给工厂做隔离标记；用签名探测而非
    try/except TypeError，避免把工厂内部的真实 TypeError 误当参数不匹配。
    """
    if error is not None:
        try:
            params = inspect.signature(factory).parameters
        except (TypeError, ValueError):
            params = {}
        if "error" in params or any(
            p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values()
        ):
            return factory(error=error)
    return factory()


def _warn_bad_credential(
    describer: Optional[Callable[[], str]], error: Exception, warned: set
) -> bool:
    """坏凭证红色醒目告警（每凭证只告警一次，对齐上游 _emit_credential_invalid_warning）。

    返回是否命中坏凭证分类，便于调用方据此决定隔离与立即切换。
    """
    if not is_auth_or_billing_error(error):
        return False
    if describer is not None:
        label = describer()
        if label not in warned:
            warned.add(label)
            code = error_status(error)
            print(
                f"🔴 [密钥失效提醒] {label} 鉴权或计费失败（HTTP {code or '?'}），"
                f"本轮请求已自动隔离并跳过该凭证！"
                f"👉 请及时前往控制台「通道与凭证」页检查、删除或更换。原因：{str(error)[:300]}"
            )
    return True


def _response_has_giant_content(openai_response_dict: Optional[Dict[str, Any]]) -> bool:
    """响应任一 choice 的 content 超过巨帧阈值（4K 生图 base64）。"""
    try:
        for choice in (openai_response_dict or {}).get("choices") or []:
            content = ((choice.get("message") or {}).get("content"))
            if isinstance(content, str) and len(content) > GIANT_CONTENT_THRESHOLD:
                return True
    except Exception:
        pass
    return False


async def _select_sdk_retry_target(
    retry_target_factory: Callable,
    last_error: Optional[Exception],
    client: Any,
    model: str,
    fallback_model: Optional[str],
    failed_pin_paths: set,
    pin_route_identity: Optional[Callable[[], object]] = None,
    backup_locations: tuple[str, ...] = (),
) -> tuple[Any, str, str | None] | None:
    """Select another route and skip a pin that already failed for that credential."""
    target = _call_retry_factory(retry_target_factory, last_error)
    if inspect.isawaitable(target):
        target = await target
    if target is None:
        return None
    new_client, new_model, new_fallback = target
    if pin_route_identity is None and new_client is client and model == fallback_model == new_fallback:
        new_model = model
    if new_fallback:
        new_model = available_express_model_path(
            new_model, new_fallback, backup_locations,
            lambda path: _failed_pin_key(path, pin_route_identity) in failed_pin_paths,
        )
    return new_client, new_model, new_fallback


def _sdk_retry_allowed(error: Exception, request: Any, *, bad_credential: bool,
                       attempt: int, max_retries: int) -> bool:
    return (attempt < max_retries and (is_retryable_exception(error) or bad_credential)
            and advisory_fits(exception_retry_after(error), request))


def _sdk_retry_delay(error: Exception, backoff: float, attempt: int, jitter: float, *,
                     bad_credential: bool) -> float | None:
    """None means rotate a rejected credential without a delay advisory."""
    if bad_credential and not advisory_headers(error):
        return None
    return exception_retry_delay(error, backoff, attempt, jitter, identity_rotates=False)


def _sdk_stream_error_payload(e: Exception) -> str:
    """外层异常 → SSE 错误帧 JSON（拆分自 SDKGeneration._fake_stream_frames）。"""
    msg = sdk_error_message(e) or str(e)
    if len(msg) > MAX_ERROR_MESSAGE_CHARS:
        msg = msg[:MAX_ERROR_MESSAGE_CHARS] + "..."
    code = error_status(e) or extract_upstream_error(e)[0]
    payload = (create_openai_error_response(400, msg, "invalid_request_error") if isinstance(e, SchemaValidationError)
               else create_openai_error_response(code, msg, "server_error"))
    if hint := advisory_headers(e).get("retry-after"):
        payload["error"]["retry_after"] = hint  # response headers have already been committed
    return json.dumps(payload)


async def _convert_completed_response(response: Any, request: OpenAIRequest) -> dict:
    # Both paths keep the worker deadline, cancellation and slot-until-done
    # contract; large, unknown and media shapes still use the media executor.
    responses = request._completion_target == "responses"
    return await run_media_task(
        convert_to_openai_format, response, request.model,
        # Neither structured Chat text nor typed Responses items may be
        # decorated with the gateway's safety score HTML.
        structured_output=wants_json_output(request) or responses,
        # Responses uses opaque call IDs and its own scoped delivery receipt.
        # The internal Chat proposal is not a delivered call-ID observation.
        register_tool_signatures=not responses,
        heavy=completed_response_needs_media_pool(response),
    )


class _SDKAttempt:
    """The facade can select another raw client just before sending."""

    def __init__(self, replay: SDKSignatureReplay | None) -> None:
        self.destination = UNQUALIFIED
        self.replay = replay

    def _prepare(self, client: Any, kwargs: dict) -> dict:
        self.destination = sdk_destination(client, kwargs["model"], kwargs["config"])
        if self.replay is not None:
            contents = self.replay.for_destination(kwargs["contents"], self.destination)
            if contents is not kwargs["contents"]:
                kwargs = {**kwargs, "contents": contents}
        # A proposed retry pin can be skipped or replaced before this call.
        track_configure(upstream_model=kwargs["model"])
        return kwargs

    def send(self, client: Any, model: str, contents: list[types.Content], config: dict, *, stream: bool = False) -> Any:
        models = client.aio.models
        generate = models.generate_content_stream if stream else models.generate_content
        kwargs = {"model": model, "contents": contents, "config": config}
        if isinstance(client, FailoverSDKClient):
            return generate(_actual_attempt=self._prepare, **kwargs)
        actual = self._prepare(client, kwargs)
        return open_sdk_stream(generate, **actual) if stream else read_sdk_response(generate, **actual)


async def _fake_stream_response_frames(
    raw_gemini_response: Any,
    request_obj: OpenAIRequest,
    *,
    prefill_text: str,
    text_transport: Optional[TextTransport],
    fake_stream_started: float,
    destination: bytes = UNQUALIFIED,
) -> AsyncIterator[str]:
    """假流式的响应校验、转换与 SSE 发射（拆分自 SDKGeneration._fake_stream_frames）。

    转换链搬工作线程，生图落盘仍在媒体池；转换完成后立即释放 SDK 响应引用
    （4K 生图内存关键点），发射完毕对巨帧触发针对性 GC 回收引用环。
    """
    require_unblocked_response(raw_gemini_response)
    require_complete_response(raw_gemini_response)
    if text_transport:
        decoder = text_transport.decoder()
        raw_gemini_response = decoder.restore_sdk(raw_gemini_response, buffered=True)
        decoder.validate_end()
    if not is_gemini_response_valid(raw_gemini_response):
        raise ValueError("上游假流式响应无有效内容。")
    openai_response_dict = await _convert_completed_response(raw_gemini_response, request_obj)
    prepend_prefill(openai_response_dict, prefill_text)
    _record_usage(raw_gemini_response)
    # 4K 生图内存关键点：响应对象持有整张图的原始 bytes（0.75× base64
    # 体积）；转换完成后本参数引用立即断开（调用方的同名局部与
    # api_call_task 已在进入本函数前置空），避免与后续 SSE 分帧的全量
    # 字符串拷贝叠加驻留（实测 25MB 图旧链路峰值 RSS +345MB，Render
    # 512MB 容器被 OOMKill，进程级 SIGKILL 无任何 Python 异常）。
    raw_gemini_response = None
    # 巨帧标记：发射完成后据此触发针对性 GC（见下）。
    _giant = _response_has_giant_content(openai_response_dict)
    select_order = request_obj._select_buffered_order
    # Only a small, complete Claude tool turn needs its one authoritative delta.
    # Standard OpenAI fake streaming and giant/media frame pacing stay unchanged.
    if select_order is not None and select_order(openai_response_dict):
        frames = buffered_sse(openai_response_dict).body_iterator
    else:
        frames = chunk_openai_response_dict_for_sse(openai_response_dict=openai_response_dict)
    async for chunk_sse in frames:
        # Canonical JSON object frames cannot be a DONE token. Avoid stripping
        # (and copying) large frames; retain legacy matching for other spellings/types.
        if (not (type(chunk_sse) is str and chunk_sse.startswith("data: {"))
                and chunk_sse.strip() == DONE_FRAME.strip()):
            if wants_usage(request_obj):
                yield make_usage_chunk(
                    openai_response_dict["id"],
                    request_obj.model,
                    openai_response_dict.get("usage", {}),
                    created=openai_response_dict["created"],
                )
            note_accepted_destination(request_obj, destination)
            publish_completed_origins(request_obj._signature_output_prefix, openai_response_dict["choices"],
                                      stage_origin=request_obj._stage_signature_origin,
                                      destination=destination)
        yield chunk_sse
    # 发射完毕先断开本帧对 25MB+ content 的最后一处本地引用（走引用
    # 计数即时释放主体），再触发 GC 回收引用环。
    openai_response_dict = None
    if _giant:
        # 巨帧（4K 生图 base64）发射完毕后主动回收：大字符串/bytes 靠
        # 引用计数即时释放，但 SDK 响应树与转换链上的 pydantic 对象
        # 可能成环拖住 arenas 不还给 OS；一次针对性 gc.collect（毫秒
        # 级）让 RSS 尽快回落，给下一张图/别的请求腾出余量。
        gc.collect()
    log.info(
        f"✅ [Express] {request_obj.model} | 假流式传输完成 | 耗时 {time.monotonic() - fake_stream_started:.1f}s"
    )


class _StreamMeters:
    """单次流式尝试的用量与内容计量（QUA-P1-1 拆分，仿 PendingMetadataGate
    先例：旧实现是 stream_frames 循环体内的 13 个零散局部变量）。

    has_yielded 不在此类：它是跨尝试不变量（已向客户端输出过内容就
    绝不重试/降级重发），由编排壳持有。
    """

    __slots__ = (
        "received_chunks", "content_chars", "reasoning_chars", "tool_deltas",
        "usage_metadata", "final_usage", "final_p_tk", "final_c_tk",
        "final_t_tk", "candidate_finishes",
        "finish_reasons", "deferred_finishes",
    )

    def __init__(self):
        self.received_chunks = 0
        self.content_chars = 0
        self.reasoning_chars = 0
        self.tool_deltas = 0
        # 完整 usage dict（含 prompt_tokens_details.cached_tokens /
        # completion_tokens_details.reasoning_tokens 细分）：尾块直接透传，
        # 与假流式/非流式口径一致；旧实现只传三个标量，Claude 生态的
        # cache_read_input_tokens 与 thinking 细分在真流式下永远缺失
        # （2026-10 修复）。
        self.final_usage: Dict[str, Any] = {}
        self.usage_metadata: Dict[str, Any] = {}
        self.final_p_tk = 0
        self.final_c_tk = 0
        self.final_t_tk = 0
        self.candidate_finishes: dict[int, str | None] = {}
        self.finish_reasons: set = set()
        self.deferred_finishes: list = []

    def note_usage(self, usage_meta: Optional[dict]) -> None:
        """累计上游 usage 快照（trace 用量口径与旧 _extract_usage 一致）。

        计数器未变化的累计快照直接短路（2026-11 O-5）：逐帧
        pydantic model_dump 是长流式的隐性热点。
        """
        if usage_snapshot_unchanged(self.usage_metadata, usage_meta):
            return
        self.usage_metadata = merge_usage_metadata(self.usage_metadata, usage_meta)
        self.final_usage = map_usage(self.usage_metadata)
        record_usage(self.final_usage)
        self.final_p_tk = self.final_usage["prompt_tokens"]
        self.final_c_tk = self.final_usage["completion_tokens"]
        self.final_t_tk = self.final_usage["total_tokens"]

    def clear_usage(self) -> None:
        self.usage_metadata = {}
        self.final_usage = {}
        self.final_p_tk = 0
        self.final_c_tk = 0
        self.final_t_tk = 0

    def mark_tag_stop(self) -> None:
        for index, finish in list(self.candidate_finishes.items()):
            if finish is None:
                self.candidate_finishes[index] = "STOP"

    def check_candidates(self, chunk: Any) -> Any:
        """Check the raw batch before assemblers or clients consume any of its parts."""
        candidates = chunk.candidates or ()
        normalized = None
        for ci, candidate in enumerate(candidates):
            index = candidate.index if candidate.index is not None else ci
            reason = candidate.finish_reason
            finish = str(getattr(reason, "value", reason)).upper() if has_finish_reason(reason) else None
            if finish is not None:
                validate_generation_finish_reason(finish)  # surface actual provider failures first
            previous = self.candidate_finishes.get(index)
            if previous is None:
                self.candidate_finishes[index] = finish
                continue
            if getattr(getattr(candidate, "content", None), "parts", None):
                raise IncompleteResponseError("上游候选已结束，却继续返回内容。")
            if finish is not None:
                if finish != previous:
                    raise IncompleteResponseError("上游候选返回了相互矛盾的结束原因。")
                # An idempotent trailer is not a second finish. Keep its choice
                # slot and optional metadata; never mutate the original SDK item.
                if normalized is None:
                    normalized = list(candidates)
                normalized[ci] = candidate.model_copy(update={"finish_reason": None})
        return chunk if normalized is None else chunk.model_copy(update={"candidates": normalized})

    def note_delta(self, delta: dict) -> None:
        """正文/思考/工具增量计量（完成日志与空响应校验的数据源）。"""
        if delta.get("content"):
            self.content_chars += len(delta["content"])
        self.reasoning_chars += len(delta.get("reasoning_content") or "")
        self.tool_deltas += len(delta.get("tool_calls") or [])

    def has_any_output(self) -> bool:
        return bool(self.content_chars or self.reasoning_chars or self.tool_deltas)


def _remember_yielded_model_text(indices: set[int], choice: dict, candidate: types.Candidate) -> None:
    index = choice["index"]
    if index in indices or not choice["delta"].get("content"):
        return
    for part in getattr(candidate.content, "parts", None) or ():
        text = part.text
        if (isinstance(text, str) and text and not text.isspace() and part.thought is not True
                and sdk_function_call(part) is None):
            indices.add(index)
            return


_PREFILL_TEXT_PART_FIELDS = frozenset({"text", "thought", "thought_signature"})


def _first_prefill_part_text(prefills: ChoicePrefills, candidate: types.Candidate, position: int) -> str | None:
    """Snapshot one ordinary text Part before prefill sees any text for this choice."""
    index = candidate.index if candidate.index is not None else position
    if prefills.received_text(index):
        return None
    # As with an omitted reason, this exact SDK enum does not end a candidate.
    reason = candidate.finish_reason
    if reason is not None and reason is not types.FinishReason.FINISH_REASON_UNSPECIFIED:
        return None
    parts = getattr(candidate.content, "parts", None) or ()
    if len(parts) != 1:
        return None
    part = parts[0]
    if type(part) is not types.Part or not part.model_fields_set <= _PREFILL_TEXT_PART_FIELDS or part.thought is True:
        return None
    text = part.text
    return text if type(text) is str and text and not text.isspace() else None


def has_builtin_tools(tools: Optional[List[Any]]) -> bool:
    """生成配置的工具列表里是否含函数声明以外的内建工具（Google Search、代码执行等）。

    只看键是否出现，不看取值：搜索工具的线格式是 ``{"google_search": {}}``，
    空字典为假值，按真值判断会漏掉它。
    """
    for tool in tools or ():
        if isinstance(tool, dict):
            entries = tool.items()
        else:
            # google.genai.types.Tool：只看显式设置的字段。
            entries = ((key, getattr(tool, key)) for key in getattr(tool, "model_fields_set", ()))
        if any(key != "function_declarations" and value is not None for key, value in entries):
            return True
    return False


def _arg_stream_rejected(exc: Exception, gen_config_dict: Dict[str, Any]) -> bool:
    """上游拒绝参数流字段：仅此场景允许降级重试一次。

    请求携带 stream_function_call_arguments、上游返回 400 且错误文案点名
    参数流（streamFunctionCallArguments / partialArgs / "Streaming function
    call arguments"，忽略大小写、下划线与空格）。字段由调用方摘除，只降级一次。
    """
    if error_status(exc) != 400 or response_requests_delay(getattr(exc, "response", None)):
        return False
    fcc = gen_config_dict.get("tool_config", {}).get(
        "function_calling_config", {}
    )
    if not fcc.get("stream_function_call_arguments"):
        return False
    wording = str(exc).lower()
    for separator in ("_", " "):
        wording = wording.replace(separator, "")
    return any(
        term in wording
        for term in ("streamfunctioncallarguments", "streamingfunctioncallarguments", "partialargs")
    )


def _retry_wait_time(
    exc: Exception,
    *,
    bad_credential: bool,
    backoff_sec: float,
    attempt: int,
    jitter_sec: float,
    attempt_started: float,
) -> float:
    """可重试失败的退避时长（0.0 = 坏凭证立即切换，对齐上游隔离语义）。"""
    wait_time = _sdk_retry_delay(exc, backoff_sec, attempt, jitter_sec, bad_credential=bad_credential)
    if wait_time is None:
        print(
            f"⚠️ [凭证隔离] 检测到坏凭证（{type(exc).__name__}），"
            f"跳过退避等待，立即切换下一个 Express Key。"
        )
        return 0.0
    code, _ = extract_upstream_error(exc)
    elapsed = time.monotonic() - attempt_started
    # 首回复超时等有完整中文说明的异常直接展示 message，与 429 重试
    # 日志一致可读，不再只报英文类名。
    detail = (
        str(exc).rstrip("。")
        if isinstance(exc, FirstReplyTimeout)
        else type(exc).__name__
    )
    print(
        f"⚠️ [自动重试] Agent Platform Express Mode 流式请求失败（HTTP {code}，"
        f"{detail}，本次已等待 {elapsed:.1f} 秒）。"
        f"第 {attempt + 1} 次退避重试，等待 {wait_time:.1f} 秒。"
    )
    return wait_time

@dataclass
class _AttemptFrameState:
    """Express 单次流式尝试的逐候选发射状态（_emit_attempt_frames / _emit_candidate_frames 共用）。"""

    meters: "_StreamMeters"
    tool_indexer: ToolCallIndexer
    text_decoder: Any
    tool_assembler: Any
    prefills: Optional["ChoicePrefills"]
    roles_sent: set = field(default_factory=set)
    pending_metadata: "PendingMetadataGate" = field(default_factory=PendingMetadataGate)
    model_text_choices: set = field(default_factory=set)
    has_yielded: bool = False




@dataclass(kw_only=True)
class SDKGeneration:
    """Per-request SDK selection, retry state and response delivery.

    Client/model changes during fallback are explicit instance state, so the
    streaming and nonstreaming paths share selection rules without closures.
    """

    current_client: Any
    model_to_call: str
    gen_config_dict: Dict[str, Any]
    request_obj: OpenAIRequest
    actual_prompt_for_call: List[types.Content]
    is_auto_attempt: bool
    fastapi_request: Any
    prefill_text: str
    fallback_model: Optional[str]
    fallback_client_factory: Optional[Callable[[], Any]]
    retry_target_factory: Optional[Callable]
    text_transport: Optional[TextTransport]
    credential_describer: Optional[Callable[[], str]]
    signature_replay: Optional[SDKSignatureReplay] = None
    pin_route_identity: Optional[Callable[[], object]] = None
    backup_locations: tuple[str, ...] = ()
    warned_credentials: set = field(default_factory=set)
    # Different keys may share a project; each key can also have a new SDK facade.
    failed_pin_paths: set = field(default_factory=set)
    response_id_for_stream: str = ""
    stream_created: int = field(init=False)

    async def response(self) -> Response:
        if not self.request_obj.stream:
            return await self.collect_response()
        is_image = mc.get_profile(self.request_obj.model)["is_image"]
        buffered = (
            app_state.get_setting("fake_streaming", app_config.FAKE_STREAMING_ENABLED)
            or is_image
            or (self.text_transport and self.text_transport.mode == "nonstream")
        )
        if buffered and not is_image and (maximum := self.gen_config_dict.get("max_output_tokens")) is not None:
            # Prompt preparation may span a settings edit; the selected method
            # owns the ceiling, not the earlier requested stream or alias.
            capped = mc.clamp_max_output_tokens(self.request_obj.model, maximum, is_real_stream=False)
            if capped is not None:
                self.gen_config_dict["max_output_tokens"] = capped
        thinking = self.gen_config_dict.get("thinking_config") or {}
        tracking = {
            "mode": "fake_stream" if buffered else "stream",
            "upstream_model": self.model_to_call,
            "thinking_level": thinking.get("thinking_level"),
            "max_output_tokens": self.gen_config_dict.get("max_output_tokens"),
        }
        if not buffered:
            tracking["include_thoughts"] = thinking.get("include_thoughts")
        track_configure(**tracking)
        if buffered:
            if is_image:
                log.info(
                    "🖼️ [生图保护] 图片模型请求已自动切换为假流式输出，以避免上游流式限制。"
                )
            frames = self._fake_stream_frames()
        else:
            tools = self.gen_config_dict.get("tools", [])
            # Ask for real generation progress even when a preset puts the
            # entire reply in a required tool call. Keep the first-reply window:
            # silent queueing still times out, native tool fragments do not.
            stream_arguments = self.text_transport.native_stream if self.text_transport is not None else (
                supports_argument_stream(self.model_to_call)
                and any(tool.get("function_declarations") for tool in tools)
                and self.gen_config_dict.get("tool_config", {}).get("function_calling_config", {}).get("mode") != "NONE"
            )
            if stream_arguments and has_builtin_tools(tools):
                # Vertex 拒绝内建工具与参数流并用（400：Streaming function call
                # arguments is not supported with Built-in tools）。搜索与函数
                # 调用本身可以同时使用，这里只放弃增量参数分片。
                stream_arguments = False
                log.info("[工具参数流] 请求含内建工具（搜索、代码执行等），上游不支持与之并用的参数分片，本次按完整参数交付。")
            if stream_arguments:
                fcc = self.gen_config_dict.setdefault("tool_config", {}).setdefault("function_calling_config", {})
                fcc["stream_function_call_arguments"] = True
                print("🔧 [工具参数流] 已启用原生参数分片；真实工具输出算首回复，完整调用合并后交付。")
            if self.gen_config_dict.get("tool_config", {}).get("function_calling_config", {}).get("stream_function_call_arguments"):
                # Native partial arguments and SDK automatic tool execution are
                # mutually exclusive. Clients own execution in both protocols.
                self.gen_config_dict["automatic_function_calling"] = {"disable": True}
            self.stream_created = int(time.time())
            self.response_id_for_stream = (
                f"chatcmpl-realstream-{self.stream_created}-{uuid.uuid4().hex[:12]}"
            )
            frames = self.stream_frames()
        return StreamingResponse(frames, media_type="text/event-stream")

    def fallback_client(self) -> Any:
        if self.fallback_client_factory is None:
            return self.current_client
        # 工厂本身走池化；不能缓存上一次 Key 的客户端供换 Key 后兜底使用。
        return self.fallback_client_factory()

    async def select_retry_target(self, error: Optional[Exception] = None) -> bool:
        if self.retry_target_factory is None:
            return True
        target = await _select_sdk_retry_target(
            self.retry_target_factory, error, self.current_client, self.model_to_call, self.fallback_model,
            self.failed_pin_paths, self.pin_route_identity, self.backup_locations,
        )
        if target is None:
            return False
        self.current_client, self.model_to_call, self.fallback_model = target
        return True

    def retry_without_pin(self, error: Exception) -> bool:
        fallback = self.fallback_model
        if not fallback or self.model_to_call == fallback or not _can_immediately_unpin(error):
            return False
        self.failed_pin_paths.add(_failed_pin_key(self.model_to_call, self.pin_route_identity))
        # Billing and permission failures retain the existing bare-path fallback.
        backups = self.backup_locations if error_status(error) == 404 else ()
        next_path = available_express_model_path(
            self.model_to_call, fallback, backups,
            lambda path: _failed_pin_key(path, self.pin_route_identity) in self.failed_pin_paths,
        )
        if next_path != fallback:
            self.model_to_call = next_path
            log.info(f"[上游端点] 模型在当前区域不可用，改用 {next_path} 重试。")
        else:
            self.model_to_call, self.current_client = _pin_failure_fallback(fallback, error, self.fallback_client)
        return True

    def retry_with_supported_thinking(self, error: Exception) -> bool:
        if response_requests_delay(getattr(error, "response", None)):
            return False
        updated = adapt_thinking_config(self.gen_config_dict, error_status(error), str(error))
        if updated is None:
            return False
        self.gen_config_dict = updated
        thinking = updated.get("thinking_config") or {}
        track_configure(thinking_level=thinking.get("thinking_level"), include_thoughts=thinking.get("include_thoughts"))
        log.info("[上游思考] Express 拒绝当前思考配置，调整该请求后重试。")
        return True

    async def _fake_stream_frames(self) -> AsyncIterator[str]:
        log.info(
            f"🌊 [假流式] 已开始调用 Gemini 模型 {self.model_to_call}，客户端请求模型名为 {self.request_obj.model}。"
        )
        fake_stream_started = time.monotonic()
        warned_credentials: set = set()

        # P1-6：不再使用 tenacity 的硬编码 20 次，改为与真流式/非流式一致的手写退避，
        # 读取控制台的 retry_max / retry_backoff_seconds / retry_jitter_seconds
        # （固定间隔 + 抖动，不随次数放大），并在等待期间检测客户端断开。
        # 注：整取路径不参与首回复计时（2026-11 语义，见 first_reply.timed_call），
        # 此处无需预读首回复窗口。
        max_retries, backoff_sec, jitter_sec = get_retry_settings()

        outer_keep_alive_interval = app_state.get_setting(
            "fake_streaming_interval", app_config.FAKE_STREAMING_INTERVAL_SECONDS
        )

        api_call_task = None
        raw_gemini_response = None
        last_error = None
        retry_pending = False
        heartbeat_due = 0.0
        route = _SDKAttempt(self.signature_replay)

        try:
            attempt = 0
            while attempt <= max_retries:
                if await _request_disconnected(self.fastapi_request):
                    print(
                        f"ℹ️ [客户端断开] 假流式请求前检测到客户端已断开，停止调用模型 {self.model_to_call}。"
                    )
                    return

                if retry_pending:
                    if self.retry_target_factory:
                        target = await _select_sdk_retry_target(
                            self.retry_target_factory, last_error, self.current_client, self.model_to_call,
                            self.fallback_model, self.failed_pin_paths, self.pin_route_identity, self.backup_locations,
                        )
                        if target is None:
                            raise last_error or RuntimeError("没有可用的 Express API Key。")
                        self.current_client, self.model_to_call, self.fallback_model = target
                    stats.add_retry()
                    retry_pending = False

                upstream_attempt()
                api_call_task = asyncio.create_task(
                    timed_call(
                        self.request_obj.model,
                        route.send(
                            self.current_client, self.model_to_call, self.actual_prompt_for_call,
                            self.gen_config_dict,
                        ),
                        # 整取（假流式）不参与首回复计时。
                        whole_call=True,
                    )
                )

                # 等待期间持续吐 keep-alive，避免前端因长时间无字节而超时
                # （REQ-P3-7：改注释帧，与真流式同口径——data 帧会进续传缓冲
                # 占用事件序号，断线重放时客户端收到大量空 delta；注释帧
                # 由 pump_stream 过滤，不入库不占序号）
                while not api_call_task.done():
                    if outer_keep_alive_interval > 0 and time.monotonic() >= heartbeat_due:
                        yield HEARTBEAT_FRAME
                        heartbeat_due = time.monotonic() + outer_keep_alive_interval
                    await asyncio.wait({api_call_task}, timeout=0.5)
                    if await _request_disconnected(self.fastapi_request):
                        print(
                            "ℹ️ [客户端断开] 假流式等待期间客户端已断开，正在取消上游任务。"
                        )
                        api_call_task.cancel()
                        return

                try:
                    raw_gemini_response = await api_call_task
                    upstream_chunk()
                    break
                except asyncio.CancelledError:
                    raise
                except Exception as e_call:
                    last_error = e_call
                    if self.retry_with_supported_thinking(e_call) or self.retry_without_pin(e_call):
                        continue
                    # 坏凭证（鉴权失效/欠费）：告警 + 隔离 + 立即切换下一把 Key，
                    # 同一把凭证重试只会得到相同结果（对齐上游坏凭证隔离体系）。
                    bad_credential = _warn_bad_credential(
                        self.credential_describer, e_call, warned_credentials
                    )
                    if _sdk_retry_allowed(e_call, self.fastapi_request, bad_credential=bad_credential,
                                          attempt=attempt, max_retries=max_retries):
                        wait_time = _sdk_retry_delay(e_call, backoff_sec, attempt, jitter_sec, bad_credential=bad_credential)
                        if wait_time is None:
                            print(
                                f"⚠️ [凭证隔离] 假流式检测到坏凭证（{e_call.__class__.__name__}），跳过退避等待，立即切换下一个 Express Key。"
                            )
                        else:
                            print(
                                f"⚠️ [自动重试] 假流式上游繁忙（{e_call.__class__.__name__}），"
                                f"第 {attempt + 1} 次退避重试，等待 {wait_time} 秒。"
                            )
                            # Yield heartbeat comments during the same wall-clock backoff.
                            deadline = time.monotonic() + wait_time
                            while (remaining := deadline - time.monotonic()) > 0 and not retry_expedited():
                                await asyncio.sleep(min(0.5, remaining))
                                if await _request_disconnected(self.fastapi_request):
                                    print(
                                        "ℹ️ [客户端断开] 假流式退避期间客户端已断开，停止重试。"
                                    )
                                    return
                                if (outer_keep_alive_interval > 0 and time.monotonic() >= heartbeat_due
                                        and not retry_expedited()):
                                    yield HEARTBEAT_FRAME
                                    heartbeat_due = time.monotonic() + outer_keep_alive_interval
                        attempt += 1
                        retry_pending = True
                        continue
                    raise

            if raw_gemini_response is None:
                raise last_error or ValueError("上游未返回任何响应（重试已耗尽）。")

            # Give the converting iterator sole ownership of the SDK response.
            # A local alias or the completed Task's result would retain the image
            # even after conversion, for as long as the consumer stalls on SSE.
            frames = _fake_stream_response_frames(
                raw_gemini_response,
                self.request_obj,
                prefill_text=self.prefill_text,
                text_transport=self.text_transport,
                fake_stream_started=fake_stream_started,
                destination=route.destination,
            )
            raw_gemini_response = None
            api_call_task = None
            async with aclosing(frames):
                async for frame in frames:
                    yield frame

        except asyncio.CancelledError:
            log.info(
                f"ℹ️ [取消归因] {await _cancel_attribution(self.fastapi_request)}，"
                f"假流式生成器正在清理模型 {self.request_obj.model} 的后台任务。"
            )
            # api_call_task 在循环前已无条件初始化为 None；真正完备的清理在
            # finally（cancel + await），这里只做断连路径的快速取消。
            if api_call_task is not None and not api_call_task.done():
                api_call_task.cancel()
            raise
        except Exception as e_outer_gemini:
            err_msg_detail = f"Gemini 假流式生成器异常（模型：{self.request_obj.model}）：{type(e_outer_gemini).__name__} - {str(e_outer_gemini)}"
            print(
                f"❌ [API 错误响应] 假流发生器运行崩溃 (Model: {self.request_obj.model})。错误详情: {err_msg_detail}"
            )
            json_payload_error = _sdk_stream_error_payload(e_outer_gemini)
            if not self.is_auto_attempt:
                # 流式响应已是 200，中间件按状态码计不到这次失败，这里补记
                # （auto 模式抛给外层通道接管，由外层统一计数，避免双计）
                stats.add_error()
                yield f"data: {json_payload_error}\n\n"
                yield "data: [DONE]\n\n"
            if self.is_auto_attempt:
                raise
        finally:
            if api_call_task is not None and not api_call_task.done():
                api_call_task.cancel()
                with suppress(asyncio.CancelledError, Exception):
                    await api_call_task
            elif api_call_task is not None and not api_call_task.cancelled():
                # A peer can leave while the heartbeat is parked and the SDK call
                # has already failed. Observe the abandoned result without yielding.
                api_call_task.exception()

    async def stream_frames(self) -> AsyncIterator[str]:
        """Express 真流式交付的编排壳（QUA-P1-1 拆分后只负责重试与错误分类）。

        单次尝试的帧发射在 _emit_attempt_frames（计量经 _StreamMeters）；
        本层保留：断连检测、换 Key 重选、参数流降级 / 钉定路径回退 /
        坏凭证立即切换 / 可重试退避、以及已输出内容后的显式错误收尾。
        """
        # 路径兜底和换 Key 都更新本次请求持有的模型与客户端。
        max_retries, backoff_sec, jitter_sec = get_retry_settings()
        fr_seconds = timeout_seconds(self.request_obj.model)
        # 是否已向客户端输出过内容：跨尝试不变量（半截答案绝不重发）。
        # 编排壳按「是否有任何帧经过本生成器」判定，比旧实现（首个真实
        # 输出帧后置位）略保守一拍，只影响亚毫秒窗口内的重试决策，方向
        # 更安全（宁可不重试，不可重复输出）。
        has_yielded = False
        stream_started = time.monotonic()  # 完成日志耗时统计（对齐上游）
        thinking = self.gen_config_dict.get("thinking_config") or {}
        log.info(
            f"🌊 [流式模式] {self.request_obj.model}：真流式，"
            f"思考档位={thinking.get('thinking_level', '默认')}，"
            f"回传思考={thinking.get('include_thoughts', '默认')}，"
            f"输出上限={self.gen_config_dict.get('max_output_tokens', '上游默认')}。"
        )
        # 立即吐一个 SSE 心跳，尽快建立连接（429 重试期间也保活，防前端超时中断）
        yield ": keep-alive\n\n"
        # 总尝试次数 = retry_max + 1，retry_max=0 时仍会请求一次
        attempt = 0
        retry_pending = False
        last_error = None
        while attempt <= max_retries:
            # 客户端断开则停止重试，避免无谓的上游调用
            if await _request_disconnected(self.fastapi_request):
                print(
                    f"ℹ️ [客户端断开] 真流式请求前检测到客户端已断开，停止调用模型 {self.model_to_call}。"
                )
                return
            stream_gen_obj = None
            target_unavailable = False
            attempt_started = time.monotonic()
            try:
                if retry_pending:
                    if not await self.select_retry_target(last_error):
                        target_unavailable = True
                        raise last_error or RuntimeError("没有可用的 Express API Key。")
                    stats.add_retry()
                    retry_pending = False
                upstream_attempt()
                first_reply = FirstReplyGuard(
                    self.request_obj.model, seconds=fr_seconds
                )
                route = _SDKAttempt(self.signature_replay)
                stream_gen_obj = await first_reply.wait(
                    route.send(
                        self.current_client, self.model_to_call, self.actual_prompt_for_call,
                        self.gen_config_dict, stream=True,
                    )
                )
                async for frame in self._emit_attempt_frames(
                    first_reply, stream_gen_obj, attempt, attempt_started,
                    stream_started, route=route,
                ):
                    has_yielded = True
                    try:
                        yield frame
                    finally:
                        del frame
                return

            except asyncio.CancelledError:
                log.info(
                    f"ℹ️ [取消归因] {await _cancel_attribution(self.fastapi_request)}，"
                    f"真流式请求模型 {self.model_to_call} 已安全终止。"
                )
                raise
            except Exception as e_stream_call:
                last_error = e_stream_call
                close = getattr(stream_gen_obj, "aclose", None)
                if close:
                    with suppress(Exception):
                        await close()
                stream_gen_obj = None
                # 坏凭证（鉴权失效/欠费）：告警 + 隔离 + 立即切换下一把 Key
                bad_credential = _warn_bad_credential(
                    self.credential_describer, e_stream_call, self.warned_credentials
                )

                # Older endpoints can reject the preview argument-stream
                # field. Remove only that field, once, before any output.
                if (
                    not has_yielded
                    and _arg_stream_rejected(e_stream_call, self.gen_config_dict)
                ):
                    fcc = self.gen_config_dict["tool_config"][
                        "function_calling_config"
                    ]
                    fcc.pop("stream_function_call_arguments", None)
                    print("↩️ [工具参数流] 上游不支持增量参数流，退回完整参数；首回复超时仍按配置执行。")
                    continue

                # location 钉定路径不对 → 退回裸模型名再试一次（仅在还没输出内容时）。
                # REQ-P1-1：记录失败路径；重选到同一把 Key 时 select_retry_target
                # 会直接用裸模型名，不会再次走到这里。
                if not has_yielded and (self.retry_with_supported_thinking(e_stream_call)
                                        or self.retry_without_pin(e_stream_call)):
                    continue

                # 关键修复：只有在“尚未向客户端输出任何内容”时才重试；
                # 否则重试会导致整段答案重复输出（前半段 + 完整重发）。
                # 坏凭证同样必须未输出内容才允许切换（半截答案绝不重发）。
                if (
                    not has_yielded
                    and not target_unavailable
                    and _sdk_retry_allowed(e_stream_call, self.fastapi_request, bad_credential=bad_credential,
                                           attempt=attempt, max_retries=max_retries)
                ):
                    wait_time = _retry_wait_time(
                        e_stream_call,
                        bad_credential=bad_credential,
                        backoff_sec=backoff_sec,
                        attempt=attempt,
                        jitter_sec=jitter_sec,
                        attempt_started=attempt_started,
                    )
                    retry_at = time.monotonic() + wait_time
                    if await _request_disconnected(self.fastapi_request):
                        print(
                            f"ℹ️ [客户端断开] 重试前检测到客户端已断开，停止调用模型 {self.model_to_call}。"
                        )
                        return
                    # Downstream backpressure while yielding a heartbeat spends
                    # the same wall-clock backoff; never sleep the interval twice.
                    while (remaining := retry_at - time.monotonic()) > 0 and not retry_expedited():
                        if not await wait_for_retry(self.fastapi_request, min(3.0, remaining)):
                            print(
                                f"ℹ️ [客户端断开] 重试等待期间检测到客户端已断开，停止调用模型 {self.model_to_call}。"
                            )
                            return
                        if time.monotonic() < retry_at and not retry_expedited():
                            yield HEARTBEAT_FRAME
                    attempt += 1
                    retry_pending = True
                    continue

                err_msg_detail_stream = f"Gemini 流式请求异常（模型：{self.model_to_call}）：{type(e_stream_call).__name__} - {str(e_stream_call)}"
                print(
                    f"❌ [API 错误响应] 流式连接异常中断 (Model: {self.model_to_call})。错误详情: {err_msg_detail_stream}"
                )
                if self.is_auto_attempt:
                    raise e_stream_call
                # 流式响应已是 200，中间件按状态码计不到这次失败，
                # 这里补记（auto 模式抛给外层通道接管，由外层计数）
                stats.add_error()
                # 已有内容时不重试，但必须告知失败，不能把半截答案伪装成正常结束。
                yield f"data: {_sdk_stream_error_payload(e_stream_call)}\n\n"
                yield "data: [DONE]\n\n"
                return
            finally:
                close = getattr(stream_gen_obj, "aclose", None)
                if close:
                    with suppress(Exception):
                        await close()

    async def _drain_tag_stop_usage(
        self, source_iter: Any, text_decoder: Any, meters: _StreamMeters,
    ) -> None:
        tag_stop = text_decoder.tag_stop
        if tag_stop is None:
            return
        if tag_stop.usage_wait != "immediate" and not tag_stop.has_final_sdk_usage():
            deadline = (
                time.monotonic() + STOP_USAGE_WAIT_SECONDS
                if tag_stop.usage_wait == "250ms"
                else None
            )
            while True:
                if await _request_disconnected(self.fastapi_request):
                    break
                try:
                    if deadline is not None:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            break
                        tail_chunk = await asyncio.wait_for(anext(source_iter), timeout=remaining)
                    else:
                        tail_chunk = await anext(source_iter)
                except (StopAsyncIteration, TimeoutError):
                    break
                except Exception:
                    break
                tag_stop.observe_sdk_frame(tail_chunk)
                if tag_stop.usage_wait == "250ms" and tag_stop.has_final_sdk_usage():
                    break
        meters.clear_usage()
        final_usage = tag_stop.final_sdk_usage()
        if final_usage is not None:
            meters.note_usage(final_usage)

    async def _emit_attempt_frames(
        self, first_reply: FirstReplyGuard, stream_gen_obj: Any, attempt: int, attempt_started: float,
        stream_started: float, *, route: _SDKAttempt,
    ) -> AsyncIterator[str]:
        """单次尝试的帧发射（QUA-P1-1 拆分自 stream_frames）。

        逐尝试装配（工具索引 / 参数流合并器 / 去重器 / 预填充先行帧 /
        元数据暂存门）在此重建；计量经 _StreamMeters；正常路径以 usage
        块 + [DONE] 收尾；异常原样抛给编排壳做错误分类与重试决策。
        """
        # 预填充智能兼容：把预填充文本作为回复开头先发出（仅一次）；
        # 按真实候选 index 独立裁剪模型可能复述的前缀，重试时重建。
        # 每次 attempt 都重置 tool_calls 序号（重试会重发整轮）
        stream_args_on = bool(
            self.gen_config_dict.get("tool_config", {})
            .get("function_calling_config", {})
            .get("stream_function_call_arguments")
        )
        st = _AttemptFrameState(
            meters=_StreamMeters(),
            tool_indexer=ToolCallIndexer(
                keep_unsigned_parts=self.text_transport is None
                or len(self.request_obj.tools or []) > 1
            ),
            text_decoder=self.text_transport.decoder() if self.text_transport else None,
            tool_assembler=(
                ToolStreamAssembler()
                if stream_args_on
                and (self.text_transport is None or bool(self.text_transport.client_tool_names))
                else None
            ),
            prefills=(
                ChoicePrefills(self.prefill_text, self.response_id_for_stream, self.request_obj.model, self.stream_created)
                if self.prefill_text else None
            ),
        )
        meters, text_decoder, tool_assembler = st.meters, st.text_decoder, st.tool_assembler
        prefills, pending_metadata = st.prefills, st.pending_metadata
        trace = current_trace.get()
        capture_fragments = trace is not None and app_state.get_setting("request_diagnostics", True)
        pending_calls = 0
        if capture_fragments:
            declared_names = frozenset(
                declaration["name"] for tool in self.gen_config_dict.get("tools") or ()
                for declaration in tool.get("function_declarations") or ()
                if declaration.get("name")
            )
            transport_name = self.text_transport.tool_name if self.text_transport else None
            transport_streaming = bool(self.text_transport and self.text_transport.native_stream)
            trace.pending_upstream_tools(0)

        def can_discard_on_cap(index: int) -> bool:
            # A converted call disqualifies this choice even if it was held
            # in pending metadata. Do not borrow text from another choice.
            return index in st.model_text_choices and not st.tool_indexer.has_tool_calls(index)

        # 按 choice index 追踪首帧：OpenAI 官方帧序的首个 delta
        # 携带 role:"assistant"（Cookie 通道同口径；旧实现缺失，
        # 严格按官方 SDK 消费流的客户端会识别不出角色）。
        source_iter = stream_gen_obj.__aiter__()
        has_tag_stop = bool(text_decoder and text_decoder.tag_stop is not None)

        async for chunk_item_call in first_reply.iterate(
            source_iter, sdk_has_reply
        ):
            kinds = ()
            if capture_fragments:
                kinds, names, finishes = sdk_fragment_summary(
                    chunk_item_call, declared_names, transport_name=transport_name,
                    transport_streaming=transport_streaming,
                    active_calls=tool_assembler.active if tool_assembler else None,
                )
                trace.upstream_chunk(kinds=kinds, tool_names=names, finish_reasons=finishes)
            elif trace:
                trace.upstream_chunk()
            meters.received_chunks += 1
            if meters.received_chunks == 1:
                # 归因到当前出口的尝试起点：多出口切换后
                # attempt_started_at() 会重置，不把已失败出口
                # 的等待时间累加进来（外层 attempt_started 只随
                # 换 key 重试重置，口径是整次尝试总耗时）。
                elapsed = time.monotonic() - (
                    attempt_started_at() or attempt_started
                )
                kind_summary = f"，类型 {' / '.join(kinds)}" if kinds else ""
                log.info(f"📥 [首个上游分片] {self.request_obj.model}：第 {attempt + 1} 次尝试等待 "
                         f"{elapsed:.1f} 秒收到分片{kind_summary}。")
            if not has_tag_stop and getattr(chunk_item_call, "usage_metadata", None):
                meters.note_usage(chunk_item_call.usage_metadata)

            # 支持 n>1：按候选序号逐个输出
            require_unblocked_response(chunk_item_call)
            chunk_item_call = meters.check_candidates(chunk_item_call)
            if text_decoder:
                chunk_item_call = text_decoder.restore_sdk(
                    chunk_item_call, allow_public_partial=tool_assembler is not None
                )
                if has_tag_stop and getattr(chunk_item_call, "usage_metadata", None):
                    meters.note_usage(chunk_item_call.usage_metadata)
            tag_cutoff = bool(text_decoder and text_decoder.stopped_by_tag)
            if tag_cutoff:
                meters.mark_tag_stop()
                if tool_assembler:
                    tool_assembler.active.clear()
                    tool_assembler.queues.clear()
            elif tool_assembler:
                chunk_item_call = tool_assembler.restore_sdk(
                    chunk_item_call, can_discard_on_cap=can_discard_on_cap, _lend_unchanged=True)
                if capture_fragments and (remaining := sum(map(len, tool_assembler.active.values()))) != pending_calls:
                    pending_calls = remaining
                    trace.pending_upstream_tools(pending_calls)
            num_candidates = len(
                getattr(chunk_item_call, "candidates", None) or []
            )
            for ci in range(num_candidates):
                for frame in self._emit_candidate_frames(
                    st, chunk_item_call, ci, attempt=attempt, attempt_started=attempt_started,
                    first_reply=first_reply,
                ):
                    yield frame
            if tag_cutoff:
                await self._drain_tag_stop_usage(source_iter, text_decoder, meters)
                break

        if tool_assembler:
            tool_assembler.validate_end()
        if text_decoder:
            text_decoder.validate_end()
        if None in meters.candidate_finishes.values():
            raise IncompleteResponseError(
                "上游流式回复缺少候选结束标记，内容可能不完整。"
            )
        if prefills:
            for frame, chars in prefills.flush():
                meters.content_chars += chars
                yield frame

        if meters.final_p_tk > 0 or meters.final_c_tk > 0:
            print(
                f"💰 [算力消耗统计] 提示词: {meters.final_p_tk} | 思考与生成: {meters.final_c_tk} | 总计: {meters.final_t_tk} Tokens"
            )
        reasons = ",".join(sorted(meters.finish_reasons)) or "无"
        log.info(
            f"📊 [流式完成] {self.request_obj.model}：上游 {meters.received_chunks} 个分片，"
            f"正文 {meters.content_chars} 字符，思考 {meters.reasoning_chars} 字符，"
            f"工具增量 {meters.tool_deltas}，结束原因={reasons}。"
        )
        # 结束标记或签名单独到达也会设置 has_yielded，但它们不是回复内容。
        # 安全拦截允许空正文；只有思考的合法响应保留，同时明确提示诊断。
        if not (
            meters.has_any_output()
            or (prefills and prefills.received_text())
            or "content_filter" in meters.finish_reasons
        ):
            hint = (
                "请降低思考档位或提高输出 token 上限。"
                if "length" in meters.finish_reasons
                else "请检查上游响应与生成参数。"
            )
            raise IncompleteResponseError(
                f"上游流式响应没有正文、思考或工具调用（结束原因：{reasons}）。{hint}"
            )
        if meters.reasoning_chars and not (
            meters.content_chars or meters.tool_deltas
        ):
            log.warn(
                f"⚠️ [空正文] {self.request_obj.model}：上游仅返回思考，客户端可能显示为空。"
                f"结束原因={reasons}；请检查思考档位和输出 token 上限。"
            )
        stats.add_tokens(meters.final_p_tk, meters.final_c_tk)
        # REQ-P2-1（2026-11 收敛）：content_filter 等空响应路径首回复从未
        # 就绪，pending_metadata 里攒的思考签名/元数据帧此前随流结束静默
        # 丢弃——Gemini 3.x 多轮工具对话强校验签名，丢签名会让下一轮
        # 请求直接 400。与首回复分支同口径：先按原顺序冲刷暂存元数据，
        # 再下发延迟的结束帧（此处不补发预填充先行帧：其后没有真实
        # 正文跟随，正常流此 drain 恒为空，见 first_reply.iterate 的
        # ready 先于 yield 置位语义）。
        for metadata in pending_metadata.drain():
            yield f"data: {metadata}\n\n"
        for payload in meters.deferred_finishes:
            yield f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"

        # P1-8：Express 真流式此前从不发 usage 块，客户端只能显示 0；
        # 上游没给 usage 时退三个标量（全 0）；标签截停未收到最终用量时不伪造。
        if wants_usage(self.request_obj) and not (
            text_decoder and text_decoder.stopped_by_tag and not meters.final_usage
        ):
            yield make_usage_chunk(
                self.response_id_for_stream,
                self.request_obj.model,
                meters.final_usage
                or {
                    "prompt_tokens": meters.final_p_tk,
                    "completion_tokens": meters.final_c_tk,
                    "total_tokens": meters.final_t_tk,
                },
                created=self.stream_created,
            )

        note_accepted_destination(self.request_obj, route.destination)
        publish_stream_origins(st.tool_indexer.signature_origins, stage_origin=self.request_obj._stage_signature_origin,
                               destination=route.destination)
        yield "data: [DONE]\n\n"
        log.info(
            f"✅ [Express] {self.request_obj.model} | 流式传输顺利完毕 | 耗时 {time.monotonic() - stream_started:.1f}s"
        )
        return


    def _emit_candidate_frames(
        self, st: "_AttemptFrameState", chunk_item_call: Any, ci: int, *, attempt: int,
        attempt_started: float, first_reply: FirstReplyGuard,
    ) -> Iterator[str]:
        """单候选帧的筛选与发射（拆自 _emit_attempt_frames）。

        空帧、首回复未就绪时的元数据暂存、空响应先行的结束帧延迟都在此
        判定；返回即跳过该候选，否则按序产出待下发帧。
        """
        candidate = chunk_item_call.candidates[ci]
        prefill_part_text = (_first_prefill_part_text(st.prefills, candidate, ci)
                             if st.tool_assembler and st.prefills is not None else None)
        payload = self._prepare_candidate_payload(
            chunk_item_call, ci,
            tool_indexer=st.tool_indexer, prefills=st.prefills,
            roles_sent=st.roles_sent,
        )
        if payload is None:
            return  # 正文暂存于去重器，跳过空 chunk
        choice = (payload.get("choices") or [{}])[0]
        delta = choice.get("delta") or {}
        if delta.get("content") and not st.meters.content_chars:
            elapsed = time.monotonic() - (
                attempt_started_at() or attempt_started
            )
            log.info(
                f"✍️ [首段正文] {self.request_obj.model}：第 {attempt + 1} 次尝试等待 {elapsed:.1f} 秒开始输出正文。"
            )
        st.meters.note_delta(delta)
        if choice.get("finish_reason"):
            st.meters.finish_reasons.add(choice["finish_reason"])
        signature = (
            (delta.get("extra_content") or {}).get("google") or {}
        ).get("thought_signature")
        if not (
            delta.get("content")
            or delta.get("reasoning_content")
            or delta.get("tool_calls")
            or signature
            or "logprobs" in choice
            or choice.get("finish_reason")
        ):
            return
        if choice.get("finish_reason") and not (
            st.meters.has_any_output() or (st.prefills and st.prefills.received_text(choice["index"]))
        ):
            # 有些前端收到 finish_reason 就结束读取；先校验空响应，
            # 避免成功结束帧遮住后续的明确错误。
            st.meters.deferred_finishes.append(payload)
            return
        if not first_reply.ready:
            # 序列化一次复用：测量与最终下发共用同一份字符串
            # （旧实现每个元数据 chunk 序列化两次）；巨帧
            # （>1MiB delta.content，生图/未来直出路径）先拆
            # 成 256KiB 增量帧再落缓冲，避免单帧三份全量拷贝。
            for _sub in iter_giant_chunk_payload(payload):
                frame_text = json.dumps(_sub, ensure_ascii=False)
                st.pending_metadata.add(frame_text, serialized_utf8_size(frame_text))
            return
        for metadata in st.pending_metadata.drain():
            yield f"data: {metadata}\n\n"
        if st.prefills and (prefix := st.prefills.first(choice["index"])):
            yield prefix
        if not st.has_yielded:
            # 对齐上游：首个真实输出帧时明确告知流式已建立
            log.info(
                f"⚡ [Express] {self.request_obj.model} | 连接建立，正在实时流式输出…"
            )
        st.has_yielded = True
        # 巨帧拆分（同上）：单帧 json.dumps + f-string + ASGI
        # encode 瞬间三份全量拷贝，512MB 容器叠加即 OOMKill。
        for _sub in iter_giant_chunk_payload(payload):
            yield f"data: {json.dumps(_sub, ensure_ascii=False)}\n\n"
        if st.tool_assembler:
            if st.prefills is None:
                _remember_yielded_model_text(st.model_text_choices, choice, candidate)
            elif prefill_part_text is not None and delta.get("content") == prefill_part_text:
                # Never count the injected prefix, a trim, or a later
                # flush of text buffered by a pre-existing deduper.
                st.model_text_choices.add(choice["index"])



    def _prepare_candidate_payload(
        self, chunk_item_call: Any, ci: int, *, tool_indexer: ToolCallIndexer, prefills: Optional[ChoicePrefills], roles_sent: set
    ):
        """单候选帧的载荷准备（QUA-P1-1 拆分）：构建 → 去重 → role 注入。

        返回 payload；None 表示去重器暂存正文或空 chunk，调用方跳过。
        （空响应先行的结束帧延迟逻辑在调用方：需要结合整轮计量判定。）
        """
        chunk_payload = build_chunk_payload(
            chunk_item_call,
            self.request_obj.model,
            self.response_id_for_stream,
            ci,
            indexer=tool_indexer, structured_output=wants_json_output(self.request_obj),
            created=self.stream_created,
        )
        if prefills is not None:
            chunk_payload = prefills.apply(chunk_payload)
            if chunk_payload is None:
                return None
        choice = (chunk_payload.get("choices") or [{}])[0]
        if self.request_obj._signature_output_prefix and not self.prefill_text:
            observe_stream_origin(tool_indexer.signature_origins, self.request_obj._signature_output_prefix, choice)
        delta = choice.get("delta") or {}
        # 首帧补 role（预填充先行帧已自带，不重复注入）。
        if (
            not self.prefill_text
            and choice.get("index") not in roles_sent
        ):
            choice["delta"] = {"role": "assistant", **delta}
            roles_sent.add(choice.get("index"))
        return chunk_payload

    async def collect_response(self) -> Response:
        # 与流式路径（response()）及 Cookie 通道（cookie_proxy 两模式都上报
        # thinking_level）对齐：非流式整取同样上报思考档位与输出上限。旧实现
        # 只报 mode/upstream_model，请求监控对 json 模式永远显示「默认 / 默认」，
        # 让人误以为控制台强制档位（native_thinking_mode=console）没生效——
        # 实际 gen_config_dict 在 chat_completions 里就已带上 thinking_config，
        # 流式与非流式共用同一份配置，仅监控字段缺失。
        _thinking = self.gen_config_dict.get("thinking_config") or {}
        track_configure(
            mode="json",
            upstream_model=self.model_to_call,
            thinking_level=_thinking.get("thinking_level"),
            max_output_tokens=self.gen_config_dict.get("max_output_tokens"),
        )
        # 手动退避重试循环（替代 tenacity），以便在每次重试前检测客户端断开
        max_retries, backoff_sec, jitter_sec = get_retry_settings()
        response_obj_call = None
        # 总尝试次数 = retry_max + 1，retry_max=0 时仍会请求一次
        attempt = 0
        retry_pending = False
        last_error = None
        route = _SDKAttempt(self.signature_replay)
        while attempt <= max_retries:
            if await _request_disconnected(self.fastapi_request):
                print(
                    f"ℹ️ [客户端断开] 非流式请求前检测到客户端已断开，停止调用模型 {self.model_to_call}。"
                )
                return JSONResponse(
                    status_code=499,
                    content=create_openai_error_response(
                        499, "客户端已断开连接，请求已取消。", "client_closed_request"
                    ),
                )
            target_unavailable = False
            try:
                if retry_pending:
                    if not await self.select_retry_target(last_error):
                        target_unavailable = True
                        raise last_error or RuntimeError("没有可用的 Express API Key。")
                    stats.add_retry()
                    retry_pending = False
                upstream_attempt()
                response_obj_call = await timed_call(
                    self.request_obj.model,
                    route.send(
                        self.current_client, self.model_to_call, self.actual_prompt_for_call,
                        self.gen_config_dict,
                    ),
                    # 整取（非流式）不参与首回复计时。
                    whole_call=True,
                )
                upstream_chunk()
                break
            except asyncio.CancelledError:
                log.info(
                    f"ℹ️ [取消归因] {await _cancel_attribution(self.fastapi_request)}，"
                    f"非流式请求模型 {self.model_to_call} 已安全终止。"
                )
                raise
            except SchemaValidationError as exc:
                return JSONResponse(status_code=400, content=create_openai_error_response(
                    400, str(exc), "invalid_request_error"))
            except Exception as e_call:
                last_error = e_call
                if self.retry_with_supported_thinking(e_call) or self.retry_without_pin(e_call):
                    continue
                # 坏凭证（鉴权失效/欠费）：告警 + 隔离 + 立即切换下一把 Key
                bad_credential = _warn_bad_credential(
                    self.credential_describer, e_call, self.warned_credentials
                )
                if (
                    not target_unavailable
                    and _sdk_retry_allowed(e_call, self.fastapi_request, bad_credential=bad_credential,
                                           attempt=attempt, max_retries=max_retries)
                ):
                    wait_time = _sdk_retry_delay(e_call, backoff_sec, attempt, jitter_sec, bad_credential=bad_credential)
                    if wait_time is None:
                        print(
                            f"⚠️ [凭证隔离] 非流式检测到坏凭证（{e_call.__class__.__name__}），"
                            f"跳过退避等待，立即切换下一个 Express Key。"
                        )
                    else:
                        detail = (
                            str(e_call).rstrip("。")
                            if isinstance(e_call, FirstReplyTimeout)
                            else e_call.__class__.__name__
                        )
                        print(
                            f"⚠️ [自动重试] 上游繁忙或触发配额限制（{detail}）。第 {attempt + 1} 次退避重试，等待 {wait_time} 秒。"
                        )
                        if not await wait_for_retry(self.fastapi_request, wait_time):
                            return JSONResponse(
                                status_code=499,
                                content=create_openai_error_response(
                                    499,
                                    "客户端已断开连接，请求已取消。",
                                    "client_closed_request",
                                ),
                            )
                    attempt += 1
                    retry_pending = True
                    continue
                raise

        # 兜底：绝不让 None 流到下游的有效性检查里变成一条误导性的“无有效内容”
        if response_obj_call is None:
            log.error(
                f"❌ [上游无响应] 模型 {self.model_to_call} 在 {max_retries + 1} 次尝试后仍未返回任何响应。"
            )
            return JSONResponse(
                status_code=502,
                content=create_openai_error_response(
                    502, "上游未返回任何响应（重试已耗尽）。", "upstream_error"
                ),
            )

        return await self._deliver_whole_response(response_obj_call, route)

    async def _deliver_whole_response(self, response_obj_call: Any, route: "_SDKAttempt") -> Response:
        """整取成功后的校验、转换与装配：公开协议出口 → 传输还原 → 有效性检查 → 预填充 → 响应体。"""
        typed_output = self.request_obj._completion_target == "responses"
        if typed_output:
            # Provider usage can be genuine even when the public output fails.
            # Responses owns outcome accounting after the final public send.
            usage = _record_usage(response_obj_call)
            feedback = getattr(response_obj_call, "prompt_feedback", None)
            if responses_prompt_block_reason(getattr(feedback, "block_reason", None)):
                # This is the public projection's internal completion envelope,
                # not assistant text or a reason to reissue the prompt. Do not
                # process any candidate, prefill, or tool bytes on this path.
                created = int(time.time())
                result = StructuredCompletion({
                    "id": f"chatcmpl-{created}-{uuid.uuid4().hex[:12]}",
                    "object": "chat.completion", "model": self.request_obj.model, "created": created,
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": None},
                                 "finish_reason": "content_filter"}],
                    "usage": usage,
                })
                note_accepted_destination(self.request_obj, route.destination, response=result)
                return result
        require_unblocked_response(response_obj_call)
        require_complete_response(response_obj_call)
        if typed_output:
            response_obj_call = responses_sdk_source(
                response_obj_call, self.text_transport.tool_name if self.text_transport else None)
        if self.text_transport:
            decoder = self.text_transport.decoder(allow_empty_incomplete=True) if typed_output else self.text_transport.decoder()
            response_obj_call = decoder.restore_sdk(response_obj_call, buffered=True)
            decoder.validate_end()
        if not is_gemini_response_valid(response_obj_call, allow_empty_length=typed_output):
            if typed_output:
                raise IncompleteResponseError("上游未返回可交付的正文、思考或工具调用。")
            error_details = (
                f"Agent Platform 非流式响应无有效内容，模型：{self.model_to_call}。"
            )
            if hasattr(response_obj_call, "candidates"):
                candidates = response_obj_call.candidates or []
                error_details += f"Candidates: {len(candidates)}. "
                if candidates:
                    candidate = candidates[0]
                    if hasattr(candidate, "content"):
                        error_details += "Has content. "
                        parts = getattr(candidate.content, "parts", None) or []
                        if hasattr(candidate.content, "parts"):
                            error_details += f"Parts: {len(parts)}. "
                            if parts:
                                part = parts[0]
                                if getattr(part, "function_call", None) is not None:
                                    error_details += f"First part is function_call: {part.function_call.name}"
                                elif hasattr(part, "text"):
                                    text_preview = str(getattr(part, "text", ""))[:100]
                                    error_details += (
                                        f"First part text: '{text_preview}'"
                                    )
            else:
                error_details += f"Response type: {type(response_obj_call).__name__}"
            raise ValueError(error_details)

        if not typed_output:
            _record_usage(response_obj_call)

        openai_response_content = await _convert_completed_response(response_obj_call, self.request_obj)
        # 与假流式路径同因：释放 SDK 响应（持有图片原始 bytes），
        # 避免与 JSON 序列化拷贝叠加驻留。
        response_obj_call = None
        if not (typed_output and openai_response_content["choices"][0]["finish_reason"] in ("length", "content_filter")):
            # An incomplete Response contains only actual provider output, never an inferred prefill.
            prepend_prefill(openai_response_content, self.prefill_text)
        # 巨帧（4K 生图）主动回收 SDK/pydantic 引用环（同假流式路径）。
        # Encode giant strings in bounded slices into the final byte buffer;
        # unlike pre-serializing with dumps(), this also avoids its accumulator
        # and the complete JSON-text -> UTF-8 copy.
        if typed_output:
            result = StructuredCompletion(openai_response_content)
        elif _response_has_giant_content(openai_response_content):
            gc.collect()
            result = LargeJSONResponse(content=openai_response_content)
        else:
            result = JSONResponse(content=openai_response_content)
        note_accepted_destination(self.request_obj, route.destination, response=result)
        publish_completed_origins(self.request_obj._signature_output_prefix, openai_response_content["choices"],
                                  stage_origin=self.request_obj._stage_signature_origin,
                                  destination=route.destination)
        log.info(f"[Express] {self.request_obj.model} | 非流式响应完成")
        return result


async def execute_gemini_call(
    current_client: Any,
    model_to_call: str,
    prompt_func: Callable[[List[OpenAIMessage]], List[types.Content]],
    gen_config_dict: Dict[str, Any],
    request_obj: OpenAIRequest,
    is_auto_attempt: bool = False,
    fastapi_request: Optional[Any] = None,
    prefill_text: str = "",
    fallback_model: Optional[str] = None,
    fallback_client_factory: Optional[Callable[[], Any]] = None,
    retry_target_factory: Optional[Callable] = None,
    text_transport: Optional[TextTransport] = None,
    credential_describer: Optional[Callable[[], str]] = None,
    bind_signature_replay: bool = False,
    *,
    pin_route_identity: Optional[Callable[[], object]] = None,
    backup_locations: tuple[str, ...] = (),
) -> Response:
    """Prepare the prompt once, then delegate delivery to a request-local context."""
    replay = SDKSignatureReplay() if bind_signature_replay else None

    def prepare_prompt(messages: list[OpenAIMessage]) -> list[types.Content]:
        if replay is None:
            return prompt_func(messages)
        contents = prompt_func(messages, signature_replay=replay)
        replay.bind(contents)
        return contents

    try:
        actual_prompt_for_call = await run_media_task(
            prepare_prompt, request_obj.messages, heavy=prompt_needs_media_pool(request_obj.messages),
        )
    except SchemaValidationError as exc:
        return JSONResponse(status_code=400, content=create_openai_error_response(400, str(exc), "invalid_request_error"))
    log.info(
        f"🚀 [上游请求] 正在调用 Agent Platform Express Mode 模型 {model_to_call}，客户端请求模型名为 {request_obj.model}。"
    )
    generation = SDKGeneration(
        current_client=current_client,
        model_to_call=model_to_call,
        gen_config_dict=gen_config_dict,
        request_obj=request_obj,
        actual_prompt_for_call=actual_prompt_for_call,
        is_auto_attempt=is_auto_attempt,
        fastapi_request=fastapi_request,
        prefill_text=prefill_text,
        fallback_model=fallback_model,
        fallback_client_factory=fallback_client_factory,
        retry_target_factory=retry_target_factory,
        text_transport=text_transport,
        credential_describer=credential_describer,
        signature_replay=replay,
        pin_route_identity=pin_route_identity,
        backup_locations=backup_locations,
    )
    return await generation.response()
