"""Anthropic Claude Messages API 兼容路由（/v1/messages 双端点）。

为什么需要它：Claude 生态（Claude Code、Anthropic SDK、Claude Code Router、
Cherry Studio 等说 Claude 协议的客户端）说的是另一套协议：

    POST /v1/messages                （主端点，stream:true 走 SSE）
    POST /v1/messages/count_tokens   （上下文 token 估算）
    GET  /api/hello                  （Claude Code 网关启动探测）

本模块把 Anthropic 请求翻译成内部 OpenAIRequest，**完全复用**
/v1/chat/completions 的上游管线（Express Key / Cookie 双通道调度、重试、
抗截断、预填充兼容、思考档位、安全设置等），再把响应翻译回 Anthropic
格式；协议转换细节见 claude_protocol.py。

实现要点：
- 认证兼容 Anthropic 标准写法 x-api-key，同时接受 Authorization: Bearer、
  x-goog-api-key 与 ?key=（值必须等于本服务 API_KEY，常量时间比较）；
  401/400 等错误一律返回 Anthropic 错误形状 {"type":"error","error":{...}}；
- anthropic-version / anthropic-beta 头不校验（放行即可）；
- 方法约束对齐 vertex-master：/v1/messages 与 count_tokens 仅接受 POST、
  /api/hello 仅接受 GET/HEAD，其余方法一律 405 + Anthropic 错误形状
  （FastAPI 路由层的默认 405 是 {"detail":...} 形状，Claude 客户端无法解析）；
- 流式：进入即发 message_start（客户端先拿到头），上游心跳注释帧转换为
  event: ping，上游错误帧转换为 event: error；另有 10s 空闲保活——长思考
  场景 Gemini 可能 10-30s 不发内容，静默超 10s 自动补 event: ping，防止
  Claude Code SDK 误判超时断连（对齐 vertex-master 的 10s ping ticker）；
  中途错误不改变 HTTP 状态码（SSE 头已提交，对齐 Anthropic 官方流式行为）；
- 已知 Retry-After：快速失败返回合法 HTTP 头；已提交的流在 error 前发限长的只读 SSE 注释，
  不改 Anthropic JSON 结构、不触发自动重连；
- 非流式与流式的快速失败（0.05s 窗口内）：保留真实 HTTP 状态码 + Anthropic
  错误体（invalid_request_error / not_found_error / rate_limit_error 等）；
- 续传缓冲（resumable）为 OpenAI SSE 专属语义，Claude 路径直连上游，
  X-Resumable 头不生效。
"""

import asyncio
import json
import threading
import time
from typing import Any, AsyncIterator, Optional

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from google.genai import types
from starlette.background import BackgroundTask
from starlette.requests import ClientDisconnect

from admission import GenerationCapacityError, ManagedStreamingResponse
from signature_origin import DeliveredOrigin, bind_signature_origins
from claude_signature_projection import OmittedClaudeProjection, bind_omitted_claude_projection
from auth import get_claude_auth
from claude_protocol import (
    ClaudeRequestError,
    ClaudeStreamState,
    PING_EVENT,
    anthropic_error_type,
    anthropic_omit_thinking,
    anthropic_to_openai_request,
    estimate_request_tokens,
    error_event,
    new_message_id,
    openai_completion_to_anthropic,
    resolve_claude_model,
)
from catalog_availability import CatalogAvailability
from protocol_errors import ClaudeAPIError as ClaudeAPIError, claude_error  # noqa: F401  # 测试 seam：ClaudeAPIError
from express_endpoint import resolve_express_model_path
from generation_config import function_tools, system_instruction
from logger import log, stats
from json_encoding import LargeJSONResponse
from media_tasks import prompt_needs_media_pool, run_media_task
from meow_wrapper import should_apply_meow_wrap, wrap_meow_request
from message_processing import create_gemini_prompt
from proxy_failover import ProxyChain, ProxyResolveError
from proxy_resolver import ProxyUsage, current_proxy_usage
from replay_event import ReplayEvent
from client_pool import get_pooled_express_client
from request_tracking import configure as track_configure
from request_tracking import current_trace
from response_validation import IncompleteResponseError
from request_connection import ClientConnection
from stream_cleanup import await_owned_close, stream_response_closer
from channel_dispatch import call_upstream
from runtime_state import app_state
from streaming import ByteBoundedQueue, SSE_NO_BUFFER_HEADERS, sse_frames
import translated_catalog
import model_capabilities as mc
from tool_policy import validate_parallel_tool_calls
from request_validation import validate_model_response_format
from schema_validation import SchemaValidationError, preflight_schema_contracts
from retry_policy import advisory_headers, bounded_sse_advisory, response_retry_after
from upstream_errors import extract_upstream_error
from upstreams.express_sdk import normalize_model_name

router = APIRouter()

# 空闲 ping 周期（秒）：模块级常量便于单测注入缩短周期。
# Claude Code SDK 要求流式连接静默不超过 ~15s，否则误判超时断连；
# 长思考场景 Gemini 可能 10-30s 不发任何内容，静默超时即补 event: ping
# （对齐 vertex-master 的 10s ping ticker，取「空闲才补」语义）。
IDLE_PING_SECONDS = 10.0


async def _parse_json_body(fastapi_request: Request, *, cache_decoded: bool = True) -> dict:
    """手动解析 JSON 体：让 400 错误保持 Anthropic 形状（而非 FastAPI 422）。"""
    try:
        # Same decoder as Request.json(), without caching the decoded tree
        # when Messages will discard parts of it during translation.
        body = (await fastapi_request.json() if cache_decoded
                else json.loads(await fastapi_request.body()))
    except (ValueError, RecursionError):
        raise ClaudeRequestError("invalid JSON request body") from None
    if not isinstance(body, dict):
        raise ClaudeRequestError("request body must be a JSON object")
    return body


def _express_key_manager(request: Request):
    app = getattr(request, "app", None)
    state = getattr(app, "state", None)
    return getattr(state, "express_key_manager", None)


async def _resolve_request_model(model: str, request: Request) -> tuple[str, str]:
    if not model.strip().lower().startswith("claude"):
        return resolve_claude_model(model)
    available = await translated_catalog.available_models()
    manager = _express_key_manager(request)
    if manager is None:
        return resolve_claude_model(model, available)
    reachable = translated_catalog.reachable_alias_candidates(available, CatalogAvailability.read(app_state, manager))
    # Explicit legacy alias requests retain the old path when no configured
    # target is known to be reachable. Do not advertise an unverified target.
    return resolve_claude_model(model, reachable or available)


def _openai_error_message(payload: Optional[dict], fallback: str) -> str:
    error = payload.get("error") if isinstance(payload, dict) else None
    if isinstance(error, dict) and isinstance(error.get("message"), str) and error["message"]:
        return error["message"]
    return fallback


def _json_response_payload(response) -> Optional[dict]:
    try:
        return json.loads(response.body)
    except (AttributeError, TypeError, ValueError, UnicodeError, RecursionError):
        return None


async def _claude_frames(queue: ByteBoundedQueue, producer: asyncio.Task, ready: asyncio.Event):
    """Drain real frames before observing EOF/failure; None denotes an idle ping."""
    while True:
        if not queue.empty():
            yield await queue.get()
        elif producer.done():
            if producer.cancelled():
                # This is the upstream task, not the connected client's task.
                raise IncompleteResponseError("上游 OpenAI 流读取被取消，回复可能不完整。")
            producer.result()  # propagate ordinary upstream errors after buffered frames
            return
        else:
            # Single consumer: nothing can enqueue/finish between these checks
            # and clear() without an await. Completion never needs a queue slot.
            ready.clear()
            try:
                async with asyncio.timeout(IDLE_PING_SECONDS):
                    await ready.wait()
            except TimeoutError:
                if queue.empty() and not producer.done():
                    yield None


def _translate_openai_sse_frame(state: ClaudeStreamState, item: Optional[bytes]):
    """Decode one input locally; retain only output frames or state genuinely needed later."""
    if item is None:
        return None, [PING_EVENT], None
    # Extra leading empty lines do not dispatch an event.
    text = item.decode("utf-8", errors="replace").lstrip("\r\n")
    event = ReplayEvent(text)
    if not event.has_data:
        return None, [PING_EVENT] if text.startswith(":") else [], None
    data = event.data().strip(" \t\r\n")
    if not data:
        return None, [], None
    if data == "[DONE]":
        return "done", [], None
    try:
        payload = json.loads(data)
    except (ValueError, TypeError):
        raise IncompleteResponseError("上游 OpenAI 流包含无效 JSON 事件。") from None
    if not isinstance(payload, dict):
        raise IncompleteResponseError("上游 OpenAI 流事件必须是 JSON 对象。")
    if error := payload.get("error"):
        original_code = error.get("code") if isinstance(error, dict) else None
        try:
            code = int(original_code)
        except (ValueError, TypeError, OverflowError):
            code = 502
        message = _openai_error_message(payload, "上游流式响应出错。")
        hint = bounded_sse_advisory(error.get("retry_after")) if isinstance(error, dict) else None
        # A committed stream can only carry the optional wait as a bounded comment.
        frames = [f": retry-after {hint}\n\n"] if hint is not None else []
        frames.append(error_event(anthropic_error_type(code), message))
        # The wire can safely keep its fallback error type, but the trace must
        # not claim a status that wasn't present as a valid integer.
        status = original_code if type(original_code) is int and 400 <= original_code <= 599 else None
        return "error", frames, status
    if not payload.get("choices") and isinstance(payload.get("usage"), dict):
        state.feed_usage(payload["usage"])
        return None, [], None
    return None, state.feed_openai_chunk(payload), None


def _note_claude_stream_error(connection: Optional[ClientConnection], status: int) -> None:
    if (connection is not None and not connection.closed and connection.delivery_possible
            and (trace := current_trace.get())):
        with trace._lock:
            if trace.data["outcome"] != "error" or trace.data.get("error_code") != status:
                trace.note_error("上游流式请求失败。", status)


async def _publish_delivered_signature(proof, connection):
    if connection is not None and not connection.delivery_possible:
        proof.discard()
    else:
        await proof.publish()


def _claude_stream_response(response: StreamingResponse, display_model: str, *,
                           omit_thinking: bool,
                           started_at: Optional[float] = None,
                           state: Optional[ClaudeStreamState] = None,
                           connection: Optional[ClientConnection] = None) -> ManagedStreamingResponse:
    """把上游 OpenAI SSE 流翻译成 Anthropic 事件流（claude_messages 的流式段）。

    生命周期与保活策略见 _ClaudeStreamLifecycle；本函数只负责装配。
    """
    if state is None:
        state = ClaudeStreamState(display_model, omit_thinking=omit_thinking)
    translated = _ClaudeStreamLifecycle(
        response, display_model, state=state, started_at=started_at, connection=connection
    ).translated_response()
    translated.client_connection = connection
    return translated


class _ClaudeStreamLifecycle:
    """Claude 流式翻译的生命周期（拆自 _claude_stream_response）。

    职责与保活策略（详见模块 docstring 与 IDLE_PING_SECONDS 注释）：
    - message_start 先行（不等上游首字节）；
    - 10s 空闲补 ping、上游心跳注释帧转 ping；
    - 有界帧队列背压防慢客户端堆内存；生产者/消费者生命周期与上游
      关闭均在 finally 中收尾，客户端断开不泄漏任务与连接。
    """

    def __init__(self, response: StreamingResponse, display_model: str, *, state: ClaudeStreamState,
                 started_at: Optional[float], connection: Optional[ClientConnection]) -> None:
        self.response = response
        self.display_model = display_model
        self.state = state
        self.started_at = started_at
        self.connection = connection
        self.upstream_iterator = response.body_iterator
        self.proof = state.projection if state.projection is not None else state.delivered_origin
        self.serialized = self.wire_done = False
        self.closing: Optional[asyncio.Future] = None
        # Text retains the existing 128-frame read-ahead, while image slices have
        # a 2 MiB byte budget (128 x 256 KiB would otherwise retain 32 MiB).
        # Cancelling the producer also interrupts a blocked byte-budget wait.
        self.frame_queue = ByteBoundedQueue(maxsize=128, max_bytes=2 * 1024 * 1024)
        self.ready = asyncio.Event()

    async def _bytes_source(self) -> AsyncIterator[bytes]:
        async for chunk in self.upstream_iterator:
            try:
                yield chunk.encode("utf-8") if isinstance(chunk, str) else chunk
            finally:
                del chunk  # the framing reader may wait indefinitely for the next chunk

    async def _produce_frames(self) -> None:
        async for frame in sse_frames(self._bytes_source()):
            await self.frame_queue.put(frame)
            self.ready.set()

    async def event_stream(self) -> AsyncIterator[str]:
        failed = False
        producer = asyncio.create_task(self._produce_frames())
        producer.add_done_callback(lambda _: self.ready.set())
        try:
            # message_start 先行：不等上游首字节，客户端连接立刻建立
            yield self.state.message_start_event()
            async for item in _claude_frames(self.frame_queue, producer, self.ready):
                terminal, frames, status = _translate_openai_sse_frame(self.state, item)
                del item
                # The list contains only this translated chunk; retire each
                # rendered event once offered to the consumer.
                frames.reverse()
                while frames:
                    # The optional advisory precedes the typed error. Do not
                    # classify a buffered error if the peer stops at the hint.
                    if status is not None and len(frames) == 1:
                        _note_claude_stream_error(self.connection, status)
                    yield frames.pop()
                if terminal:
                    failed = terminal == "error"
                    self.wire_done = terminal == "done"
                    break
            if not failed:
                if not self.state.finish:
                    raise IncompleteResponseError("上游 OpenAI 流缺少结束原因，回复可能不完整。")
                for event in self.state.finish_events():
                    yield event
                self.serialized = True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            code, message = extract_upstream_error(exc)
            stats.add_error()
            log.error(f"[Claude] 模型 {self.display_model} 流式转发失败 | HTTP {code} | {message[:200]}")
            yield error_event(anthropic_error_type(code), message[:1024])
        finally:
            if self.proof is not None and not (self.serialized and self.wire_done):
                self.proof.discard()
            # This is a translation milestone, not proof of successful ASGI
            # delivery. Keep the existing iterator-level log and token usage.
            if self.serialized:
                self._log_completion()
            # Drain the producer in a separate owned task. Its expected
            # cancellation must not consume an independent server cancellation.
            await await_owned_close(self.stop_producer(producer))

    def _log_completion(self) -> None:
        elapsed = time.monotonic() - self.started_at if self.started_at is not None else 0.0
        usage = self.state.usage or {}
        tokens = ""
        if usage.get("input_tokens") or usage.get("output_tokens"):
            tokens = f" | 输入 {usage.get('input_tokens', 0)} / 输出 {usage.get('output_tokens', 0)} tokens"
        log.info(f"[Claude] 模型 {self.display_model} | 流式翻译完成 | 耗时 {elapsed:.1f}s{tokens}")

    async def after_send(self) -> None:
        # The iterator can end before the final ASGI body is sent. A silent
        # disconnect during that write also makes an otherwise complete reply
        # ineligible, even when the server's send() did not raise.
        if self.serialized and self.wire_done and self.proof is not None:
            await _publish_delivered_signature(self.proof, self.connection)

    async def stop_producer(self, producer: "asyncio.Task[None]") -> None:
        producer.cancel()
        try:
            await producer
        except (asyncio.CancelledError, Exception):
            pass
        await self.cleanup()

    async def cleanup(self) -> None:
        close = stream_response_closer(self.response, self.upstream_iterator)
        if close is not None:
            if self.closing is None:
                self.closing = asyncio.ensure_future(close())
            try:
                await await_owned_close(self.closing)
            except Exception:
                pass

    async def close_public_response(self) -> None:
        if self.proof is not None:
            self.proof.discard()
        await self.cleanup()

    def translated_response(self) -> ManagedStreamingResponse:
        return ManagedStreamingResponse(
            self.event_stream(),
            media_type="text/event-stream",
            headers=SSE_NO_BUFFER_HEADERS,
            cleanup=self.close_public_response,
            background=BackgroundTask(self.after_send) if self.proof is not None else None,
        )


def _bind_claude_signature_delivery(request_obj: Any, body: dict, api_key: str) -> tuple:
    """把签名来源绑定到本次请求，并决定公开响应是否省略思考（claude_messages 拆分）。

    返回 (omit_thinking, projection, delivered_origin)：显式省略时走
    OmittedClaudeProjection；否则在有签名前缀时登记 DeliveredOrigin，
    供非流式/流式交付确认使用。
    """
    # Explicit opt-outs suppress public thinking even if the provider returns it.
    # The actual provider usage remains unchanged.
    bind_signature_origins(request_obj, api_key)
    disabled = request_obj._claude_disable_thinking
    omit_thinking = disabled or anthropic_omit_thinking(body)
    projection = None
    delivered_origin = None
    if omit_thinking:
        projection = OmittedClaudeProjection(
            request_obj._signature_output_prefix, body.get("metadata"), disabled=disabled)
        request_obj._signature_output_destination = projection.set_destination
        # The OpenAI wire projection contains reasoning the public Claude
        # response has explicitly omitted. Never register it as delivered.
        request_obj._signature_output_prefix = None
        bind_omitted_claude_projection(request_obj, body.get("metadata"), disabled=disabled)
    elif request_obj._signature_output_prefix:
        # Unlike the internal Chat delivery, this translator can still refuse
        # or abandon a reply before a real public Messages result exists.
        delivered_origin = DeliveredOrigin()
        request_obj._stage_signature_origin = delivered_origin.stage
    return omit_thinking, projection, delivered_origin


def _claude_upstream_failure(exc: Exception, display_model: str) -> Response:
    """上游调用异常 → Anthropic 形状错误体（保留 advisory 头）。"""
    code, message = extract_upstream_error(exc)
    log.error(f"[Claude] 模型 {display_model} 调用失败 | HTTP {code} | {message[:200]}")
    failure = claude_error(code, anthropic_error_type(code), message[:1024])
    failure.headers.update(advisory_headers(exc))
    return failure


def _claude_json_response(response, payload, display_model: str, request_started: float, *,
                          omit_thinking: bool, projection, delivered_origin, connection) -> Response:
    """非流式成功响应：OpenAI JSON → Anthropic 消息体，并安排签名交付确认（claude_messages 拆分）。"""
    # The parsed content owns the image now. Release the intermediate
    # OpenAI JSON body before encoding its Anthropic representation.
    body_size = len(getattr(response, "body", b""))
    response = None
    try:
        anthropic_payload = openai_completion_to_anthropic(
            payload, display_model, new_message_id(), omit_thinking=omit_thinking)
    except IncompleteResponseError as exc:
        return claude_error(502, "api_error", str(exc))
    # 与 OpenAI 通道的完成日志同构：显示模型 | 耗时 | tokens
    usage = (anthropic_payload.get("usage") or {}) if isinstance(anthropic_payload, dict) else {}
    tokens = ""
    if usage.get("input_tokens") or usage.get("output_tokens"):
        tokens = f" | 输入 {usage.get('input_tokens', 0)} / 输出 {usage.get('output_tokens', 0)} tokens"
    log.info(f"[Claude] 模型 {display_model} | 非流式响应完成 | "
          f"耗时 {time.monotonic() - request_started:.1f}s{tokens}")
    response_class = LargeJSONResponse if body_size > 1024 * 1024 else JSONResponse
    background = None
    if projection is not None:
        projection.prepare_json(payload, anthropic_payload)
    elif delivered_origin is not None:
        delivered_origin.confirm_batch(payload["choices"][0]["finish_reason"],
                                      sum(block["type"] == "tool_use" for block in anthropic_payload["content"]))
    proof = projection if projection is not None else delivered_origin
    if proof is not None and proof.ready:
        background = BackgroundTask(_publish_delivered_signature, proof, connection)
    return response_class(content=anthropic_payload, background=background)


# ============================================================
# 主端点：POST /v1/messages
# ============================================================

@router.post("/v1/messages")
async def claude_messages(fastapi_request: Request, api_key: str = Depends(get_claude_auth)):
    """Anthropic Messages 端点：Anthropic 请求 → 内部管线 → Anthropic 响应。

    并发闸（limit_generation）内置于 call_upstream，不在此重复装饰，
    避免同一请求占用两份并发配额。
    上游错误（404 模型不可用 / 403 权限 / 429 拥堵等）如实透传状态码，
    仅把错误体改写为 Anthropic 形状；流式已开始后错误以 SSE error 事件表达。
    """
    try:
        body = await _parse_json_body(fastapi_request, cache_decoded=False)
    except ClaudeRequestError as exc:
        return claude_error(400, exc.err_type, str(exc))

    raw_model = body.get("model")
    if not isinstance(raw_model, str) or not raw_model.strip():
        return claude_error(400, "invalid_request_error", "model is required")
    if "max_tokens" not in body:
        return claude_error(400, "invalid_request_error", "max_tokens is required")

    display_model, internal_model = await _resolve_request_model(raw_model, fastapi_request)
    try:
        request_obj = anthropic_to_openai_request(body, internal_model)
        validate_model_response_format(request_obj, label="output_config.format")
        validate_parallel_tool_calls(request_obj, serial_setting="tool_choice.disable_parallel_tool_use=true")
        preflight_schema_contracts(request_obj)
    except ClaudeRequestError as exc:
        return claude_error(exc.status, exc.err_type, str(exc))
    except SchemaValidationError as exc:
        return claude_error(400, "invalid_request_error", str(exc))

    omit_thinking, projection, delivered_origin = _bind_claude_signature_delivery(request_obj, body, api_key)
    # Translation and signature binding have finished reading the original
    # tree. Keep discarded history (e.g. old thinking text) out of provider I/O.
    del body
    request_started = time.monotonic()
    stream_state = None
    if request_obj.stream:
        stream_state = ClaudeStreamState(display_model, omit_thinking=omit_thinking, projection=projection,
                                        delivered_origin=delivered_origin)
        request_obj._select_buffered_order = stream_state.select_buffered_order
    connection = ClientConnection.for_request(fastapi_request)

    track_configure(model=display_model, protocol="claude",
                    stream=bool(request_obj.stream), channel=app_state.configured_channel_label())
    log.info(f"[Claude] 模型 {display_model} → {internal_model} | "
          f"{'流式' if request_obj.stream else '非流式'} | max_tokens={request_obj.max_tokens}")

    try:
        response = await call_upstream(request_obj, fastapi_request)
    except GenerationCapacityError:
        return claude_error(529, "overloaded_error", "服务并发已达上限，请稍后重试。")
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        return _claude_upstream_failure(exc, display_model)

    if not isinstance(response, StreamingResponse):
        # 非流式 / 流式快速失败：真实 HTTP 状态码 + Anthropic 错误体
        status = getattr(response, "status_code", 200) or 200
        payload = _json_response_payload(response)
        if status >= 400 or (isinstance(payload, dict) and payload.get("error")):
            message = _openai_error_message(payload, f"上游请求失败（HTTP {status}）。")
            err_status = status if status >= 400 else 502
            failure = claude_error(err_status, anthropic_error_type(err_status), message)
            hint = response_retry_after(response)
            if hint is not None:
                failure.headers["retry-after"] = hint
            return failure
        return _claude_json_response(
            response, payload, display_model, request_started,
            omit_thinking=omit_thinking, projection=projection, delivered_origin=delivered_origin,
            connection=connection,
        )

    # ---- 流式：OpenAI SSE 帧 → Anthropic SSE 事件 ----
    # The adapter, rather than its upstream iterator, owns the actual ASGI send.
    return _claude_stream_response(response, display_model, omit_thinking=omit_thinking, started_at=request_started,
                                   state=stream_state, connection=connection)


# ============================================================
# 方法约束：非 POST 访问 /v1/messages 系列端点 → 405 Anthropic 形状
# ============================================================

@router.api_route("/v1/messages/count_tokens", methods=["GET", "PUT", "DELETE", "PATCH", "OPTIONS"])
@router.api_route("/v1/messages", methods=["GET", "PUT", "DELETE", "PATCH", "OPTIONS"])
async def claude_messages_method_guard(fastapi_request: Request):
    """对齐 vertex-master 的方法检查：非 POST 一律 405 invalid_request_error。

    不挂鉴权依赖：405 语义与凭据无关（官方 API 同样未授权也回 405），
    且避免在方法错误的请求上多吐一条鉴权日志。
    """
    return claude_error(405, "invalid_request_error", "method not allowed: use POST")


# ============================================================
# count_tokens：POST /v1/messages/count_tokens
# ============================================================

COUNT_TOKENS_TIMEOUT_SECONDS = 15.0
_count_tokens_slots = threading.BoundedSemaphore(4)


async def _express_exact_input_tokens(request_obj, fastapi_request: Request,
                                      raw_internal_model: str) -> Optional[int]:
    # Auxiliary requests have their own small, fail-fast budget. Saturation and
    # timeouts fall back to estimation; cancellation always propagates.
    if not _count_tokens_slots.acquire(blocking=False):
        return None
    usage = ProxyUsage()
    token = current_proxy_usage.set(usage)
    try:
        async with asyncio.timeout(COUNT_TOKENS_TIMEOUT_SECONDS):
            return await _count_exact_input_tokens(request_obj, fastapi_request, raw_internal_model)
    except TimeoutError:
        return None
    finally:
        current_proxy_usage.reset(token)
        usage.close()
        _count_tokens_slots.release()


async def _count_exact_input_tokens(request_obj, fastapi_request: Request,
                                    raw_internal_model: str) -> Optional[int]:
    """Express 通道模型侧精确计数（vertex-master CountTokensExact 的对应物）。

    计数口径：协议转换后的客户端请求本身（消息 contents + system_instruction
    + tools），不含控制台注入的 system / 预填充——count_tokens 语义是
    “客户端请求占多少 token”，注入部分是代理自身的常量开销，不由客户端
    上下文管理买单（与 vertex-master 把 prompt policy 注入计入计数的口径
    略有差异，但与 Anthropic 官方 count_tokens = 请求原文口径一致）。
    contents 由 create_gemini_prompt 生成：与真实生成请求同一转换器，
    Gemini 3.x 的思考签名哨兵也会被计入（生成时确实存在）。

    任一环节失败（无 Key / 代理解析失败 / 上游错误 / contents 为空）返回
    None，由调用方回退启发式估算：与 vertex-master「错误透传」不同，
    本服务双通道架构下计数通道≠生成通道，计数失败不代表请求无效，
    count_tokens 是辅助端点，可用性优先（Claude Code 上下文管理依赖它）。
    """
    manager = _express_key_manager(fastapi_request)
    get_record = getattr(manager, "get_express_record", None)
    if not callable(get_record):
        return None
    try:
        record = get_record()
    except Exception:
        return None
    if not isinstance(record, dict) or not record.get("key"):
        return None

    base_model, _, model_error = normalize_model_name(raw_internal_model)
    if model_error or not base_model:
        return None
    settings = app_state.get_model_settings(base_model)
    profile = mc.get_profile(base_model)
    if should_apply_meow_wrap(
        request_obj,
        settings,
        is_image=bool(profile.get("is_image")),
        is_search=False,
    ):
        request_obj, _ = wrap_meow_request(request_obj, base_model, settings)
    try:
        # 放线程池：create_gemini_prompt 内含远程图片下载（同步 httpx +
        # DNS + 最多 3 跳重定向 + 代理链重试，单次超时 10s）与 PIL 全图
        # 压缩——Express 主路径（express_pipeline）与 Cookie 路径（cookie_request）
        # 都已线程化，唯独此处曾在事件循环上直跑：多模态 count_tokens 可把
        # 整个服务冻结 10~40s，所有并发流的心跳集体停摆（2026-10 修复）。
        contents = await run_media_task(
            create_gemini_prompt, request_obj.messages, base_model, heavy=prompt_needs_media_pool(request_obj.messages)
        )
    except Exception:
        return None
    if not contents:
        return None

    try:
        model_path = resolve_express_model_path(
            base_model, settings, key_project_id=str(record.get("project_id") or ""))
        chain = ProxyChain(record).bind_to_generation()
        config = types.CountTokensConfig(
            system_instruction=system_instruction(request_obj) or None,
            tools=function_tools(request_obj) or None,
        )

        async def call_count(raw, _resolved):
            client = get_pooled_express_client(record["key"], raw)
            return await client.aio.models.count_tokens(model=model_path, contents=contents, config=config)

        response = await chain.run(call_count)
        total = getattr(response, "total_tokens", None)
        if isinstance(total, bool) or not isinstance(total, int) or total < 0:
            return None
        return total
    except ProxyResolveError:
        return None
    except Exception as exc:
        log.warn(f"[Claude] count_tokens 精确计数失败：{type(exc).__name__}: {exc}")
        return None


@router.post("/v1/messages/count_tokens")
async def claude_count_tokens(fastapi_request: Request, api_key: str = Depends(get_claude_auth)):
    """统计请求输入 token 数（Claude Code 上下文管理依赖此端点）。

    两级口径：
    1. Express 通道有可用 Key → 调 Vertex countTokens 拿模型侧精确计数
       （消息 contents + system_instruction + tools 全部计入，同真实生成
       请求的分词器；比 vertex-master 只计 contents 多算了 tools，对齐
       Anthropic 官方 count_tokens 含工具声明的口径）；
    2. 纯 Cookie 通道 / 精确计数任一环节失败 → 启发式估算：
       system / 消息文本 / tool_use 入参 / tool_result / 工具声明全部计入，
       CJK ≈ 1 token/字、其余 ≈ 4 字符/token；量级正确，非逐 token 精确。
    """
    try:
        body = await _parse_json_body(fastapi_request)
    except ClaudeRequestError as exc:
        return claude_error(400, exc.err_type, str(exc))

    raw_model = body.get("model")
    if not isinstance(raw_model, str) or not raw_model.strip():
        return claude_error(400, "invalid_request_error", "model is required")

    async def count():
        display_model, internal_model = await _resolve_request_model(raw_model, fastapi_request)
        request_obj = anthropic_to_openai_request(body, internal_model, require_max_tokens=False)
        exact = await _express_exact_input_tokens(request_obj, fastapi_request, internal_model)
        return display_model, internal_model, exact

    # The connection middleware owns receive. Join any cancelled SDK call
    # (and its semaphore) before returning; a lost caller needs no estimate.
    connection = ClientConnection.for_request(fastapi_request)
    try:
        display_model, internal_model, exact = await (connection.while_connected(count) if connection else count())
    except ClientDisconnect:
        return claude_error(499, "api_error", "客户端已断开连接，计数已取消。")
    except ClaudeRequestError as exc:
        return claude_error(exc.status, exc.err_type, str(exc))
    if exact is not None:
        log.info(f"[Claude] count_tokens 模型 {display_model} → {internal_model}："
              f"精确 {exact} tokens（Express 分词器）")
        result = exact
    else:
        result = estimate_request_tokens(body)
        base_model, _, model_error = normalize_model_name(internal_model)
        if not model_error and base_model:
            settings = app_state.get_model_settings(base_model)
            profile = mc.get_profile(base_model)
            probe_req = anthropic_to_openai_request(body, internal_model, require_max_tokens=False)
            if should_apply_meow_wrap(
                probe_req,
                settings,
                is_image=bool(profile.get("is_image")),
                is_search=False,
            ):
                wrapped_probe, _ = wrap_meow_request(probe_req, base_model, settings)
                extra_chars = sum(len(str(m.content or "")) for m in wrapped_probe.messages) - sum(
                    len(str(m.content or "")) for m in probe_req.messages
                )
                extra_tools = len(json.dumps(wrapped_probe.tools or [], ensure_ascii=False)) - len(
                    json.dumps(probe_req.tools or [], ensure_ascii=False)
                )
                if extra_chars + extra_tools > 0:
                    result += max(1, (extra_chars + extra_tools) // 2)
        log.info(f"[Claude] count_tokens 模型 {display_model} → {internal_model}：估算 ~{result} tokens")

    async def record_delivered_count():
        # Middleware owns totals and HTTP errors. Count a successful helper
        # response once, never as generated/billed usage or a discarded send.
        if connection is None or connection.delivery_possible:
            stats.add_success()

    return JSONResponse(content={"input_tokens": result}, background=BackgroundTask(record_delivered_count))


# ============================================================
# Claude Code 网关探测：GET /api/hello
# ============================================================

@router.api_route("/api/hello", methods=["GET", "HEAD"])
async def claude_hello(fastapi_request: Request):
    """Claude Code 启动时对自定义网关的可达性探测（不鉴权、不泄露信息）。"""
    response = JSONResponse(content={"status": "ok"})
    if fastapi_request.method == "HEAD":
        response.body = b""
    return response


@router.api_route("/api/hello", methods=["POST", "PUT", "DELETE", "PATCH", "OPTIONS"])
async def claude_hello_method_guard(fastapi_request: Request):
    """Claude Code 网关探测仅接受 GET/HEAD。"""
    return claude_error(405, "invalid_request_error", "method not allowed: use GET")
