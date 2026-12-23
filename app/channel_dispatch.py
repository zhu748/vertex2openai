"""跨通道上游调度与兜底引擎（2026-11 P2-7 自 routes/chat_api.py 下沉）。

Chat、Responses 和 Messages 共用生成准入和通道调度。各协议路由
负责校验公开请求、选择交付方式和生成公开响应。
"""
import asyncio
import json
import re
import time
from collections import deque
from contextlib import suppress
from types import AsyncGeneratorType
from typing import Optional

import httpx
from fastapi import Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from google.genai.errors import APIError as GenAIAPIError
from starlette.requests import ClientDisconnect

from admission import SETUP_FAST_WINDOW_SECONDS, ManagedStreamingResponse, limit_generation, run_with_image_limit
from channel_capabilities import CookieModelScopeError, cookie_feature_error, cookie_model_scope
from credential_manager import CookiePoolCoolingDown, credential_manager
from logger import log, StreamCounts, discard_current_stream_attempt, stats
from models import OpenAIRequest
from replay_event import ReplayEvent
from request_tracking import current_trace
from retry_policy import (advisory_headers, bounded_sse_advisory, exception_retry_after, note_retry_deadline,
                          response_requests_delay, response_retry_after, retry_after_seconds)
from request_connection import ClientConnection
from stream_cleanup import await_owned_close
from resumable import DONE_FRAME, DetachedRequest, ReplaySourceTerminal, request_timeout_seconds
from runtime_state import app_state
from streaming import (SSE_NO_BUFFER_HEADERS, StreamDeadlineExceeded, StreamReadDeadline, close_setup_task,
                       close_stream_response, keepalive_sse, reads_before_deadline, response_before_deadline)
from upstream_errors import create_openai_error_response, extract_upstream_error
from upstreams.cookie_proxy import CookieProxyUpstream
from upstreams.express_sdk import ExpressSDKUpstream

# 实例化多通道策略（原属 routes/chat_api.py；引擎与路由共用同一实例，
# 测试经任一模块名 patch 实例方法都指向这里）
express_upstream = ExpressSDKUpstream()
cookie_upstream = CookieProxyUpstream()

_DONE_FRAME_BYTES = DONE_FRAME.encode("ascii")
_STREAM_EOF = object()
_ERROR_FRAME_PREFIX = 'data: {"error":'
_ERROR_FRAME_PREFIX_BYTES = _ERROR_FRAME_PREFIX.encode("ascii")
_TERMINAL_FINALIZE_TIMEOUT_SECONDS = 0.25
_FALLBACK_PREFIX_MAX_BYTES = 2 * 1024 * 1024
_FALLBACK_PREFIX_MAX_FRAMES = 128
_EXPRESS_JSON_FAILURES = (GenAIAPIError, httpx.HTTPStatusError, httpx.NetworkError,
                          httpx.RemoteProtocolError, httpx.TimeoutException)

# ============================================================
# 跨通道兜底重试（对齐上游 bad-woman/vertex2openai 的 Key ↔ Cookie 互备）
#
# 主通道（Express 或 Cookie）在**尚未向客户端输出任何内容**前失败，
# 且错误属于可兜底类（429 拥堵 / 401 / 403 凭证问题 / 5xx 服务端错误）
# 时，自动切换到另一通道接力完成回复；已输出内容绝不切换（半截答案
# 不能重发，与通道内重试的安全线同口径）。控制台可经
# cross_channel_fallback 开关关闭。
# ============================================================


def fallback_eligible_code(code) -> bool:
    """可兜底状态码：429 拥堵、401/403 凭证与权限问题、5xx 服务端错误。

    400/404/422 等请求级错误换通道同样失败，不兜底，避免无谓二次调用。
    """
    if not isinstance(code, int):
        return False
    return code in (401, 403, 429) or 500 <= code <= 599


def _fallback_eligible_response(response, default_code: int) -> bool:
    return (fallback_eligible_code(getattr(response, "status_code", default_code))
            and not response_requests_delay(response))


def _standby_delay(value):
    hint = bounded_sse_advisory(value)
    return hint if retry_after_seconds(hint) else None


def _carry_standby_delay(primary, value):
    """Retain the primary status/body; the last provider can still advise a delay."""
    if (hint := _standby_delay(value)) is not None:
        primary.headers["Retry-After"] = hint


def _error_payload_from_response(response):
    try:
        payload = json.loads(response.body)
    except (ValueError, TypeError, AttributeError, RecursionError):
        return None
    return payload if isinstance(payload, dict) and payload.get("error") else None


def _carry_stream_setup_standby_delay(primary, value):
    hint = _standby_delay(value)
    # Zero or an elapsed HTTP date does not impose a wait.
    if hint is None or response_requests_delay(primary):
        return
    error = (_error_payload_from_response(primary) or {}).get("error")
    if not isinstance(error, dict) or not retry_after_seconds(error.get("retry_after")):
        primary.headers["Retry-After"] = hint


def _stream_error_with_standby_delay(frame, value):
    hint = _standby_delay(value)
    if hint is None:
        return frame
    binary = isinstance(frame, (bytes, bytearray))
    try:
        raw = frame.decode("utf-8") if binary else frame
        payload = json.loads(ReplayEvent(raw).data())
        error = payload.get("error") if isinstance(payload, dict) else None
        if not isinstance(error, dict) or retry_after_seconds(error.get("retry_after")):
            return frame
        # Only the staged error changes, never previously accepted or ordinary data.
        error["retry_after"] = hint
        updated = f"data: {json.dumps(payload)}\n\n"
    except (ValueError, RecursionError):
        return frame
    return updated.encode("ascii") if binary else updated


def structured_locks_express(request_obj: OpenAIRequest) -> bool:
    """Requests with unsupported Cookie features must stay on Express."""
    return bool(cookie_feature_error(
        request_obj, structured_output=app_state.get_setting("cookie_structured_output", False)))


def express_manager(fastapi_request: Request):
    """从请求对象安全取出 Express Key 管理器（兼容测试桩与 DetachedRequest）。"""
    # Starlette always provides request.state, but the manager is registered
    # on app.state. An empty request state must not hide the real Key pool.
    app = getattr(fastapi_request, "app", None)
    manager = getattr(getattr(app, "state", None), "express_key_manager", None)
    if manager is not None:
        return manager
    return getattr(getattr(fastapi_request, "state", None), "express_key_manager", None)


def other_channel(fastapi_request: Request, primary: str, request_obj: OpenAIRequest) -> Optional[str]:
    """跨通道兜底开启且另一通道有可用凭证时，返回备用通道名；否则 None。"""
    if not app_state.get_setting("cross_channel_fallback", False):
        return None
    if primary == "express":
        # 结构化输出锁定 Express：没有可用的 Cookie 备用
        if structured_locks_express(request_obj):
            return None
        scope = cookie_model_scope(request_obj.model)
        return "cookie" if credential_manager.has_cookie_record(scope=scope) else None
    if primary == "cookie":
        manager = express_manager(fastapi_request)
        if manager is None or manager.get_total_keys() == 0:
            return None
        return "express"
    return None


def _channel_label(channel: str) -> str:
    return "Express API Key" if channel == "express" else "Studio Cookie 直连"


async def _invoke_channel(request_obj: OpenAIRequest, fastapi_request: Request, channel: str):
    """按通道直接调用上游（兜底只一层，不再递归）。"""
    if channel == "cookie":
        return await cookie_upstream.chat_completions(request_obj, fastapi_request)
    return await express_upstream.chat_completions(request_obj, fastapi_request)


# 内容帧快筛（2026-11 O-7）：仅在值确为**非空**时命中——空串
# （"content": ""，Express 流式真实存在）不匹配（前瞻要求引号后有字符），
# 与解析后 has_payload 口径一致；JSON 转义会给内嵌同类子串加反斜杠，不误报。
_CONTENT_FRAME_RE = re.compile(
    r'"(?:content|reasoning_content)":\s*"(?=[^"])|"tool_calls":\s*\[\s*\{')


def sse_frame_kind(frame: str) -> tuple[str, Optional[int]]:
    """解析一帧 SSE：返回 (类型, 错误码)。

    类型 ∈ keepalive（注释帧/保活帧）/ done（[DONE]）/ error（含 advisory_error）/
    content（真实内容：正文、思考或工具调用增量）/ finish（仅含结束标记、
    无任何内容增量的空收尾帧）/ other（role 声明等）。

    分类顺序按热路径成本排布：在兜底的预提交阶段，内容帧用廉价子串
    预筛直通、零 JSON 解析；提交后不再分类。
    疑似错误/收尾/角色/用量帧再走完整反序列化。子串模式只在「值确为
    非空」时命中（空串/空列表不匹配），与解析后 has_payload 口径一致；
    JSON 转义会把内嵌的同类子串打上反斜杠，不会误报。bytes 帧归一化。
    """
    if isinstance(frame, (bytes, bytearray)):
        frame = frame.decode("utf-8", "replace")
    if (type(frame) is str and len(frame) >= 64 * 1024
            and frame.startswith("data: {") and frame.endswith("}\n\n")):
        # For this exact spelling, the legacy stripped payload is [6:-2].
        # Search the original range before copying a potentially large frame.
        end = len(frame) - 2
        if _CONTENT_FRAME_RE.search(frame, 6, end):
            return ("content", None)
        payload_text = frame[6:end]
    else:
        stripped = frame.strip()
        if not stripped.startswith("data:"):
            comments_only = all(not line or line.startswith(":") for line in stripped.splitlines())
            return ("keepalive" if comments_only else "other", None)
        payload_text = stripped[len("data:"):].strip()
        if payload_text == "[DONE]":
            return ("done", None)
        if _CONTENT_FRAME_RE.search(payload_text):
            return ("content", None)
    if '"error"' not in payload_text and '"choices"' not in payload_text:
        # 无错误负载也无 choices 结构（如纯 usage 帧）：不可能是
        # error/content/finish，直接归 other，省一次完整反序列化。
        return ("other", None)
    try:
        payload = json.loads(payload_text)
    except ValueError:
        return ("other", None)
    if not isinstance(payload, dict):
        return ("other", None)
    err = payload.get("error")
    if isinstance(err, dict):
        code = err.get("code")
        # Already-committed SDK streams carry the upstream Retry-After in the
        # error event. Do not replace that advisory with another generation.
        if retry_after_seconds(err.get("retry_after")):
            return ("advisory_error", code if isinstance(code, int) else None)
        return ("error", code if isinstance(code, int) else None)
    choices = payload.get("choices")
    if isinstance(choices, list) and choices and isinstance(choices[0], dict):
        choice = choices[0]
        delta = choice.get("delta") or {}
        has_payload = bool(
            delta.get("content") or delta.get("reasoning_content") or delta.get("tool_calls")
        )
        if has_payload:
            return ("content", None)
        if choice.get("finish_reason"):
            # 空内容 + 仅结束标记的帧不是真实输出：旧实现把它计入 content，
            # 会使跨通道兜底误判「已出内容」而放弃切换（错误帧晚于空收尾帧
            # 到达时被锁死）。独立分类，保持可兜底。
            return ("finish", None)
    return ("other", None)


async def try_channel_fallback(
    request_obj: OpenAIRequest,
    fastapi_request: Request,
    fallback_channel: str,
    primary_label: str,
    reason: str,
    deadline: float,
    *, record_failure=None,
):
    """启动备用通道调用；失败返回 None（由调用方回退主通道错误）。"""
    async def attempt():
        log.info(
            f"🔁 [跨通道兜底] 主通道[{primary_label}]{reason}，"
            f"自动切换至[{_channel_label(fallback_channel)}]接力完成回复。"
        )
        if (proof := request_obj._chat_origin_delivery) is not None:
            # The primary never committed visible output. Its staged origins
            # cannot ride on the standby response's terminal or HTTP send.
            proof.start_attempt()
        return await _invoke_channel(request_obj, fastapi_request, fallback_channel)

    try:
        return await response_before_deadline(attempt, deadline, clock=time.monotonic)
    except (asyncio.CancelledError, StreamDeadlineExceeded):
        raise
    except Exception as exc:
        if record_failure is not None:
            record_failure(exc)
        code, msg = extract_upstream_error(exc)
        # This is an attempt, not an additional request failure. The caller
        # will surface either a standby outcome or the original failure.
        log.error(f"❌ [跨通道兜底] 备用通道[{_channel_label(fallback_channel)}]启动失败："
                  f"HTTP {code} | {str(msg)[:200]}")
        return None


def _stream_closer(response):
    """A fallback wrapper and its body share one joinable primary close."""
    task = None

    async def close():
        nonlocal task
        if task is None:
            task = asyncio.create_task(close_stream_response(response))
        await await_owned_close(task)

    return close


async def stream_with_fallback_frames(
    primary_response: StreamingResponse,
    request_obj: OpenAIRequest,
    fastapi_request: Request,
    fallback_channel: str,
    primary_channel: str,
    deadline: float,
    *, close_primary=None,
):
    """Switch only before committing any generation-specific data to the caller."""
    primary_label = _channel_label(primary_channel)
    fallback_label = _channel_label(fallback_channel)
    committed = False
    prefix = deque()
    prefix_bytes = 0
    pending_error_frame: Optional[str] = None
    pending_error_code: Optional[int] = None
    close_primary = close_primary or _stream_closer(primary_response)
    try:
        async for frame in primary_response.body_iterator:
            if not committed:
                kind, code = sse_frame_kind(frame)
                if kind == "error" and fallback_eligible_code(code if code is not None else 502):
                    pending_error_frame = frame
                    pending_error_code = code if code is not None else 502
                    del frame
                    break  # close the losing attempt; never read or forward its trailers
                if kind in ("other", "finish"):
                    # Stage this response's role, usage and signatures until its winner is known.
                    remaining = _FALLBACK_PREFIX_MAX_BYTES - prefix_bytes
                    if len(prefix) < _FALLBACK_PREFIX_MAX_FRAMES and len(frame) <= remaining:
                        size = (len(frame.encode("utf-8"))
                                if isinstance(frame, str) and not frame.isascii() else len(frame))
                        if size <= remaining:
                            prefix.append(frame)
                            prefix_bytes += size
                            continue
                if kind != "keepalive":
                    # A full buffer commits instead of dropping previously staged data.
                    committed = True
                    while prefix:
                        yield prefix.popleft()
            try:
                yield frame
            finally:
                del frame  # next provider pull or physical close can remain pending
        else:
            # Preserve a metadata-only response when the producer ends normally.
            while prefix:
                yield prefix.popleft()
    finally:
        prefix.clear()
        await close_primary()

    if pending_error_frame is None:
        return

    # The primary error has not escaped this iterator. Keep its accounting
    # with the staged frame, never with the standby generation.
    primary_failure = discard_current_stream_attempt()
    standby_hint = None

    def record_failure(exc):
        nonlocal standby_hint
        standby_hint = exception_retry_after(exc)

    alt = await try_channel_fallback(
        request_obj, fastapi_request, fallback_channel, primary_label,
        f"流式失败（HTTP {pending_error_code}）且尚未输出内容", deadline,
        record_failure=record_failure)
    if isinstance(alt, StreamingResponse):
        # A selected stream never replays the primary error, even if it fails later.
        del pending_error_frame
        try:
            async for frame in alt.body_iterator:
                try:
                    yield frame
                finally:
                    del frame
        finally:
            # Managed transports can own more than their iterator (also when
            # cancelled before the first token). Hold this generation until both close.
            await await_owned_close(close_stream_response(alt))
        return
    # A standby that cannot start a stream keeps the primary error visible.
    if alt is not None:
        alt_code = getattr(alt, "status_code", 502)
        if alt_code >= 400:
            standby_hint = response_retry_after(alt)
        log.info(f"ℹ️ [跨通道兜底] 备用通道[{fallback_label}]未返回流式响应（HTTP {alt_code}），回放主通道错误。")
    if primary_failure is not None:
        primary_failure.add_error()  # restores the proposal on this pull
    yield _stream_error_with_standby_delay(pending_error_frame, standby_hint)
    yield DONE_FRAME


def _stream_fallback_candidate(result, fastapi_request, primary_channel, request_obj) -> bool:
    """快路径结果是否需要**尝试**跨通道兜底（决定同步返回还是移入生成器）。

    流式响应的兜底在流内懒触发（不阻塞）；无备用通道或不可兜底的错误
    保持同步路径（快验证错误保留 HTTP 状态码语义）。只有「可兜底的快
    错误」需要进入带心跳的生成器路径（2026-11 C-5）。
    """
    if isinstance(result, StreamingResponse):
        return False
    return (_fallback_eligible_response(result, 502)
            and other_channel(fastapi_request, primary_channel, request_obj) is not None)


async def _apply_stream_fallback(
    result,
    request_obj: OpenAIRequest,
    fastapi_request: Request,
    primary_channel: str,
    deadline: float,
):
    """流式请求的主通道响应 → 附加跨通道兜底语义；不可兜底时原样返回。"""
    fallback_channel = other_channel(fastapi_request, primary_channel, request_obj)
    if fallback_channel is None:
        return result
    if isinstance(result, StreamingResponse):
        headers = dict(result.headers)
        headers.pop("content-length", None)
        close_primary = _stream_closer(result)
        return ManagedStreamingResponse(
            stream_with_fallback_frames(
                result, request_obj, fastapi_request, fallback_channel, primary_channel,
                deadline, close_primary=close_primary),
            media_type="text/event-stream", headers=headers, background=result.background,
            cleanup=close_primary,  # covers a consumer that never even starts our generator
        )
    # 主通道 prepare 阶段快速失败（鉴权/配置错误）：先试备用通道再报错
    if not _fallback_eligible_response(result, 502):
        return result
    code = getattr(result, "status_code", 502)
    alt = await try_channel_fallback(
        request_obj, fastapi_request, fallback_channel, _channel_label(primary_channel),
        f"请求初始化失败（HTTP {code}）", deadline,
        record_failure=lambda exc: _carry_stream_setup_standby_delay(result, exception_retry_after(exc)))
    if alt is None:
        return result
    if isinstance(alt, StreamingResponse):
        return alt
    if getattr(alt, "status_code", 502) < 400:
        return alt
    log.info(f"ℹ️ [跨通道兜底] 备用通道也未能接手（HTTP {getattr(alt, 'status_code', 502)}），返回主通道错误。")
    _carry_stream_setup_standby_delay(result, response_retry_after(alt))
    return result


async def apply_json_fallback(
    result,
    request_obj: OpenAIRequest,
    fastapi_request: Request,
    primary_channel: str,
    deadline: float,
    *, fallback_channel: Optional[str] = None,
):
    """非流式请求：主通道返回可兜底错误时，用另一通道再试一次。"""
    if not _fallback_eligible_response(result, 200):
        return result
    code = getattr(result, "status_code", 200)
    fallback_channel = fallback_channel or other_channel(fastapi_request, primary_channel, request_obj)
    if fallback_channel is None:
        return result
    alt = await try_channel_fallback(
        request_obj, fastapi_request, fallback_channel, _channel_label(primary_channel),
        f"非流式失败（HTTP {code}）", deadline,
        record_failure=lambda exc: _carry_standby_delay(result, exception_retry_after(exc)))
    if alt is None:
        return result
    if getattr(alt, "status_code", 502) < 400:
        return alt
    log.info(f"ℹ️ [跨通道兜底] 备用通道非流式也失败（HTTP {getattr(alt, 'status_code', 502)}），返回主通道错误。")
    _carry_standby_delay(result, getattr(alt, "headers", {}).get("retry-after"))
    return result



class _AccountedStream:
    def __init__(self, source, counts: StreamCounts):
        self.source = source.__aiter__()
        self.counts = counts

    def __aiter__(self):
        return self

    def __anext__(self):
        return self.counts.pull(self.source)

    async def aclose(self):
        if close := getattr(self.source, "aclose", None):
            await close()


def _commit_pending_stream_error(frame, counts: StreamCounts, connection) -> bool:
    """A keepalive can arrive while the pending read is preparing an error."""
    kind, code = sse_frame_kind(frame)
    if kind == "keepalive":
        return False
    counts.commit_error()
    if (kind in ("error", "advisory_error") and type(code) is int and 400 <= code <= 599
            and connection is not None and not connection.closed and connection.delivery_possible
            and (trace := current_trace.get())):
        trace.note_error("上游流式请求失败。", code)
    return True


def _allows_terminal_proof(frame) -> bool:
    """Translated producers use a fixed error prefix. Avoid parsing large frames again."""
    if isinstance(frame, str):
        return not frame.startswith(_ERROR_FRAME_PREFIX)
    if isinstance(frame, bytes):
        return not frame.startswith(_ERROR_FRAME_PREFIX_BYTES)
    return False


async def _stop_stream_at_deadline(read_deadline, stream, managed):
    # The iterator is paused, but its one pending read can still own the
    # transport. Cancel it now and let response cleanup join it; only the SSE
    # error goes early.
    await read_deadline.stop_pending()
    timeout_close = asyncio.create_task(read_deadline.close_paused(stream))
    managed.join_cleanup_on_cancel = True
    if trace := current_trace.get():
        with trace._lock:
            trace.data["first_reply_deadline"] = None
    return timeout_close


async def _finalize_direct_terminal(stream, read_deadline) -> bool:
    # Complete the producer's normal bookkeeping before handing off [DONE]:
    # downstream adapters may stop reading there. The result is final, so do
    # not apply the generation deadline to this cleanup pull or forward a trailer.
    if read_deadline is not None:
        read_deadline.at = None
    with suppress(Exception):
        async with asyncio.timeout(_TERMINAL_FINALIZE_TIMEOUT_SECONDS) as timer:
            trailer = await anext(stream, _STREAM_EOF)
        return trailer is _STREAM_EOF and not timer.expired()
    return False


def _format_relay_error(exc: Exception, model: str) -> tuple[dict, bool]:
    code, message = extract_upstream_error(exc)
    total_timeout = code == 504 and isinstance(exc, StreamDeadlineExceeded)
    # 裸 TimeoutError 的 str() 是空串，客户端会收到不可排障的空
    # message 错误帧；对齐 resumable 路径的固定文案。
    if not message and isinstance(exc, TimeoutError):
        message = "本轮请求超过总执行期限。"
    log.error(f"[流式转发] {model} | HTTP {code} | {message[:200]}")
    error = create_openai_error_response(code, message[:1024], "upstream_error")
    if (hint := bounded_sse_advisory(exception_retry_after(exc))) is not None:
        error["error"]["retry_after"] = hint
    return error, total_timeout


def _relay_upstream_stream(response, request_obj, fastapi_request, deadline):
    """Preserve public SSE framing and the accepted producer terminal."""
    original = response.body_iterator
    close_original = getattr(response, "aclose", original.aclose)
    proof = request_obj._chat_origin_delivery
    timeout_close = None

    async def cleanup():
        try:
            if timeout_close is not None:
                await await_owned_close(timeout_close)
        finally:
            await close_original()

    async def relay():
        nonlocal timeout_close
        counts = StreamCounts()
        # Only direct Chat binds this relay as its ASGI sender. The app's
        # async generators finish their own teardown before exposing EOF or
        # errors; keep the legacy timeout for other iterators with arbitrary
        # standalone aclose() behavior.
        read_deadline = (StreamReadDeadline(deadline)
                         if managed.client_connection is not None and isinstance(original, AsyncGeneratorType)
                         else None)
        stream = keepalive_sse(_AccountedStream(original, counts), fastapi_request, read_deadline=read_deadline)
        error = terminal = None
        total_timeout = False
        saw_error = clean_terminal = False
        probe = None

        def accept_terminal(clean):
            if proof is not None and clean and not saw_error and counts.failure is None:
                proof.confirm_stream_terminal()
            counts.commit_terminal()

        async def verify_replay_terminal():
            # This pull only supplies extra proof/bookkeeping. A late/malformed
            # trailer is not an event and cannot replace the accepted wire terminal.
            wait_seconds = _TERMINAL_FINALIZE_TIMEOUT_SECONDS
            verify_by = time.monotonic() + wait_seconds
            done, _ = await asyncio.wait({probe}, timeout=wait_seconds)
            clean = False
            if done and time.monotonic() < verify_by and not probe.cancelled():
                with suppress(Exception):
                    clean = probe.result() is _STREAM_EOF
            accept_terminal(clean)

        async def close_after_probe():
            if not probe.done() and not probe.cancelling():
                probe.cancel()
            await asyncio.gather(probe, return_exceptions=True)
            await stream.aclose()

        try:
            async for frame in reads_before_deadline(stream, deadline, handoff=read_deadline):
                if read_deadline is not None and frame is read_deadline:
                    timeout_close = await _stop_stream_at_deadline(read_deadline, stream, managed)
                    raise StreamDeadlineExceeded()
                if (counts.failure is not None
                        and _commit_pending_stream_error(frame, counts, managed.client_connection)):
                    saw_error = True
                if proof is not None and not saw_error:
                    saw_error = not _allows_terminal_proof(frame)
                if frame == DONE_FRAME or frame == _DONE_FRAME_BYTES:
                    if isinstance(fastapi_request, DetachedRequest):
                        # Transfer the terminal before waiting for speculative EOF
                        # or any transport close. Start the pull in the lease's context.
                        probe = asyncio.create_task(anext(stream, _STREAM_EOF))
                        yield ReplaySourceTerminal(verify_replay_terminal)
                        return
                    clean_terminal = await _finalize_direct_terminal(stream, read_deadline)
                    terminal = frame
                    break
                try:
                    yield frame
                finally:
                    del frame
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            counts.commit_error(stats)
            error, total_timeout = _format_relay_error(exc, request_obj.model)
            terminal = DONE_FRAME
        finally:
            if probe is not None:
                await await_owned_close(close_after_probe())
            elif timeout_close is None:
                await stream.aclose()
        if error is not None:
            frame = f"data: {json.dumps(error, ensure_ascii=False)}\n\n"
            connection = managed.client_connection
            if total_timeout and connection is not None and not connection.closed and connection.delivery_possible:
                if trace := current_trace.get():
                    # The relay knows this status independently of optional
                    # payload inspection. Do not duplicate its events or counters.
                    trace.note_error(error["error"]["message"], error["error"]["code"])
            yield frame
        if terminal is not None:
            if error is None:
                accept_terminal(clean_terminal)
            yield terminal
    headers = dict(response.headers)
    headers.pop("content-length", None)
    headers.update(SSE_NO_BUFFER_HEADERS)
    managed = ManagedStreamingResponse(
        relay(), status_code=response.status_code, headers=headers, background=response.background,
        cleanup=cleanup)
    return managed


async def _dispatch_stream_response(prepare, request_obj: OpenAIRequest, fastapi_request: Request,
                                    primary_channel, deadline: float):
    # Start SSE promptly even if proxy startup or image preprocessing is
    # slow. Fast validation errors can still keep their HTTP status.
    setup = asyncio.create_task(prepare())

    try:
        done, _ = await asyncio.wait({setup}, timeout=SETUP_FAST_WINDOW_SECONDS)
    except BaseException:
        # Both admission leases still belong to this setup. Its transport
        # may finish unwinding after a late response or another cancellation.
        await await_owned_close(close_setup_task(setup, join=True))
        raise
    primary = setup.result() if done else None
    if done and not _stream_fallback_candidate(
            primary, fastapi_request, primary_channel(), request_obj):
        # Fast streams and non-retryable errors keep their real HTTP status.
        return await _apply_stream_fallback(
            primary, request_obj, fastapi_request, primary_channel(), deadline)
    # Slow setup and quick retryable errors both get heartbeats while
    # preparing their alternative. Until a body is adopted, setup owns
    # any response arriving even after cancellation.
    adopted = False

    async def close_setup():
        if not adopted:
            await close_setup_task(setup, join=True)

    async def prepared_frames():
        nonlocal adopted
        result = await _apply_stream_fallback(
            await setup, request_obj, fastapi_request, primary_channel(), deadline)
        if isinstance(result, StreamingResponse):
            adopted = True
            try:
                async for frame in result.body_iterator:
                    try:
                        yield frame
                    finally:
                        del frame
            finally:
                # The result may be a *different* upstream response than
                # setup.result(). async for alone does not close its owner.
                await await_owned_close(close_stream_response(result))
        else:
            stats.add_error()
            payload = _error_payload_from_response(result)
            if payload is None:
                payload = create_openai_error_response(
                    result.status_code if result.status_code >= 400 else 502,
                    "上游未返回流式响应。", "upstream_error")
            hint = response_retry_after(result)
            if hint is not None and isinstance(payload["error"], dict):
                payload["error"]["retry_after"] = hint
            yield f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"
            yield DONE_FRAME

    return ManagedStreamingResponse(prepared_frames(), media_type="text/event-stream", cleanup=close_setup)


async def _dispatch_json_response(prepare, request_obj: OpenAIRequest, fastapi_request: Request,
                                  primary_channel, deadline: float):
    async def generate_json():
        fallback_channel = None
        try:
            primary = await prepare()
        except _EXPRESS_JSON_FAILURES as exc:
            # Express JSON raises transport/HTTP errors instead of returning
            # them. Only normalize a supported failure for an actual standby.
            if primary_channel() != "express":
                raise
            code, message = extract_upstream_error(exc)
            if not fallback_eligible_code(code) or retry_after_seconds(exception_retry_after(exc)):
                raise
            fallback_channel = other_channel(fastapi_request, "express", request_obj)
            if fallback_channel is None:
                raise
            primary = JSONResponse(create_openai_error_response(code, message, "upstream_error"),
                                   status_code=code, headers=advisory_headers(exc))
        return await apply_json_fallback(
            primary, request_obj, fastapi_request, primary_channel(), deadline, fallback_channel=fallback_channel)

    # DetachedRequest forwards .scope and thus exposes the original
    # connection too. Its buffer, not this request, owns cancellation.
    connection = None if isinstance(fastapi_request, DetachedRequest) else ClientConnection.for_request(fastapi_request)
    if connection is None:
        return await generate_json()
    try:
        return await connection.while_connected(generate_json, discard=close_stream_response)
    except ClientDisconnect:
        return JSONResponse(status_code=499, content=create_openai_error_response(
            499, "客户端已断开连接，请求已取消。", "client_closed_request"))


def _select_primary_target(request_obj: OpenAIRequest, fastapi_request: Request, credential):
    kwargs = {}
    if credential is not None:
        channel, record = credential
        kwargs["credential_record"] = record
        return channel, kwargs, None
    if app_state.get_channel_mode() == "mixed":
        # 结构化输出默认只选 Express（Cookie 私有协议未验证）；控制台
        # 打开 cookie_structured_output 后 Cookie 记录同样参与选择。
        structured = structured_locks_express(request_obj)
        try:
            record = credential_manager.get_mixed_record(
                fastapi_request.app.state.express_key_manager, express_only=structured,
                scope=cookie_model_scope(request_obj.model))
        except CookiePoolCoolingDown as exc:
            return None, kwargs, JSONResponse(
                status_code=503, headers={"retry-after": str(exc.retry_after)},
                content=create_openai_error_response(503, str(exc), "upstream_error"))
        except CookieModelScopeError as exc:
            return None, kwargs, JSONResponse(
                status_code=400, content=create_openai_error_response(
                    400, str(exc), "invalid_request_error"))
        if record is None:
            return None, kwargs, JSONResponse(
                status_code=401, content=create_openai_error_response(
                    401, "没有可用的上游账号。请启用 Express Key 或填写完整的 Cookie 与 Project ID；结构化输出（未开启 Cookie 支持）、多候选与 logprobs 请求需要 Express Key。",
                    "authentication_error"))
        kwargs["credential_record"] = record
        return record["channel"], kwargs, None
    channel = "cookie" if app_state.is_web_proxy_enabled() else "express"
    return channel, kwargs, None


async def dispatch_upstream(request_obj: OpenAIRequest, fastapi_request: Request, credential=None):
    """Select an enabled upstream credential using the saved channel mode."""
    deadline = note_retry_deadline(fastapi_request, time.monotonic() + request_timeout_seconds())
    # 本次请求选中的主通道（express / cookie）：跨通道兜底按它决定备用方向。
    selected_channel = ""

    async def invoke_primary():
        nonlocal selected_channel
        channel, kwargs, error_response = _select_primary_target(request_obj, fastapi_request, credential)
        if error_response is not None:
            return error_response
        selected_channel = channel
        if time.monotonic() >= deadline:  # even credential selection consumes the same budget
            raise StreamDeadlineExceeded()
        upstream = cookie_upstream if channel == "cookie" else express_upstream
        return await upstream.chat_completions(request_obj, fastapi_request, **kwargs)

    async def prepare():
        return await response_before_deadline(invoke_primary, deadline, clock=time.monotonic)

    def _primary_channel() -> str:
        # prepare() 异常或尚未执行时无主通道信息，返回空串禁用兜底
        return selected_channel if credential is None else ""

    if request_obj.stream:
        response = await _dispatch_stream_response(
            prepare, request_obj, fastapi_request, _primary_channel, deadline)
    else:
        response = await _dispatch_json_response(
            prepare, request_obj, fastapi_request, _primary_channel, deadline)
    if isinstance(response, StreamingResponse):
        return _relay_upstream_stream(response, request_obj, fastapi_request, deadline)
    return response


@limit_generation
async def call_upstream(request_obj: OpenAIRequest, fastapi_request: Request, *, credential=None) -> Response:
    """Generate through the selected channel under shared request and image limits."""
    target = {"credential": credential} if credential is not None else {}
    return await run_with_image_limit(
        request_obj.model, lambda: dispatch_upstream(request_obj, fastapi_request, **target)
    )
