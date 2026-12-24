"""Gemini 原生透传编排引擎（QUA-P2-9 自 routes/gemini_native.py 拆出）。

单次上游请求（_passthrough_once）→ 重试编排（_passthrough_request*：
Key 轮询 / 钉定路径回退 / 429-5xx 退避）→ 流式与非流式转发（_relay_stream
/ _native_json_chunks / _native_sse_frames）→ 用量日志与断连续传
（_resumable_native）。Google 风格错误形状（_native_error）
也在此层：引擎是主要消费者，路由层的鉴权依赖经 re-export 复用。
"""

import asyncio
import codecs
import hashlib
import json
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, AsyncIterator, Iterable, Optional

from urllib.parse import parse_qs
from weakref import ReferenceType, ref

import anyio
import httpx
from fastapi import Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from google.genai.types import BlockedReason
from starlette.background import BackgroundTasks
from starlette.requests import ClientDisconnect
from request_connection import ClientConnection
from replay_event import ReplayEvent, data_only_frame
from native_sdk_view import escape_sdk_json, sdk_native_data_only_view as _sdk_native_data_only_view

import config as app_config
from credential_config import credential_target
from retry_policy import retry_after_seconds
from retry_policy import advisory_fits, get_retry_settings, is_retryable_exception, is_retryable_status, note_retry_deadline
from retry_policy import response_requests_delay, response_retry_after, retry_delay as _retry_delay, wait_for_retry as _wait_for_retry
from protocol_errors import google_status_detail, native_error as _native_error
from upstream_errors import extract_upstream_error
from usage import NATIVE_USAGE_COUNTERS, merge_usage_metadata
from protojson import int32_value
from response_validation import FINISH_CONTENT_FILTER, IncompleteResponseError, has_finish_reason
from admission import (GenerationCapacityError, limit_generation, ManagedStreamingResponse,
                       run_with_image_limit, SETUP_FAST_WINDOW_SECONDS)
from logger import log, stats
from request_tracking import (MAX_INSPECTION_BYTES, RequestTrace, configure as track_configure,
                              current_trace, upstream_attempt, upstream_chunk)
from native_sse import NativeSSEDeadlineReceipt, NativeSSEReceiptResponse
from native_thinking import wire_has_one_candidate
from native_thinking import members, native_destination_fields
from native_signature_fallback import (fallback_supported, missing_signature_error,
                                       with_missing_native_signatures)
import first_reply as first_reply_module
from first_reply import FirstReplyGuard, native_has_reply
from json_stream import MAX_JSON_OBJECT_BYTES, JsonObjects
from http_io import (MAX_UPSTREAM_ERROR_BYTES, buffer_upstream_response, close_httpx_response as _close_upstream,
                     read_upstream_bytes, send_owned_httpx)
from runtime_state import app_state
from express_endpoint import available_express_model_path, express_backup_locations, is_location_pin_failure
from express_fingerprint import build_direct_headers
from client_pool import passthrough_client_pool
from proxy_resolver import ProxyResolveError, resolve_proxy_uri
from proxy_failover import ProxyChain
from proxy_tls import build_httpx_proxy
from stream_cleanup import AttemptCancellation, await_owned_close, stream_response_closer
from streaming import (SSE_NO_BUFFER_HEADERS, sse_frames, with_heartbeats, is_event_stream, HEARTBEAT, GEMINI_HEARTBEAT_FRAME,
                       StreamDeadlineExceeded, reads_before_deadline, sse_separator)
from resumable import (resumable_store, resolve_buffer, ResumableBuffer, ResumeRequestError, BufferCapacityError,
                       DetachedRequest, ReplayStreamResponse, initial_setup_response,
                       request_timeout_seconds, resume_cursor)
from upstreams.native_catalog import (
    build_upstream_url,
    resolve_upstream_model_path,
)

# A concrete prompt block is a deliverable terminal response, not model output.
_PROMPT_BLOCK_REASONS = frozenset(reason.value for reason in BlockedReason
                                  if reason is not BlockedReason.BLOCKED_REASON_UNSPECIFIED)
_UPSTREAM_TIMEOUT = httpx.Timeout(connect=30.0, read=600.0, write=60.0, pool=10.0)

def _looks_like_pin_failure(status_code: int, body: bytes) -> bool:
    """仅项目/模型权限错误允许切回裸模型路径，复用 SDK 判据。"""
    return status_code in (403, 404) and is_location_pin_failure(body.decode("utf-8", "ignore"))


async def passthrough_once(client: httpx.AsyncClient, express_key: str,
                            model_path: str, action: str, query: str,
                            payload: bytes, *, stream: bool) -> httpx.Response:
    """向上游发一次请求。stream=True 时返回**未消费**的响应
    （供 aiter_bytes 逐块转发）；非流式成功响应在传输边界缓冲。已知 HTTP
    错误交给按状态码处理的调用方限量读取，即使诊断正文损坏也保留状态与退避头。

    指纹保真三要点（MockTransport 与官方 SDK 抓包逐字节对照得出）：
    1. 头集合与线序 = build_direct_headers(express_key)，即 SDK 原生形态；
       不再钉 accept-encoding: identity——真实 SDK 走 httpx 默认的
       `gzip, deflate`，钉 identity 反而是全网 SDK 用户里没有的异类形态。
    2. payload 是客户端请求体**原始字节**：不解析重组，客户端的 SDK
       序列化出什么样就转发什么样（等价于“客户端直连 Google”）。
    3. 压缩由 httpx 透明处理：流式 aiter_bytes / 非流式 aread 都会自动
       解压，且本服务不透传 content-encoding 头，客户端拿到的就是
       上游解压后的原始载荷。"""
    url = build_upstream_url(model_path, action)
    if query:
        url = f"{url}?{query}"
    req = client.build_request(
        "POST", url, content=payload,
        headers=build_direct_headers(express_key),
    )
    response = await send_owned_httpx(client.send, req)
    if stream or response.is_error:
        # The status and Retry-After are authoritative as soon as headers arrive.
        # A broken diagnostic body must not turn a known 400 into a retryable
        # connection error (or send a known 429 back without its retry hint).
        return response
    try:
        return await buffer_upstream_response(response)
    finally:
        await _close_upstream(response)


@limit_generation
async def passthrough_request(fastapi_request: Request, model: str, action: str,
                               query: str, payload: bytes) -> Response | JSONResponse:
    return await run_with_image_limit(
        model.rpartition("/")[2] if action in ("generateContent", "streamGenerateContent") else "",
        lambda: passthrough_request_impl(fastapi_request, model, action, query, payload),
    )


@dataclass(slots=True)
class _NativeResult:
    """A buffered response or setup failure, independent of the closed connection."""
    status: int
    body: bytes
    headers: dict[str, str]
    media_type: str = "application/json"

    def response(self) -> Response:
        return Response(content=self.body, status_code=self.status, media_type=self.media_type,
                        headers=_asgi_retry_after(self.headers))


def _classify_attempt_error(error: Exception, upstream: httpx.Response | None) -> _NativeResult:
    headers = {k: v for k, v in upstream.headers.items() if k.lower() == "retry-after"} if upstream is not None else {}
    if isinstance(error, NativeStreamError):
        return _NativeResult(error.code, error.payload, headers)
    if isinstance(error, (TimeoutError, httpx.TimeoutException)):
        body = _native_error(504, str(error) or "Upstream timeout", "DEADLINE_EXCEEDED").body
        return _NativeResult(504, body, headers)
    message = (str(error) if isinstance(error, IncompleteResponseError)
               else f"Upstream connection failed ({type(error).__name__})")
    return _NativeResult(502, _native_error(502, message, "UNAVAILABLE").body, headers)


async def _prefetch_stream_reply(upstream: httpx.Response, first_reply: FirstReplyGuard,
                                    stream_state: "NativeStreamState", is_sse_request: bool) -> Optional[AsyncIterator]:
    """流式上游响应的帧源建立与首回复预取（拆分自 _passthrough_request_impl）。

    alt=sse 要求 text/event-stream 形态；不带 alt=sse 的
    streamGenerateContent 返回分块 JSON 数组是合法形态——单个 JSON
    对象可能承载整张生成图，其部分原始字节是响应数据而非 SSE 元数据，
    预取上限放宽到单对象上限。
    """
    if is_event_stream(upstream.headers.get("content-type", "")):
        source = native_sse_frames(upstream, reply_guard=first_reply, state=stream_state)
        return await first_reply.prefetch(source, lambda _frame: first_reply.ready)
    if not is_sse_request:
        source = native_json_chunks(upstream, first_reply, state=stream_state)
        return (await first_reply.prefetch(source, lambda _chunk: first_reply.ready,
                                           max_prefix_bytes=MAX_JSON_OBJECT_BYTES)
                if first_reply.seconds else source)
    return None


def _asgi_media_type(upstream: httpx.Response, default: str) -> str:
    """Starlette writes header text as Latin-1. Preserve this field's original octets."""
    media_type = upstream.headers.get("content-type", default)
    if media_type.isascii():
        return media_type
    # HTTPX may have decoded a quoted parameter as UTF-8 (or fallen back to
    # Latin-1 based on an unrelated header). Only reverse its chosen codec.
    return media_type.encode(upstream.headers.encoding).decode("latin-1")


def _asgi_retry_after(headers: Mapping[str, str]) -> dict[str, str]:
    """Project only a usable hint at egress; attempt and backoff own the original value."""
    value = headers.get("retry-after")
    return {"retry-after": value} if value is not None and retry_after_seconds(value) is not None else {}


def _budget_spent(deadline: Optional[float]) -> bool:
    """总预算是否已过期：诊断读取与关闭同样消耗它，过期后不得再发上游请求。

    路由的 response_before_deadline 会把迟到的结果改判 504；在这里提前结束
    只是不再多烧一次上游调用与并发名额，客户端看到的仍是 504。
    """
    return deadline is not None and time.monotonic() >= deadline


async def _buffered_upstream_result(upstream: httpx.Response) -> _NativeResult:
    """读取并关闭响应。读取失败时保留错误码，成功码改为 502。"""
    cancellation = AttemptCancellation()
    status = upstream.status_code
    ctype = _asgi_media_type(upstream, "application/json")
    headers = {k: v for k, v in upstream.headers.items() if k.lower() == "retry-after"}
    try:
        body = await read_upstream_bytes(upstream)
    except Exception:
        status = status if status >= 400 else 502
        body = _native_error(status, "上游响应未完整传输，请重试。").body
        ctype = "application/json"
    finally:
        try:
            await _close_upstream(upstream)
        finally:
            # Do not let a late diagnostic unlock a key or model-path retry.
            await cancellation.check()
    return _NativeResult(status, body, headers, ctype)


def native_expects_one_candidate(body: dict) -> bool:
    """Default is one; never infer a lone terminal for ambiguous config/aliases."""
    configs = [body[key] for key in ("generationConfig", "generation_config") if key in body]
    if not configs or configs == [None]:
        return True
    if len(configs) != 1 or not isinstance(configs[0], dict):
        return False
    values = [configs[0][key] for key in ("candidateCount", "candidate_count") if key in configs[0]]
    return not values or (len(values) == 1 and (values[0] is None or int32_value(values[0]) == 1))


def _track_native_delivery(request: Request, model_path: str, record: dict) -> None:
    track_configure(credential_target=credential_target("express", record))
    wire_fields = getattr(request, "scope", {}).get("state", {}).get("native_generation_fields")
    if wire_fields is not None:
        track_configure(**wire_fields, **native_destination_fields(model_path, record.get("project_id", "")))


def _new_native_client(proxy_uri: str) -> httpx.AsyncClient:
    options: dict[str, Any] = {"timeout": _UPSTREAM_TIMEOUT, "follow_redirects": False, "trust_env": False}
    proxy_url = resolve_proxy_uri(proxy_uri)
    if proxy_url:
        options["proxy"] = build_httpx_proxy(proxy_url, verify=app_config.SSL_CERT_FILE or True)
    if app_config.SSL_CERT_FILE:
        options["verify"] = app_config.SSL_CERT_FILE
    return httpx.AsyncClient(**options)


def _pooled_native_client(proxy_uri: str, _resolved: Any) -> httpx.AsyncClient:
    return passthrough_client_pool.get(lambda: _new_native_client(proxy_uri), proxy_uri)


async def _prepare_native_proxy(record: dict) -> ProxyChain:
    chain = ProxyChain(record)
    await chain.prepare(_pooled_native_client)
    if chain.current:
        chain.log_current()
    return chain


_RetainedSetupOwner = tuple[float, ReferenceType[ResumableBuffer]]


class _NativeSetupAbandoned(Exception):
    """The creating buffer was settled by shutdown while setup still owned I/O."""


def _retained_setup_checkpoint(owner: _RetainedSetupOwner | None, *, key_attempts: int = 0) -> None:
    if owner is None:
        return
    deadline, buffer_ref = owner
    buffer = buffer_ref()
    # Grace retirement can also mark an already-settled 200/504 as stale for
    # readers. Only its own 410 terminal abandons the still-running setup.
    if buffer is not None and buffer._retired_by == "grace" and buffer.status_code == 410:
        raise asyncio.CancelledError()
    if buffer is not None and buffer._shutdown_settled:
        raise _NativeSetupAbandoned()
    if time.monotonic() >= deadline:
        # A nested first-reply timer can consume its own cancellation after
        # the retained deadline has published while physical close was pending.
        raise StreamDeadlineExceeded()
    if key_attempts:
        stats.add_retry()


@dataclass(frozen=True)
class _NativePlan:
    """一次原生透传请求在换 Key 重试之间保持不变的派生输入。"""
    model: str
    action: str
    query: str
    payload: bytes
    model_id: str
    is_stream: bool
    is_sse_request: bool
    single_candidate: bool
    allow_usage_tail: bool
    fr_seconds: float
    fallback_allowed: bool


def _plan_native_request(model: str, action: str, query: str, payload: bytes,
                         fastapi_request: Request) -> _NativePlan:
    """由路由入参推导重试循环内不变的那些开关。

    只有流式请求参与 alt 协商：路由传入的是规范化字符串；非标准的独立调用
    仍走原路径。首回复窗口同样在循环外预读一次（见 passthrough_request_impl）。
    """
    is_stream = action == "streamGenerateContent"
    # Only streamed bodies use alt negotiation. The route passes a plain
    # normalized string; leave nonstandard standalone inputs on their old path.
    is_sse_request = False if is_stream is False and type(query) is str else "sse" in parse_qs(query).get("alt", [])
    scope_state = getattr(fastapi_request, "scope", {}).get("state", {})
    model_id = model.rpartition("/")[2]
    fr_seconds = first_reply_module.timeout_seconds(model_id)
    single_candidate = False
    if fr_seconds and is_stream:
        # The route has already parsed the (possibly image-sized) request.
        # Standalone callers without route state can derive the same policy.
        single_candidate = scope_state.get("native_single_candidate")
        if single_candidate is None:
            single_candidate = native_expects_one_candidate(json.loads(payload))
    return _NativePlan(
        model=model, action=action, query=query, payload=payload,
        model_id=model_id, is_stream=is_stream, is_sse_request=is_sse_request,
        single_candidate=single_candidate,
        allow_usage_tail=is_stream and scope_state.get("native_usage_tail") is True,
        fr_seconds=fr_seconds, fallback_allowed=fallback_supported(model_id, action))


@dataclass(slots=True)
class _NativeRoute:
    """One key owns its proxy cursor and first-reply deadline across location changes."""
    record: dict
    proxies: ProxyChain
    guard: FirstReplyGuard
    client: httpx.AsyncClient | None = None

    async def dispatch(self, request: Request, plan: _NativePlan, path: str,
                       patched: bytes | None) -> httpx.Response:
        # This coroutine runs only after the first-reply guard admits the attempt.
        _track_native_delivery(request, path, self.record)
        upstream_attempt()
        key = self.record["key"]
        if patched is not None:
            # A signature replay belongs to the exact client that rejected the original.
            assert self.client is not None
            return await passthrough_once(self.client, key, path, plan.action, plan.query,
                                          patched, stream=plan.is_stream)

        async def send(raw: str, resolved: Any) -> httpx.Response:
            self.client = _pooled_native_client(raw, resolved)
            return await passthrough_once(self.client, key, path, plan.action, plan.query,
                                          plan.payload, stream=plan.is_stream)

        return await self.proxies.run(send)


@dataclass(slots=True)
class _NativeAttempt:
    """Own the response through first reply prefetch, then hand it to delivery."""
    upstream: httpx.Response | None = None
    state: Optional["NativeStreamState"] = None
    prefetched: AsyncIterator | None = None

    async def open(self, request: Request, plan: _NativePlan, route: _NativeRoute,
                   path: str, patched: bytes | None) -> httpx.Response:
        if patched is not None:
            stats.add_retry()
        try:
            self.upstream = upstream = await route.guard.wait(route.dispatch(request, plan, path, patched))
            if not plan.is_stream:
                upstream_chunk()
                if upstream.status_code < 400:
                    route.guard.accept(generated=False)
            elif upstream.status_code < 400:
                self.state = NativeStreamState(
                    reply_guard=route.guard, single_candidate=plan.single_candidate,
                    allow_usage_tail=plan.allow_usage_tail, index_source=upstream if plan.allow_usage_tail else None,
                )
                self.prefetched = await _prefetch_stream_reply(upstream, route.guard, self.state, plan.is_sse_request)
            return upstream
        except BaseException:
            if self.upstream is not None:
                with anyio.CancelScope(shield=True):
                    await _close_upstream(self.upstream)
            raise

    async def relay(self, request: Request, plan: _NativePlan, deadline: float, started_at: float) -> Response:
        # The retained producer serves both raw and SDK readers. Only direct requests project data.
        direct = not isinstance(request, DetachedRequest)
        terminal = vars(request).get("_native_retained_terminal") if type(request) is DetachedRequest else None
        return await relay_stream(
            self.upstream, keepalive=plan.is_sse_request, deadline=deadline, source=self.prefetched,
            model=plan.model, started_at=started_at, state=self.state,
            data_only=direct and plan.is_sse_request and _sdk_native_data_only_view(request),
            connection=ClientConnection.for_request(request) if direct else None, retained_terminal=terminal,
        )


class _RetryBudget:
    """Key 重选预算：读取控制台 retry_max，退避为固定值 + 抖动（不随次数放大）。

    attempts 只统计实际发起的重试（不含首次），与大盘 add_retry 口径一致。
    延迟经模块属性 `_retry_delay` 计算，测试可用 patch.object 包裹计数。
    """

    def __init__(self) -> None:
        self.max, self.backoff, self.jitter = get_retry_settings()
        self.attempts = 0  # 上游错误已重试次数（不含首次）

    @property
    def exhausted(self) -> bool:
        return self.attempts >= self.max

    async def wait(self, request: Request, hint: str | None = None, *, status: int | None = None,
                   error: Exception | None = None) -> bool:
        """Spend a Key retry only after the backoff completed while still connected."""
        delay = _retry_delay(hint, self.backoff, self.attempts, self.jitter,
                             error=error, identity_rotates=False)
        if status is not None:
            detail = f"，{type(error).__name__}" if error else ""
            log.warn(f"[Gemini 透传] 上游 HTTP {status}{detail}，"
                     f"{delay:.1f}s 后重试（{self.attempts + 1}/{self.max}）。")
        if not await _wait_for_retry(request, delay):
            return False
        self.attempts += 1
        return True


class _NativeLocations:
    """Freeze region preferences, remembering failed paths separately for each Key."""

    def __init__(self, model: str) -> None:
        self.model = model
        self.settings = app_state.get_committed_settings(
            "express_location", "express_location_fallback_enabled", "express_location_fallbacks")
        self.backups = express_backup_locations(self.settings)
        self.failed: set[tuple[str, str]] = set()
        self.use_default = False

    def path(self, record: dict) -> str:
        if self.use_default:
            return self.model
        pinned = resolve_upstream_model_path(self.model, record.get("project_id", ""), settings=self.settings)
        return available_express_model_path(
            pinned, self.model, self.backups, lambda path: (record["key"], path) in self.failed)

    def reject(self, key: str, path: str, status: int, body: bytes, response: httpx.Response) -> bool:
        if (path == self.model or not _looks_like_pin_failure(status, body)
                or response_requests_delay(response)):
            return False
        self.failed.add((key, path))
        # Only a missing location can move to another configured region.
        self.use_default = status != 404 or not self.backups
        return True


def _unexpected_stream_type(upstream: httpx.Response, plan: _NativePlan) -> bool:
    content_type = upstream.headers.get("content-type", "?")
    log.info(f"{'✅' if upstream.status_code < 400 else '⚠️'} [Gemini 透传] "
             f"上游响应 HTTP {upstream.status_code}（{content_type}）"
             + (f" ← {upstream.request.url}" if app_state.get_setting("debug_outbound", False) else ""))
    # Without alt=sse the native API also permits chunked JSON arrays.
    return (plan.is_stream and upstream.status_code < 400 and plan.is_sse_request
            and not is_event_stream(content_type))


async def _open_native_route(record: dict, plan: _NativePlan, budget: _RetryBudget,
                             fastapi_request: Request,
                             retained_setup_owner: Any) -> tuple[_NativeRoute | None, Response | None]:
    if budget.attempts and retained_setup_owner is None:
        stats.add_retry()
    try:
        proxies = await _prepare_native_proxy(record)
    except ProxyResolveError as error:
        _retained_setup_checkpoint(retained_setup_owner, key_attempts=budget.attempts)
        log.error(f"[Gemini 透传] 出站代理不可用：{error}")
        if budget.exhausted:
            return None, _native_error(502, f"出站代理不可用：{error}", "UNAVAILABLE")
        if not await budget.wait(fastapi_request):
            return None, Response(status_code=499)
        return None, None
    _retained_setup_checkpoint(retained_setup_owner)
    guard = FirstReplyGuard(plan.model_id, seconds=plan.fr_seconds if plan.is_stream else 0.0)
    return _NativeRoute(record, proxies, guard), None


class _PassthroughSession:
    """一次原生透传请求的跨尝试状态与单次尝试编排（passthrough_request_impl 拆分）。"""

    def __init__(
        self, request: Request, model: str, action: str, manager: Any,
        plan: _NativePlan, started_at: float, deadline: float,
    ) -> None:
        self.request = request
        self.model = model
        self.action = action
        self.manager = manager
        self.plan = plan
        self.started_at = started_at
        self.deadline = deadline
        # Only the creating retained native producer carries its cutoff and
        # retirement authority, not a direct request or a later replay reader.
        detached_fields = vars(request) if type(request) is DetachedRequest else {}
        self.retained_setup_owner = detached_fields.get("_native_retained_setup_owner")
        self.budget = _RetryBudget()
        self.locations = _NativeLocations(model)
        self.route: _NativeRoute | None = None
        self.previous_key: str | None = None
        self.compatibility_payload: bytes | None = None
        self.last_error = _NativeResult(502, b"", {})

    def last_error_response(self) -> Response:
        last_error = self.last_error
        return Response(
            content=last_error.body or _native_error(last_error.status, "Upstream unreachable").body,
            status_code=last_error.status, media_type="application/json",
            headers=_asgi_retry_after(last_error.headers),
        )

    async def _on_open_error(self, error: Exception, attempt: _NativeAttempt) -> tuple[Response | None, bool]:
        """处理上游打开/预取异常：返回 (直接返回的响应, 是否继续循环)。"""
        _retained_setup_checkpoint(self.retained_setup_owner)
        if self.compatibility_payload is not None:
            self.last_error = _classify_attempt_error(error, attempt.upstream)
            return None, False
        # A failed prefetch can change this request's exit, but an in-band
        # status alone cannot disable an otherwise healthy proxy.
        hint = response_retry_after(attempt.upstream) if isinstance(error, NativeStreamError) else None
        if self.route is not None and await self.route.proxies.advance_async(
                error, retry_after=hint, disable_on_status=False):
            return None, True
        self.last_error = _classify_attempt_error(error, attempt.upstream)
        hint = self.last_error.headers.get("retry-after")
        if _budget_spent(self.deadline):
            raise StreamDeadlineExceeded() from error
        if (self.budget.exhausted or not is_retryable_exception(error)
                or not advisory_fits(hint, self.request, deadline=self.deadline)):
            return None, False
        if not await self.budget.wait(self.request, hint, status=self.last_error.status, error=error):
            return Response(status_code=499), False
        self.route = None
        return None, True

    async def _on_upstream(self, upstream: httpx.Response, attempt: _NativeAttempt, path: str) -> tuple[Response | None, bool]:
        """处理已打开的上游响应：流式交付、HTTP 重试、签名兼容重放或区域回退。"""
        plan = self.plan
        if _unexpected_stream_type(upstream, plan):
            log.warn("[Gemini 透传] alt=sse 请求未收到 text/event-stream。")
            await _close_upstream(upstream)
            return _native_error(502, "上游未返回 SSE 流，无法完成 alt=sse 请求。", "UNAVAILABLE"), False
        if plan.is_stream and upstream.status_code < 400:
            return await attempt.relay(self.request, plan, self.deadline, self.started_at), False

        result = await _buffered_upstream_result(upstream)
        _retained_setup_checkpoint(self.retained_setup_owner)
        if self.compatibility_payload is None:
            # Read failures on a successful HTTP response are local. Only the
            # original status can authorize an HTTP retry.
            if is_retryable_status(upstream.status_code) and not self.budget.exhausted:
                hint = result.headers.get("retry-after")
                if _budget_spent(self.deadline):
                    raise StreamDeadlineExceeded()
                if not advisory_fits(hint, self.request, deadline=self.deadline):
                    return result.response(), False
                if not await self.budget.wait(self.request, hint, status=upstream.status_code):
                    return Response(status_code=499), False
                self.last_error = result
                self.route = None
                return None, True

            route = self.route
            guard = route.guard if route is not None else None
            guard_deadline = (min(self.deadline, guard.deadline) if guard and guard.seconds else self.deadline)
            self.compatibility_payload = _try_native_signature_retry(
                plan.fallback_allowed, upstream, result.status, result.media_type, result.body, plan.payload,
                guard_deadline,
            )
            if self.compatibility_payload:
                return None, True
            if route is not None and self.locations.reject(route.record["key"], path, result.status, result.body, upstream):
                log.info(f"[Gemini 透传] 钉定路径调用失败（HTTP {result.status}），将以备用区域或默认路由重试。")
                return None, True

        if result.status < 400:
            _record_buffered_outcome(self.model, self.action, self.started_at, result.status, result.media_type, result.body)
        return result.response(), False

    async def step(self) -> tuple[Response | None, bool]:
        """执行一次循环迭代；返回 (需直接返回给客户端的响应, 是否继续循环)。"""
        if await self.request.is_disconnected():
            return Response(status_code=499), False
        _retained_setup_checkpoint(self.retained_setup_owner)

        new_key = self.route is None
        if new_key:
            record = self.manager.get_express_record(exclude_key=self.previous_key)
            if record is None:
                return None, False
            self.previous_key = record["key"]
            self.locations.use_default = False
            self.route, error_response = await _open_native_route(
                record, self.plan, self.budget, self.request, self.retained_setup_owner,
            )
            if error_response is not None:
                return error_response, False
            if self.route is None:
                return None, True

        path = self.locations.path(self.route.record)
        # For retained requests, count a key retry only once dispatch is imminent.
        _retained_setup_checkpoint(self.retained_setup_owner, key_attempts=self.budget.attempts if new_key else 0)
        attempt = _NativeAttempt()
        try:
            upstream = await attempt.open(self.request, self.plan, self.route, path, self.compatibility_payload)
        except Exception as error:
            return await self._on_open_error(error, attempt)
        return await self._on_upstream(upstream, attempt, path)


async def passthrough_request_impl(fastapi_request: Request, model: str, action: str,
                                   query: str, payload: bytes) -> Response | JSONResponse:
    """Run native attempts until delivery or a terminal error.

    Only Key rotation consumes retry budget. A location change or proxy switch
    keeps the first-reply deadline. Compatibility replay uses the winning client
    exactly once. The pool owns clients, each attempt owns its response.
    """
    started_at = time.monotonic()
    deadline = note_retry_deadline(fastapi_request, started_at + request_timeout_seconds())
    manager = fastapi_request.app.state.express_key_manager
    if manager.get_total_keys() == 0:
        return _native_error(
            403,
            "该端点需要至少一个 Express API Key（字节级透传）或一个启用的 Cookie 账号"
            "（协议级桥接，仅 generateContent / streamGenerateContent）。",
            status_detail="PERMISSION_DENIED",
        )

    plan = _plan_native_request(model, action, query, payload, fastapi_request)
    session = _PassthroughSession(fastapi_request, model, action, manager, plan, started_at, deadline)
    while True:
        response, keep_going = await session.step()
        if response is not None:
            return response
        if not keep_going:
            return session.last_error_response()


class NativeStreamError(RuntimeError):
    def __init__(self, payload: dict):
        self.payload = json.dumps(payload, ensure_ascii=False).encode()
        error = payload.get("error")
        code = error.get("code") if isinstance(error, dict) else None
        self.code = code if isinstance(code, int) and 400 <= code <= 599 else 502
        self.provider_code = code if type(code) is int and 400 <= code <= 599 else None
        super().__init__(str(error))


class _RetainedRelayTerminal:
    """One post-cleanup error offer, private to the creating relay and pump."""

    __slots__ = ("pending",)

    def __init__(self):
        # A disposition (including a local 502) is not proof of a provider code.
        self.pending: tuple[int, int | None] | None = None

    def take(self) -> tuple[int, int | None] | None:
        if (offer := self.pending) is not None:
            self.pending = None
        return offer


def _note_native_sse_provider_error(trace: RequestTrace | None, code: int) -> None:
    if trace is not None:
        with trace._lock:
            if trace.data["outcome"] != "error" or trace.data.get("error_code") != code:
                trace.note_error("上游原生流式请求失败。", code)


# A rare accounting exception, independent of first-token/refusal evidence.
# Bounded one-group proof, never retain Parts or scan a long stream token by token.
_WAIT_GROUP, _WAIT_STOP, _WAIT_USAGE, _HAD_USAGE = range(1, 5)
_USAGE_COUNTER_FIELDS = frozenset(NATIVE_USAGE_COUNTERS.values())
_REPORT_FIELDS = frozenset(("candidates", "usageMetadata"))
_CANDIDATE_FIELDS = frozenset(("index", "content", "finishReason"))
_TEXT_FIELDS = frozenset(("text", "thought", "thoughtSignature"))
_CALL_FIELDS = frozenset(("functionCall", "thoughtSignature"))
_CALL_MEMBERS = frozenset(("id", "name", "args"))
_AFTER_USAGE_DATA = "上游用量尾帧后又返回了数据。"


def _bare_counters(usage: object) -> bool:
    return (isinstance(usage, dict) and bool(usage) and usage.keys() <= _USAGE_COUNTER_FIELDS
            and all(type(n) is int and 0 <= n <= 0x7fffffff for n in usage.values()))


def _model_group(content: object) -> bool:
    if not isinstance(content, dict) or content.keys() != {"role", "parts"} or content["role"] != "model":
        return False
    parts = content["parts"]
    if not isinstance(parts, list) or not 1 <= len(parts) <= 16:
        return False
    generated = False
    for part in parts:
        if not isinstance(part, dict) or ("thoughtSignature" in part and not isinstance(part["thoughtSignature"], str)):
            return False
        if "text" in part and part.keys() <= _TEXT_FIELDS:
            text, thought = part["text"], part.get("thought", False)
            if not isinstance(text, str) or type(thought) is not bool:
                return False
            generated |= not thought and bool(text) and not text[:64].isspace()
        else:
            call = part.get("functionCall")
            if (not part.keys() <= _CALL_FIELDS or not isinstance(call, dict) or not call.keys() <= _CALL_MEMBERS
                    or not isinstance(call.get("args"), dict) or not isinstance(name := call.get("name"), str)
                    or not name or name[:64].isspace() or ("id" in call and
                        (not isinstance(call["id"], str) or not call["id"] or call["id"][:64].isspace()))):
                return False
            generated = True
    return generated


def _next_usage_phase(phase: int, obj: dict, candidates: object, usage: object) -> int:
    if phase == _HAD_USAGE:
        # A trailing accounting report for one completed output cannot authorize
        # a later sibling, partial event or second report. Typed provider errors
        # already take precedence in the caller, including on the next read.
        raise IncompleteResponseError(_AFTER_USAGE_DATA)
    if phase == _WAIT_USAGE:
        return (_HAD_USAGE if candidates is None and obj.keys() == _REPORT_FIELDS and _bare_counters(usage) else 0)
    if (not isinstance(candidates, list) or len(candidates) != 1 or not obj.keys() <= _REPORT_FIELDS
            or "usageMetadata" in obj and not _bare_counters(usage)):
        return 0
    candidate = candidates[0]
    if (not isinstance(candidate, dict) or not candidate.keys() <= _CANDIDATE_FIELDS
            or type(index := candidate.get("index", 0)) is not int or index != 0):
        return 0
    if phase == _WAIT_STOP:
        return _WAIT_USAGE if candidate.get("finishReason") == "STOP" and "content" not in candidate else 0
    if not _model_group(candidate.get("content")):
        return 0
    return _WAIT_STOP if "finishReason" not in candidate else (_WAIT_USAGE if candidate["finishReason"] == "STOP" else 0)


class NativeStreamState:
    """One completion/error contract for native SSE and JSON array streams."""
    def __init__(self, reply_guard: Optional[FirstReplyGuard]=None, *, single_candidate: bool=True,
                 allow_usage_tail: bool=False, index_source: httpx.Response | None=None):
        # A physical response already owns its outbound request. Consult it at
        # most once, only for an explicit null; never pin another request body.
        self._index_source = index_source
        self._used_null_index = False
        self._usage_phase = _WAIT_GROUP if allow_usage_tail else 0
        self.reply_guard = reply_guard
        self.single_candidate = single_candidate
        self.seen: set[int] = set()
        self.finished: dict[int, bytes | None] = {}
        self.received = False
        self.blocked = False
        # 累积快照按已出现的字段更新；尾帧仅含输出用量时保留先前输入用量。
        self.usage: Optional[dict] = None

    def exclude_usage_dispatch(self) -> None:
        if self._usage_phase == _HAD_USAGE:
            raise IncompleteResponseError(_AFTER_USAGE_DATA)
        self._usage_phase = 0

    def _exclude_null_index(self) -> None:
        self._index_source = None
        if self._used_null_index:
            raise IncompleteResponseError("上游空候选 index 与后续候选不一致。")

    def _null_candidate_index(self) -> int | None:
        if (source := self._index_source) is not None:
            self._index_source = None
            try:
                raw = source.request.content
            except RuntimeError:  # no attached request or HTTPX RequestNotRead
                return None
            self._used_null_index = wire_has_one_candidate(raw)
        return 0 if self._used_null_index else None  # bookkeeping, never a wire edit

    def inspect(self, payload: object) -> None:
        if isinstance(payload, list):
            # This is a real SSE data dispatch, not an incremental document read.
            # A wrapped group/report cannot establish the one-response exception;
            # after it, a nonempty list still checks its first real provider error.
            if self._usage_phase and (self._usage_phase != _HAD_USAGE or not payload):
                self.exclude_usage_dispatch()
            if not payload:
                self._exclude_null_index()
            self._index_source = None  # not a single native response envelope
            self.inspect_batch(payload, wrapped=True)
        else:
            self.inspect_batch((payload,))

    def inspect_batch(self, objects: Iterable[object], *, wrapped: bool=False) -> None:
        # A single outbound frame/chunk can contain several upstream objects.
        # Do not release the shared gate for a batch later rejected before delivery.
        generated = None
        refusal_terminal = False
        for obj in objects:
            if not isinstance(obj, dict):
                raise IncompleteResponseError("上游事件不是 Gemini 响应对象。")
            self.received = True
            if obj.get("error"):
                raise NativeStreamError(obj)
            usage = obj.get("usageMetadata")
            if isinstance(usage, dict):
                self.usage = merge_usage_metadata(self.usage, usage)
            feedback = obj.get("promptFeedback")
            reason = feedback.get("blockReason") if isinstance(feedback, dict) else None
            if has_finish_reason(reason):
                self.blocked = True
            candidates = obj.get("candidates", [])
            if self._usage_phase:
                self._usage_phase = _next_usage_phase(self._usage_phase, obj, candidates, usage)
                if self._usage_phase == _HAD_USAGE:
                    continue  # not a completion signal, and do not rewrite the provider frame
            if not isinstance(candidates, list):
                raise IncompleteResponseError("上游 candidates 格式错误。")
            if wrapped and self._used_null_index:
                self._exclude_null_index()
            if len(candidates) > 1:
                self._exclude_null_index()
                self.single_candidate = False
            for index, candidate in enumerate(candidates):
                if self._inspect_candidate(candidate, index):
                    refusal_terminal = True
            if self.reply_guard and not self.reply_guard.ready and generated is not True:
                if native_has_reply(obj):
                    generated = True
                elif isinstance(reason, str) and reason in _PROMPT_BLOCK_REASONS:
                    # An explicit prompt block is deliverable but not a first-token sample.
                    generated = False
        if self.reply_guard and not self.reply_guard.ready:
            if generated is not None:
                self.reply_guard.accept(generated=generated)
            elif self.single_candidate and refusal_terminal:
                # A conclusive model refusal is deliverable as-is. Never count
                # it as a first token or stop checking/forwarding later usage.
                self.reply_guard.accept(generated=False)

    def _inspect_candidate(self, candidate: object, default_index: int) -> bool:
        if not isinstance(candidate, dict):
            raise IncompleteResponseError("上游候选格式错误。")
        content = candidate.get("content")
        if content is not None and not isinstance(content, dict):
            raise IncompleteResponseError("上游候选内容格式错误。")
        parts = content.get("parts") if content is not None else None
        if parts is not None and (not isinstance(parts, list) or any(not isinstance(part, dict) for part in parts)):
            raise IncompleteResponseError("上游候选 parts 格式错误。")
        index = candidate.get("index", default_index)
        if index is None:
            index = self._null_candidate_index()
        if type(index) is not int or not 0 <= index <= 0x7fffffff:
            raise IncompleteResponseError("上游候选 index 格式错误。")
        if index != 0:
            self._exclude_null_index()
            self.single_candidate = False
        finish_reason = candidate.get("finishReason")
        refusal_terminal = finish_reason in FINISH_CONTENT_FILTER
        if index in self.finished and parts:
            raise IncompleteResponseError("上游候选已结束，却继续返回内容。")
        if parts:
            self.seen.add(index)
        if has_finish_reason(finish_reason):
            # Compare raw string labels, including future provider values;
            # don't normalize enums or pin large unknown labels after yield.
            label = (hashlib.blake2s(finish_reason.encode("utf-8", "surrogatepass")).digest()
                     if isinstance(finish_reason, str) else None)
            previous = self.finished.get(index)
            if label is not None and previous is not None and label != previous:
                raise IncompleteResponseError("上游候选返回了相互矛盾的结束原因。")
            self.finished[index] = label if label is not None else previous
        return refusal_terminal

    def finish(self) -> None:
        if not self.received:
            raise IncompleteResponseError("上游流已结束，但未收到响应数据。")
        if self.seen.difference(self.finished):
            raise IncompleteResponseError("上游连接已结束，但候选回复缺少结束标记。")
        if not self.finished and not self.blocked:
            raise IncompleteResponseError("上游流已结束，但未收到模型结束标记或请求拦截结果。")


async def native_json_chunks(upstream: httpx.Response, reply_guard: Optional[FirstReplyGuard]=None, state: Optional[NativeStreamState]=None) -> AsyncIterator[str]:
    """Validate complete JSON objects in linear time, preserving every raw byte."""
    decoder = codecs.getincrementaldecoder("utf-8")()
    parser = JsonObjects(document=True)
    state = state or NativeStreamState(reply_guard)
    try:
        async for chunk in upstream.aiter_bytes():
            if chunk:
                upstream_chunk()
            state.inspect_batch(parser.feed(decoder.decode(chunk)))
            yield chunk
        state.inspect_batch(parser.feed(decoder.decode(b"", final=True)))
    except UnicodeError as exc:
        raise IncompleteResponseError("上游 JSON 流包含无效 UTF-8。") from exc
    parser.finish()
    state.finish()


def _single_line_sse_json_end(frame: bytes) -> int:
    """Recognize one canonical object line; leave all other forms to the byte parser."""
    # The first two JSON bytes are nonzero ASCII. json.loads(bytes) would
    # choose UTF-8, not a BOM or a UTF-16/32 encoding, for this exact prefix.
    if not frame.startswith(b'data: {"'):
        return 0
    if frame.endswith(b"\r\n\r\n"):
        end = len(frame) - 4
    elif frame.endswith(b"\n\n"):
        end = len(frame) - 2
    else:
        return 0
    if frame.find(b"\r", 8, end) >= 0 or frame.find(b"\n", 8, end) >= 0:
        return 0
    return end


def _inspect_sse_frame(frame: bytes, state: NativeStreamState) -> None:
    """Release decoded data before yielding the untouched wire frame to a slow client."""
    end = _single_line_sse_json_end(frame) if type(frame) is bytes and len(frame) >= 64 * 1024 else 0
    data = None if end else b"\n".join(line[5:].lstrip() for line in frame.splitlines() if line.startswith(b"data:"))
    if end or (data and data != b"[DONE]"):
        try:
            if end:
                with memoryview(frame) as raw, raw[6:end] as view:
                    payload = json.loads(str(view, "utf-8", "surrogatepass"))
            else:
                payload = json.loads(data)
        except (ValueError, UnicodeError):
            raise IncompleteResponseError("上游 SSE 包含无效 JSON 事件。") from None
        state.inspect(payload)
    elif data == b"[DONE]" and state._usage_phase:
        state.exclude_usage_dispatch()  # never extend this exception to non-Gemini markers


async def native_sse_frames(upstream: httpx.Response, reply_guard: Optional[FirstReplyGuard]=None, state: Optional[NativeStreamState]=None) -> AsyncIterator[str]:
    state = state or NativeStreamState(reply_guard)
    async def observed_bytes():
        async for chunk in upstream.aiter_bytes():
            if chunk:
                upstream_chunk()
            yield chunk
    frames = sse_frames(observed_bytes())
    try:
        async for frame in frames:
            _inspect_sse_frame(frame, state)
            try:
                yield frame
            finally:
                del frame
        state.finish()
    finally:
        await frames.aclose()


def log_native_usage(usage: Optional[dict]) -> None:
    """💰 token 用量日志（与 OpenAI 通道的算力消耗统计同口径）。"""
    if not isinstance(usage, dict) or not usage:
        return
    prompt = usage.get("promptTokenCount")
    candidates = usage.get("candidatesTokenCount")
    thoughts = usage.get("thoughtsTokenCount")
    total = usage.get("totalTokenCount")
    gen_parts = [f"生成 {candidates}"] if candidates is not None else []
    if thoughts is not None:
        gen_parts.append(f"思考 {thoughts}")
    parts = [f"提示词 {prompt}"] if prompt is not None else []
    parts.extend(gen_parts)
    if total is not None:
        parts.append(f"总计 {total}")
    if parts:
        log.info("💰 [算力消耗统计] " + " | ".join(parts) + " Tokens")


def native_body_usage(body: bytes, parsed: dict | None = None) -> Optional[dict]:
    """从非流式响应 body 中提取 usageMetadata（仅当子串存在才解析，
    避免为巨型生图响应白白做一次全量 JSON 解析）。"""
    if b"usageMetadata" not in body:
        return None
    if parsed is None:
        try:
            parsed = json.loads(body)
        except (ValueError, UnicodeError):
            return None
    usage = parsed.get("usageMetadata") if isinstance(parsed, dict) else None
    return usage if isinstance(usage, dict) else None


def _buffered_error_metadata(content_type: str, body: bytes) -> tuple[int | None, dict | None] | None:
    """Only a bounded error inspection can also supply the usage logger's result."""
    if len(body) > MAX_INSPECTION_BYTES:
        return None
    mime = content_type.partition(";")[0].strip().lower()
    if mime != "application/json" and not (mime.startswith("application/") and mime.endswith("+json")):
        return None
    # Avoid a tree for ordinary completions. A valid escaped ASCII key must
    # include a \u00XX escape; a UTF-16/32 JSON object has a NUL in its prefix.
    if b'"error"' not in body and b"\\u00" not in body and b"\x00" not in body[:4]:
        return None
    try:
        document = json.loads(body)
    except (ValueError, RecursionError):
        return None
    if not isinstance(document, dict):
        return None, None
    error = document.get("error")
    code = error.get("code") if isinstance(error, dict) else None
    # Retain only metadata, not candidates/media across trace and log callbacks.
    usage = native_body_usage(body, document) if "usageMetadata" in document else None
    return (code if type(code) is int and 400 <= code <= 599 else None), usage


def _record_buffered_outcome(model: str, action: str, started_at: float, status: int,
                             content_type: str, body: bytes) -> None:
    # Only a completed, final HTTP 200 generateContent gets this classification.
    # Real HTTP failures are counted by middleware; provider bytes are never changed.
    metadata = _buffered_error_metadata(content_type, body) if status == 200 and action == "generateContent" else None
    code = metadata[0] if metadata is not None else None
    if code is not None:
        stats.add_error()
        if trace := current_trace.get():
            trace.note_error("上游原生非流式请求失败。", code)
        result = f"⚠️ [Gemini 透传] {model} | 非流式上游错误 {code}"
    else:
        stats.add_success()
        result = f"✅ [Gemini 透传] {model} | 非流式响应完成"
    log.info(f"{result} | 耗时 {time.monotonic() - started_at:.1f}s | 共 {len(body)} 字节")
    log_native_usage(metadata[1] if metadata is not None else native_body_usage(body))


def _sdk_native_provider_error_frame(raw: bytes, start: int, end: int) -> bytes:
    """The pinned SDK only raises when a streamed envelope starts with error."""
    # The producer already classified this as a typed provider terminal, and
    # wrote the object with json.dumps' default separators. Move just this
    # member, without interpreting or re-encoding any of its siblings.
    with memoryview(raw) as view:
        for member in members(raw, start, end):
            if not raw.startswith(b'"error"', member.key_start, member.key_end):
                continue
            if member.delimiter == start:
                break
            return b"".join((b"data: {", view[member.key_start:member.end], b", ",
                             view[start + 1:member.delimiter], view[member.end:end], b"\n\n"))
        return b"".join((b"data: ", view[start:end], b"\n\n"))


def _relay_error_frame(exc: Exception, *, data_only: bool) -> tuple[bytes, int, int | None, str | None]:
    provider_code = None
    deadline_message = None
    if isinstance(exc, NativeStreamError):
        body, code, provider_code = exc.payload, exc.code, exc.provider_code
    else:
        code, _ = extract_upstream_error(exc)
        if isinstance(exc, StreamDeadlineExceeded):
            message = str(exc)
            if code == 504:
                deadline_message = message
        else:
            message = "上游流未完整传输，请重新生成或检查网络。"
        body = _native_error(code, message).body
    if data_only and provider_code is not None and not body.startswith(b'{"error":'):
        error_frame = _sdk_native_provider_error_frame(body, 0, len(body))
    else:
        error_frame = b"data: " + body + b"\n\n"
    if data_only:
        error_frame = escape_sdk_json(error_frame)
    return error_frame, code, provider_code, deadline_message


def _log_relay_completion(*, completed: bool, model: str, total: int, started_at: Optional[float],
                          state: Optional[NativeStreamState], array_failure: bool,
                          connection: ClientConnection | None) -> None:
    elapsed = time.monotonic() - started_at if started_at is not None else 0.0
    if completed:
        stats.add_success()
        # 与 OpenAI 通道的完成日志同构：模型 | 结果 | 耗时 | 体量
        log.info(f"[Gemini 透传] {model or '未知模型'} | 流式转发完成 | "
              f"耗时 {elapsed:.1f}s | 共 {total} 字节")
        log_native_usage(state.usage if state is not None else None)
    else:
        # 响应头已发送为 200，中间件无法根据状态码捕获流中失败。
        stats.add_error()
        if array_failure and connection is not None:
            # Keep the producer as owner: ASGI 2.4 can translate even
            # an upstream OSError into ClientDisconnect above this point.
            connection.native_array_error_counted = True
        log.info(f"[Gemini 透传] {model or '未知模型'} | 流式中止 | "
              f"已转发 {total} 字节 | 耗时 {elapsed:.1f}s"
              "（客户端断开或上游/网络异常）。")


@dataclass
class _RelayStreamConfig:
    """一次 relay_stream 转发生成器与 cleanup 回调共享的配置与启动标记。"""

    keepalive: bool
    deadline: float | None
    source: Optional[AsyncIterator]
    model: str
    started_at: Optional[float]
    state: Optional[NativeStreamState]
    data_only: bool
    connection: ClientConnection | None
    retained_terminal: Optional[_RetainedRelayTerminal]
    receipt: Optional[NativeSSEDeadlineReceipt]
    started: bool = False


def _relay_event_source(upstream: httpx.Response, cfg: _RelayStreamConfig) -> tuple[Any, float]:
    end = cfg.deadline if cfg.deadline is not None else time.monotonic() + request_timeout_seconds()
    if cfg.source is not None:
        events: Any = cfg.source
    elif cfg.keepalive or is_event_stream(upstream.headers.get("content-type", "")):
        events = native_sse_frames(upstream)
    else:
        events = native_json_chunks(upstream)
    if cfg.keepalive:
        events = with_heartbeats(events)
    return events, end


def _relay_array_failure(exc: Exception, connection: ClientConnection | None) -> tuple[bool, tuple[int, int] | None]:
    # The array has no in-band error frame. Only a producer failure qualifies.
    array_failure = connection is not None and not isinstance(exc, ClientDisconnect)
    if array_failure and isinstance(exc, NativeStreamError) and exc.provider_code is not None:
        return array_failure, (id(exc), exc.provider_code)
    return array_failure, None


async def _cleanup_relay_attempt(
    upstream: httpx.Response, cfg: _RelayStreamConfig, events: Any,
    *, completed: bool, total: int, array_failure: bool, array_provider: tuple[int, int] | None,
) -> None:
    if events:
        with anyio.CancelScope(shield=True):
            await events.aclose()
    # 先打日志再关连接：客户端断开（任务被取消）时 finally 里的
    # await 也可能被再取消，保证中止日志一定落盘。
    _log_relay_completion(
        completed=completed, model=cfg.model, total=total, started_at=cfg.started_at,
        state=cfg.state, array_failure=array_failure, connection=cfg.connection)
    await _close_upstream(upstream)
    if array_provider is not None and cfg.connection is not None:
        # A failed close must not pass a superseded provider status.
        cfg.connection.native_array_provider = array_provider


async def _relay_frames(upstream: httpx.Response, cfg: _RelayStreamConfig) -> AsyncIterator[bytes]:
    cfg.started = True
    total = 0
    completed = False
    array_failure = False
    array_provider: tuple[int, int] | None = None
    events = None
    error_frame = None
    code = None
    provider_code = None
    deadline_message = None
    try:
        events, end = _relay_event_source(upstream, cfg)
        if cfg.keepalive:
            yield GEMINI_HEARTBEAT_FRAME.encode()
        async for item in reads_before_deadline(events, end):
            if item is HEARTBEAT:
                yield GEMINI_HEARTBEAT_FRAME.encode()
            elif item:
                if cfg.data_only:
                    # Here the original event has already passed validation.
                    # Preserve a transport write even for control-only events.
                    item = escape_sdk_json(data_only_frame(item)) or GEMINI_HEARTBEAT_FRAME.encode()
                total += len(item)
                try:
                    yield item
                finally:
                    del item
        completed = True
    except Exception as exc:
        if not cfg.keepalive:
            array_failure, array_provider = _relay_array_failure(exc, cfg.connection)
            raise
        error_frame, code, provider_code, deadline_message = _relay_error_frame(exc, data_only=cfg.data_only)
    finally:
        await _cleanup_relay_attempt(
            upstream, cfg, events, completed=completed, total=total,
            array_failure=array_failure, array_provider=array_provider,
        )
    if error_frame is not None:
        if (provider_code is not None and cfg.connection is not None and not cfg.connection.closed
                and cfg.connection.delivery_possible):
            # Offer the known terminal only after cleanup. No extra payload
            # inspection or claim of a successful write to the peer.
            _note_native_sse_provider_error(current_trace.get(), provider_code)
        if cfg.receipt is not None and deadline_message is not None:
            cfg.receipt.stage(error_frame, deadline_message)
        if cfg.retained_terminal is not None:
            # Mark this yield, not an earlier read or a still-closing response.
            cfg.retained_terminal.pending = (code, provider_code)
        yield error_frame


async def relay_stream(upstream: httpx.Response, *, keepalive: bool=False, deadline: float=None, source: Optional[AsyncIterator]=None,
                        model: str = "", started_at: Optional[float] = None,
                        state: Optional[NativeStreamState] = None, data_only: bool = False,
                        connection: ClientConnection | None = None,
                        retained_terminal: _RetainedRelayTerminal | None = None) -> StreamingResponse:
    """把上游 SSE（或 JSON array 流）以解压后的字节转发给客户端。

    用 aiter_bytes()（透明解压）：上游可能按我们的 accept-encoding
    (gzip, deflate) 压缩响应，这里解压后转发；本服务不透传
    content-encoding 头，与非流式路径（aread() 同样自动解压）行为
    一致，客户端拿到的就是上游的原始载荷字节。SSE 客户端按事件
    解析，解压后的分块边界与上游压缩块边界不同也不影响。
    上游响应在转发生成器 finally 里释放（消费完最后一个 chunk 才断开
    上游）。客户端断开时 Starlette 会取消生成器，finally 同样生效。
    注：httpx 客户端是共享池化的（client_pool.passthrough_client_pool，
    由池统一管理生命周期，这里不关闭它。
    """
    receipt = NativeSSEDeadlineReceipt(connection) if keepalive and connection is not None else None
    cfg = _RelayStreamConfig(
        keepalive=keepalive, deadline=deadline, source=source, model=model, started_at=started_at,
        state=state, data_only=data_only, connection=connection, retained_terminal=retained_terminal,
        receipt=receipt,
    )

    async def cleanup() -> None:
        try:
            # A prefetched source already owns a read even before relay starts.
            if not cfg.started:
                stats.add_error()
                if cfg.source is not None:
                    await cfg.source.aclose()
        finally:
            await _close_upstream(upstream)

    # With no upstream field, the non-SSE request uses the JSON reader above.
    media_type = _asgi_media_type(upstream, "text/event-stream" if keepalive else "application/json")
    passthrough = _asgi_retry_after(upstream.headers)
    if keepalive:
        passthrough.update(SSE_NO_BUFFER_HEADERS)
    body = _relay_frames(upstream, cfg)
    options = dict(status_code=upstream.status_code, cleanup=cleanup, media_type=media_type,
                   headers=passthrough or None)
    if receipt is not None:
        return NativeSSEReceiptResponse(body, deadline_receipt=receipt, **options)
    return ManagedStreamingResponse(body, **options)


# Error terminals must fit even when the normal replay event budget is exhausted.
_MAX_REPLAY_DIAGNOSTIC_BYTES = 8192
# Many tiny keepalives can fit in the byte budget. Bound the synchronous
# diagnostic scan too; a terminal HTTP error needs only one data dispatch.
_MAX_SETUP_SSE_DISPATCHES = 64


def _single_sse_error_data(raw: bytes) -> str | None:
    """Read one complete diagnostic dispatch from an already bounded HTTP body."""
    data = None
    start = 0
    for _ in range(_MAX_SETUP_SSE_DISPATCHES):
        match = sse_separator(raw, start, final=True)
        if match is None:
            break
        event = ReplayEvent(raw[start:match.end()].decode("utf-8-sig" if not start else "utf-8"))
        if event.has_data:
            if data is not None:
                return None  # never pick one of several competing events
            data = event.data()
        start = match.end()
    return data if not raw[start:].strip(b"\r\n") else None


def _decode_setup_error(response: Response) -> tuple[Any, bool]:
    raw = response.body
    try:
        # Bytes JSON accepts BOMs and UTF-16/32 too; only ordinary UTF-8 JSON
        # can be placed as-is inside an SSE data field.
        return json.loads(raw), not raw.startswith(codecs.BOM_UTF8) and b"\x00" not in raw
    except ValueError:
        # Some Google-style failures on streamGenerateContent arrive as a
        # real HTTP error whose diagnostic is itself already SSE-framed.
        media_type = response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
        if media_type == "text/event-stream" and (data := _single_sse_error_data(raw)) is not None:
            return json.loads(data), False
        raise


def _try_native_signature_retry(enabled: bool, upstream: httpx.Response, status: int, content_type: str,
                                body: bytes, original: bytes, deadline: float) -> bytes | None:
    if not enabled or status != 400 or response_requests_delay(upstream) or time.monotonic() >= deadline:
        return None
    try:
        document, _ = _decode_setup_error(Response(body, media_type=content_type, status_code=400))
    except (ValueError, RecursionError):
        return None
    if missing_signature_error(document) and (result := with_missing_native_signatures(original)):
        patched, leaders = result
        if time.monotonic() >= deadline:
            return None
        if trace := current_trace.get():
            trace.event("native_signature_fallback",
                        f"上游拒绝缺少思考签名的请求；对 {leaders} 组缺签调用使用官方兼容标记，仅重试一次。")
        return patched
    return None


def _normalize_setup_error(response: Response, limit: int, *, preserve_json_wire: bool = False) -> tuple[dict, bytes]:
    """Project a completed HTTP error into bounded Google JSON; never change its status."""
    code = response.status_code
    fallback = {"message": f"上游返回 HTTP {code}，错误详情不可用。", "status": google_status_detail(code), "code": code}
    if len(response.body) <= limit:
        try:
            document, plain_json = _decode_setup_error(response)
            error = document["error"]
            if isinstance(error, dict):
                normalized = {**fallback, **error, "code": code}
                for key in ("message", "status"):
                    if not isinstance(normalized[key], str):
                        normalized[key] = fallback[key]
                # The pinned SDK recognizes a streamed Google error when
                # "error" is the first key. HTTP sets its code; retain details.
                payload = {"error": normalized}
                if preserve_json_wire:
                    payload.update((key, value) for key, value in document.items() if key != "error")
                wire = JSONResponse(payload).body  # validate Unicode and reject NaN
                if len(wire) <= limit:
                    if (preserve_json_wire and plain_json and next(iter(document)) == "error"
                            and type(error.get("code")) is int and normalized == error):
                        wire = response.body
                    return payload, wire
        except (KeyError, ValueError, TypeError, RecursionError):
            pass
    payload = {"error": fallback}
    return payload, JSONResponse(payload).body


def native_setup_error_body(response: Response) -> bytes:
    """Error JSON for direct SSE after 200 is committed, not a new HTTP response."""
    return _normalize_setup_error(response, MAX_UPSTREAM_ERROR_BYTES, preserve_json_wire=True)[1]


def _native_setup_payload(response: Response) -> dict:
    return _normalize_setup_error(response, _MAX_REPLAY_DIAGNOSTIC_BYTES)[0]


def _acknowledge_native_http(response: Response, request: Request, buf: ResumableBuffer) -> Response:
    # The response is prepared independently of the frontend. Do not consume it
    # at construction, on a failed send, or on an observed silently dropped send.
    response.headers["X-Resume-Id"] = buf.id
    background = BackgroundTasks()
    background.add_task(buf.acknowledge_http_send, ClientConnection.for_request(request))
    if response.background is not None:
        background.tasks.append(response.background)
    response.background = background
    return response


def native_replay_fingerprint(model: str, action: str, query: str, payload: bytes) -> str:
    # 指纹用原始请求体的 sha256：旧实现把已解析的 payload（可达 32MiB，
    # 含 base64 图片）重新 json.dumps 一遍，大请求数百毫秒纯 CPU。
    # 语义同步收窄为「原样重发命中同一缓冲」（与 chat_api 指纹的注释口径
    # 一致）；同一客户端重发的字节序列相同，命中行为不变。
    return "native:" + json.dumps(
        [model, action, sorted(parse_qs(query, keep_blank_values=True).items()),
         hashlib.sha256(payload).hexdigest()], sort_keys=True,
        ensure_ascii=False, separators=(",", ":"))



async def _close_native_response(response: Response) -> None:
    await await_owned_close(stream_response_closer(response)())


async def _pump_native_buffer(buf: ResumableBuffer, response: Response, relay_terminal: _RetainedRelayTerminal) -> None:
    terminal_error = False
    try:
        async for frame in response.body_iterator:
            event = ReplayEvent(frame.decode("utf-8") if isinstance(frame, bytes) else frame)
            terminal_frame = None
            try:
                if not event.has_data:
                    continue
                offer = relay_terminal.take()
                if offer is not None and buf.done:
                    return
                if offer is not None and (error := event.error()):
                    # Any relay-owned error (including local or untyped)
                    # competes with the deadline in the same locked finish.
                    terminal_frame = event
                else:
                    if await buf.append(buf.event_frame(event)) is None:
                        return
                    error = event.error() if offer is None else None
            finally:
                # The accepted numbered receipt is separate. Neither the
                # next read nor cleanup needs the temporary parsing view or raw source.
                del event, frame
            if error:
                code = error.get("code") if isinstance(error, dict) else None
                if offer is None:
                    status = code if type(code) is int and 400 <= code <= 599 else 502
                    provider_code = None
                else:
                    status, provider_code = offer
                typed_provider = provider_code is not None and type(code) is int and code == provider_code
                try:
                    accepted = await buf.finish(
                        "error", error=error, status_code=status, terminal_frame=terminal_frame,
                        native_sdk_error_first=(typed_provider and terminal_frame is not None
                                                and not terminal_frame.raw.startswith('data: {"error":')),
                    )
                finally:
                    del terminal_frame
                terminal_error = buf.status == "error" and buf.status_code != 499
                # A matching wire code alone could come from a local error;
                # only this pump's accepted, non-cancelled provider terminal counts.
                if accepted and terminal_error and typed_provider:
                    _note_native_sse_provider_error(buf.owner_trace, code)
                return
        await buf.finish()
    except (asyncio.CancelledError, TimeoutError):
        raise  # the deadline owner preserves upstream vs total timeout
    except Exception as exc:
        await buf.fail(str(exc), getattr(exc, "code", 502), within_deadline=True)
    finally:
        iterator = response.body_iterator
        close_terminal = getattr(iterator, "aclose_terminal", None)
        if terminal_error and close_terminal is not None:
            # The buffered error is terminal even if no reader remains
            # to observe it. Close the original lease as error, not cancel.
            await await_owned_close(close_terminal("error"))
        else:
            await await_owned_close(iterator.aclose())


def _native_replay_response(request: Request, buf: ResumableBuffer, start: int, new: bool) -> Response:
    headers = {"X-Resume-Id": buf.id, **SSE_NO_BUFFER_HEADERS,
               **({"X-Resumable-Replay": "1"} if not new else {})}
    if buf.native_setup_headers is not None:
        headers.update(buf.native_setup_headers)
        if not new and not resume_cursor(request)[2]:
            # No stream has started on this connection. Preserve the HTTP result
            # for an undelivered retry or explicit Idempotency-Key. A real cursor
            # still addresses the numbered SSE event, not a brand-new HTTP result.
            return _acknowledge_native_http(
                JSONResponse(buf.payload, status_code=buf.status_code, headers=headers), request, buf)
    if _sdk_native_data_only_view(request):
        def render(frame: str) -> str | bytes:
            if frame is buf.native_sdk_error_first_frame:
                raw = frame.encode()
                # Numbering a relay-generated terminal adds only the id line.
                offset = raw.index(b"\ndata: ") + len(b"\ndata: ")
                return escape_sdk_json(_sdk_native_provider_error_frame(raw, offset, len(raw) - 2))
            return escape_sdk_json(data_only_frame(frame))

        return ReplayStreamResponse(request, buf, start, headers=headers, heartbeat_frame=GEMINI_HEARTBEAT_FRAME,
                                    render_frame=render)
    return ReplayStreamResponse(request, buf, start, headers=headers)


async def resumable_native(request: Request, api_key: str, model: str, action: str, query: str, payload: bytes,
                            *, fingerprint: Optional[str] = None, allow_admit: bool = True) -> Optional[Response]:
    if fingerprint is None:
        fingerprint = native_replay_fingerprint(model, action, query, payload)
    try:
        resolved = await resolve_buffer(resumable_store, request, api_key, fingerprint, model=model,
                                        kind="native", allow_admit=allow_admit)
    except (ResumeRequestError, BufferCapacityError) as exc:
        return _native_error(exc.code, str(exc))
    if resolved is None:
        return None  # a lookup cannot allocate a buffer for a fresh request
    buf, new, start, _source = resolved

    if new:
        # The producer owns the final wire bytes, not the reader's original
        # body cache, which can differ after an alias or console rewrite.
        detached = DetachedRequest.from_request(request)
        detached._native_retained_setup_owner = (buf.deadline_monotonic, ref(buf))
        relay_terminal = detached._native_retained_terminal = _RetainedRelayTerminal()

        async def setup():
            try:
                response = await passthrough_request(
                    detached, model, action, query, payload)
                if not isinstance(response, StreamingResponse):
                    if 400 <= response.status_code <= 599:
                        hint = response_retry_after(response)
                        if hint is None and "retry-after" in response.headers:
                            del response.headers["retry-after"]
                        await buf.fail_native_setup(_native_setup_payload(response), hint)
                    else:
                        message = response.body.decode("utf-8", "replace")[:1024]
                        await buf.fail(message, response.status_code, within_deadline=True)
                    return response
                if buf.done:
                    await _close_native_response(response)
                    return _native_error(buf.status_code, buf.error or "响应缓冲已释放。")
                resumable_store.start_pump(
                    buf, lambda: _pump_native_buffer(buf, response, relay_terminal),
                    close=lambda: _close_native_response(response),
                )
                return response
            except _NativeSetupAbandoned:
                return _native_error(buf.status_code, buf.error or "响应缓冲已释放。")
            except GenerationCapacityError as exc:
                # This buffer already has readers, but no provider was contacted.
                # Keep the local HTTP receipt and the original single native event.
                response = _native_error(exc.code, str(exc))
                await buf.fail_native_setup(_native_setup_payload(response), None, upstream=False)
                return response
            except TimeoutError:
                raise  # within_request_deadline classifies this before publishing
            except Exception as exc:
                await buf.fail(str(exc), getattr(exc, "code", 502), within_deadline=True)
                raise

        task = resumable_store.start_pump(buf, setup)
        response = await initial_setup_response(buf, task, SETUP_FAST_WINDOW_SECONDS, on_slow_error=stats.add_error)
        if response is not None and not isinstance(response, StreamingResponse):
            if buf.status_code == response.status_code and buf.done:
                return _acknowledge_native_http(response, request, buf)
            return response
    return _native_replay_response(request, buf, start, new)
