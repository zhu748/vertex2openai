"""Cookie 通道的四条交付路径。

真流式（deliver_stream_frames / deliver_stream_events）、非流式整取
（deliver_collect_response）、生图假流式（deliver_image_frames）与缓冲
假流式（deliver_buffered_frames）。CookieGeneration 是每请求的凭证快照
与交付配置（上下文对象 gen）；本模块函数不共享 self，全部状态经 gen
传递或函数局部持有。请求构造在 cookie_request，事件解析在
cookie_response / cookie_transport。
"""

import asyncio
import json
import time
import traceback
from collections.abc import Iterable, Iterator
from contextlib import aclosing
from itertools import chain

from anti_truncation import buffered_sse
from channel_capabilities import cookie_settings_model
from fastapi.responses import JSONResponse
from media_tasks import run_media_task
from upstreams.cookie_request import build_request_body_async
from dataclasses import dataclass, field
from typing import Any, AsyncIterator, Dict, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    # 仅供类型注解：cookie_proxy 导入本模块，运行期反向导入会成环
    from upstreams.cookie_proxy import CookieGeneration
    from fastapi.responses import Response
    from models import OpenAIRequest

from cookie_auth import BATCH_GRAPHQL_URL, build_headers
from credential_manager import credential_manager
from first_reply import timed_call
from impersonate import open_upstream_client
from logger import log, stats
from json_encoding import LargeJSONResponse, StructuredCompletion
from message_processing import iter_giant_content
from safety_ratings import safety_ratings_presentation
from models import wants_json_output
from signature_destination import UNQUALIFIED, note_accepted_destination
from signature_origin import OriginBatch, is_unrestorable_tool_terminal, publish_completed_origins
from prefill import PrefillDeduper, strip_prefill_overlap
from request_tracking import (
    current_trace,
    record_usage,
    upstream_attempt,
    upstream_chunk,
)
from response_validation import (
    ResponsesProjectionError,
    AntiTruncationError,
    IncompleteResponseError,
    map_finish_reason_to_openai,
    require_finish_reason,
    require_unique_tool_call_ids,
)
from retry_policy import (advisory_fits, is_retryable_exception,
                          response_requests_delay, response_retry_after, retry_after_seconds)
from runtime_state import app_state
from schema_validation import SchemaValidationError
from streaming import HEARTBEAT, HEARTBEAT_FRAME, MAX_ERROR_MESSAGE_CHARS, with_heartbeats
from tool_policy import requires_tool_call
from thought_signatures import (
    ordinary_part_metadata,
    mark_partial_projection,
    thought_signature_extra,
)
from upstream_errors import create_openai_error_response, extract_upstream_error
from upstreams.cookie_response import (
    BODY_EVENT_TYPES,
    FILE_LINK_PROJECTION,
    CompleteTextObjectCursor,
    RawSampler,
    StreamPromptBlock,
    apply_wire_signature,
    CookieCandidateBoundary,
    extract_events,
    has_pending_inline_image,
    make_openai_chunk,
    iter_openai_content_chunks,
    openai_tool_call,
)
from upstreams.cookie_transport import (
    CookieBackoffPolicy,
    QUERY_SIGNATURE_ERROR,
    api_error_details,
    cookie_body_with_supported_thinking,
    copy_cookie_thinking_config,
    is_native_tool_error_response,
    is_native_tool_rejection,
    is_query_signature_error,
    stream_events,
)
from usage import (
    NATIVE_USAGE_COUNTERS,
    estimate_usage,
    make_usage_chunk,
    map_usage,
    merge_usage_metadata,
    messages_prompt_fragments,
)

_THINKING_RUNAWAY_HINT = (
    "仅凭没有正文无法判断思考档位是否过高。请核对请求详情里的结束原因和思考档位："
    "“跟随请求”时才可能采用前端的 reasoning_effort；“强制用上方档位”会忽略它。"
)
_NO_BODY_HINT = "详情见控制台“运行日志”；未保留响应样本时只显示诊断信息。"


def _choice_frame(gen: "CookieGeneration", **delta: Any) -> str:
    return make_openai_chunk(gen.response_id, gen.model_display, created=gen.response_created, **delta)


def _has_reply_text(text: str) -> bool:
    """Check the joined reply without creating a stripped copy of a large response."""
    if type(text) is str:
        return bool(text) and not text.isspace()
    return bool(text.strip())


def _no_body_detail(finish_raw: Optional[str], blocked_msg: Optional[str]) -> str:
    """无正文诊断前缀：结束原因 + promptFeedback 拦截说明（三条路径共用）。"""
    detail = f"finishReason={finish_raw or '无'}"
    if blocked_msg:
        detail += f"；promptFeedback 拦截：{blocked_msg}"
    return detail


def _no_body_desc_hint(has_thought: bool, strip_thoughts: bool) -> tuple:
    """无正文时的 (描述, 处置提示)：只有思考 → 核对档位，完全为空 → 通用提示。"""
    desc = "只返回了思考、未返回正文" if has_thought else "未返回任何内容"
    return desc, (
        _THINKING_RUNAWAY_HINT
        if (has_thought and not strip_thoughts)
        else _NO_BODY_HINT
    )


def _keeps_decoded_reasoning(gen: "CookieGeneration") -> bool:
    """小猫套壳把预设的 ``think_nya`` 解码成本地思考事件。

    ``strip_thoughts`` 只针对上游原生思考（batchGraphql 忽略
    includeThoughts=false）：开启时上游思考已被抽成 hidden_thought 事件，
    流里剩下的 ``thought`` 事件只可能来自本地解码的 think_nya，不该一起丢掉。
    """
    transport = getattr(gen, "text_transport", None)
    return bool(transport is not None and getattr(transport, "think_to_reasoning", False))


def _no_body_outcome(
    finish_raw: Optional[str], blocked_msg: Optional[str], has_thought: bool, strip_thoughts: bool
) -> tuple:
    """无正文收尾的统一四元组（流式/非流式共用）：

    (日志描述, 诊断detail, 客户端提示文案, finish_reason)。
    content_filter 判定与提示文案在两条交付路径上必须一字不差。
    """
    detail = _no_body_detail(finish_raw, blocked_msg)
    desc, hint = _no_body_desc_hint(has_thought, strip_thoughts)
    finish = "content_filter" if blocked_msg else map_finish_reason_to_openai(finish_raw)
    if finish == "tool_calls":
        raise IncompleteResponseError("上游标记工具调用结束，但未返回任何工具调用。")
    notice = f"[Studio 提示] 上游{desc}（{detail}）。{hint}"
    return desc, detail, notice, finish


class RequestBodyCache:
    """batchGraphql 请求体的「原生 / 降级」两形态缓存（流式与非流式共用）。

    构建内部含远程图片下载 + PIL 压缩，旧实现每次重试都重建 = 反复下载
    同一批图片；重试发同一个 body 本就是重试语义。降级形态惰性构建：
    原生函数 Schema 首次被拒才建，同时把降级模式锁定到后续重试。
    """

    def __init__(
        self,
        project_id: str,
        base_model_name: str,
        request_obj: "OpenAIRequest",
        *,
        prefill_active: bool,
        force_search: bool,
        resolved_thinking: dict | None = None,
        sampling_settings: dict | None = None,
        real_stream: bool | None = None,
    ):
        self._args = (project_id, base_model_name, request_obj)
        self._prefill_active = prefill_active
        self._force_search = force_search
        self._resolved_thinking = resolved_thinking
        self._sampling_settings = sampling_settings
        self._real_stream = real_stream
        self._cache: Dict[str, dict] = {}
        self.native_latched = False

    async def get(self, native: bool) -> dict:
        key = "native" if native else "degraded"
        if key not in self._cache:
            self._cache[key] = await build_request_body_async(
                *self._args,
                prefill_active=self._prefill_active,
                force_search=self._force_search,
                native_tools=native,
                resolved_thinking=self._resolved_thinking, settings=self._sampling_settings,
                real_stream=self._real_stream,
            )
        return self._cache[key]

    async def degraded(self) -> dict:
        """取降级 body，并把本次及后续重试锁定为降级模式。"""
        self.native_latched = True
        return await self.get(False)


def _body_cache_for(gen: "CookieGeneration") -> RequestBodyCache:
    """四条交付路径共用的请求体缓存构造。

    生图整取（collect_image_response）走单形态构建不带降级，不经本缓存。
    """
    return RequestBodyCache(
        gen.project_id,
        gen.base_model_name,
        gen.request_obj,
        prefill_active=gen.prefill_active,
        force_search=gen.force_builtin_search,
        resolved_thinking=gen.resolved_thinking, sampling_settings=gen.sampling_settings, real_stream=gen.mode == "stream",
    )


async def _attempt_context(gen: "CookieGeneration", body_cache: RequestBodyCache) -> tuple:
    """单次尝试的 (body, fallback_body, req_headers) 装配。

    body 按「原生未锁定」取形态；降级 body 惰性构建（原生 Schema 首次
    被拒才建），degraded() 会把降级模式锁定到后续重试；请求头构建与
    调试日志同构，流式与非流式共用同一口径。
    """
    use_native_tools = not body_cache.native_latched
    body = await body_cache.get(use_native_tools)
    # 降级 body 惰性构建（原生 Schema 首次被拒才建）；
    # degraded() 会把降级模式锁定到后续重试。
    fallback_body = (
        body_cache.degraded
        if gen.native_custom_tools
        and not requires_tool_call(gen.request_obj.tool_choice)
        and use_native_tools
        and not gen.text_transport
        else None
    )
    req_headers = build_headers(gen.cookie_str)
    if gen.cookie_debug:
        log.info(
            f"🔎 [Studio 调试] 出站 generationConfig: "
            f"{json.dumps(body['variables'].get('generationConfig', {}), ensure_ascii=False)}"
        )
    return body, fallback_body, req_headers


# 重试预算与退避策略统一由 cookie_transport.CookieBackoffPolicy 提供；保留旧私有别名兼容既有引用。
_BackoffPolicy = CookieBackoffPolicy


async def _post_whole_response(model: str, client_kwargs: dict, headers: dict, body: dict) -> Any:
    """Send one complete Cookie request and release its client lease at completion."""
    async with open_upstream_client(client_kwargs) as client:
        upstream_attempt()
        return await timed_call(model, client.post(BATCH_GRAPHQL_URL, headers=headers, json=body), whole_call=True)


def _http_error_detail(response: Any, limit: int) -> str:
    diagnostic = response.text
    if response.status_code == 400 and is_query_signature_error(diagnostic):
        return QUERY_SIGNATURE_ERROR
    return diagnostic[:limit]


def _client_gone(message: str = "客户端已断开连接。") -> JSONResponse:
    """499 断连响应（非流式/流式/生图/缓冲交付路径共用同一形态；
    2026-11 审查收敛：此前四处逐字重复同一 JSONResponse 块）。"""
    return JSONResponse(
        status_code=499,
        content=create_openai_error_response(499, message, "client_closed_request"),
    )


# 生图收集内部的断连错误字典统一带 code 499——消费方
# （image_frames）按 res.get("code", 502) 取状态码，缺 code 字段时
# 客户端断开被呈现为 502 上游错误，污染错误归因与大盘计数。
_CLIENT_GONE_RESULT = {"kind": "error", "code": 499, "message": "客户端已断开连接。"}



def _final_usage(
    usage_meta: Optional[dict], request_obj: "OpenAIRequest",
    completion_text: str | Iterable[str], reasoning_text: str = "",
) -> dict:
    """Prefer provider usage; only walk text fragments if estimating."""
    if usage_meta is None and app_state.get_setting("usage_estimation", False):
        prompt = messages_prompt_fragments(getattr(request_obj, "messages", None) or [])
        if reasoning_text:
            fragments = (completion_text,) if isinstance(completion_text, str) else completion_text
            completion_text = chain(fragments, ("\n", reasoning_text))
        estimated = estimate_usage(prompt, completion_text)
        if estimated["total_tokens"]:
            return estimated
    return map_usage(usage_meta)


def _has_traced_chat_usage(metadata: dict | None) -> bool:
    """Only normalized provider counters, including explicit zero, are measured."""
    trace = current_trace.get()
    return bool(metadata and trace and trace.data["path"] == "/v1/chat/completions"
                and any(key in metadata for key in NATIVE_USAGE_COUNTERS.values()))


def _stream_usage_fragments(prefix: str, ordinary: list) -> Iterator[str]:
    # The character estimator is order-independent: count actual text and
    # thoughts once, plus the whole-response separator before nonempty reasoning.
    # Transport/Part boundaries and empty signature or image slots add nothing.
    yield prefix
    separated = False
    for part in ordinary:
        text = part["text"]
        if text:
            if part["kind"] == "thought" and not separated:
                yield "\n"
                separated = True
            yield text


def _image_error(gen: "CookieGeneration", code: int, message: str, hint: str | None) -> dict:
    if code in (401, 403) and gen.account_id:
        credential_manager.record_cookie_auth_failure(gen.account_id, credential=gen.record)
    return {"kind": "error", "code": code, "message": message, "retry_after": hint}


def _image_result(st: "_WholeBodyState") -> dict:
    if not _has_reply_text(st.full_text):
        detail = _no_body_detail(st.finish_raw, st.blocked_msg)
        log.info(f"🔎 [Studio 诊断] 生图无正文（{detail}）：\n{st.sampler.dump()}")
        return {"kind": "error", "message": f"上游未返回图片/正文（{detail}）。{_NO_BODY_HINT}"}

    require_finish_reason(st.finish_raw)
    extra = st.message_extra
    if extra is not None or st.partial_file_link:
        if extra is None:
            extra = {"google": {}}
        extra["google"]["ordinary_parts"] = st.ordinary_metadata
    if st.partial_projection:
        extra = mark_partial_projection(extra)
    return {
        "kind": "ok",
        "extra_content": extra,
        "full_text": st.full_text + st.safety_html,
        "reasoning_text": st.reasoning_text,
        "finish_reason": map_finish_reason_to_openai(st.finish_raw),
        "usage_meta": st.usage_meta,
    }


async def collect_image_response(gen: "CookieGeneration") -> dict:
    """Build media once per generation and refresh timestamped headers on each attempt."""
    if await gen.fastapi_request.is_disconnected():
        return dict(_CLIENT_GONE_RESULT)
    body = await build_request_body_async(
        gen.project_id, gen.base_model_name, gen.request_obj,
        prefill_active=gen.prefill_active, force_search=gen.force_builtin_search,
        resolved_thinking=gen.resolved_thinking,
    )
    backoff = _BackoffPolicy.from_gen(gen)
    for attempt in range(gen.retry_max + 1):
        if await gen.fastapi_request.is_disconnected():
            return dict(_CLIENT_GONE_RESULT)
        if attempt:
            stats.add_retry()
        try:
            headers = build_headers(gen.cookie_str)
            if not headers:
                return {"kind": "error", "code": 401, "message": "Cookie 中未找到 SAPISID，无法计算认证头。"}
            response = await _post_whole_response(gen.base_model_name, gen.client_kwargs, headers, body)
            hint = response_retry_after(response)
            status = response.status_code
            if status != 200:
                if not backoff.allows_status(status, attempt, hint):
                    return _image_error(gen, status, f"HTTP {status}: {_http_error_detail(response, 300)}", hint)
                message = f"HTTP {status}: {response.text[:200]}"
                label = f"HTTP {status}（生图）"
                del response
            else:
                # Release the large byte buffer before decoding image data.
                text = response.text
                del response
                st = await _collect_whole_body(gen.request_obj, gen.strip_thoughts, text, None)
                del text
                if st.api_error is None:
                    return _image_result(st)
                status, message = st.api_error_status, st.api_error
                if not message or not backoff.allows_status(status, attempt, hint):
                    return _image_error(gen, status, message, hint)
                label = "生图 429/限流"
                del st
        except Exception as exc:
            if not is_retryable_exception(exc) or attempt >= gen.retry_max:
                code, _ = extract_upstream_error(exc)
                return {"kind": "error", "code": code, "message": f"batchGraphql proxy error: {exc}"}
            message, label, hint = str(exc), "生图异常", None

        if not await backoff.wait(attempt, retry_after=hint, error=message, label=label):
            return dict(_CLIENT_GONE_RESULT)
    return {"kind": "error", "message": "重试多次仍失败。"}


async def deliver_image_frames(gen: "CookieGeneration") -> AsyncIterator[str]:

    if await gen.fastapi_request.is_disconnected():
        return
    log.info(
        f"🖼️ [生图保护] 图片模型 {gen.base_model_name} 已自动切换为假流式输出（Cookie 通道），生成期间持续保活。"
    )
    # 生图和重试等待期间也持续发心跳，避免前端或中间层按空闲超时断开。
    # 首心跳行为与 stream_frames / buffered_frames 保持一致。
    yield HEARTBEAT_FRAME
    collect_task = asyncio.create_task(collect_image_response(gen))
    try:
        while True:
            done, _pending = await asyncio.wait({collect_task}, timeout=10.0)
            if done:
                break
            if await gen.fastapi_request.is_disconnected():
                log.info("ℹ️ [Studio] 客户端已断开连接，取消生图收集。")
                return
            yield HEARTBEAT_FRAME
        try:
            res = collect_task.result()
        except asyncio.CancelledError:
            raise
        except SchemaValidationError as exc:
            res = {"kind": "error", "code": 400, "message": str(exc), "error_type": "invalid_request_error"}
        except Exception as e:
            res = {
                "kind": "error",
                "code": 502,
                "message": f"batchGraphql proxy error: {type(e).__name__}: {e}",
            }
        yield _choice_frame(gen, role="assistant")
        if res.get("kind") != "ok":
            stats.add_error()
            log.error(f"[Studio] 生图失败 | {res.get('message', '')[:300]}")
            for frame in _error_done_frames(
                res.get("code", 502), res.get("message", "生图失败"),
                res.get("error_type") or "upstream_error", retry_after=res.get("retry_after"),
            ):
                yield frame
            return
        full_text = res.get("full_text") or ""
        if gen.prefill_text:
            full_text = gen.prefill_text + strip_prefill_overlap(
                gen.prefill_text, full_text
            )
        if res.get("reasoning_text") and not gen.strip_thoughts:
            for piece in iter_giant_content(res["reasoning_text"]):
                yield _choice_frame(gen, reasoning_content=piece)
        # 整张图作为单个 chunk 发出（≤1MiB 小图）；超大 4K base64
        # 改为 256KiB 增量帧：单帧会在序列化/编码瞬间再造三份全量拷贝，
        # 512MB 容器（Render 免费档）叠加解析链会被 OOMKill。切片拼接
        # 结果与单帧逐字节一致，客户端按 delta 拼接语义无感。
        # 惰性分帧：不物化整张帧表（4K base64 三份全量拷贝叠加会
        # OOMKill 512MB 容器），逐帧按需产出。
        for _frame in iter_openai_content_chunks(
            gen.response_id, gen.model_display, content=full_text or " ", created=gen.response_created
        ):
            yield _frame
        if res.get("extra_content"):
            yield _choice_frame(gen, extra_content=res["extra_content"])
        stats.add_success()
        credential_manager.record_cookie_success(
            gen.account_id, credential=gen.record
        )
        # 生图正文是 base64 data URL，字符估算失真极大，不做 usage 估算
        usage = map_usage(res.get("usage_meta"))
        if gen.want_usage:
            yield make_usage_chunk(gen.response_id, gen.model_display, usage, created=gen.response_created)
        yield _choice_frame(gen, finish_reason=res.get("finish_reason", "stop"))
        yield "data: [DONE]\n\n"
        log.info(f"[Studio] {gen.base_model_name} | 生图假流式完成")
    finally:
        # 生成器被提前关闭（断连/停机/缓冲淘汰都会 aclose 本生成器，
        # GeneratorExit 打进 asyncio.wait 的挂起点）时必须收尸：
        # 孤儿任务会带着完整重试循环（retry_max × 退避）继续打上游，
        # 浪费配额且此时并发名额已归还，完全绕过 upstream_max_concurrency。
        if not collect_task.done():
            collect_task.cancel()
        await asyncio.gather(collect_task, return_exceptions=True)



def _record_output_slot(metadata: list, order: list, kind: str, text: str) -> int:
    index = len(metadata)
    order.append({"type": "ordinary", "index": index})
    if kind in ("image", "thought_image"):
        # The image lives only once in content or reasoning_content.
        metadata.append(ordinary_part_metadata("image", "", None, thought=kind == "thought_image"))
    else:
        metadata.append(ordinary_part_metadata(kind, text, None))
    return index


class _StreamAttemptState:
    """单次流式尝试的事件计量。

    每次尝试全新构造，与旧实现的循环内局部变量一一对应；重试决策
    （retry_error）与终态标记（terminated）由事件循环子生成器写入，
    编排壳 deliver_stream_events 读取。
    """

    def __init__(self, gen: "CookieGeneration"):
        self.has_yielded = False  # 是否已向客户端输出过帧
        self.prefill_sent = False  # 预填充先行帧独立闸
        self.got_text = False  # 是否收到过“正文”（text/image）
        self.got_thought = False  # 是否收到过思考
        self.got_tool_call = False
        self.got_wire_signature = False  # 是否收到过 thoughtSignature 事件
        self.tool_call_index = 0
        self.partial_projection = self.partial_file_link = False
        self.signature_origin = OriginBatch(gen.request_obj._signature_output_prefix)
        self.ordinary_metadata = []
        self.part_order = []
        self.usage_meta = None
        self.blocked_usage = None
        self.finish_raw = None
        self.blocked_msg = None
        self.sampler = RawSampler()
        self.deduper = PrefillDeduper(gen.prefill_text)
        self.prefill_slots: list[tuple[int, int]] = []
        self.omitted_text_slots: set[int] = set()
        self.pending_safety_html = ""
        self.retry_error = None  # 非 None = 本次尝试应重试（携错误对象）
        self.terminated = False  # 已发出错误帧 + [DONE]，交付就此结束
        self.tag_stopped = False  # 命中自定义截停标签且无确认最终用量时不伪造估算用量

    def note_block(self, block: str | StreamPromptBlock) -> None:
        if isinstance(block, StreamPromptBlock):
            self.blocked_msg = block.message
            self.blocked_usage = block.usage
        else:
            self.blocked_msg = block

    def refusal_usage(self) -> dict | None:
        # Keep the existing cumulative snapshot, if it has a real count.
        # A same-record prompt block only supplies public refusal usage.
        if self.usage_meta and any(key in self.usage_meta for key in NATIVE_USAGE_COUNTERS.values()):
            return self.usage_meta
        return self.blocked_usage or self.usage_meta

    def record_ordinary(self, kind: str, text: str) -> int:
        return _record_output_slot(self.ordinary_metadata, self.part_order, kind, text)

    def feed_text(self, text: str) -> str:
        if self.deduper.done:
            self.record_ordinary("text", text)
            return text
        # Reserve this source's position even if prefill delays or removes it.
        self.prefill_slots.append((self.record_ordinary("text", ""), len(text)))
        out = self.deduper.feed(text)
        if self.deduper.done:
            self.resolve_prefill_slots(out)
        return out

    def resolve_prefill_slots(self, text: str) -> None:
        # Dedup only removes a prefix: distribute the surviving suffix back to
        # its original source parts, including parts interrupted by tool calls.
        end = len(text)
        for index, width in reversed(self.prefill_slots):
            start = max(0, end - width)
            if start < end:
                self.ordinary_metadata[index]["text"] = text[start:end]
            else:
                self.omitted_text_slots.add(index)
            end = start
        self.prefill_slots.clear()

    def compact_ordinary(self) -> None:
        if not self.omitted_text_slots:
            return
        metadata, order = [], []
        for slot in self.part_order:
            if slot["type"] == "ordinary":
                index = slot["index"]
                part = self.ordinary_metadata[index]
                if index in self.omitted_text_slots:
                    if not part.get("thought_signature"):
                        continue
                    part["kind"] = "signature_only"
                slot["index"] = len(metadata)
                metadata.append(part)
            order.append(slot)
        self.ordinary_metadata, self.part_order = metadata, order


def _ensure_role_frames(gen: "CookieGeneration", st: "_StreamAttemptState", *, announce: bool) -> list:
    """连接建立首帧（role chunk）与 ⚡ 日志。

    function_call / thought_signature / 正文三类事件与正常收尾共用形态；
    announce 保留旧口径——签名先到与纯收尾补帧不打「连接建立」日志。
    预填充先行帧不在此处（见 _ensure_prefill_frames）。
    """
    if st.has_yielded:
        return []
    st.has_yielded = True
    if announce:
        log.info(
            f"⚡ [Studio] {gen.base_model_name} | 连接建立，正在实时流式输出..."
        )
    return [_choice_frame(gen, role="assistant")]


def _ensure_prefill_frames(gen: "CookieGeneration", st: "_StreamAttemptState") -> list:
    """预填充先行帧的一次性闸门。

    旧实现把「是否已发 prefill」隐式折叠进 has_yielded：签名 / 工具
    事件先到时置真但从未发过 prefill，后续正文分支被 has_yielded 挡
    住，预填充文本整段丢失——与 Express 通道（签名暂存 pending_gate，
    首个可见内容前冲刷后发 prefill）行为分叉。独立闸门规则：
    - 签名先到：先出签名帧（不动 prefill 闸）；
    - 首个可见内容（正文 / 思考 / 图片 / 工具调用 / 纯收尾补帧）前：
      先发 prefill 再发内容，恰好一次，跨分支防回归。
    """
    if not gen.prefill_text or st.prefill_sent:
        return []
    st.prefill_sent = True
    # 预填充智能兼容：先把预填充文本作为回复开头发出
    return [_choice_frame(gen, content=gen.prefill_text)]


def _cookie_error_payload(code: int, message: str, error_type: str = "upstream_error", *,
                          retry_after: Optional[str] = None) -> dict:
    error = create_openai_error_response(code, message, error_type)
    # Committed streams cannot send a new HTTP header. Preserve the verified
    # hint in the same error field as our other OpenAI-compatible adapter.
    if retry_after is not None:
        error["error"]["retry_after"] = retry_after
    return error


def _error_done_frames(
    code: int,
    message: Any,
    error_type: str = "upstream_error",
    *,
    retry_after: Optional[str] = None,
) -> list[str]:
    """错误帧 + [DONE] 两连帧（各错误终点路径共用）。

    统一走 create_openai_error_response 拿到凭据脱敏与标准形状，消息按
    MAX_ERROR_MESSAGE_CHARS 截断防巨型帧；支持指定 error_type 与显式 retry_after。
    """
    hint = retry_after if retry_after is not None else getattr(message, "retry_after", None)
    error = _cookie_error_payload(
        code, str(message)[:MAX_ERROR_MESSAGE_CHARS], error_type, retry_after=hint,
    )
    return [
        "data: " + json.dumps(error, ensure_ascii=False) + "\n\n",
        "data: [DONE]\n\n",
    ]


def _safety_before_error_frames(gen: "CookieGeneration", st: "_StreamAttemptState") -> list:
    """终止前依次发送预填充和暂存的安全评分，避免错误帧吞掉评分。"""
    if not st.pending_safety_html:
        return []
    frames = []
    frames.extend(_ensure_role_frames(gen, st, announce=False))
    # 终点路径：预填充若还没发也一并冲刷（流到此结束，不再有机会）。
    frames.extend(_ensure_prefill_frames(gen, st))
    frames.append(_choice_frame(gen, content=st.pending_safety_html))
    st.pending_safety_html = ""
    return frames


def _stream_failure_frames(gen: "CookieGeneration", st: _StreamAttemptState,
                           status: str, data: Any) -> Iterator[str]:
    """调用方已排除重试。保留各类错误的通知和鉴权副作用，统一结束帧顺序。"""
    if status == "api_error_text":
        yield from _ensure_role_frames(gen, st, announce=True)
        yield from _ensure_prefill_frames(gen, st)
    stats.add_error()
    code = 502
    if status == "transport_error":
        log.error(f"[抗截断] {data}")
    elif status == "api_error_text":
        yield _choice_frame(gen, content=f"\n[Studio API 错误] {data}")
    elif status == "cookie_error":
        credential_manager.record_cookie_auth_failure(gen.account_id, credential=gen.record)
        code = getattr(data, "status_code", None) or 403
    else:
        default_code = 429 if status == "retryable_error" else 502
        code = getattr(data, "status_code", None) or default_code
        log.error(f"[Studio] HTTP {code} | {str(data)[:300]}")
    yield from _safety_before_error_frames(gen, st)
    yield from _error_done_frames(code, data)
    st.terminated = True


def _apply_stream_meta_event(gen: "CookieGeneration", st: _StreamAttemptState, status: str, data: Any) -> None:
    if status == "finish":
        st.finish_raw = data
    elif status == "safety":
        # 去重器吐出最后一段正文后再发布安全评分。
        st.pending_safety_html = safety_ratings_presentation(
            data, structured_output=wants_json_output(gen.request_obj)
        )
    elif status == "usage":
        st.usage_meta = merge_usage_metadata(st.usage_meta, data)
    elif status == "tag_stop_cutoff":
        st.tag_stopped = True


def _thought_signature_frames(gen: "CookieGeneration", st: _StreamAttemptState,
                              data: dict, preceding_kind: str | None) -> list[str]:
    # extract_events emits a part's signature immediately after its
    # source. A filtered thought has no visible slot to attach to.
    part_kind = data.get("part_kind")
    if not data.get("empty_part") and (preceding_kind is None or part_kind != preceding_kind):
        part_kind = "signature_only"
        data = {**data, "part_kind": part_kind}
    signature = apply_wire_signature(data, st.ordinary_metadata, st.part_order)
    if signature:
        st.got_wire_signature = True
    if part_kind == "text" and len(st.ordinary_metadata) - 1 in st.omitted_text_slots:
        part_kind = "signature_only"
    extra = thought_signature_extra(signature, part_kind)
    if not extra:
        return []
    # 完整拓扑只在收尾时发送，避免逐帧重复全部历史。
    return [*_ensure_role_frames(gen, st, announce=False), _choice_frame(gen, extra_content=extra)]


def _content_source_kind(status: str) -> str | None:
    if status in ("thought", "thought_image"):
        return "image" if status == "thought_image" else "thought"
    if status == "image":
        return "image"
    return "text" if status == "text" else None


def _stream_content_event(gen: "CookieGeneration", st: _StreamAttemptState, status: str, data: Any) -> Iterator[str]:
    """发射单个工具调用或正文/思考/图像事件帧（保持逐片惰性产出）。"""
    if status == "function_call":
        tool_payload = openai_tool_call(gen.response_id, st.tool_call_index, data)
        st.signature_origin.add(tool_payload)
        tool_payload["index"] = st.tool_call_index
        st.part_order.append({"type": "tool_call", "index": st.tool_call_index})
        yield _choice_frame(gen, tool_calls=[tool_payload])
        st.tool_call_index += 1
        st.got_tool_call = True
    elif status in ("thought", "thought_image"):
        st.record_ordinary(status, data)
        for piece in iter_giant_content(data):
            yield _choice_frame(gen, reasoning_content=piece)
    elif status == "image":
        st.got_text = True
        st.record_ordinary("image", "")
        # 超大生图 base64 分帧发射（同整取路径）；小图保持单帧。
        yield from iter_openai_content_chunks(
            gen.response_id, gen.model_display, content=data, created=gen.response_created,
        )
    else:  # text（经过预填充去重器）
        st.got_text = True
        out = st.feed_text(data)
        if out:
            yield _choice_frame(gen, content=out)


async def _stream_attempt_frames(
    gen: "CookieGeneration", events: AsyncIterator, st: _StreamAttemptState, attempt: int,
) -> AsyncIterator[str]:
    """消费单次尝试。首帧前可交回重试，发出错误终帧后跳过正常收尾。"""
    source_kind: str | None = None
    async for status, data in events:
        preceding_kind, source_kind = source_kind, None
        if status in ("transport_error", "api_error_text", "cookie_error", "retryable_error", "fatal_error"):
            if (status == "retryable_error" and not st.has_yielded and attempt < gen.retry_max
                    and advisory_fits(getattr(data, "retry_after", None), gen.fastapi_request)):
                st.retry_error = data
                return
            for frame in _stream_failure_frames(gen, st, status, data):
                yield frame
            return

        # 思考剥离：batchGraphql 忽略 includeThoughts，这里按解析出的配置主动丢弃思考块
        if status in ("thought", "thought_image", "hidden_thought"):
            st.got_thought = True
            if status == "hidden_thought" or (
                gen.strip_thoughts and not _keeps_decoded_reasoning(gen)
            ):
                continue  # 不建连、不输出，等真正的正文

        if status in ("function_call", "text", "thought", "image", "thought_image"):
            for frame in _ensure_role_frames(gen, st, announce=True):
                yield frame
            for frame in _ensure_prefill_frames(gen, st):
                yield frame
            source_kind = _content_source_kind(status)
            for frame in _stream_content_event(gen, st, status, data):
                yield frame
        elif status == "unprojected_native_part":
            st.partial_projection = True
            st.partial_file_link |= data == FILE_LINK_PROJECTION
            st.signature_origin.reject_topology()
        elif status == "thought_signature":
            for frame in _thought_signature_frames(gen, st, data, preceding_kind):
                yield frame
        elif status == "blocked":
            st.note_block(data)
            if gen.text_transport and type(data) is StreamPromptBlock and data.before_generation:
                # The existing upstream stream ends at this prompt refusal. No
                # candidate was received, so there is no private call to finish.
                return
        else:
            _apply_stream_meta_event(gen, st, status, data)


@dataclass
class _CookieStreamTail:
    """流式收尾分支产物：结束段帧、usage 估算前缀与终态元数据。"""

    frames: list[str]
    usage_prefix: str
    usage_meta: Optional[dict]
    finish_reason: str


def _stream_topology_extra(st: _StreamAttemptState) -> Optional[dict]:
    """收尾时的一次性完整拓扑快照（ordinary_parts + part_order + 末位签名）。"""
    extra = None
    if st.ordinary_metadata and (st.got_tool_call or st.got_wire_signature or st.partial_file_link):
        google = {
            "ordinary_parts": list(st.ordinary_metadata),
            "part_order": list(st.part_order),
        }
        last_signed = next(
            (item for item in reversed(st.ordinary_metadata) if item.get("thought_signature")),
            None,
        )
        if last_signed:
            google["thought_signature"] = last_signed["thought_signature"]
            google["thought_signature_part"] = last_signed["kind"]
        extra = {"google": google}
    if st.partial_projection:
        extra = mark_partial_projection(extra)
    return extra


def _cookie_stream_success_tail(gen: "CookieGeneration", st: _StreamAttemptState) -> _CookieStreamTail:
    """有正文或工具调用的正常收尾分支（成功记账 + 拓扑终帧 + 结束原因）。"""
    stats.add_success()
    credential_manager.record_cookie_success(gen.account_id, credential=gen.record)
    frames: list[str] = []
    extra = _stream_topology_extra(st)
    if extra:
        frames.append(_choice_frame(gen, extra_content=extra))
    finish_reason = map_finish_reason_to_openai(st.finish_raw, has_tool_calls=st.got_tool_call)
    frames.append(_choice_frame(gen, finish_reason=finish_reason))
    usage_prefix = gen.prefill_text if st.got_text else ""
    return _CookieStreamTail(frames, usage_prefix, st.usage_meta, finish_reason)


def _cookie_stream_no_body_tail(gen: "CookieGeneration", st: _StreamAttemptState) -> _CookieStreamTail:
    """无正文分支：明确告知客户端诊断提示，并按 Cookie 健康不变量记账。"""
    desc, detail, notice, finish_reason = _no_body_outcome(
        st.finish_raw, st.blocked_msg, st.got_thought, gen.strip_thoughts,
    )
    stats.add_error()
    # 收到过思考即证明 Cookie 有效：无正文分支不记成功，但必须清零该账号的失败计数——
    # 否则上游正常返回、仅正文被剥离/安全拦截的账号会因历史失败累计被误冷却，
    # 多 Cookie 池下可用账号被静默摘除。
    if st.got_thought:
        credential_manager.record_cookie_success(gen.account_id, credential=gen.record)
    log.error(f"❌ [Studio] {gen.base_model_name} | 上游{desc}（{detail}）")
    log.info(f"[Studio 诊断]\n{st.sampler.dump()}")
    frames = [
        _choice_frame(gen, content=f"\n{notice}"),
        _choice_frame(gen, finish_reason=finish_reason),
    ]
    return _CookieStreamTail(frames, notice, st.refusal_usage(), finish_reason)


async def _finalize_cookie_stream(
    gen: "CookieGeneration", st: _StreamAttemptState,
) -> AsyncIterator[str]:
    """流式正常收尾：role 补帧 / 去重尾段 / 安全分 / 拓扑终帧 / 结束帧 / usage / [DONE]。

    无正文分支给出可见诊断而非静默关流；成功分支在存在工具调用或
    签名元数据时一次性携带完整 ordinary_parts + part_order 终帧拓扑，
    使拓扑流量保持线性。
    """
    for frame in _ensure_role_frames(gen, st, announce=False):
        yield frame
    # 纯收尾补帧（无任何可见内容）：预填充仍需发出（独立闸与签名先到场景一致）。
    for frame in _ensure_prefill_frames(gen, st):
        yield frame

    # 预填充去重器里可能还攒着开头的一小段（短回复场景）
    tail_text = st.deduper.flush()
    st.resolve_prefill_slots(tail_text)
    st.compact_ordinary()
    if tail_text:
        yield _choice_frame(gen, content=tail_text)

    # 安全分在正文（含去重尾段）之后、结束帧之前输出，
    # 与非流式路径 content_value = full_text + safety_html 的顺序一致。
    if st.pending_safety_html:
        yield _choice_frame(gen, content=st.pending_safety_html)

    if st.got_text or st.got_tool_call:
        tail = _cookie_stream_success_tail(gen, st)
    else:
        tail = _cookie_stream_no_body_tail(gen, st)
    for frame in tail.frames:
        yield frame
    usage_prefix, usage_meta, finish_reason = tail.usage_prefix, tail.usage_meta, tail.finish_reason

    if gen.want_usage and not (st.tag_stopped and not st.usage_meta):
        usage = _final_usage(usage_meta, gen.request_obj,
                             _stream_usage_fragments(usage_prefix, st.ordinary_metadata))
        yield make_usage_chunk(gen.response_id, gen.model_display, usage, created=gen.response_created)
    else:
        usage = None

    destination = getattr(gen, "signature_destination", UNQUALIFIED)
    note_accepted_destination(gen.request_obj, destination)
    if (finish_reason == "tool_calls" or is_unrestorable_tool_terminal(finish_reason)) and (
            not gen.prefill_text and not st.pending_safety_html):
        st.signature_origin.finish_plain_parts(st.ordinary_metadata, st.part_order, finish_reason=finish_reason,
                                               stage_origin=gen.request_obj._stage_signature_origin,
                                               destination=destination)
    if _has_traced_chat_usage(st.usage_meta):
        # This attempt reached its normal terminal. The SSE usage chunk is
        # optional, but measured usage is upstream trace evidence either way.
        record_usage(usage if usage is not None else map_usage(st.usage_meta))
    yield "data: [DONE]\n\n"

    elapsed = time.time() - gen.start_time
    if st.got_text or st.got_tool_call:
        log.info(
            f"✅ [Studio] {gen.base_model_name} | 流式传输顺利完毕 | 耗时 {elapsed:.1f}s"
        )


async def deliver_stream_events(gen: "CookieGeneration") -> AsyncIterator[str]:
    """Cookie 真流式交付的编排壳（仅负责重试循环）。

    事件→帧在 _stream_attempt_frames，正常收尾在 _finalize_cookie_stream；
    单次尝试的状态经 _StreamAttemptState 传递。
    """
    body_cache = _body_cache_for(gen)
    backoff = _BackoffPolicy.from_gen(gen)
    settings_model = cookie_settings_model(gen.model_display, gen.project_id, gen.base_model_name)

    for attempt in range(gen.retry_max + 1):
        # 客户端已断开则立即停止，避免无谓的上游调用与重试
        if await gen.fastapi_request.is_disconnected():
            log.info("ℹ️ [Studio] 客户端已断开连接，停止流式重试。")
            return
        if attempt:
            stats.add_retry()

        body, fallback_body, req_headers = await _attempt_context(gen, body_cache)
        st = _StreamAttemptState(gen)

        async with open_upstream_client(gen.client_kwargs) as client:
            # 消费实时生成器（原始事件 → OpenAI chunk）
            events = stream_events(
                client,
                req_headers,
                body,
                sampler=st.sampler,
                fallback_body=fallback_body,
                model=settings_model,
                strip_thoughts=gen.strip_thoughts,
            )
            if gen.text_transport:
                events = gen.text_transport.decoder().cookie_stream(events)
            try:
                async for frame in _stream_attempt_frames(gen, events, st, attempt):
                    yield frame
            finally:
                await events.aclose()

        # Upstream events and their client lease are closed before backoff or final framing.
        if st.retry_error is not None:
            if await gen.fastapi_request.is_disconnected():
                log.info("ℹ️ [Studio] 客户端已断开连接，取消后续重试。")
                return
            async for hb in backoff.heartbeats(
                attempt, error=str(st.retry_error), label="可重试拥堵/限流",
                retry_after=getattr(st.retry_error, "retry_after", None),
            ):
                yield hb
            if await gen.fastapi_request.is_disconnected():
                log.info("ℹ️ [Studio] 客户端已断开连接，取消后续重试。")
                return
            gen.start_time = time.time()
            continue

        if not st.terminated:
            async for frame in _finalize_cookie_stream(gen, st):
                yield frame
        return

async def deliver_stream_frames(gen: "CookieGeneration") -> AsyncIterator[str]:

    # 立即吐一个心跳，尽快建立连接（避免首个上游调用较慢/429 时前端久等无字节）
    yield HEARTBEAT_FRAME
    try:
        # A caller may close between yields rather than during an upstream
        # read. Keep the attempt's live client context under the same lease.
        async with aclosing(deliver_stream_events(gen)) as frames:
            async for frame in frames:
                yield frame
    except asyncio.CancelledError:
        raise
    except Exception as e:
        # 准备阶段（请求体构建 / 客户端池获取）的异常旧实现直接抛出
        # 生成器：SSE 已 200 建流后连接被拦腰掐断，客户端拿不到任何
        # 错误帧只能干等到超时。这里统一以错误帧 + [DONE] 收尾，
        # 与「半截答案不当成功、异常必须显式返回」的设计原则一致。
        stats.add_error()
        code, message = extract_upstream_error(e)
        log.error(
            f"❌ [Studio] {gen.base_model_name} | 流式响应意外中断 | HTTP {code} | {str(e)[:150]}"
        )
        err_type = "invalid_request_error" if isinstance(e, SchemaValidationError) else "upstream_error"
        for frame in _error_done_frames(code, message, err_type):
            yield frame



@dataclass
class _WholeBodyState:
    """非流式整取的事件收集结果（deliver_collect_response 拆分用）。

    片段表（text_pieces/thought_pieces）与游标在 _collect_whole_body
    内部即用即释，这里只持 join 后的成品与元数据槽位。
    """

    # 片段表 + 一次 join：生图响应「导语 + 巨型图片 +
    # 尾文本」逐事件 += 是 O(n²) 全量拷贝；join 恰好一次。
    text_pieces: list = field(default_factory=list)
    thought_pieces: list = field(default_factory=list)
    full_text: str = ""
    reasoning_text: str = ""
    got_thought: bool = False
    safety_html: str = ""
    tool_calls: list = field(default_factory=list)
    partial_response_call: bool = False
    partial_projection: bool = False
    ordinary_metadata: list = field(default_factory=list)
    part_order: list = field(default_factory=list)
    message_extra: Optional[dict] = None
    api_error: Optional[str] = None
    api_error_status: int = 502
    api_error_hint: Optional[str] = None
    tool_rejection: bool = False
    usage_meta: Optional[dict] = None
    finish_raw: Optional[str] = None
    blocked_msg: Optional[str] = None
    prompt_refused: bool = False
    partial_file_link: bool = False
    sampler: RawSampler = field(default_factory=RawSampler)


def _discard_responses_direct_text(st: _WholeBodyState) -> None:
    """The first private call supersedes only prior direct text, not its siblings."""
    st.text_pieces.clear()  # No decoded private text has reached the collector yet.
    parts, order = [], []
    st.message_extra = None
    for slot in st.part_order:
        if slot["type"] == "tool_call":
            order.append(slot)
            continue
        part = st.ordinary_metadata[slot["index"]]
        if part["kind"] == "text":
            continue
        order.append({"type": "ordinary", "index": len(parts)})
        parts.append(part)
        if signature := part.get("thought_signature"):
            st.message_extra = {"google": {"thought_signature": signature, "thought_signature_part": part["kind"]}}
    st.ordinary_metadata, st.part_order = parts, order


def _apply_whole_body_event(request_obj: "OpenAIRequest", st: _WholeBodyState, event_type: str, data: Any) -> None:
    """单个解析事件 → 整取状态（deliver_collect_response / collect_image_response 共用）。

    与流式路径的 _stream_attempt_frames 同口径的事件族；差异在整取
    只积累不输出（除错误外），结束时由调用方装配结果。
    """
    if event_type == "hidden_thought":
        st.got_thought = True
    elif event_type in ("text", "image", "thought", "thought_image"):
        if event_type in ("thought", "thought_image"):
            st.got_thought = True
            st.thought_pieces.append(data)
        else:
            st.text_pieces.append(data)
        _record_output_slot(st.ordinary_metadata, st.part_order, event_type, data)
    elif event_type == "unprojected_native_part":
        st.partial_projection = True
        st.partial_file_link |= data == FILE_LINK_PROJECTION
    elif event_type == "responses_discard_direct":
        _discard_responses_direct_text(st)
    elif event_type == "responses_partial_call":
        # No call ID, arguments or signature are retained for this marker.
        st.partial_response_call = True
    elif event_type == "function_call":
        st.part_order.append({"type": "tool_call", "index": len(st.tool_calls)})
        # Keep raw calls until the complete turn and its finish reason are
        # known. An invalid batch must not register or return ambiguous IDs.
        st.tool_calls.append(data)
    elif event_type == "thought_signature":
        sig = apply_wire_signature(data, st.ordinary_metadata, st.part_order)
        if sig:
            st.message_extra = thought_signature_extra(sig, data.get("part_kind"))
    elif event_type == "finish":
        st.finish_raw = data
    elif event_type == "safety" and getattr(request_obj, "_completion_target", "chat") != "responses":
        st.safety_html = safety_ratings_presentation(data, structured_output=wants_json_output(request_obj))
    elif event_type == "blocked":
        st.blocked_msg = data
    elif event_type == "usage":
        st.usage_meta = merge_usage_metadata(st.usage_meta, data)
    elif event_type == "error":
        st.api_error_status, st.api_error = api_error_details(data)
        st.tool_rejection = is_native_tool_rejection(data)


def _whole_object_events(obj: dict, strip_thoughts: bool, text_decoder: Any,
                         boundary: CookieCandidateBoundary, responses_output: bool) -> list:
    # Keep only the stable event list; a loop-local closure can retain the
    # entire raw object across the next cursor pull.
    events = extract_events(obj, strip_thoughts=strip_thoughts, boundary=boundary,
                            responses_output=responses_output)
    if text_decoder:
        events = text_decoder.cookie_events(events, buffered=True)
    if not responses_output:
        return list(events)  # Preserve the ordinary Chat event materializer.
    # Drop the fragment body after its owner, if any, inspected it. Never pin
    # discarded public args while subsequent complete-object records are read.
    return [(kind, None if kind == "responses_partial_call" else value) for kind, value in events]


async def _collect_whole_body(request_obj: "OpenAIRequest", strip_thoughts: bool, response_text: str,
                              text_decoder: Any) -> _WholeBodyState:
    """整取响应体 → 事件状态（deliver_collect_response 与生图整取共用）。

    拉取式游标 + 片段表 join + 媒体线程分流（含内联图片对象的解析搬
    线程）+ 诊断样本「正文即停留存」，覆盖全事件族（工具/签名/用量）。
    """
    # 采样器按调用期查找构造（与原两处实现一致）：测试通过替换模块级 RawSampler 观测留存行为。
    st = _WholeBodyState(sampler=RawSampler())
    cursor = CompleteTextObjectCursor(response_text)
    boundary = CookieCandidateBoundary()
    responses_output = getattr(request_obj, "_completion_target", "chat") == "responses"
    while st.api_error is None and not (responses_output and st.blocked_msg):
        obj = cursor.next_object()
        if obj is None:
            break
        st.sampler.add(obj)
        # 含内联图片的对象整段解析搬媒体线程（解码 +
        # 落盘不在事件循环上）；纯文本对象保持原地零开销。
        if has_pending_inline_image(obj):
            events = await run_media_task(_whole_object_events, obj, strip_thoughts, text_decoder,
                                          boundary, responses_output, heavy=True)
        else:
            events = _whole_object_events(obj, strip_thoughts, text_decoder, boundary, responses_output)
        # 正文/工具内容已到即停止留存诊断样本（样本只服务
        # 「无正文」日志；留存会钉住含巨型 inlineData 的对象）。
        if any(et in BODY_EVENT_TYPES for et, _ in events):
            st.sampler.stop_retaining()
        del obj
        # 与流式路径同口径：空分片/纯错误分片不计入「收到首个上游分片」。
        if any(et != "error" for et, _ in events):
            upstream_chunk()
        for event_type, data in events:
            _apply_whole_body_event(request_obj, st, event_type, data)
            if st.api_error is not None:
                break
        events = None
    cursor = None
    # Only use the proof after the full buffered parse can invalidate it.
    st.prompt_refused = boundary.prompt_refused
    # 片段表立即释放：join 后它们只是全量拷贝的额外钉子。
    st.full_text = "".join(st.text_pieces)
    st.reasoning_text = "".join(st.thought_pieces)
    st.text_pieces = None
    st.thought_pieces = None
    return st


def _prepare_typed_whole_state(st: _WholeBodyState) -> tuple[_WholeBodyState, str]:
    if st.blocked_msg:
        # Prompt-level blocking is an authoritative outcome, not assistant
        # prose. Don't attach even signed items from a contradictory record.
        return _WholeBodyState(usage_meta=st.usage_meta, got_thought=st.got_thought), "content_filter"
    require_finish_reason(st.finish_raw)
    typed_finish = map_finish_reason_to_openai(st.finish_raw, has_tool_calls=bool(st.tool_calls))
    if typed_finish in ("length", "content_filter"):
        # Even the individually complete siblings are not executable.
        # Do not serialize them or register any of their signatures.
        st.tool_calls.clear()
    elif st.partial_response_call:
        raise ResponsesProjectionError("上游返回尚未完成的工具参数；当前工具通道需要完整调用。")
    return st, typed_finish


def _build_whole_message_obj(gen: "CookieGeneration", st: _WholeBodyState) -> dict:
    content_value = st.full_text + st.safety_html
    message_obj: dict[str, Any] = {
        "role": "assistant",
        "content": content_value if content_value else None,
    }
    if (
        st.reasoning_text and (not gen.strip_thoughts or _keeps_decoded_reasoning(gen))
    ):  # strip：batchGraphql 忽略 includeThoughts，输出侧剥离
        message_obj["reasoning_content"] = st.reasoning_text
    if st.tool_calls:
        message_obj["tool_calls"] = st.tool_calls
    if st.ordinary_metadata:
        if st.message_extra is None:
            st.message_extra = {"google": {}}
        google = st.message_extra.setdefault("google", {})
        google["ordinary_parts"] = st.ordinary_metadata
        if st.tool_calls:
            google["part_order"] = st.part_order
    if st.partial_projection:
        st.message_extra = mark_partial_projection(st.message_extra)
    if st.message_extra:
        message_obj["extra_content"] = st.message_extra
    return message_obj


def _whole_response_class(typed_output: bool, is_image: bool) -> "type[Response]":
    if typed_output:
        return StructuredCompletion
    if is_image:
        return LargeJSONResponse
    return JSONResponse


def _prepare_whole_success(
    gen: "CookieGeneration", st: _WholeBodyState,
    typed_output: bool, typed_finish: Optional[str], elapsed: float,
) -> str:
    """非空/typed 整取分支：结束原因校验、工具调用定稿、预填充拼回与成功记账。"""
    got_text = _has_reply_text(st.full_text)
    got_output = got_text or bool(st.tool_calls)
    if typed_output:
        finish_reason = typed_finish
    else:
        require_finish_reason(st.finish_raw)
        finish_reason = map_finish_reason_to_openai(st.finish_raw, has_tool_calls=bool(st.tool_calls))
    if typed_output and not got_output:
        has_reasoning = (
            not gen.strip_thoughts or _keeps_decoded_reasoning(gen)
        ) and _has_reply_text(st.reasoning_text)
        if finish_reason == "tool_calls" or finish_reason == "stop" and not has_reasoning:
            raise IncompleteResponseError("上游未返回可交付的正文、思考或工具调用。")
    if st.tool_calls:
        if finish_reason in ("stop", "tool_calls"):
            require_unique_tool_call_ids(call.get("id") for call in st.tool_calls)
        for i, call in enumerate(st.tool_calls):
            # The internal Responses proposal carries original bytes but
            # only its public endpoint can commit a scoped receipt.
            st.tool_calls[i] = openai_tool_call(gen.response_id, i, call,
                                               register_signature=not typed_output)
    if got_output:
        credential_manager.record_cookie_success(gen.account_id, credential=gen.record)
        # 预填充智能兼容：去重后把预填充文本拼回输出开头
        if gen.prefill_text and got_text and typed_finish not in ("length", "content_filter"):
            st.full_text = gen.prefill_text + strip_prefill_overlap(gen.prefill_text, st.full_text)
        stats.add_success()
        log.info(f"✅ [Studio] {gen.base_model_name} | {len(st.full_text)} 字符 | {elapsed:.1f}s")
    return finish_reason


def _apply_whole_no_body(gen: "CookieGeneration", st: _WholeBodyState, elapsed: float) -> str:
    """无正文（只有思考 / 完全空）：写入明确诊断而非一个空格，并记录失败与 Cookie 健康。"""
    desc, detail, notice, finish_reason = _no_body_outcome(
        st.finish_raw, st.blocked_msg, st.got_thought, gen.strip_thoughts,
    )
    stats.add_error()
    # 与流式路径同口径：收到过思考即证明 Cookie 有效，清零账号失败计数，避免历史累计触发误冷却。
    if st.got_thought:
        credential_manager.record_cookie_success(gen.account_id, credential=gen.record)
    log.error(f"❌ [Studio] {gen.base_model_name} | 上游{desc}（{detail}）| {elapsed:.1f}s")
    log.info(f"[Studio 诊断]\n{st.sampler.dump()}")
    st.full_text = notice
    return finish_reason


def _assemble_whole_response(gen: "CookieGeneration", st: _WholeBodyState) -> "Response":
    """整取结果的最终装配（deliver_collect_response 拆分）。

    成功：require_finish_reason + 预填充拼回 + 完整 message_obj（思考/
    工具/签名拓扑）+ usage；无正文：明确诊断而非静默空回复（收到过思考
    仍清零账号失败计数，与流式路径同口径）。
    """
    typed_output = gen.request_obj._completion_target == "responses"
    typed_finish = None
    if typed_output:
        st, typed_finish = _prepare_typed_whole_state(st)
    got_text = _has_reply_text(st.full_text)
    got_output = got_text or bool(st.tool_calls)
    elapsed = time.time() - gen.start_time

    if typed_output and not got_output and st.got_thought:
        # Credential health is distinct from whether the reply is deliverable.
        credential_manager.record_cookie_success(gen.account_id, credential=gen.record)

    if got_output or typed_output:
        finish_reason = _prepare_whole_success(gen, st, typed_output, typed_finish, elapsed)
    else:
        finish_reason = _apply_whole_no_body(gen, st, elapsed)
    usage = _final_usage(st.usage_meta, gen.request_obj, st.full_text, st.reasoning_text)
    payload = {
        "id": gen.response_id,
        "object": "chat.completion",
        "created": gen.response_created,
        "model": gen.model_display,
        "choices": [
            {
                "index": 0,
                "message": _build_whole_message_obj(gen, st),
                "finish_reason": finish_reason,
            }
        ],
        "usage": usage,
    }
    response_class = _whole_response_class(typed_output, gen.is_image)
    response = response_class(content=payload)
    if not gen.request_obj.stream:
        note_accepted_destination(gen.request_obj, gen.signature_destination, response=response)
        publish_completed_origins(gen.request_obj._signature_output_prefix, payload["choices"],
                                  stage_origin=gen.request_obj._stage_signature_origin,
                                  destination=gen.signature_destination)
        if got_output and not gen.is_image and _has_traced_chat_usage(st.usage_meta):
            # Accepted model usage does not depend on inspecting the public JSON.
            record_usage(usage)
    elif not gen.is_image and _has_traced_chat_usage(st.usage_meta):
        # Private to this buffered rendering; nothing is recorded until its
        # order selection and rendering reach the normal terminal.
        response._cookie_measured_usage = usage
    return response


async def _collect_with_tool_fallback(
    gen: "CookieGeneration", body: dict, headers: dict, fallback_body: Any,
) -> tuple:
    """Return (HTTP error response, parsed state, decoder); only one shape is populated.

    Successful model data is parsed exactly once. A retry without tools requires
    an actual provider rejection before any output, never words in user/tool data.
    """
    thinking_adjusted = False
    while True:
        response = await _post_whole_response(gen.base_model_name, gen.client_kwargs, headers, body)
        if response.status_code == 200:
            # Drop the HTTP bytes before parsing possibly large media.
            hint = response_retry_after(response)
            text = response.text
            response = None
            decoder = None
            if gen.text_transport:
                decoder = (gen.text_transport.decoder(allow_empty_incomplete=True)
                           if gen.request_obj._completion_target == "responses" else gen.text_transport.decoder())
            st = await _collect_whole_body(gen.request_obj, gen.strip_thoughts, text, decoder)
            del text
            if st.api_error is not None:
                st.api_error_hint = hint
            has_output = (st.part_order or st.partial_response_call or st.partial_projection or st.got_thought
                          or st.message_extra or st.finish_raw or st.blocked_msg or st.full_text)
            if not has_output and st.api_error and (adjusted := cookie_body_with_supported_thinking(
                    body, st.api_error_status, st.api_error, hint)):
                body, thinking_adjusted = adjusted, True
                continue
            if (fallback_body is None or not st.tool_rejection or retry_after_seconds(st.api_error_hint)
                    or has_output):
                return None, st, decoder
        elif response.status_code == 400 and (adjusted := cookie_body_with_supported_thinking(
                body, response.status_code, response.text[:4000], response_retry_after(response))):
            body, thinking_adjusted = adjusted, True
            continue
        elif (fallback_body is None or response_requests_delay(response)
              or not is_native_tool_error_response(response.status_code, response.text)):
            return response, None, None
        fallback = await fallback_body()
        body = copy_cookie_thinking_config(fallback, body) if thinking_adjusted else fallback
        fallback_body = None  # the cache also latches this shape for transient retries
        log.warn("[Studio] 当前模型/协议拒绝原生函数 Schema；本次及后续重试固定降级为文本工具观测。")


async def deliver_collect_response(gen: "CookieGeneration") -> "Response":
    """Cookie 非流式整取交付的编排壳（重试循环 + 错误分类）。

    事件收集在 _collect_whole_body（单事件分发 _apply_whole_body_event），
    结果装配在 _assemble_whole_response；请求体双形态缓存与退避经
    _body_cache_for / _attempt_context / CookieBackoffPolicy。
    """

    # 请求体两形态各自只构建一次（同流式路径：防重试反复下载图片）
    body_cache = _body_cache_for(gen)
    backoff = _BackoffPolicy.from_gen(gen)

    # 非流式整取：不参与首回复计时（2026-11 语义，见 first_reply.timed_call）。
    for attempt in range(gen.retry_max + 1):
        # 客户端已断开则立即停止，避免无谓的上游调用与重试
        if await gen.fastapi_request.is_disconnected():
            log.info("ℹ️ [Studio] 客户端已断开连接，停止非流式重试。")
            return _client_gone("客户端已断开连接，请求已取消。")
        if attempt:
            stats.add_retry()
        try:
            body, fallback_body, req_headers = await _attempt_context(gen, body_cache)

            response, st, text_decoder = await _collect_with_tool_fallback(gen, body, req_headers, fallback_body)
            hint = response_retry_after(response) if response is not None else None
            if response is not None and backoff.allows_status(response.status_code, attempt, hint):
                if not await backoff.wait(
                    attempt, retry_after=hint, error=f"HTTP {response.status_code}: {response.text[:200]}",
                    label=f"HTTP {response.status_code}",
                ):
                    return _client_gone()
                continue

            if response is not None:
                detail = _http_error_detail(response, 500)
                if response.status_code in (401, 403):
                    # Use the credential actually sent, not a possible replacement of this row.
                    credential_manager.record_cookie_auth_failure(gen.account_id, credential=gen.record)
                elapsed = time.time() - gen.start_time
                log.error(
                    f"❌ [Studio] {gen.base_model_name} | HTTP {response.status_code} | {elapsed:.1f}s"
                )
                return JSONResponse(
                    status_code=response.status_code,
                    headers={"retry-after": hint} if hint is not None else None,
                    content=_cookie_error_payload(response.status_code, detail, retry_after=hint),
                )

            if (
                st.api_error
                and not st.tool_rejection
                and backoff.allows_status(st.api_error_status, attempt, st.api_error_hint)
            ):
                if not await backoff.wait(
                    attempt, retry_after=st.api_error_hint, error=st.api_error, label="429/限流",
                ):
                    return _client_gone()
                continue
            if st.api_error is not None:
                if st.api_error_status in (401, 403):
                    credential_manager.record_cookie_auth_failure(
                        gen.account_id, credential=gen.record
                    )
                return JSONResponse(
                    status_code=st.api_error_status,
                    headers={"retry-after": st.api_error_hint} if st.api_error_hint is not None else None,
                    content=_cookie_error_payload(st.api_error_status, st.api_error, retry_after=st.api_error_hint),
                )

            if text_decoder and not (st.prompt_refused or (
                    gen.request_obj._completion_target == "responses" and st.blocked_msg)):
                text_decoder.validate_end()

            return _assemble_whole_response(gen, st)

        except ResponsesProjectionError:
            # A completed but unrepresentable generation is not a transport outage to reissue.
            raise
        except SchemaValidationError as exc:
            return JSONResponse(status_code=400, content=create_openai_error_response(400, str(exc), "invalid_request_error"))
        except Exception as e:
            err_msg = str(e)
            is_retryable = is_retryable_exception(e)

            if is_retryable and attempt < gen.retry_max:
                if not await backoff.wait(
                    attempt, error=err_msg, label="异常",
                ):
                    return _client_gone()
                continue

            elapsed = time.time() - gen.start_time
            log.error(
                f"❌ [Studio] {gen.base_model_name} | 异常 | {elapsed:.1f}s: {err_msg[:300]}"
            )
            if not isinstance(e, (AntiTruncationError, IncompleteResponseError)):
                log.error(traceback.format_exc())
            code, _ = extract_upstream_error(e)
            return JSONResponse(
                status_code=code,
                content=create_openai_error_response(
                    code, f"batchGraphql proxy error: {err_msg}", "proxy_error"
                ),
            )

    elapsed = time.time() - gen.start_time
    log.error(
        f"❌ [Studio] {gen.base_model_name} | 重试 {gen.retry_max} 次后仍失败 | {elapsed:.1f}s"
    )
    return JSONResponse(
        status_code=429,
        content=create_openai_error_response(
            429, "请求被限流，已重试多次仍失败。请稍后再试。", "rate_limit_error"
        ),
    )



async def deliver_buffered_frames(gen: "CookieGeneration") -> AsyncIterator[str]:

    async def result_once():
        yield await deliver_collect_response(gen)

    events = with_heartbeats(result_once(), gen.fastapi_request)
    try:
        yield HEARTBEAT_FRAME
        async for result in events:
            if result is HEARTBEAT:
                yield HEARTBEAT_FRAME
                continue
            payload = json.loads(result.body)
            if result.status_code >= 400:
                stats.add_error()
                error = payload.get("error") if isinstance(payload, dict) else None
                if isinstance(error, dict):
                    for frame in _error_done_frames(
                        result.status_code, error.get("message", ""),
                        error.get("type") or "upstream_error",
                        retry_after=error.get("retry_after"),
                    ):
                        yield frame
                else:
                    yield "data: " + json.dumps(payload, ensure_ascii=False) + "\n\n"
                    yield "data: [DONE]\n\n"
                return
            select_order = gen.request_obj._select_buffered_order
            if select_order is not None:
                select_order(payload)
            async for frame in buffered_sse(
                payload, include_usage=gen.want_usage
            ).body_iterator:
                if frame == "data: [DONE]\n\n":
                    note_accepted_destination(gen.request_obj, gen.signature_destination)
                    publish_completed_origins(gen.request_obj._signature_output_prefix, payload["choices"],
                                              stage_origin=gen.request_obj._stage_signature_origin,
                                              destination=gen.signature_destination)
                    if (measured := getattr(result, "_cookie_measured_usage", None)) is not None:
                        record_usage(measured)
                yield frame
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        stats.add_error()
        code, message = extract_upstream_error(exc)
        for frame in _error_done_frames(code, message):
            yield frame
    finally:
        await events.aclose()
