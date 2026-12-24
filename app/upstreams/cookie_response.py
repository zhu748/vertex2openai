"""Cookie batchGraphql 响应解析、签名还原、诊断与 OpenAI 帧格式。"""

import base64
import hashlib
import json
import re
import time
from dataclasses import dataclass, field
from typing import Any, AsyncGenerator, AsyncIterator, Callable, Iterator, Optional

import httpx
from image_delivery import has_inline_image
from models import file_data_is_image, file_data_markdown
from message_processing import iter_giant_content
from protojson import validated_base64

from response_validation import (IncompleteResponseError, KNOWN_PROMPT_BLOCK_REASONS, ResponsesMediaError,
                                 StreamToolCallIds, complete_function_arguments,
                                 has_finish_reason, has_native_tool_payload, require_responses_supported_part, responses_partial_call,
                                 responses_prompt_block_reason, validate_generation_finish_reason)
from json_stream import MAX_JSON_OBJECT_BYTES, JsonObjects as _JsonObjects
from signature_store import signature_store
from upstreams.cookie_candidate_metadata import native_candidate_metadata, native_prompt_feedback
from upstreams.cookie_native_parts import UserFunctionCallPart, extend_native_metadata, extend_native_payload
from thought_signatures import (
    attach_signature_extra,
    encode_thought_signature,
    is_thought_part,
    ordinary_part_metadata,
)
from usage import NATIVE_USAGE_COUNTERS


FILE_LINK_PROJECTION = "file_link"


def _provider_signature_base64(value: object, *, canonical: bool = True) -> str | None:
    """A declared Studio Bytes field has no legacy client-literal fallback."""
    if value is None:
        return None
    spelling = validated_base64(value, canonical=canonical)
    if spelling is None:
        raise IncompleteResponseError("上游 thoughtSignature 不是有效的 ProtoJSON Base64 字符串。")
    return spelling


def _provider_signature_bytes(value: object) -> bytes | None:
    canonical = _provider_signature_base64(value)
    return base64.b64decode(canonical) if canonical else None


def _current_created() -> int:
    """Default for standalone encoders; delivery passes the request's timestamp."""
    return int(time.time())


def _stable_cookie_tool_call_id(response_id: str, call_index: int, name: str, args: Any) -> str:
    """Generate a deterministic fallback when batchGraphql omits a call id."""
    # PRF-P3-3：去掉 sort_keys——确定性只需「同一响应字节流重解析得到
    # 同一顺序」（上游 JSON 解析顺序稳定），跨响应本就有 response_id
    # 区分；sort_keys 的全量键排序对长参数是无谓开销。
    material = json.dumps(args or {}, ensure_ascii=False, separators=(",", ":"))
    # Do not hold the separate arguments string while encoding the framed UTF-8.
    material = f"{response_id}\0{call_index}\0{name}\0{material}"
    digest = hashlib.sha256(material.encode()).hexdigest()[:20]
    return f"call_{digest}"


def apply_wire_signature(data: dict, ordinary_metadata: list, part_order: list) -> Optional[bytes]:
    """把 batchGraphql 的 thoughtSignature 事件并入 ordinary 元数据（流式/非流式共用）。

    上游独立的 signature_only part 始终占自己的位置，不覆盖前一块；
    伴随文本或媒体的签名才挂到相应块上。返回原始签名字节，
    空签名返回 None 且不做任何修改。
    """
    signature = _provider_signature_bytes(data.get("value"))
    if not signature:
        return None
    if data.get("part_kind") == "signature_only" or data.get("empty_part"):
        part_order.append({"type": "ordinary", "index": len(ordinary_metadata)})
        ordinary_metadata.append(ordinary_part_metadata(data["part_kind"], "", signature))
    elif ordinary_metadata:
        ordinary_metadata[-1]["thought_signature"] = encode_thought_signature(signature)
        if data.get("part_kind") == "image":
            # The media already lives in content; metadata retains its exact
            # slot/signature instead of duplicating the base64 as plain text.
            ordinary_metadata[-1].update(kind="image", text="")
    return signature


def openai_tool_call(response_id: str, call_index: int, call: dict, *, include_arguments: bool = True,
                     register_signature: bool = True) -> dict:
    name, args = call["name"], call.get("args") or {}
    call_id = call.get("id") or _stable_cookie_tool_call_id(response_id, call_index, name, args)
    signature = _provider_signature_bytes(call.get("thought_signature"))
    # QUA-P2-2：三态拓扑写入收敛到 register_call_signature 单一入口。
    if register_signature:
        signature_store.register_call_signature(
            call_id, signature, unsigned_follower=call_index > 0)
    payload = {
        "id": call_id,
        "type": "function",
        "function": {"name": name},
    }
    if include_arguments:
        payload["function"]["arguments"] = json.dumps(args, ensure_ascii=False)
    attach_signature_extra(payload, signature)
    return payload


async def iter_json_objects(
    response: "httpx.Response", max_object_bytes: Optional[int] = None, *, on_text_chunk: Optional[Callable]=None
) -> AsyncGenerator[dict, None]:
    """解析 batchGraphql 的连续对象，忽略数组分隔符及防 XSSI 前缀。

    正则在 C 层跳过普通文本，只在引号、转义符和花括号处更新状态。
    对象边界只扫描一遍，避免对大图片的每个小块重复解析整个未完成对象。
    """
    if isinstance(response, TextSource) and max_object_bytes is None:
        # 非流式正文已完整驻留：交由拉取式游标解析（不设单对象上限，见类注释）。
        cursor = CompleteTextObjectCursor(response.text)
        while (obj := cursor.next_object()) is not None:
            yield obj
            del obj
        return
    # A caller asking for an explicit per-object cap gets the strict byte
    # parser even for a synthetic buffered source. Ordinary wire streams
    # always retain their transport-independent per-object budget.
    parser = _JsonObjects(MAX_JSON_OBJECT_BYTES if max_object_bytes is None else max_object_bytes)
    # 提前退出（消费方错误分支 return / 异常 / 取消）时显式关闭底层文本
    # 迭代器：httpx 的 aiter_text 与 curl shim 的 _gen 均无内部 finally，
    # 此前仅靠外层 async with client.stream 的 CM 与 asyncgen GC finalization
    # 兜底，任何新调用点漏包 CM 就会漏连接（2026-10 补齐；aclose 幂等）。
    aiter = response.aiter_text()
    try:
        async for chunk in aiter:
            if chunk:
                if on_text_chunk is not None:
                    on_text_chunk(chunk)
                for obj in parser.feed(chunk):
                    yield obj
                    del obj
            del chunk  # do not retain a completed raw read while waiting for another
    finally:
        close = getattr(aiter, "aclose", None)
        if close is not None:
            await close()
    parser.finish()


# 非流式正文里这些事件类型说明响应已有正文/工具内容：诊断采样器应停止留存
# （「无正文」样本只对失败路径有价值，正文已到则 dump 永不触发；生图响应
# 的单个对象可达 30-90MB inlineData，留存即钉住整份 base64 到函数返回）。
BODY_EVENT_TYPES = frozenset({"text", "image", "thought_image", "hidden_thought", "function_call",
                              "native_part", "native_parts"})


class CompleteTextObjectCursor:
    """非流式完整正文的拉取式 JSON 对象解析游标。

    为什么不用生成器（2026-11 第五轮）：生成器形态在 yield 挂起期间，其帧
    局部变量会把刚解析出的对象（含 4K inlineData 的巨型 dict）钉到消费方
    处理完整个对象之后——消费方 `del obj` 也无济于事。拉取式游标在
    next_object() 返回后不持有任何引用，消费方 del obj 即可让解析出的
    dict（含整份 base64）在事件消费（markdown 拼接/SSE 分帧）前释放，
    生图整取的收集期峰值全量驻留从 3 份降到 2 份。

    完整体已经由 HTTP 传输层在接收时按字节限流；流式解析器的单对象上限
    只约束尚在增长的缓冲。不要在此用正文字符数充当 UTF-8 字节预算，
    也不需要为逐个对象的再次计量而复制整段文本。
    """

    def __init__(self, text: str):
        self._text = text
        self._position = 0
        self._decoder = json.JSONDecoder()

    def next_object(self) -> Optional[dict]:
        """返回下一个对象；没有更多对象时返回 None；无效 JSON 抛 IncompleteResponseError。"""
        text = self._text
        start = text.find("{", self._position)
        if start < 0:
            return None
        try:
            obj, self._position = self._decoder.raw_decode(text, start)
        except (json.JSONDecodeError, RecursionError) as exc:
            raise IncompleteResponseError("上游返回无效或不完整的 JSON 对象。") from exc
        return obj


def _summ_obj(obj: dict, width: int = 700) -> str:
    """把一个响应对象压成截断的单行 JSON（诊断日志用，图片 base64 会掐掉）。"""
    try:
        s = json.dumps(obj, ensure_ascii=False)
    except (TypeError, ValueError):
        s = str(obj)
    s = re.sub(r'"data":\s*"[A-Za-z0-9+/=]{64,}"', '"data": "<base64 已省略>"', s)
    return s[:width] + ("…" if len(s) > width else "")


class TextSource:
    """把已取回的完整文本包成异步文本迭代器（非流式路径复用流式解析器用）。

    旧实现在重试循环体内每次重建 _F / _FakeResponse 两个一次性类（解释器
    每次重新编译类体），提升为模块级单一实现。
    """

    def __init__(self, text: str):
        self.text = text

    async def aiter_text(self) -> AsyncIterator[str]:
        yield self.text


class RawSampler:
    """收集原始响应对象的首尾样本，供“无正文/空响应”时输出诊断日志。

    只存原始对象引用（上界 keep 个）；_summ_obj 的完整 json.dumps + 截断
    推迟到 dump() 才做。旧实现在 add() 里对**每个**对象都先序列化一遍、
    随即丢弃（生图响应单个对象可达数 MB，等于在事件循环上做无谓的
    全量序列化再扔掉）。

    留存停止（2026-11 第五轮）：样本只服务「无正文」诊断，正文/工具内容
    一旦到达，继续留存会把含巨型 inlineData 的对象（4K
    单张 30-90MB）钉到函数返回。见到 BODY_EVENT_TYPES 事件即调
    stop_retaining()：丢弃已存引用且后续只计数不再留存。只有隐藏思考时也会
    停止留存；无正文诊断仍可报告对象数。
    """

    def __init__(self, keep: int = 2):
        self.keep = keep
        self._head: list = []
        self._tail: list = []
        self.count = 0
        self._retaining = True

    def add(self, obj: dict) -> None:
        self.count += 1
        if not self._retaining:
            return
        if len(self._head) < self.keep:
            self._head.append(obj)
        else:
            self._tail.append(obj)
            if len(self._tail) > self.keep:
                self._tail.pop(0)

    def stop_retaining(self) -> None:
        """正文已到：立即丢弃已存样本并停止留存（幂等；count 继续累计）。"""
        self._retaining = False
        self._head.clear()
        self._tail.clear()

    def dump(self) -> str:
        if self.count == 0:
            return "（上游未返回任何可解析的 JSON 对象）"
        if not self._head and not self._tail:
            return f"共 {self.count} 个对象；未保留样本。"
        lines = [f"共 {self.count} 个对象；首尾样本："]
        lines += [f"  ▸ {_summ_obj(o)}" for o in self._head]
        if self._tail:
            lines.append(f"  …")
            lines += [f"  ▸ {_summ_obj(o)}" for o in self._tail]
        return "\n".join(lines)


def _wire_object(value: Any, label: str, *, allow_null: bool=True):
    if value is None and allow_null:
        return {}
    if not isinstance(value, dict):
        raise IncompleteResponseError(f"上游 {label} 必须是 JSON 对象。")
    return value


def _wire_list(value: Any, label: str):
    if value is None:
        return []
    if not isinstance(value, list):
        raise IncompleteResponseError(f"上游 {label} 必须是数组。")
    return value


def _complete_wire_call(raw: Any) -> Optional[dict]:
    """Ignore proto defaults on ordinary Parts, but never drop an incomplete call."""
    call = _wire_object(raw, "functionCall")
    if not call:
        return None
    name, call_id = call.get("name"), call.get("id")
    if name is not None and not isinstance(name, str):
        raise IncompleteResponseError("上游 functionCall.name 必须是字符串。")
    if call_id is not None and not isinstance(call_id, str):
        raise IncompleteResponseError("上游 functionCall.id 必须是字符串。")
    args = _wire_object(call.get("args"), "functionCall.args")
    if not (name and name.strip() or call_id or args or call.get("partialArgs")
            or call.get("partial_args") or call.get("willContinue") or call.get("will_continue")):
        return None
    complete_function_arguments(call)
    return {"name": name, "args": args, **({"id": call_id} if call_id else {})}


def _prompt_block_message(feedback: Any) -> Optional[str]:
    if isinstance(feedback, dict):
        reason = str(feedback.get("blockReason") or "")
        if reason and not reason.upper().endswith("UNSPECIFIED"):
            message = feedback.get("blockReasonMessage")
            return f"{reason}（{message}）" if message else reason
    return None


def _prompt_feedback_events(feedback: Any, usage: Any, *, preserve_parts: bool,
                            responses_output: bool) -> tuple[tuple[str, Any], ...]:
    if responses_output:
        feedback = _wire_object(feedback, "promptFeedback")
        blocked = responses_prompt_block_reason(feedback.get("blockReason"))
    else:
        blocked = native_prompt_feedback(feedback) if preserve_parts else _prompt_block_message(feedback)
    if not blocked:
        return ()
    event = ("blocked", blocked)
    if (preserve_parts or responses_output) and isinstance(usage, dict) and usage:
        # Both paths terminate on a prompt block. Deliver actual usage first.
        return ("usage", usage), event
    return (event,)


@dataclass(frozen=True, slots=True)
class StreamPromptBlock:
    """Private evidence and same-record counters on a translated stream terminal."""
    message: str
    usage: dict[str, int]
    before_generation: bool = False


_MAX_PROMPT_BLOCK_COUNT = (1 << 31) - 1


def _has_no_candidates(data: dict) -> bool:
    candidates = data.get("candidates")
    return candidates is None or type(candidates) is list and not candidates


def _known_prompt_block(reason: Any) -> bool:
    return type(reason) is str and reason in KNOWN_PROMPT_BLOCK_REASONS


def _stream_prompt_block(data: dict, message: str, before_generation: bool) -> StreamPromptBlock | None:
    reason = data["promptFeedback"].get("blockReason")
    usage = data.get("usageMetadata")
    counts = {}
    if _known_prompt_block(reason) and _has_no_candidates(data) and isinstance(usage, dict):
        # Only a known nonnegative signed 32-bit counter, not arbitrary metadata.
        counts = {camel: value for snake, camel in NATIVE_USAGE_COUNTERS.items()
                  if type(value := usage.get(camel, usage.get(snake))) is int
                  and 0 <= value <= _MAX_PROMPT_BLOCK_COUNT}
    return StreamPromptBlock(message, counts, before_generation) if counts or before_generation else None


def envelope_errors(obj: dict) -> list:
    """Only protocol fields, never 'error' keys in generated model content."""
    # Proto defaults such as error: null or {} are not real errors.
    error = obj.get("error")
    return [error] if error else _wire_list(obj.get("errors"), "errors")


def has_pending_inline_image(obj: dict) -> bool:
    """Only media preceding an authoritative error could need the media worker."""
    # The parser below owns validation; this is only a cheap scheduling hint.
    if not isinstance(obj, dict) or obj.get("error") or obj.get("errors"):
        return False
    results = obj.get("results")
    if not isinstance(results, list):
        return False
    for result in results:
        if not isinstance(result, dict) or result.get("errors"):
            break
        if has_inline_image(result.get("data"), depth=3):
            return True
    return False


class CookieCandidateBoundary:
    """Track a single candidate finish and whether a prompt block preceded generation."""
    def __init__(self, *, check_tool_ids: bool = False) -> None:
        self.finish: str | None = None
        self.tool_ids = StreamToolCallIds() if check_tool_ids else None
        self.prompt_refused = False
        self._awaiting_prompt_refusal = True

    def observe_prompt(self, data: dict, *, isolated: bool, result_error: bool) -> None:
        if not (self._awaiting_prompt_refusal or self.prompt_refused):
            return
        feedback = data.get("promptFeedback")
        if (not _has_no_candidates(data) or (feedback is not None and type(feedback) is not dict)
                or result_error or data.get("error") or data.get("errors")):
            # Even an empty raw candidate shell, or a contradictory error in
            # an unrecognized location, defeats pre-generation proof.
            self._awaiting_prompt_refusal = self.prompt_refused = False
            return
        reason = feedback.get("blockReason") if feedback is not None else None
        if reason not in (None, "", "BLOCKED_REASON_UNSPECIFIED"):
            self.prompt_refused = self._awaiting_prompt_refusal and isolated and _known_prompt_block(reason)
            # A duplicate or unrecognized block cannot establish fresh proof.
            self._awaiting_prompt_refusal = False

    def observe(self, reason: Any, parts: list) -> None:
        finish = str(reason) if has_finish_reason(reason) else None
        if self.finish is not None:
            if parts:
                raise IncompleteResponseError("上游候选已结束，却继续返回内容。")
            if finish is not None and finish != self.finish:
                raise IncompleteResponseError("上游候选返回了相互矛盾的结束原因。")
        elif finish is not None:
            self.finish = finish


def _candidate_prompt_events(data: dict, boundary: CookieCandidateBoundary, *, preserve_parts: bool,
                             responses_output: bool, stream_prompt_usage: bool, isolated: bool,
                             result_error: bool) -> tuple[tuple[tuple[str, Any], ...], Any]:
    usage = data.get("usageMetadata")
    block = _prompt_feedback_events(data.get("promptFeedback"), usage, preserve_parts=preserve_parts,
                                    responses_output=responses_output)
    if preserve_parts or responses_output:
        return block, usage
    boundary.observe_prompt(data, isolated=isolated, result_error=result_error)
    if stream_prompt_usage and block:
        attached = _stream_prompt_block(data, block[0][1], boundary.prompt_refused)
        if attached is not None:
            # True streams stop at this event, before any separate usage tail.
            return (("blocked", attached),), None
    return block, usage


def _inline_wire_fields(blob: dict, *, responses_output: bool) -> tuple[str, str]:
    mime, data = blob.get("mimeType", ""), blob.get("data", "")
    # A private Blob stub with no bytes is not media and must not invalidate
    # a signed sibling. Keep the existing policy for genuine bytes without MIME.
    if data is None:
        data = ""
    if mime is None and (data == "" or responses_output):
        mime = ""
    if not isinstance(mime, str) or not isinstance(data, str):
        raise IncompleteResponseError("上游 inlineData 的 mimeType / data 必须是字符串。")
    if responses_output and data:
        raise ResponsesMediaError()
    return mime, data


def _file_wire_fields(file_data: dict, *, responses_output: bool) -> tuple[str, str]:
    uri, mime = file_data.get("fileUri", ""), file_data.get("mimeType", "")
    uri = "" if uri is None else uri
    mime = "" if mime is None else mime
    if not isinstance(uri, str) or not isinstance(mime, str):
        raise IncompleteResponseError("上游 fileData 的 fileUri / mimeType 必须是字符串。")
    if responses_output and uri.strip():
        raise ResponsesMediaError()
    return uri, mime


def _finish_native_part(native_part: dict, signature: str | None, *, empty_text: bool, thought: bool) -> None:
    if signature:
        # Signed standalone empty text is data, unlike proto defaults on
        # functionCall/media Parts. Never invent it for an absent text field.
        if not native_part and empty_text:
            native_part["text"] = ""
        native_part["thoughtSignature"] = signature
    if native_part and thought:
        native_part["thought"] = True


def _native_candidate_part_events(parts: list[dict]) -> Iterator[tuple[str, Any]]:
    # SDKs may replay each streamed candidate Content separately. A signed
    # first parallel call and its unsigned followers are one model step. Only
    # multiple complete calls in the same source record prove this boundary;
    # other native Parts keep their cadence.
    seen_call = False
    for part in parts:
        if "functionCall" in part:
            if seen_call:
                yield "native_parts", parts
                return
            seen_call = True
    for part in parts:
        yield "native_part", part


@dataclass
class _PartEventState:
    """_extract_part_events 在文本、调用、媒体与签名各阶段间共享的局部状态。"""

    part: dict
    text: Any
    preserve_parts: bool
    responses_output: bool
    boundary: CookieCandidateBoundary
    user_role: bool
    signature: Optional[str]
    thought: bool
    hidden: bool
    native_part: dict = field(default_factory=dict)
    ordinary_kind: str = "signature_only"  # changed only by an ordinary event emitted for this Part
    partial_call: Any = False
    function_call: Optional[dict] = None


def _part_function_call_events(st: _PartEventState) -> Iterator[tuple]:
    raw_call = st.part.get("functionCall")
    st.partial_call = st.responses_output and isinstance(raw_call, dict) and responses_partial_call(raw_call)
    if st.partial_call:
        # The finish may arrive in a later GraphQL record. Keep this
        # as a separate, never-executable event until that boundary.
        yield "responses_partial_call", raw_call
    function_call = None if st.partial_call else _complete_wire_call(raw_call)
    st.function_call = function_call
    if function_call is not None:
        if st.boundary.tool_ids is not None:
            st.boundary.tool_ids.observe(function_call.get("id"))
        st.native_part["functionCall"] = function_call
        if not st.preserve_parts:
            yield "function_call", {
                **function_call, "thought_signature": st.signature or None,
            }


def _part_media_events(st: _PartEventState) -> Iterator[tuple]:
    """内联图片与 fileData 媒体投影（同步更新 native_part / ordinary_kind / 签名归属）。"""
    part, native_part = st.part, st.native_part
    preserve_parts, hidden, thought, responses_output = (
        st.preserve_parts, st.hidden, st.thought, st.responses_output,
    )
    inline_data = _wire_object(part.get("inlineData"), "inlineData")
    if inline_data:
        mime_type, b64 = _inline_wire_fields(inline_data, responses_output=responses_output)
        if mime_type and b64:
            native_part["inlineData"] = {"mimeType": mime_type, "data": b64}
            if not preserve_parts and not hidden:
                from image_delivery import image_markdown
                image_md = image_markdown(b64, mime_type, encoded=True, label="Generated Image")
                st.ordinary_kind = "image"
                yield "thought_image" if thought else st.ordinary_kind, image_md

    file_data = _wire_object(part.get("fileData"), "fileData")
    if file_data:
        uri, mime_type = _file_wire_fields(file_data, responses_output=responses_output)
        if uri and not responses_output:
            native_part["fileData"] = dict(file_data)
            if not preserve_parts and not hidden:
                is_image = file_data_is_image(mime_type)
                st.ordinary_kind = "image" if is_image else ("thought" if thought else "text")
                if not is_image and uri.strip():
                    # Preserve the link, not the signature of the fileData it replaces.
                    st.signature = None
                    yield "unprojected_native_part", FILE_LINK_PROJECTION
                yield ("thought_image" if thought and is_image else st.ordinary_kind,
                       file_data_markdown(uri, mime_type))


def _part_signature_events(st: _PartEventState) -> Iterator[tuple]:
    if st.hidden and any(key in st.native_part for key in ("text", "inlineData", "fileData")):
        # Count real upstream activity without retaining or rendering
        # its payload. If signed, the next event owns an opaque slot.
        yield "hidden_thought", True

    if st.signature and st.function_call is None and not st.partial_call and not st.preserve_parts:
        # A genuine empty thought has no public delta, but its signed
        # Part still has the thought bit and owns its own position.
        if not st.native_part and st.thought and st.text in (None, ""):
            yield "thought_signature", {"value": st.signature, "part_kind": "thought", "empty_part": True}
        else:
            # Emit attached signatures immediately after their own
            # text/media event; stripped thoughts stay opaque.
            yield "thought_signature", {"value": st.signature, "part_kind": st.ordinary_kind}


def _native_part_projection(st: _PartEventState) -> dict:
    part, native_part, signature, thought = st.part, st.native_part, st.signature, st.thought
    extend_native_payload(part, native_part)
    _finish_native_part(native_part, signature, empty_text=part.get("text") == "", thought=thought)
    extend_native_metadata(part, native_part)
    if native_part and native_part.get("functionCall") is not None and st.user_role:
        return UserFunctionCallPart(native_part)
    return native_part


def _extract_part_events(part: dict, *, preserve_parts: bool, strip_thoughts: bool,
                         responses_output: bool, boundary: CookieCandidateBoundary,
                         user_role: bool) -> Iterator[tuple]:
    """单个上游 Part 的事件流（文本/思考/工具调用/图像/签名）；生成器返回值是原生投影后的 Part（可为空 dict）。"""
    part = _wire_object(part, "part", allow_null=False)
    if responses_output:
        require_responses_supported_part(part)
    text = part.get("text", "")
    if text is not None and not isinstance(text, str):
        raise IncompleteResponseError("上游 part.text 必须是字符串。")
    # Check before exposing this Part's visible data or recording
    # any call. Native delivery keeps the original valid spelling.
    signature = _provider_signature_base64(part.get("thoughtSignature"), canonical=False)
    if not preserve_parts and not responses_output and has_native_tool_payload(part):
        # Chat cannot echo native tool/code output. Its bytes do
        # not belong to text, a blank, or a client function call.
        signature = None
        yield "unprojected_native_part", True
    thought = is_thought_part(part)
    st = _PartEventState(
        part=part, text=text, preserve_parts=preserve_parts, responses_output=responses_output,
        boundary=boundary, user_role=user_role, signature=signature, thought=thought,
        hidden=thought and strip_thoughts and not preserve_parts,
    )
    if text:
        st.native_part["text"] = text
        if not preserve_parts and not st.hidden:
            st.ordinary_kind = "thought" if st.thought else "text"
            yield st.ordinary_kind, text

    yield from _part_function_call_events(st)
    yield from _part_media_events(st)
    yield from _part_signature_events(st)
    if not preserve_parts:
        return {}
    return _native_part_projection(st)


def _candidate_events(
    candidate: dict, *, preserve_parts: bool, strip_thoughts: bool,
    responses_output: bool, boundary: CookieCandidateBoundary,
) -> Iterator[tuple]:
    """单个候选的事件流：索引/终态校验 → 元数据/终态前置 → Parts → 原生投影 → finish。"""
    candidate = _wire_object(candidate, "candidate", allow_null=False)
    index = candidate.get("index")
    # In Python False == 0; a JSON boolean cannot identify candidate zero.
    if index is False or index not in (None, 0):
        raise IncompleteResponseError("Cookie 上游返回非零候选索引，当前桥接无法无损转换。")
    content_obj = _wire_object(candidate.get("content"), "content")
    parts = _wire_list(content_obj.get("parts"), "parts")
    boundary.observe(candidate.get("finishReason"), parts)
    if preserve_parts:
        if (candidate.get("finishReason") == "CONTINUATION"
                or candidate.get("continuationToken") or candidate.get("continuation_token")):
            # A token from this private envelope cannot be replayed via
            # the public bridge. Do not falsely promise resumable output
            # or emit candidate parts from this known-incomplete record.
            raise IncompleteResponseError("Cookie 原生通道无法保留上游的 continuationToken 续写契约。")
        metadata = native_candidate_metadata(candidate)
        if metadata:
            yield "candidate_metadata", metadata
    else:
        # Validate before yielding calls from the same failing chunk.
        # Gemini-native consumers retain their original finishReason.
        validate_generation_finish_reason(candidate.get("finishReason"))

    native_parts: list[dict] = []
    for part in parts:
        native_part = yield from _extract_part_events(
            part, preserve_parts=preserve_parts, strip_thoughts=strip_thoughts,
            responses_output=responses_output, boundary=boundary,
            user_role=content_obj.get("role") == "user",
        )
        if native_part:
            native_parts.append(native_part)

    yield from _native_candidate_part_events(native_parts)

    # finishReason 全量透出（含 SAFETY/PROHIBITED_CONTENT 等），由消费方统一映射；
    # 旧实现只认 STOP/MAX_TOKENS/SAFETY 白名单，其余被静默吞掉，导致“无正文”无从排查。
    # FINISH_REASON_UNSPECIFIED 是流式中间块的枚举默认值（非真实结束），需过滤。
    finish_reason = candidate.get("finishReason")
    if finish_reason and not str(finish_reason).upper().endswith("UNSPECIFIED"):
        # 安全分只在最后一块透出：每个流式块都带 safetyRatings，
        # 逐块附加会把同一份评分重复插进正文。
        ratings = candidate.get("safetyRatings")
        if ratings:
            yield ("safety", ratings)
        yield ("finish", str(finish_reason))


def extract_events(obj: dict, *, preserve_parts: bool = False, strip_thoughts: bool = False,
                   boundary: CookieCandidateBoundary | None = None,
                   responses_output: bool = False, stream_prompt_usage: bool = False) -> Iterator[tuple]:
    boundary = boundary or CookieCandidateBoundary()
    obj = _wire_object(obj, "响应", allow_null=False)
    errors = envelope_errors(obj)
    if errors:
        yield "error", errors[0]
        return

    results = _wire_list(obj.get("results"), "results")
    for result in results:
        result = _wire_object(result, "result", allow_null=False)
        errors = _wire_list(result.get("errors"), "errors")
        if errors:
            # All delivery modes terminate on the first proven provider error.
            # Do not validate or materialize discarded results after it.
            yield "error", errors[0]
            return

        data = _wire_object(result.get("data"), "data")
        result_error = bool(result.get("error"))
        if not (data or result_error):
            continue

        # batchGraphql often sends BLOCKED_REASON_UNSPECIFIED on ordinary records.
        block, usage = _candidate_prompt_events(
            data, boundary, preserve_parts=preserve_parts, responses_output=responses_output,
            stream_prompt_usage=stream_prompt_usage, isolated=len(results) == 1, result_error=result_error,
        )
        if block:
            yield from block
            if responses_output:
                # This is a terminal prompt outcome; neither malformed nor
                # well-formed candidate Parts in the same record are output.
                return
            if preserve_parts:
                continue

        candidates = _wire_list(data.get("candidates"), "candidates")
        if len(candidates) > 1:
            raise IncompleteResponseError("Cookie 上游返回多个候选，当前桥接无法无损转换。")
        for candidate in candidates:
            yield from _candidate_events(
                candidate, preserve_parts=preserve_parts, strip_thoughts=strip_thoughts,
                responses_output=responses_output, boundary=boundary,
            )

        # 尽力解析 token 用量（私有接口通常不回传；保留解析以防未来补上）
        if isinstance(usage, dict) and usage:
            yield ("usage", usage)


def make_openai_chunk(
    response_id: str,
    model: str,
    content: str = None,
    reasoning_content: str = None,
    finish_reason: str = None,
    role: str = None,
    tool_calls: Optional[list[dict]] = None,
    extra_content: Optional[dict] = None,
    *, created: Optional[int] = None,
) -> str:
    delta = {}
    if role:
        delta["role"] = role
    if content is not None:
        delta["content"] = content
    if reasoning_content is not None:
        delta["reasoning_content"] = reasoning_content
    if tool_calls is not None:
        delta["tool_calls"] = tool_calls
    if extra_content is not None:
        delta["extra_content"] = extra_content

    chunk = {
        "id": response_id,
        "object": "chat.completion.chunk",
        "created": _current_created() if created is None else created,
        "model": model,
        "choices": [
            {
                "index": 0,
                "delta": delta,
                "finish_reason": finish_reason,
            }
        ],
    }
    return f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n"


def iter_openai_content_chunks(
    response_id: str,
    model: str,
    content: str,
    role: "str | None" = None,
    *, created: Optional[int] = None,
) -> Iterator[str]:
    """超大 content（4K 生图 base64）→ 按需产出的多帧 SSE 生成器。

    物化版（先建完整帧列表）会让原文/切片表/序列化帧三份全量拷贝同时
    在内存里（4K 生图 base64 单张 13-40MB，512MB 容器上叠加解析链直接
    OOMKill）。生成器版每帧只在 yield 瞬间存在一个 256KiB 切片 + 一条
    序列化帧；切片与单帧输出逐字节一致（客户端按 delta 拼接语义无感）。
    role 只注入首帧（对齐官方帧序）。需要列表形态的调用方包一层
    list(iter_openai_content_chunks(...)) 即可。
    """
    if not content:
        return
    if created is None:
        created = _current_created()
    first = True
    for piece in iter_giant_content(content):
        yield make_openai_chunk(
            response_id,
            model,
            content=piece,
            role=role if first else None,
            created=created,
        )
        first = False
