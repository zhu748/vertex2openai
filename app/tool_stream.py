"""Merge official SDK tool-argument fragments into complete calls (Key path).

Express/API-Key streaming can deliver function-call arguments as partialArgs
fragments. This module validates them, assembles each call back into a
complete functionCall before delivery, and preserves IDs, thought signatures
and interleaved Part order. The Cookie private endpoint never sends these
fragments (verified 2026-10-30: only complete tool objects arrive), so the
Cookie channel parses complete calls directly and does not use this module.
"""

from collections import deque
from collections.abc import Callable
from typing import Any, Optional
from dataclasses import dataclass, field
import math

from google.genai import types

from response_validation import (
    FINISH_LENGTH,
    IncompleteResponseError,
    MAX_TOOL_CALLS,
    ToolStreamError,
    complete_function_arguments,
    has_finish_reason,
    sdk_function_call,
)
from json_encoding import estimate_json_chars

MAX_TOOL_STREAM_BYTES = 32 * 1024 * 1024
from tool_arguments import MAX_ARGUMENT_FIELDS, partial_argument_path
from request_tracking import SURROGATE_RE as _SURROGATES


def _fail(message: str):
    raise ToolStreamError(f"上游工具参数流：{message}")


def _complete_arguments(call: Any):
    try:
        return complete_function_arguments(call)
    except IncompleteResponseError as error:
        raise ToolStreamError(str(error)) from error


def _normalize_string(value: str):
    # Exact ASCII cannot contain a UTF-16 surrogate; avoid walking long tool arguments.
    if (type(value) is str and value.isascii()) or not _SURROGATES.search(value):
        return value
    try:
        return value.encode("utf-16-le", errors="surrogatepass").decode("utf-16-le")
    except UnicodeError:
        _fail("字符串包含未配对的 Unicode 代理项。")


@dataclass
class _String:
    parts: list = field(default_factory=list)
    open: bool = True


class _Arguments:
    def __init__(self):
        self.root = {}
        self.fields = 0
        self._last_path = None
        self._last_tokens = ()

    def add(self, item: Any):
        if self._last_tokens and item.json_path == self._last_path:
            tokens = self._last_tokens
        else:
            try:
                tokens = self._last_tokens = partial_argument_path(item.json_path)
            except ValueError as exc:
                _fail(str(exc))
            self._last_path = item.json_path
        node = self.root
        for token in tokens[:-1]:
            self._check_key(node, token)
            if token not in node:
                self._new_field()
                node[token] = {}
            node = node[token]
            if not isinstance(node, dict):
                _fail("参数路径与已有值冲突。")
        key = tokens[-1]
        self._check_key(node, key)
        previous = node.get(key)
        values = [(name, getattr(item, name)) for name in
                  ("string_value", "number_value", "bool_value")
                  if getattr(item, name) is not None]
        # GraphQL can return null for every unselected oneof field. Such nulls
        # are defaults, not a second value alongside string/number/bool. A
        # path-only string terminator can contain these same defaults.
        if item.null_value is not None or (not values and "null_value" in item.model_fields_set
                and not (isinstance(previous, _String) and previous.open)):
            values.append(("null_value", None))
        if len(values) > 1:
            _fail("一个参数分片包含多个值类型。")
        if not values:
            # Google also closes a streamed string with a path-only fragment.
            if not isinstance(previous, _String) or not previous.open or item.will_continue:
                _fail("无值分片没有对应的未结束字符串。")
            previous.open = False
            return
        kind, value = values[0]
        if key not in node:
            self._new_field()
        if kind == "string_value":
            if key in node and (not isinstance(previous, _String) or not previous.open):
                _fail("已完成的参数被重复写入。")
            string = previous if isinstance(previous, _String) else _String()
            if value:
                string.parts.append(value)
            string.open = item.will_continue is True
            node[key] = string
        else:
            if key in node or item.will_continue:
                _fail("标量参数重复或包含无效的续传标记。")
            node[key] = None if kind == "null_value" else value

    def _new_field(self):
        self.fields += 1
        if self.fields > MAX_ARGUMENT_FIELDS:
            _fail("参数字段数超过上限。")

    @staticmethod
    def _check_key(node: Optional[dict], key: Any):
        if node and isinstance(next(iter(node)), int) != isinstance(key, int):
            _fail("同一路径混用了数组和对象。")

    def finish(self):
        def materialize(value: Any):
            if isinstance(value, _String):
                if value.open:
                    _fail("字符串尚未结束，函数已结束。")
                return _normalize_string("".join(value.parts))
            if isinstance(value, dict):
                if value and isinstance(next(iter(value)), int):
                    # JSONPath admits only nonnegative integer indexes. For n
                    # distinct indexes, max == n-1 proves there are no holes.
                    if max(value) != len(value) - 1:
                        _fail("数组存在缺失元素。")
                    return [materialize(value[i]) for i in range(len(value))]
                return {key: materialize(item) for key, item in value.items()}
            if isinstance(value, float) and not math.isfinite(value):
                _fail("数值参数必须是有限数。")
            return value
        # Fold only strings that need it. Serializing the entire argument tree
        # through ASCII JSON expands Chinese text sixfold and duplicates it.
        return materialize(self.root)


@dataclass
class _Call:
    part: object
    arguments: _Arguments | None = field(default_factory=_Arguments)


@dataclass(slots=True)
class _BlockedPart:
    part: Any
    size: int


_ORDINARY_SDK_TEXT_FIELDS = frozenset({"text", "thought", "thought_signature"})


def _unchanged_ordinary_sdk_text(response: Any, candidate: Any, part: Any) -> bool:
    # A model_copy(update=...) would also mark these fields as explicitly set.
    if (type(response) is not types.GenerateContentResponse or "candidates" not in response.model_fields_set
            or type(response.candidates) is not list or len(response.candidates) != 1
            or type(candidate) is not types.Candidate or "content" not in candidate.model_fields_set):
        return False
    reason = candidate.finish_reason
    if reason is not None and reason is not types.FinishReason.FINISH_REASON_UNSPECIFIED:
        return False
    content = candidate.content
    if (type(content) is not types.Content or "parts" not in content.model_fields_set
            or type(content.role) is not str or content.role != "model"
            or type(content.parts) is not list or len(content.parts) != 1 or content.parts[0] is not part):
        return False
    if type(part) is not types.Part:
        return False
    fields = part.model_fields_set
    if "text" not in fields or not fields <= _ORDINARY_SDK_TEXT_FIELDS:
        return False
    text, thought, signature = part.text, part.thought, part.thought_signature
    return (type(text) is str and bool(text) and (thought is None or type(thought) is bool)
            and (signature is None or type(signature) is bytes))


class ToolStreamAssembler:
    """Per-attempt state; IDs, signatures and interleaved Part order survive."""

    def __init__(self):
        self.active = {}
        self.queues = {}
        self.ids = {}
        # Cumulative function traffic plus only *currently blocked* ordinary
        # parts. An ordinary part ready to send is not tool-assembly state.
        self.bytes = 0
        self.calls = 0

    def _account(self, part: Any) -> int:
        """字节记账（PRF-P2-2：repr 物化改按字段增量估长）。

        repr(part) 会递归构造整个 Part 的字符串表示（CJK 六倍展开、
        base64 / 长参数全量渲染），每个分片都要物化一份；按字段估长
        只读各字段的 len（O(1)），保持上限闸的粗估口径。
        """
        size = 96  # 对象/字段名开销
        text = getattr(part, "text", None)
        if isinstance(text, str):
            size += len(text)
        signature = getattr(part, "thought_signature", None)
        if signature is not None:
            size += len(signature) if isinstance(signature, (bytes, bytearray, str)) else 64
        inline = getattr(part, "inline_data", None)
        if inline is not None:
            blob = getattr(inline, "data", None)
            if blob is not None:
                size += len(blob) if isinstance(blob, (bytes, bytearray, str)) else 64
            mime = getattr(inline, "mime_type", None)
            if mime:
                size += len(mime)
        fc = getattr(part, "function_call", None)
        if fc is not None:
            size += 64
            name = getattr(fc, "name", None)
            if name:
                size += len(name)
            args = getattr(fc, "args", None)
            if args:
                size += estimate_json_chars(args)
            for partial in getattr(fc, "partial_args", None) or []:
                size += 48
                value = getattr(partial, "string_value", None)
                if value:
                    size += len(value)
        self.bytes += size
        if self.bytes > MAX_TOOL_STREAM_BYTES:
            _fail("缓冲超过字节上限。")
        return size

    def _feed(self, index: int, part: Any):
        fc = part.function_call
        active = self.active.setdefault(index, {})
        queue = self.queues.setdefault(index, deque())
        seen_ids = self.ids.setdefault(index, set())
        call = active.get(fc.id) if fc.id else None
        if call is None and (not fc.id or None in active):
            matches = [value for key, value in active.items()
                       if (not fc.id or key is None) and
                       (not fc.name or value.part.function_call.name == fc.name)]
            if len(matches) > 1:
                _fail("缺少调用 ID，无法关联并行分片。")
            call = matches[0] if matches else None
        if call is None:
            if not fc.name or not fc.name.strip():
                _fail("分片没有对应的函数名称。")
            if fc.id and fc.id in seen_ids:
                _fail("调用 ID 被重复使用。")
            if not fc.id and active:
                _fail("缺少调用 ID，无法开始另一条并行调用。")
            self.calls += 1
            if self.calls > MAX_TOOL_CALLS:
                _fail("调用数量超过上限。")
            if fc.id:
                seen_ids.add(fc.id)
            if not fc.partial_args and fc.will_continue is not True:
                _complete_arguments(fc)
                queue.append(part)
                return
            # The assembler owns the parsed values, not the caller's SDK
            # envelope. Keep header metadata, including ID/signature; shallow
            # copies release consumed PartialArg wrappers without mutating input.
            header = part.model_copy(update={"function_call": fc.model_copy(
                update={"partial_args": None})}) if fc.partial_args else part
            call = _Call(header)
            active[fc.id or None] = call
            queue.append(call)
        else:
            original = call.part.function_call
            if fc.name and fc.name != original.name:
                _fail("调用中途改变了函数名称。")
            if fc.id and original.id and fc.id != original.id:
                _fail("调用中途改变了 ID。")
            if fc.id and not original.id:
                if fc.id in seen_ids:
                    _fail("调用 ID 被重复使用。")
                del active[None]
                seen_ids.add(fc.id)
                active[fc.id] = call
                call.part = call.part.model_copy(update={"function_call": original.model_copy(update={"id": fc.id})})
            if part.thought_signature:
                if call.part.thought_signature and call.part.thought_signature != part.thought_signature:
                    _fail("同一调用包含冲突的思考签名。")
                call.part = call.part.model_copy(update={"thought_signature": part.thought_signature})
        if fc.args:
            _fail("增量调用混入了完整参数对象。")
        for item in fc.partial_args or []:
            call.arguments.add(item)
        if fc.will_continue is not True:
            try:
                args = call.arguments.finish()
            except (ValueError, UnicodeError, RecursionError):
                _fail("参数不是有效的 JSON 对象。")
            complete = call.part.function_call.model_copy(update={
                "args": args, "partial_args": None, "will_continue": None})
            _complete_arguments(complete)
            call.part = call.part.model_copy(update={"function_call": complete})
            del active[complete.id or None]
            # A finished sibling may still wait behind an open call. Keep its
            # materialized result, but not the source fragments used to build it.
            call.arguments.root.clear()
            call.arguments = None

    def restore_sdk(self, response: Any, *, can_discard_on_cap: Callable[[int], bool] | None = None,
                    _lend_unchanged: bool = False) -> Any:
        """Restore Parts; only the read-only Express frame renderer may borrow unchanged wrappers."""
        candidates = []
        for ci, candidate in enumerate(response.candidates or []):
            index = candidate.index if candidate.index is not None else ci
            queue = self.queues.setdefault(index, deque())
            parts = []
            for part in getattr(candidate.content, "parts", None) or []:
                if sdk_function_call(part, active=bool(self.active.get(index))) is not None:
                    self._account(part)
                    self._feed(index, part)
                    # A completion can free a prefix before the next sibling
                    # starts a different call, even in the very same frame.
                    self._drain_into(queue, parts)
                elif queue:
                    queue.append(_BlockedPart(part, self._account(part)))
                else:
                    parts.append(part)
            if has_finish_reason(candidate.finish_reason) and self.active.get(index):
                reason = getattr(candidate.finish_reason, "value", candidate.finish_reason)
                if can_discard_on_cap is None or reason not in FINISH_LENGTH or not can_discard_on_cap(index):
                    _fail("函数参数未完成，上游已结束回复。")
                # The caller already sent real text for this candidate, but
                # no call. A model cap does not complete any pending owner.
                # Keep cumulative function traffic and drop only blocked Parts
                # and this frame's undelivered Parts; do not move signatures.
                self.bytes -= sum(item.size for item in queue if isinstance(item, _BlockedPart))
                queue.clear()
                del self.active[index]
                parts.clear()
            if (_lend_unchanged and len(parts) == 1 and not queue and not self.active.get(index)
                    and _unchanged_ordinary_sdk_text(response, candidate, parts[0])):
                return response
            content = candidate.content.model_copy(update={"parts": parts}) if candidate.content else None
            candidates.append(candidate.model_copy(update={"content": content}))
        return response.model_copy(update={"candidates": candidates})

    def _drain_into(self, queue: deque, parts: list) -> None:
        while queue:
            value = queue[0]
            if isinstance(value, _Call):
                if value.arguments is not None:
                    break
                value = value.part
            elif isinstance(value, _BlockedPart):
                self.bytes -= value.size
                value = value.part
            parts.append(value)
            queue.popleft()

    def validate_end(self) -> None:
        if any(self.active.values()) or any(self.queues.values()):
            _fail("连接在函数参数完成前关闭。")
