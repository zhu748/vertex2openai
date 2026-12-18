"""Opt-in synthetic and preset text transport for the SDK and Studio channels.

Design references: ken050210/vertex-streaming-anti-truncation (Gateway 0.25.4)
and Xeltra233/Antigravity-gateway (see README for attribution). No tool is
executed. Decode native argument objects directly rather than reparsing OpenAI
JSON/SSE.
"""
import asyncio
from dataclasses import dataclass
from hashlib import blake2s
import json
import re
import secrets
import time

# 代理项快速筛查（_unicode 的热路径短路用）。
from request_tracking import SURROGATE_RE as _SURROGATE_RE

from fastapi.responses import StreamingResponse
from google.genai import types

from anti_truncation_rules import (
    CONTINUATION_INSTRUCTION,
    DEFAULT_STOP_COUNT,
    DEFAULT_STOP_TAG,
    DEFAULT_TRANSPORT_TOOL_NAME,
    SOLIUMBRA_TOOL,
    is_single_target_tool_config,
    prepare_meow_fields,
    request_tool_config,
    single_text_field,
    soliumbra_schema,
    strip_request_tool_config,
    transport_tool_bypass_reason,
    use_builtin_for_meow,
    validate_stop_exempt_tag,
    validate_stop_tag,
)
from anti_truncation_soliumbra import SoliumbraReply
from anti_truncation_tag_stop import STOP_USAGE_WAIT_SECONDS, TagStop, TagStopConfig
from models import OpenAIMessage
from response_validation import (
    AntiTruncationError,
    FINISH_KNOWN,
    FINISH_TRUNCATING,
    ResponsesTextCallOwner,
    has_native_tool_payload,
    sdk_function_call,
)
from tool_arguments import partial_argument_path

from model_capabilities import split_model_alias, supports_transport
from model_catalog import listed_suffixes
from model_resource import model_id_for_policy
from logger import log

_BYPASS_LABELS = {
    "tool-choice": "本轮明确指定了 tool_choice，保留客户端工具选择",
    "target-tool-choice": "本轮禁用或指定了其它工具，跳过预设正文工具",
    "target-tool-missing": "本轮未声明指定的预设正文工具",
    "target-tool-schema": "预设正文工具缺少有效的单字符串必填字段或结构化栏目定义",
    "invalid-transport-tool-name": "预设正文工具名格式不合法",
}


class TransportSelectionError(ValueError):
    code = 400


def supports_argument_stream(model: str) -> bool:
    """Official native stream: Gemini 3+, except 3.1 Flash-Lite."""
    from model_capabilities import get_profile

    model = model_id_for_policy(model)
    if "/" in model:  # An opaque resource does not identify a typed model.
        return False
    # Keep the supported-model boundary anchored to the Google model leaf.
    # Profile lookup is intentionally permissive for forward compatibility,
    # but a foreign model name containing "gemini-4" must not opt in.
    match = re.match(r"gemini-(\d+)(?=$|[.-])", model, re.I)
    if not match or int(match[1]) < 3:
        return False
    if re.match(r"gemini-3\.1-flash-lite(?:$|-)", model, re.I):
        return False
    profile = get_profile(model)
    return bool(profile.get("supports_stream_fc_args", False)
                and "stream_function_call_arguments" in types.FunctionCallingConfig.model_fields
                and "partial_args" in types.FunctionCall.model_fields)


@dataclass(frozen=True)
class TextTransport:
    tool_name: str
    mode: str
    native_stream: bool = False
    client_tool_names: frozenset[str] = frozenset()
    preserve_exact_empty_thought: bool = False
    text_field: str = "content"
    soliumbra_schema: dict | None = None
    meow_compat: bool = False
    meow_aliases: dict[str, str] | None = None
    tag_stop_config: TagStopConfig | None = None

    def decoder(self, *, allow_empty_incomplete=False):
        return TextDecoder(
            self.tool_name,
            self.client_tool_names,
            allow_empty_incomplete=allow_empty_incomplete,
            preserve_exact_empty_thought=self.preserve_exact_empty_thought,
            text_field=self.text_field,
            soliumbra_schema=self.soliumbra_schema,
            meow_compat=self.meow_compat,
            meow_aliases=self.meow_aliases,
            tag_stop=self.tag_stop_config.build() if self.tag_stop_config else None,
        )


def _builtin_tool_declaration(name: str) -> dict:
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": "Deliver the complete user-visible reply as text; end the call when the requested content is complete.",
            "parameters": {
                "type": "object",
                "properties": {
                    "content": {
                        "type": "string",
                        "description": "The requested reply itself, preserving its language, sections, formatting and markup.",
                    }
                },
                "required": ["content"],
                "additionalProperties": False,
            },
        },
    }


def _build_control_instruction(name: str, text_field: str, *, callable_other: bool, prefill: bool) -> str:
    text = "only the new continuation text" if prefill else "the entire user-visible answer"
    if callable_other:
        head = (
            f"Transport format for this reply: put all user-visible text, if any, in exactly one call of {name}; "
            f"its {text_field} string holds {text}, preserving all requested formatting, markup, language and sections. "
            f"{name} only transports text and performs no external action. "
            f"Call the other tools whenever the task needs them, with or without {name}."
        )
    else:
        head = (
            f"Transport format for this reply: call {name} exactly once. Put {text} in its {text_field} string, "
            "preserving all requested formatting, markup, language and sections. "
            "The function only transports text and performs no external action."
        )
    tail = (
        " This transport does not change the task. Do not add unsolicited commentary about this transport, "
        "tool selection or serialization. Once the requested content is complete, end the call without repeating "
        "finished content or adding filler. Preserve repetition explicitly requested by the task."
    )
    if prefill:
        return head + tail + "\n" + CONTINUATION_INSTRUCTION
    return head + tail


def _resolve_tag_stop_config(settings: dict) -> TagStopConfig | None:
    if not settings.get("anti_truncation_tag_stop", False):
        return None
    raw_tag = settings.get("anti_truncation_stop_tag", DEFAULT_STOP_TAG)
    tag = raw_tag if isinstance(raw_tag, str) and validate_stop_tag(raw_tag) is None else DEFAULT_STOP_TAG
    raw_count = settings.get("anti_truncation_stop_count", DEFAULT_STOP_COUNT)
    count = raw_count if type(raw_count) is int and raw_count >= 1 else DEFAULT_STOP_COUNT
    raw_exempt = settings.get("anti_truncation_stop_exempt_tag", "")
    exempt = raw_exempt if isinstance(raw_exempt, str) and validate_stop_exempt_tag(raw_exempt, tag) is None else ""
    wait = settings.get("anti_truncation_stop_usage_wait", "immediate")
    if wait not in ("immediate", "250ms", "natural"):
        wait = "immediate"
    return TagStopConfig(tag=tag, count=count, exempt_tag=exempt, usage_wait=wait)


def _prepare_soliumbra_transport(
    request, base_model: str, mode: str, client_tools: list, names: set[str], schema: dict, *,
    native_stream: bool, prefill: bool, preserve_exact_empty_thought: bool,
    meow_compat: bool, tag_stop_config: TagStopConfig | None,
):
    meow_aliases: dict[str, str] | None = None
    if meow_compat:
        aliased = prepare_meow_fields(request, schema)
        if aliased is not None:
            request, meow_aliases = aliased

    tool_cfg = request_tool_config(request)
    explicitly_named = is_single_target_tool_config(tool_cfg, SOLIUMBRA_TOOL)
    only_reply_and_context = tool_cfg is None and all(
        isinstance(t, dict) and (t.get("function") or {}).get("name") in (SOLIUMBRA_TOOL, "context")
        for t in client_tools
    )
    choice = request.tool_choice
    choice_lower = choice.lower() if isinstance(choice, str) else choice
    updates: dict = {}
    strip_cfg = False
    if choice_lower == "required" and (
        (not meow_compat and (explicitly_named or only_reply_and_context))
        or explicitly_named
    ):
        strip_cfg = True
        if not meow_compat:
            updates["tool_choice"] = {"type": "function", "function": {"name": SOLIUMBRA_TOOL}}
    elif choice is None:
        if explicitly_named:
            strip_cfg = True
            updates["tool_choice"] = (
                "required" if meow_compat else {"type": "function", "function": {"name": SOLIUMBRA_TOOL}}
            )
        else:
            updates["tool_choice"] = "auto"

    if prefill:
        updates["messages"] = [*request.messages, OpenAIMessage(role="user", content=CONTINUATION_INSTRUCTION)]

    if strip_cfg:
        updated_request = strip_request_tool_config(request, updates)
    elif updates:
        updated_request = request.model_copy(update=updates)
    else:
        updated_request = request

    incremental = bool(
        native_stream and request.stream and mode == "stream" and supports_argument_stream(base_model)
    )
    client_names = frozenset(n for n in names if n and n != SOLIUMBRA_TOOL)
    transport = TextTransport(
        SOLIUMBRA_TOOL,
        mode,
        incremental,
        client_names,
        preserve_exact_empty_thought=preserve_exact_empty_thought,
        text_field="content",
        soliumbra_schema=schema,
        meow_compat=meow_compat,
        meow_aliases=meow_aliases,
        tag_stop_config=tag_stop_config,
    )
    label = "小猫兼容结构化传输" if meow_compat else "结构化预设正文传输"
    log.info(
        f"[抗截断] {base_model} | {mode} | {label} | "
        f"{'真流式支持原生增量参数' if incremental else '完整函数参数还原'}。"
    )
    return updated_request, transport


def prepare_transport(request, base_model: str, settings: dict, *,
                      search: bool = False, native_stream: bool = False,
                      prefill: bool = False, preserve_exact_empty_thought: bool = False):
    """Called AFTER console injection/prefill so synthetic tools cannot disable them.

    Only an enabled model suffix opts in. Neither console defaults nor the
    legacy request parameter may activate a plain model or override its suffix.
    Genuine tools keep their schemas/signatures; incompatible contracts bypass
    this optional transport instead of silently changing their semantics.
    """
    _, alias_mode = split_model_alias(request.model)
    if alias_mode is None:
        return request, None
    mode = alias_mode
    if f"-antitruncation-{mode}" not in listed_suffixes(base_model, settings):
        raise TransportSelectionError("该模型的抗截断后缀未开启，请先在设置中为此模型开启对应后缀。")

    extra = request.model_extra or {}
    reason = None
    if not supports_transport(base_model):
        reason = "该模型不支持文本函数传输"
    elif search:
        reason = "搜索与合成函数传输不能可靠混用"
    elif request.response_format and request.response_format.get("type") not in (None, "text"):
        reason = "本轮使用结构化输出"
    elif request.n not in (None, 1) or extra.get("best_of") not in (None, 1):
        # best_of 用 not in (None, 1)：JSON "best_of": null 会以 None 落进
        # model_extra，旧写法 extra.get("best_of", 1) != 1 把它误判成多候选。
        reason = "本轮请求多个候选"
    elif extra.get("functions") or extra.get("function_call") or any(
            m.role == "function" or (m.model_extra or {}).get("function_call") for m in request.messages):
        reason = "本轮使用旧版 functions 协议"
    elif any(t.get("type", "function") != "function" for t in (request.tools or [])):
        reason = "本轮包含内建搜索或非函数工具"
    if reason:
        log.info(f"ℹ️ [抗截断] 本轮跳过：{reason}。")
        return request, None

    meow_compat = bool(settings.get("anti_truncation_meow_compat", False))
    transport_tool_name = str(settings.get("anti_truncation_transport_tool_name") or "").strip()
    if meow_compat:
        if use_builtin_for_meow(request):
            meow_compat = False
            transport_tool_name = ""
        else:
            transport_tool_name = SOLIUMBRA_TOOL

    bypass = transport_tool_bypass_reason(request, transport_tool_name, meow_compat)
    if bypass:
        log.info(f"ℹ️ [抗截断] 本轮跳过：{_BYPASS_LABELS.get(bypass, bypass)}。")
        return request, None

    client_tools = list(request.tools or [])
    names = {
        fn_name for t in client_tools
        if isinstance(t, dict) and isinstance((fn_name := (t.get("function") or {}).get("name")), str) and fn_name
    }
    tag_stop_config = _resolve_tag_stop_config(settings)

    schema = soliumbra_schema(transport_tool_name, client_tools, meow_compat)
    if meow_compat and not schema:
        log.info(f"ℹ️ [抗截断] 本轮跳过：{_BYPASS_LABELS['target-tool-schema']}。")
        return request, None
    if schema is not None:
        return _prepare_soliumbra_transport(
            request, base_model, mode, client_tools, names, schema,
            native_stream=native_stream, prefill=prefill,
            preserve_exact_empty_thought=preserve_exact_empty_thought,
            meow_compat=meow_compat, tag_stop_config=tag_stop_config,
        )

    strip_cfg = False
    if transport_tool_name:
        name = transport_tool_name
        text_field = single_text_field(name, client_tools) or "content"
        strip_cfg = is_single_target_tool_config(request_tool_config(request), name)
        tools_out = client_tools
    else:
        name = DEFAULT_TRANSPORT_TOOL_NAME
        if any(client_name.startswith(name) for client_name in names):
            for _ in range(8):
                candidate_name = "router_" + secrets.token_hex(12)
                if candidate_name not in names:
                    name = candidate_name
                    break
            else:
                raise AntiTruncationError("抗截断：无法生成不冲突的临时函数名。")
        text_field = "content"
        tools_out = [*client_tools, _builtin_tool_declaration(name)]

    selector_eff = {"type": "function", "function": {"name": name}} if strip_cfg else request.tool_choice
    selector_lower = selector_eff.lower() if isinstance(selector_eff, str) else selector_eff
    other_names = frozenset(n for n in names if n != name)
    callable_other = (
        bool(other_names)
        and selector_lower != "none"
        and not (isinstance(selector_eff, dict) and selector_eff.get("type") == "function")
    )
    choice = "required" if callable_other else {"type": "function", "function": {"name": name}}
    control = _build_control_instruction(name, text_field, callable_other=callable_other, prefill=prefill)
    messages = [*request.messages, OpenAIMessage(role="user", content=control)]
    updates = {"messages": messages, "tools": tools_out, "tool_choice": choice}
    updated_request = (
        strip_request_tool_config(request, updates)
        if strip_cfg
        else request.model_copy(update=updates)
    )
    # Native argument streaming now handles both our text transport tool and
    # client tools/history: real client tool fragments pass through to
    # ToolStreamAssembler while text fragments stream immediately.
    incremental = bool(
        native_stream and request.stream and mode == "stream" and supports_argument_stream(base_model)
    )
    transport = TextTransport(
        name,
        mode,
        incremental,
        other_names if callable_other else frozenset(),
        preserve_exact_empty_thought=preserve_exact_empty_thought,
        text_field=text_field,
        tag_stop_config=tag_stop_config,
    )
    log.info(
        f"[抗截断] {base_model} | {mode} | "
        f"{'真流式支持原生增量参数' if incremental else '完整函数参数还原'}。"
    )
    return updated_request, transport


def _exact_signed_empty_thought(part: types.Part) -> bool:
    return (type(part) is types.Part and part.model_fields_set == {"text", "thought", "thought_signature"}
            and type(part.text) is str and part.text == "" and part.thought is True
            and type(part.thought_signature) is bytes)


def _sdk_call_id_key(ident: str) -> str | bytes:
    if len(ident) <= 256:
        return ident
    # Keep one digest, and never encode a provider-sized temporary buffer.
    digest = blake2s()
    for pos in range(0, len(ident), 4096):
        digest.update(ident[pos:pos + 4096].encode("utf-8", "surrogatepass"))
    return digest.digest()


def _matches_argument_path(path: str, field: str) -> bool:
    if path == f"$.{field}":
        return True
    try:
        return partial_argument_path(path) == (field,)
    except ValueError:
        return False


def _partial_has_non_string_arm(item) -> bool:
    fields_set = getattr(item, "model_fields_set", None) or ()
    return (
        getattr(item, "bool_value", None) is not None
        or getattr(item, "number_value", None) is not None
        or getattr(item, "null_value", None) is not None
        or "null_value" in fields_set
    )


class TextDecoder:
    """One attempt, one text-transport call; bounded state for native partialArgs.

    Direct text is held until the outcome is known, avoiding duplicate preambles
    when a text-transport call follows. Genuine tool calls (complete or streamed)
    and thoughts pass through. No upstream signatures from the text-transport
    call are attached to rewritten text.
    """

    def __init__(
        self,
        tool_name: str,
        client_tool_names=None,
        *,
        allow_empty_incomplete: bool = False,
        preserve_exact_empty_thought: bool = False,
        text_field: str = "content",
        soliumbra_schema: dict | None = None,
        meow_compat: bool = False,
        meow_aliases: dict[str, str] | None = None,
        tag_stop: TagStop | None = None,
    ):
        self.response_owner = ResponsesTextCallOwner(tool_name) if allow_empty_incomplete else None
        self.preserve_exact_empty_thought = preserve_exact_empty_thought
        self.tool_name = tool_name
        self.text_field = text_field or "content"
        self.client_tool_names = client_tool_names
        self.soliumbra_schema = soliumbra_schema
        self.meow_compat = meow_compat
        self.meow_aliases = meow_aliases
        self.soliumbra_reply: SoliumbraReply | None = None
        self._soliumbra_full = False
        self.tag_stop = tag_stop
        self.stopped_by_tag = False

        self.seen = False
        self.closed = False
        self.string_started = False
        self.string_closed = False
        self.pending_high = ""
        self.finish_reason = None
        self.real_tool = False
        self.last_call_owned = False
        self.visible = False
        self.visible_reasoning = False
        self.pending_text: list = []
        self.pending_size = 0

        # Used while checking Express SDK Parts, including mixed partial client calls.
        self._sdk_private_id: str | bytes | None = None
        self._active_public_ids: set[str | bytes] = set()
        self._active_public_nameless = False

    def _unicode(self, text: str) -> str:
        # A pending high surrogate must still consume the next character.
        # Otherwise exact ASCII needs no scan; leave other strings to the regex.
        if not self.pending_high and (
                (type(text) is str and text.isascii()) or _SURROGATE_RE.search(text) is None):
            return text
        out = []
        for char in text:
            code = ord(char)
            if self.pending_high:
                high = self.pending_high
                self.pending_high = ""
                if 0xDC00 <= code <= 0xDFFF:
                    out.append(chr(0x10000 + ((ord(high) - 0xD800) << 10) + code - 0xDC00))
                    continue
                raise AntiTruncationError("抗截断：上游返回了无效的 Unicode 代理项。")
            if 0xD800 <= code <= 0xDBFF:
                self.pending_high = char
            elif 0xDC00 <= code <= 0xDFFF:
                raise AntiTruncationError("抗截断：上游返回了无效的 Unicode 代理项。")
            else:
                out.append(char)
        return "".join(out)

    def _soliumbra_key(self, wire_key: str) -> str:
        if self.meow_aliases is not None:
            return self.meow_aliases.get(wire_key, wire_key)
        return wire_key

    def _is_active_public(self, call_id: str | None) -> bool:
        if call_id and self._active_public_ids:
            return _sdk_call_id_key(call_id) in self._active_public_ids
        return self._active_public_nameless

    def _note_public_call(self, call_id: str | None, will_continue) -> None:
        if will_continue is True:
            if call_id:
                self._active_public_ids.add(_sdk_call_id_key(call_id))
            else:
                self._active_public_nameless = True
        else:
            if call_id and self._active_public_ids:
                self._active_public_ids.discard(_sdk_call_id_key(call_id))
            elif not call_id:
                self._active_public_nameless = False

    def _call_soliumbra(self, args, partial, will_continue, *, cut_short: bool = False) -> str:
        if self.soliumbra_reply is None:
            self.soliumbra_reply = SoliumbraReply(self.soliumbra_schema, self.tag_stop, self.meow_aliases)
        reply = self.soliumbra_reply
        if args is not None and (args or (partial is None and will_continue is not True)):
            if self._soliumbra_full or reply.fields or not isinstance(args, dict):
                raise AntiTruncationError("抗截断：结构化正文函数的参数必须是对象。")
            self._soliumbra_full = True
            for wire_key, value in args.items():
                reply.append(self._soliumbra_key(wire_key), value, closed=True)
        for item in partial or []:
            if self.tag_stop and self.tag_stop.marker():
                break
            path = getattr(item, "json_path", None)
            try:
                keys = partial_argument_path(path)
            except ValueError as exc:
                raise AntiTruncationError("抗截断：上游增量函数参数的路径或类型不正确。") from exc
            if len(keys) != 1 or not isinstance(keys[0], str) or self._soliumbra_full or _partial_has_non_string_arm(item):
                raise AntiTruncationError("抗截断：上游增量函数参数的路径或类型不正确。")
            key = self._soliumbra_key(keys[0])
            value = getattr(item, "string_value", None)
            continuing = getattr(item, "will_continue", None) is True
            if value is None:
                if key not in reply.fields or continuing:
                    raise AntiTruncationError("抗截断：上游增量函数参数的路径或类型不正确。")
                reply.append(key, "", closed=True, allow_early_story=not self.meow_compat)
            elif isinstance(value, str):
                reply.append(key, value, closed=not continuing, allow_early_story=not self.meow_compat)
            else:
                raise AntiTruncationError("抗截断：上游增量函数参数的路径或类型不正确。")
        if will_continue is not True:
            reply.flush(True)
            text = reply.take()
            self.closed = True
        else:
            text = reply.take()
        if self.tag_stop and self.tag_stop.matched:
            self.stopped_by_tag = True
            self.closed = True
        self.visible |= bool(text)
        return text

    def _call_single_field(self, args, partial, will_continue) -> str:
        out = []
        if args is not None and (args or (partial is None and will_continue is not True)):
            if self.string_closed or self.string_started or not isinstance(args, dict) or not isinstance(args.get(self.text_field), str):
                raise AntiTruncationError(f"抗截断：正文函数的 {self.text_field} 必须是字符串。")
            self.string_started = True
            out.append(self._unicode(args[self.text_field]))
            self.string_closed = True
        for item in partial or []:
            if self.tag_stop and self.tag_stop.marker():
                break
            path = getattr(item, "json_path", None)
            value = getattr(item, "string_value", None)
            if self.string_closed or not _matches_argument_path(path, self.text_field) or _partial_has_non_string_arm(item):
                raise AntiTruncationError("抗截断：上游增量函数参数的路径或类型不正确。")
            closes_string = self.string_started and value is None and getattr(item, "will_continue", None) is not True
            if not isinstance(value, str) and not closes_string:
                raise AntiTruncationError("抗截断：上游增量函数参数的路径或类型不正确。")
            if isinstance(value, str):
                self.string_started = True
                out.append(self._unicode(value))
            if getattr(item, "will_continue", None) is not True:
                self.string_closed = True
        text = "".join(out)
        if self.tag_stop and text:
            text = self.tag_stop.clip(text, "tool")
            if self.tag_stop.matched:
                self.stopped_by_tag = True
                self.string_closed = True
                self.closed = True
        if will_continue is not True and not self.stopped_by_tag:
            if not self.string_closed or self.pending_high:
                raise AntiTruncationError("抗截断：正文函数参数未完整结束。")
            self.closed = True
        self.visible |= bool(text)
        return text

    def call(
        self,
        name,
        args,
        partial=None,
        will_continue=None,
        *,
        call_id: str | None = None,
        allow_public_partial: bool = False,
        cut_short: bool = False,
    ) -> str | None:
        owned_active = self.seen and not self.closed
        public_continuation = not name and allow_public_partial and self._is_active_public(call_id)
        is_owned = name == self.tool_name or (not name and owned_active and not public_continuation)
        if not is_owned:
            if not name:
                if public_continuation:
                    self._note_public_call(call_id, will_continue)
                    self.real_tool = True
                    self.last_call_owned = False
                    return None
                raise AntiTruncationError("抗截断：收到无法关联的增量函数调用。")
            if (partial is not None or will_continue) and not allow_public_partial:
                raise AntiTruncationError("抗截断：收到无法关联的增量函数调用。")
            if self.client_tool_names is not None and name not in self.client_tool_names:
                raise AntiTruncationError("抗截断：上游返回了未声明的函数调用。")
            if allow_public_partial and (partial is not None or will_continue is True):
                self._note_public_call(call_id, will_continue)
            self.real_tool = True
            self.last_call_owned = False
            return None

        if self.closed:
            raise AntiTruncationError("抗截断：上游重复调用了正文传输函数。")
        self.seen = True
        self.last_call_owned = True
        self.pending_text.clear()
        self.pending_size = 0
        if self.soliumbra_schema is not None:
            return self._call_soliumbra(args, partial, will_continue, cut_short=cut_short)
        return self._call_single_field(args, partial, will_continue)

    def finish(self, reason) -> list:
        reason = getattr(reason, "value", reason)
        reason = str(reason or "").upper()
        if not reason or reason.endswith("UNSPECIFIED"):
            return []
        if self.finish_reason:
            raise AntiTruncationError("抗截断：上游重复发送结束标记。")
        self.finish_reason = reason
        # 结束原因白名单来自 response_validation 的共享分类表
        # （FINISH_TRUNCATING = 可提前收尾；FINISH_KNOWN = 全部已知合法原因）：
        if self.seen and not self.closed and reason not in FINISH_TRUNCATING:
            raise AntiTruncationError("抗截断：正文函数未结束，上游提前关闭了回复。")
        if reason not in FINISH_KNOWN:
            raise AntiTruncationError(f"抗截断：上游回复异常结束（{reason}）。")
        if self.soliumbra_schema is not None:
            if self.soliumbra_reply is not None and not self.closed and reason in FINISH_TRUNCATING:
                tail = self.soliumbra_reply.finish(cut_short=True)
                self.closed = True
                if tail:
                    self.visible = True
                    return [types.Part(text=tail)]
            if (
                reason == "STOP"
                and not self.stopped_by_tag
                and not self.seen
                and not (self.meow_compat and self.real_tool)
            ):
                raise AntiTruncationError("抗截断：上游未调用结构化正文传输函数。")
            if (
                self.soliumbra_reply is not None
                and self.seen
                and not self.stopped_by_tag
                and reason not in FINISH_TRUNCATING
            ):
                self.soliumbra_reply.validate_required()
            self.pending_text = []
            return []
        pending = self.pending_text if not self.seen else []
        self.pending_text = []
        return pending

    def validate_end(self):
        if not self.finish_reason:
            raise AntiTruncationError("抗截断：上游连接已结束，但未收到结束标记。")
        # The closed private call may carry a valid empty string. It cannot
        # erase a genuine reasoning item, nor may reasoning close an open call.
        reasoning_stop = (self.finish_reason == "STOP" and self.visible_reasoning
                          and (not self.seen or self.closed))
        if not self.visible and not self.real_tool and not (
                self.response_owner and (self.finish_reason in FINISH_TRUNCATING or reasoning_stop)):
            raise AntiTruncationError("抗截断：上游没有返回正文或真实工具调用。")

    def _check_sdk_fragment(self, call: types.FunctionCall, role: str | None) -> None:
        active = self.seen  # Called only before the private call is closed.
        public_continuation = not call.name and self._is_active_public(call.id)
        owned = call.name == self.tool_name or (active and not call.name and not public_continuation)
        # Check the original candidate, before restore_sdk builds a model
        # Content. Some SDK chunks omit the role; that is not a contradiction.
        if owned and role and role != "model":
            raise AntiTruncationError("抗截断：正文传输调用来自非模型角色。")
        key = self._sdk_private_id
        if call.id and key is not None:
            # A public sibling cannot claim the private ID; an unrelated
            # (possibly very large) public ID never becomes our private ID.
            matches = call.id == key if isinstance(key, str) else _sdk_call_id_key(call.id) == key
            if matches != owned:
                raise AntiTruncationError("抗截断：正文传输调用的标识发生冲突。")
        elif call.id and owned and (active or call.will_continue):
            self._sdk_private_id = _sdk_call_id_key(call.id)
        if owned and any(_partial_has_non_string_arm(arg) for arg in call.partial_args or ()):
            # An explicit ProtoJSON nullValue is active, even when its value
            # is null. Ordinary null number/bool fields are unset.
            raise AntiTruncationError("抗截断：正文增量参数必须具有唯一的字符串值。")

    def _clip_sdk_pending(self, pending: list) -> list:
        if not self.tag_stop or not pending:
            return pending
        clipped = []
        for part in pending:
            if part.text and not part.thought:
                piece = self.tag_stop.clip(part.text, "plain")
                if piece:
                    clipped.append(part if piece == part.text else part.model_copy(update={"text": piece}))
                if self.tag_stop.matched:
                    self.stopped_by_tag = True
                    break
            else:
                clipped.append(part)
        return clipped

    def _restore_sdk_candidate(self, candidate, *, allow_public_partial: bool, buffered: bool):
        out = []
        parts = getattr(candidate.content, "parts", None) or []
        raw_reason = candidate.finish_reason
        reason_str = (
            str(getattr(raw_reason, "value", raw_reason) or "").upper()
            if raw_reason and raw_reason is not types.FinishReason.FINISH_REASON_UNSPECIFIED
            else ""
        )
        cut_short = reason_str in FINISH_TRUNCATING
        # Only Responses supplies a complete buffered candidate here. If it
        # contains no private call, its original Parts are the fallback. Do
        # not move direct text (or its signature) past a real tool/thought.
        ordered_fallback = (
            self.response_owner is not None
            and self.soliumbra_schema is None
            and not any(getattr(getattr(part, "function_call", None), "name", None) == self.tool_name for part in parts)
        )
        for part in parts:
            if self.finish_reason:
                raise AntiTruncationError("抗截断：结束标记之后仍有输出。")
            call_active = (self.seen and not self.closed) or bool(self._active_public_ids) or self._active_public_nameless
            call = sdk_function_call(part, active=call_active)
            if self.response_owner is None and has_native_tool_payload(part):
                # Chat cannot project this native owner. Keep the fence
                # even when a contradictory text/private-call arm on the
                # same Part is suppressed by this decoder. Do not invent
                # payloads or expose a signature on generated text.
                if call is None and not part.text:
                    out.append(part)
                    continue
                out.append(part.model_copy(update={"text": None, "function_call": None, "inline_data": None,
                                                   "file_data": None, "thought_signature": None}))
            if call is not None:
                partial = getattr(call, "partial_args", None)
                continuing = getattr(call, "will_continue", None)
                if (self.response_owner is None and not self.closed and isinstance(call, types.FunctionCall)
                        and (self.seen or partial or continuing or call.name == self.tool_name)):
                    self._check_sdk_fragment(call, getattr(candidate.content, "role", None))
                text = self.call(
                    call.name, call.args, partial, continuing,
                    call_id=getattr(call, "id", None),
                    allow_public_partial=allow_public_partial,
                    cut_short=cut_short,
                )
                if text is None:
                    out.append(part)
                elif text:
                    out.append(types.Part(text=text))
                if self.stopped_by_tag:
                    break
            elif part.text and not part.thought:
                if self.soliumbra_schema is not None:
                    continue
                if not self.seen:
                    self.pending_size += len(part.text)
                    if self.pending_size > 8 * 1024 * 1024:
                        raise AntiTruncationError("抗截断：未按正文函数输出的文本超出缓冲上限。")
                    if ordered_fallback:
                        if self.tag_stop:
                            piece = self.tag_stop.clip(part.text, "plain")
                            if piece:
                                out.append(part if piece == part.text else part.model_copy(update={"text": piece}))
                                self.visible = True
                            if self.tag_stop.matched:
                                self.stopped_by_tag = True
                                break
                        else:
                            out.append(part)
                            self.visible = True
                    elif not self.response_owner:
                        self.pending_text.append(part)
            elif (not part.text and part.thought_signature and self.last_call_owned
                  and not (self.response_owner and part.thought is True and part.text == "")
                  and not (self.preserve_exact_empty_thought and self.closed and _exact_signed_empty_thought(part))):
                # A bare late signature can belong to the private call. An
                # explicit empty thought can keep its own Part; Chat needs
                # an exact shape and a completed private call to tell them apart.
                continue
            else:
                if self.response_owner and part.thought is True and part.text and not part.text.isspace():
                    self.visible_reasoning = True
                out.append(part)

        if self.stopped_by_tag:
            self.finish_reason = "STOP"
            content = types.Content(role="model", parts=out)
            return candidate.model_copy(update={"content": content, "finish_reason": types.FinishReason.STOP})

        # The SDK can explicitly carry the enum default on an interim
        # chunk. Keep waiting for a real terminal (also checked at EOF).
        if reason_str:
            pending = self._clip_sdk_pending(self.finish(raw_reason))
            out.extend(pending)
            self.visible |= any(getattr(p, "text", None) for p in pending)
            if self.stopped_by_tag:
                self.finish_reason = "STOP"
                content = types.Content(role="model", parts=out)
                return candidate.model_copy(update={"content": content, "finish_reason": types.FinishReason.STOP})
            self.validate_end()
        content = types.Content(role="model", parts=out)
        return candidate.model_copy(update={"content": content})

    def restore_sdk(self, response, *, allow_public_partial: bool = False, buffered: bool = False):
        if self.tag_stop is not None:
            self.tag_stop.observe_sdk_frame(response, buffered=buffered)
            if self.stopped_by_tag:
                empty = [
                    c.model_copy(update={"content": types.Content(role="model", parts=[]), "finish_reason": None})
                    for c in (response.candidates or [])
                ]
                return response.model_copy(update={"candidates": empty, "usage_metadata": None})
        candidates = [
            self._restore_sdk_candidate(candidate, allow_public_partial=allow_public_partial, buffered=buffered)
            for candidate in (response.candidates or [])
        ]
        if self.stopped_by_tag and not buffered:
            return response.model_copy(update={"candidates": candidates, "usage_metadata": None})
        return response.model_copy(update={"candidates": candidates})

    def _cookie_call_output(self, name, args, partial=None, will_continue=None):
        # On the buffered Responses path provisional direct text already has
        # its correct position in the collector. Withdraw it once, only on the
        # first actual private call. Never confuse real calls with this marker.
        had_direct = self.response_owner is not None and not self.seen and self.pending_size > 0
        text = self.call(name, args, partial, will_continue)
        if text is None:
            return None
        events = [("responses_discard_direct", None)] if had_direct else []
        if text:
            events.append(("text", text))
        return events

    def _clip_cookie_pending(self, pending: list) -> list:
        if not self.tag_stop or not pending:
            return pending
        clipped = []
        for kind, value in pending:
            if kind == "text" and isinstance(value, str):
                piece = self.tag_stop.clip(value, "plain")
                if piece:
                    clipped.append((kind, piece))
                if self.tag_stop.matched:
                    self.stopped_by_tag = True
                    break
            else:
                clipped.append((kind, value))
        return clipped

    def cookie_event(self, status, data, *, buffered: bool = False):
        if self.stopped_by_tag:
            if buffered and status == "usage":
                return [(status, data)]
            return []
        if self.finish_reason and status in ("function_call", "text", "thought", "image", "thought_image", "hidden_thought"):
            raise AntiTruncationError("抗截断：结束标记之后仍有输出。")
        if self.response_owner and status == "thought" and data and not data.isspace():
            self.visible_reasoning = True
        if status in ("thought_image", "hidden_thought"):
            # A subsequent opaque signature belongs to this real source part,
            # not a private transport call from earlier in the response.
            self.last_call_owned = False
        if status == "responses_partial_call":
            name = data.get("name")
            if not self.response_owner.owns(name, data.get("id"),
                                            data.get("willContinue", data.get("will_continue")), True):
                self.last_call_owned = False
                return [(status, None)]  # Never present client-visible arguments as text.
            # Only this request's own private tool is a text transport. Preserve
            # its visible prefix; its private name, signatures and ID stay hidden.
            call = types.FunctionCall.model_validate(data)
            events = self._cookie_call_output(call.name, call.args, call.partial_args, call.will_continue)
            if self.stopped_by_tag:
                self.finish_reason = "STOP"
                return (events or []) + [("finish", "STOP")]
            return events
        if status == "function_call":
            if self.response_owner:
                self.response_owner.owns(data.get("name"), data.get("id"), False, False)
            events = self._cookie_call_output(data.get("name"), data.get("args"))
            if events is None:
                return [(status, data)]
            if self.stopped_by_tag:
                self.finish_reason = "STOP"
                return events + [("finish", "STOP")]
            return events
        if status == "text":
            if self.soliumbra_schema is not None:
                return []
            if not self.seen:
                self.pending_size += len(data)
                if self.pending_size > 8 * 1024 * 1024:
                    raise AntiTruncationError("抗截断：未按正文函数输出的文本超出缓冲上限。")
                if self.response_owner:
                    if self.tag_stop:
                        piece = self.tag_stop.clip(data, "plain")
                        out = [(status, piece)] if piece else []
                        if self.tag_stop.matched:
                            self.stopped_by_tag = True
                            self.visible |= bool(piece)
                            self.finish_reason = "STOP"
                            return out + [("finish", "STOP")]
                        return out
                    return [(status, data)]  # Provisional only; Responses never streams this collector.
                self.pending_text.append((status, data))
            return []
        if status == "thought_signature":
            if self.last_call_owned and data.get("part_kind") == "signature_only":
                return []
            if self.response_owner:
                # An attached signature follows its own source event. Direct
                # text suppressed after the private call has no public carrier.
                return [] if self.seen and data.get("part_kind") == "text" else [(status, data)]
            if not self.seen and self.pending_text:
                self.pending_text.append((status, data))
                return []
        if status == "finish":
            pending = self.finish(data)
            if pending and not isinstance(pending[0], tuple):
                pending = [("text", p.text) for p in pending if getattr(p, "text", None)]
            pending = self._clip_cookie_pending(pending)
            if self.response_owner and not self.seen and self.pending_size:
                self.visible = True
            self.visible |= any(kind == "text" and value for kind, value in pending)
            if self.stopped_by_tag:
                self.finish_reason = "STOP"
                return pending + [("finish", "STOP")]
            self.validate_end()
            return pending + [(status, data)]
        return [(status, data)]

    async def _drain_cookie_tail_usage(self, iterator) -> None:
        if self.tag_stop is None or self.tag_stop.usage_wait == "immediate":
            return
        if self.tag_stop.has_final_cookie_usage():
            return
        deadline = (
            time.monotonic() + STOP_USAGE_WAIT_SECONDS
            if self.tag_stop.usage_wait == "250ms"
            else None
        )
        while True:
            try:
                if deadline is not None:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return
                    status, data = await asyncio.wait_for(iterator.__anext__(), timeout=remaining)
                else:
                    status, data = await iterator.__anext__()
            except (StopAsyncIteration, TimeoutError):
                return
            except Exception:
                return
            if status in ("retryable_error", "fatal_error", "cookie_error"):
                return
            self.tag_stop.observe_cookie_event(status, data)
            if self.tag_stop.usage_wait == "250ms" and self.tag_stop.has_final_cookie_usage():
                return

    async def cookie_stream(self, events):
        iterator = events.__aiter__()
        try:
            async for status, data in iterator:
                if self.tag_stop is not None:
                    self.tag_stop.observe_cookie_event(status, data)
                    if status == "usage":
                        continue
                emitted = self.cookie_event(status, data)
                if self.tag_stop is not None and status == "finish" and not self.stopped_by_tag:
                    latest = self.tag_stop.latest_cookie_usage()
                    if latest:
                        yield "usage", latest
                for event in emitted:
                    yield event
                if self.stopped_by_tag:
                    await self._drain_cookie_tail_usage(iterator)
                    final_usage = self.tag_stop.final_cookie_usage() if self.tag_stop else None
                    if final_usage:
                        yield "usage", final_usage
                    else:
                        yield "tag_stop_cutoff", None
                    break
            self.validate_end()
        except AntiTruncationError as exc:
            yield "transport_error", str(exc)
        finally:
            close = getattr(events, "aclose", None)
            if close is not None:
                await close()

    def cookie_events(self, events, *, buffered: bool = False):
        for status, data in events:
            if self.tag_stop is not None:
                self.tag_stop.observe_cookie_event(status, data, buffered=buffered)
            yield from self.cookie_event(status, data, buffered=buffered)


def buffered_sse(payload: dict, include_usage: bool = False):
    """The client requested SSE, but chose the buffered upstream transport."""
    async def generate():
        base = {"id": payload.get("id"), "object": "chat.completion.chunk",
                "created": payload.get("created", int(time.time())), "model": payload.get("model")}
        for choice in payload.get("choices", []):
            message = dict(choice["message"])
            if message.get("tool_calls"):
                message["tool_calls"] = [dict(call, index=i) for i, call in enumerate(message["tool_calls"])]
            chunk = dict(base, choices=[{"index": choice.get("index", 0), "delta": message,
                                         "finish_reason": None}])
            yield f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n"
            chunk = dict(base, choices=[{"index": choice.get("index", 0), "delta": {},
                                         "finish_reason": choice["finish_reason"]}])
            yield f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n"
        if include_usage and payload.get("usage"):
            yield f"data: {json.dumps(dict(base, choices=[], usage=payload['usage']))}\n\n"
        yield "data: [DONE]\n\n"
    return StreamingResponse(generate(), media_type="text/event-stream")
