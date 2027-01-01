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
    MAX_SOLIUMBRA_CHARS,
    MEOW_CONTEXT_TOOL,
    SOLIUMBRA_TOOL,
    STOP_USAGE_WAIT_MODES,
    has_meow_sync_placeholder,
    is_single_target_tool_config,
    prepare_meow_fields_checked,
    request_tool_config,
    single_text_field,
    soliumbra_schema,
    strip_request_tool_config,
    transport_tool_bypass_reason,
    use_builtin_for_meow,
    validate_stop_exempt_tag,
    validate_stop_tag,
)
from anti_truncation_soliumbra import SoliumbraReply, fold_surrogates
from anti_truncation_tag_stop import STOP_USAGE_WAIT_SECONDS, TagStop, TagStopConfig
from models import OpenAIMessage
from response_validation import (
    AntiTruncationError,
    FINISH_KNOWN,
    FINISH_LENGTH,
    FINISH_TRUNCATING,
    ResponsesTextCallOwner,
    has_native_tool_payload,
    sdk_function_call,
)
from streaming import sse_frame
from tool_arguments import partial_argument_path

from model_capabilities import split_model_alias, supports_transport, translated_model_and_search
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
_MEOW_ALIAS_MISS_LABELS = {
    "sync-tail-missing": "未匹配到末尾 call_sync_final 同步签名",
    "prompt-mismatch": "modelThink 模板与已支持的 Meowssiah 预设版本不一致",
    "status-mismatch": "syncPayload.status 与预设原版文案不一致",
    "deep-steps-mismatch": "深度大思考 mode 或 deep_think_required_steps 格式不匹配",
    "history-incompatible": "历史 soliumbra_reply 工具参数不兼容别名改写",
}


class TransportSelectionError(ValueError):
    code = 400


def supports_argument_stream(model: str) -> bool:
    """Official native stream: Gemini 3+ (except 3.1 Flash-Lite) or catalog-verified models."""
    from model_capabilities import get_profile

    model = model_id_for_policy(model)
    if "/" in model:  # An opaque resource does not identify a typed model.
        return False
    profile = get_profile(model)
    sdk_ready = (
        "stream_function_call_arguments" in types.FunctionCallingConfig.model_fields
        and "partial_args" in types.FunctionCall.model_fields
    )
    if not sdk_ready:
        return False
    # Keep the supported-model boundary anchored to the Google model leaf.
    # Profile lookup is intentionally permissive for forward compatibility,
    # but a foreign model name containing "gemini-4" must not opt in. Models
    # without version digits (e.g. gemini-helium) opt in via the catalog flag.
    match = re.match(r"gemini-(\d+)(?=$|[.-])", model, re.I)
    if match:
        if int(match[1]) < 3 or re.match(r"gemini-3\.1-flash-lite(?:$|-)", model, re.I):
            return False
        return bool(profile.get("supports_stream_fc_args", False))
    from capability_overrides import get_capability_override
    from model_capabilities import strip_known_suffixes

    override = get_capability_override(strip_known_suffixes(model))
    return bool(override and override.get("supports_stream_fc_args") is True
                and profile.get("supports_stream_fc_args", False))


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
    plain_reply: bool = False
    think_to_reasoning: bool = False
    meow_wrap: bool = False
    ignored_tool_names: frozenset[str] = frozenset()

    def __post_init__(self):
        if self.think_to_reasoning and not self.plain_reply:
            raise ValueError("think_to_reasoning requires plain_reply=True")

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
            plain_reply=self.plain_reply,
            think_to_reasoning=self.think_to_reasoning,
            meow_wrap=self.meow_wrap,
            ignored_tool_names=self.ignored_tool_names,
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
    if wait not in STOP_USAGE_WAIT_MODES:
        wait = "immediate"
    return TagStopConfig(tag=tag, count=count, exempt_tag=exempt, usage_wait=wait)


def _prepare_soliumbra_transport(
    request, base_model: str, mode: str, client_tools: list, names: set[str], schema: dict, *,
    native_stream: bool, prefill: bool, preserve_exact_empty_thought: bool,
    meow_compat: bool, tag_stop_config: TagStopConfig | None,
):
    meow_aliases: dict[str, str] | None = None
    alias_summary = ""
    if meow_compat:
        request, meow_aliases, alias_miss = prepare_meow_fields_checked(request, schema)
        if meow_aliases is not None:
            alias_names = list(meow_aliases.keys())
            alias_detail = (
                "、".join(alias_names) if len(alias_names) <= 4 else f"{len(alias_names)} 个字段"
            )
            alias_summary = f" | 字段序重排=已启用（{alias_detail}）"
        else:
            reason_label = _MEOW_ALIAS_MISS_LABELS.get(alias_miss or "", alias_miss or "unknown")
            alias_summary = f" | 字段序重排=未生效（{alias_miss or 'unknown'}）"
            log.warn(
                f"⚠️ [抗截断] 小猫兼容字段序重排未生效（{reason_label}），保留原字段名；"
                "若模型先输出正文，将缓冲至 think_nya 出现后再按预设顺序交付。"
            )

    tool_cfg = request_tool_config(request)
    explicitly_named = is_single_target_tool_config(tool_cfg, SOLIUMBRA_TOOL)
    only_reply_and_context = tool_cfg is None and all(
        isinstance(t, dict)
        and (t.get("function") or {}).get("name") in (SOLIUMBRA_TOOL, MEOW_CONTEXT_TOOL)
        for t in client_tools
    )
    choice = request.tool_choice
    choice_lower = choice.lower() if isinstance(choice, str) else choice
    updates: dict = {}
    strip_cfg = False
    if choice_lower == "required" and (
        explicitly_named or (not meow_compat and only_reply_and_context)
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
        f"{'真流式支持原生增量参数' if incremental else '完整函数参数还原'}{alias_summary}。"
    )
    return updated_request, transport


def _request_bypass_label(request, base_model: str, search: bool) -> str | None:
    extra = request.model_extra or {}
    if not supports_transport(base_model):
        return "该模型不支持文本函数传输"
    if search:
        return "搜索与合成函数传输不能可靠混用"
    if request.response_format and request.response_format.get("type") not in (None, "text"):
        return "本轮使用结构化输出"
    if request.n not in (None, 1) or extra.get("best_of") not in (None, 1):
        # best_of 用 not in (None, 1)：JSON "best_of": null 会以 None 落进
        # model_extra，旧写法 extra.get("best_of", 1) != 1 把它误判成多候选。
        return "本轮请求多个候选"
    if extra.get("functions") or extra.get("function_call") or any(
            m.role == "function" or (m.model_extra or {}).get("function_call") for m in request.messages):
        return "本轮使用旧版 functions 协议"
    if any(t.get("type", "function") != "function" for t in (request.tools or [])):
        return "本轮包含内建搜索或非函数工具"
    return None


def strip_meow_sync_placeholder(request, settings: dict):
    """Run before prefill handling so a stale Tavern placeholder never becomes a continuation."""
    if not settings.get("anti_truncation_meow_compat") or not has_meow_sync_placeholder(request):
        return request
    name, mode = split_model_alias(request.model)
    base, search = translated_model_and_search(name)
    if not mode or _request_bypass_label(request, base, search):
        return request
    log.info("[抗截断] 已忽略小猫同步消息后的三点占位符，跳过占位符预填充。")
    return request.model_copy(update={"messages": request.messages[:-1]})


def _meow_wrap_tool_selection(request, settings: dict) -> tuple[bool, str]:
    meow_compat = bool(settings.get("anti_truncation_meow_compat", False))
    transport_tool_name = str(settings.get("anti_truncation_transport_tool_name") or "").strip()
    if not meow_compat:
        return False, transport_tool_name
    if use_builtin_for_meow(request):
        return False, ""
    return True, SOLIUMBRA_TOOL


def _pick_transport_name(names: set[str]) -> str:
    name = DEFAULT_TRANSPORT_TOOL_NAME
    if any(client_name.startswith(name) for client_name in names):
        for _ in range(8):
            candidate_name = "router_" + secrets.token_hex(12)
            if candidate_name not in names:
                return candidate_name
        raise AntiTruncationError("抗截断：无法生成不冲突的临时函数名。")
    return name


def _prepare_text_transport(
    request, base_model: str, mode: str, client_tools: list, names: set[str],
    transport_tool_name: str, tag_stop_config: TagStopConfig | None, *,
    native_stream: bool, prefill: bool, preserve_exact_empty_thought: bool,
):
    strip_cfg = False
    if transport_tool_name:
        name = transport_tool_name
        text_field = single_text_field(name, client_tools) or "content"
        strip_cfg = is_single_target_tool_config(request_tool_config(request), name)
        tools_out = client_tools
    else:
        name = _pick_transport_name(names)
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
    # Native argument streaming handles both our text transport tool and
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

    reason = _request_bypass_label(request, base_model, search)
    if reason:
        log.info(f"ℹ️ [抗截断] 本轮跳过：{reason}。")
        return request, None

    meow_compat, transport_tool_name = _meow_wrap_tool_selection(request, settings)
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
    return _prepare_text_transport(
        request, base_model, mode, client_tools, names, transport_tool_name, tag_stop_config,
        native_stream=native_stream, prefill=prefill,
        preserve_exact_empty_thought=preserve_exact_empty_thought,
    )


def prepare_meow_wrap_transport(
    request,
    base_model: str,
    schema: dict | None = None,
    *,
    native_stream: bool = False,
    preserve_exact_empty_thought: bool = False,
    client_tool_names: frozenset[str] = frozenset(),
    context_tool_name: str = "",
    meow_aliases: dict[str, str] | None = None,
    settings: dict | None = None,
) -> TextTransport:
    """Build a TextTransport for proxy-level Meowssiah wrapping.

    Decodes the preset's ``soliumbra_reply(think_nya, game_content)``:
    ``think_nya`` becomes reasoning (plain mode, no ``<think_nya>`` wrapper)
    and ``game_content`` becomes plain assistant text, while native Gemini
    thinking, real client tool calls and optional tag-stop keep working.
    """
    incremental = bool(native_stream and request.stream and supports_argument_stream(base_model))
    tag_stop_config = _resolve_tag_stop_config(settings) if settings else None
    ignored = frozenset({context_tool_name}) if context_tool_name else frozenset()
    transport = TextTransport(
        SOLIUMBRA_TOOL,
        "stream" if request.stream else "nonstream",
        incremental,
        client_tool_names,
        preserve_exact_empty_thought=False,
        text_field="game_content",
        soliumbra_schema=schema,
        meow_aliases=meow_aliases,
        plain_reply=True,
        think_to_reasoning=True,
        tag_stop_config=tag_stop_config,
        meow_wrap=True,
        ignored_tool_names=ignored,
    )
    del preserve_exact_empty_thought
    if meow_aliases:
        wire_by_logical = {logical: wire for wire, logical in meow_aliases.items()}
        field_desc = (
            f"{wire_by_logical.get('think_nya', 'think_nya')}→思考 / "
            f"{wire_by_logical.get('game_content', 'game_content')}→正文"
        )
    else:
        field_desc = "think_nya→思考 / game_content→正文"
    log.info(
        f"[小猫套壳] {base_model} | "
        f"{'真流式增量解包' if incremental else '完整函数参数还原'} | "
        f"{field_desc}（原生思维链直通 | 客户端工具={len(client_tool_names)}）"
    )
    return transport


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
        plain_reply: bool = False,
        think_to_reasoning: bool = False,
        meow_wrap: bool = False,
        ignored_tool_names: frozenset[str] = frozenset(),
    ):
        if think_to_reasoning and not plain_reply:
            raise ValueError("think_to_reasoning requires plain_reply=True")
        self.response_owner = ResponsesTextCallOwner(tool_name) if allow_empty_incomplete else None
        self.preserve_exact_empty_thought = preserve_exact_empty_thought
        self.tool_name = tool_name
        self.text_field = text_field or "content"
        self.client_tool_names = client_tool_names
        self._client_tool_names_lower = (
            {n.lower(): n for n in client_tool_names} if client_tool_names is not None else None
        )
        self.soliumbra_schema = soliumbra_schema
        self.meow_compat = meow_compat
        self.meow_aliases = meow_aliases
        self.plain_reply = plain_reply
        self.think_to_reasoning = think_to_reasoning
        self.meow_wrap = meow_wrap
        self.ignored_tool_names = ignored_tool_names
        self._dropping_ignored_call = False
        self._dropped_ignored_ids: set[str | bytes] = set()
        self.soliumbra_reply: SoliumbraReply | None = None
        self._soliumbra_full = False
        self.tag_stop = tag_stop
        self.stopped_by_tag = False
        self._last_segments: list[tuple[str, str]] | None = None
        self._has_native_thought = False
        self._cat_thought_started = False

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
        self._active_public: dict[str | bytes | None, str] = {}

    def _unicode(self, text: str) -> str:
        # A pending high surrogate must still consume the next character.
        # Exact str ASCII skips the scan; non-ASCII text is regex-screened so
        # surrogate-free strings are returned as the same object.
        if not self.pending_high and (
                (type(text) is str and text.isascii()) or _SURROGATE_RE.search(text) is None):
            return text
        # Clear before delegating so an invalid-surrogate error never leaves a
        # stale pending high surrogate behind.
        pending_high, self.pending_high = self.pending_high, ""
        folded, self.pending_high = fold_surrogates(pending_high, text)
        return folded

    def _soliumbra_key(self, wire_key: str) -> str:
        if self.meow_aliases is not None:
            return self.meow_aliases.get(wire_key, wire_key)
        return wire_key

    def _append_soliumbra_partial(self, reply: SoliumbraReply, item) -> None:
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
            reply.append(key, "", closed=True, allow_early_story=not (self.meow_compat or self.meow_wrap))
        elif isinstance(value, str):
            reply.append(key, value, closed=not continuing, allow_early_story=not (self.meow_compat or self.meow_wrap))
        else:
            raise AntiTruncationError("抗截断：上游增量函数参数的路径或类型不正确。")

    def _is_active_public(self, call_id: str | None, partial) -> bool:
        """Route an unnamed SDK fragment before validating or consuming it."""
        if not self._active_public:
            return False
        if call_id:
            key = _sdk_call_id_key(call_id)
            if key == self._sdk_private_id:
                return False
            if key in self._active_public:
                return True
            if None not in self._active_public:
                return False
        if not self.seen or self.closed:
            return True
        # A public header may lack an ID, or a continuation may omit it.
        # Recognize the transport's logical AND aliased fields in both cases.
        if partial:
            return not self._partial_targets_owned_fields(partial)
        if call_id and self._sdk_private_id is not None:
            return True
        if self.meow_compat or self.meow_wrap:
            raise AntiTruncationError("抗截断：并行调用缺少标识或参数路径，无法关联分片。")
        return None in self._active_public

    def _is_ignored_tool_call(self, name: str | None, call_id: str | None) -> bool:
        if not self.ignored_tool_names:
            return False
        if name and name in self.ignored_tool_names:
            return True
        if not name and call_id and _sdk_call_id_key(call_id) in self._dropped_ignored_ids:
            return True
        return not name and not call_id and self._dropping_ignored_call

    def _matches_client_tool(self, name: str) -> bool:
        if self.client_tool_names is None:
            return True
        if name in self.client_tool_names:
            return True
        return bool(self.meow_wrap and self._client_tool_names_lower is not None
                    and name.lower() in self._client_tool_names_lower)

    def _partial_targets_owned_fields(self, partial) -> bool:
        """True when a nameless partialArgs continuation writes an owned text field."""
        props = (self.soliumbra_schema or {}).get("properties") or {}
        owned = (*props, *(self.meow_aliases or ()))
        for item in partial or ():
            path = getattr(item, "json_path", "")
            if owned:
                if any(_matches_argument_path(path, field) for field in owned):
                    return True
            elif _matches_argument_path(path, self.text_field):
                return True
        return False

    def _note_public_call(self, name: str | None, call_id: str | None, will_continue) -> None:
        # Mirror ToolStreamAssembler: an ID can first arrive mid-call and
        # a nameless final fragment can close the only matching active call.
        active = self._active_public
        key = _sdk_call_id_key(call_id) if call_id else None
        if key is None:
            matches = [k for k, owner in active.items() if not name or owner == name]
            if len(matches) > 1:
                raise AntiTruncationError("抗截断：并行工具分片缺少调用标识。")
            if matches:
                key = matches[0]
        elif key not in active and None in active and (not name or active[None] == name):
            active[key] = active.pop(None)
        if will_continue is True:
            if name:
                active[key] = name
        else:
            active.pop(key, None)

    def _call_soliumbra(self, args, partial, will_continue) -> str:
        if self.soliumbra_reply is None:
            self.soliumbra_reply = SoliumbraReply(
                self.soliumbra_schema,
                self.tag_stop,
                self.meow_aliases,
                meow_compat=self.meow_compat,
                plain_mode=self.plain_reply,
                think_to_reasoning=self.think_to_reasoning,
            )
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
            self._append_soliumbra_partial(reply, item)
        if will_continue is not True:
            reply.flush(True)
            self.closed = True
        if self.tag_stop and self.tag_stop.matched:
            self.stopped_by_tag = True
            self.closed = True
        if self.think_to_reasoning:
            segments = reply.take_segments()
            self._last_segments = segments
            text = "".join(val for kind, val in segments if kind == "text")
            self.visible |= bool(text)
            self.visible_reasoning |= any(kind == "thought" and val for kind, val in segments)
            return text
        text = reply.take()
        self._last_segments = None
        self.visible |= bool(text)
        return text

    def _single_full_text(self, args, partial, will_continue) -> str:
        if args is None or not (args or (partial is None and will_continue is not True)):
            return ""
        if self.string_closed or self.string_started or not isinstance(args, dict) or not isinstance(args.get(self.text_field), str):
            raise AntiTruncationError(f"抗截断：正文函数的 {self.text_field} 必须是字符串。")
        self.string_started = True
        text = self._unicode(args[self.text_field])
        self.string_closed = True
        return text

    def _single_partial_text(self, item) -> str:
        path = getattr(item, "json_path", None)
        value = getattr(item, "string_value", None)
        if self.string_closed or not _matches_argument_path(path, self.text_field) or _partial_has_non_string_arm(item):
            raise AntiTruncationError("抗截断：上游增量函数参数的路径或类型不正确。")
        closes_string = self.string_started and value is None and getattr(item, "will_continue", None) is not True
        if not isinstance(value, str) and not closes_string:
            raise AntiTruncationError("抗截断：上游增量函数参数的路径或类型不正确。")
        text = ""
        if isinstance(value, str):
            self.string_started = True
            text = self._unicode(value)
        if getattr(item, "will_continue", None) is not True:
            self.string_closed = True
        return text

    def _call_single_field(self, args, partial, will_continue, *, truncating: bool = False) -> str:
        chunks = [self._single_full_text(args, partial, will_continue)]
        for item in partial or []:
            if self.tag_stop and self.tag_stop.marker():
                break
            chunks.append(self._single_partial_text(item))
        text = "".join(chunks)
        if self.tag_stop and text:
            text = self.tag_stop.clip(text, "tool")
            if self.tag_stop.matched:
                self.stopped_by_tag = True
                self.string_closed = True
                self.closed = True
        if will_continue is not True and not self.stopped_by_tag:
            if not self.string_closed or self.pending_high:
                if not truncating:
                    raise AntiTruncationError("抗截断：正文函数参数未完整结束。")
            else:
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
        truncating: bool = False,
    ) -> str | None:
        owned_active = self.seen and not self.closed
        public_continuation = not name and allow_public_partial and self._is_active_public(call_id, partial)
        is_owned = name == self.tool_name or (not name and owned_active and not public_continuation)
        if not is_owned:
            if not name and not public_continuation:
                raise AntiTruncationError("抗截断：收到无法关联的增量函数调用。")
            if (partial is not None or will_continue) and not allow_public_partial:
                raise AntiTruncationError("抗截断：收到无法关联的增量函数调用。")
            if name and not self._matches_client_tool(name):
                raise AntiTruncationError("抗截断：上游返回了未声明的函数调用。")
            if allow_public_partial and (self._active_public or will_continue is True):
                self._note_public_call(name, call_id, will_continue)
            self.real_tool = True
            self.last_call_owned = False
            return None

        if self.closed:
            raise AntiTruncationError("抗截断：上游重复调用了正文传输函数。")
        self.seen = True
        self.last_call_owned = True
        if self.soliumbra_schema is not None:
            text = self._call_soliumbra(args, partial, will_continue)
        else:
            text = self._call_single_field(args, partial, will_continue, truncating=truncating)
        if text or not self.meow_wrap:
            self.pending_text.clear()
            self.pending_size = 0
        return text

    def _check_finish_reason(self, reason) -> str | None:
        reason = getattr(reason, "value", reason)
        reason = str(reason or "").upper()
        if not reason or reason.endswith("UNSPECIFIED"):
            return None
        if self.finish_reason:
            raise AntiTruncationError("抗截断：上游重复发送结束标记。")
        self.finish_reason = reason
        # 结束原因白名单来自 response_validation 的共享分类表
        # （FINISH_TRUNCATING = 可提前收尾；FINISH_KNOWN = 全部已知合法原因）：
        if self.seen and not self.closed and reason not in FINISH_TRUNCATING:
            raise AntiTruncationError("抗截断：正文函数未结束，上游提前关闭了回复。")
        if reason not in FINISH_KNOWN:
            raise AntiTruncationError(f"抗截断：上游回复异常结束（{reason}）。")
        return reason

    def _finish_soliumbra(self, reason: str) -> list:
        reply = self.soliumbra_reply
        if reply is not None and reason in FINISH_TRUNCATING:
            if reason in FINISH_LENGTH:
                # The outer function can close with an inner field still open.
                segments = reply.finish_segments(cut_short=True)
            else:
                # Content filtering must not release held or incomplete fields.
                reply.flush(True)
                segments = reply.take_segments()
            self.closed = True
            return self._events_to_sdk_parts(self._segment_events(segments))
        if (
            reason == "STOP"
            and not self.stopped_by_tag
            and not self.seen
            and not (self.meow_compat and self.real_tool)
        ):
            if self.plain_reply and self.pending_text:
                pending = self.pending_text
                self.pending_text = []
                return pending
            # meow_wrap 允许模型直接文本/原生思考/真实客户端工具收尾（与单字段
            # 套壳时代一致），不因未调用 soliumbra_reply 而报错。
            if self.meow_wrap and (self.visible or self.visible_reasoning or self.real_tool):
                return []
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

    def finish(self, reason) -> list:
        reason = self._check_finish_reason(reason)
        if reason is None:
            return []
        if self.soliumbra_schema is not None:
            return self._finish_soliumbra(reason)
        pending = self.pending_text if not self.seen else []
        self.pending_text = []
        return pending

    def validate_end(self):
        if not self.finish_reason:
            raise AntiTruncationError("抗截断：上游连接已结束，但未收到结束标记。")
        if self.meow_wrap and self.finish_reason in FINISH_TRUNCATING:
            return
        # The closed private call may carry a valid empty string. It cannot
        # erase a genuine reasoning item, nor may reasoning close an open call.
        reasoning_stop = (self.finish_reason == "STOP" and self.visible_reasoning
                          and (not self.seen or self.closed))
        empty_private_stop = (
            self.meow_wrap and self.seen and self.closed and self.string_closed
            and self.finish_reason == "STOP"
        )
        if not self.visible and not self.real_tool and not empty_private_stop and not (
                reasoning_stop if self.meow_wrap else
                (self.response_owner and (self.finish_reason in FINISH_TRUNCATING or reasoning_stop))):
            raise AntiTruncationError("抗截断：上游没有返回正文或真实工具调用。")

    def _check_sdk_fragment(self, call: types.FunctionCall, role: str | None) -> None:
        active = self.seen  # Called only before the private call is closed.
        public_continuation = not call.name and self._is_active_public(call.id, call.partial_args)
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
        elif call.id and owned and (active or call.will_continue or self._active_public):
            ident = _sdk_call_id_key(call.id)
            if ident in self._active_public:
                raise AntiTruncationError("抗截断：正文传输调用的标识与并行工具调用冲突。")
            if active or call.will_continue:
                self._sdk_private_id = ident
        if owned and any(_partial_has_non_string_arm(arg) for arg in call.partial_args or ()):
            # An explicit ProtoJSON nullValue is active, even when its value
            # is null. Ordinary null number/bool fields are unset.
            raise AntiTruncationError("抗截断：正文增量参数必须具有唯一的字符串值。")

    def _clip_sdk_pending(self, pending: list) -> list:
        # Structured segments were already clipped by SoliumbraReply.
        if not self.tag_stop or not pending or self.soliumbra_reply is not None:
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

    def _segment_events(self, segments: list[tuple[str, str]]) -> list[tuple[str, str]]:
        events: list[tuple[str, str]] = []
        for kind, val in segments:
            if not val:
                continue
            if kind == "thought":
                if self._has_native_thought and not self._cat_thought_started:
                    val = "\n\n" + val
                self._cat_thought_started = True
                self._has_native_thought = True
                self.visible_reasoning = True
                events.append(("thought", val))
            else:
                self.visible = True
                events.append(("text", val))
        return events

    def _drain_last_events(self) -> list[tuple[str, str]]:
        events = self._segment_events(self._last_segments or [])
        self._last_segments = None
        return events

    @staticmethod
    def _events_to_sdk_parts(events: list[tuple[str, str]]) -> list[types.Part]:
        return [
            types.Part(text=val, thought=True) if kind == "thought" else types.Part(text=val)
            for kind, val in events
        ]

    def _buffer_plain_text(self, text: str) -> None:
        self.pending_size += len(text)
        if self.pending_size > MAX_SOLIUMBRA_CHARS:
            raise AntiTruncationError("抗截断：未按正文函数输出的文本超出缓冲上限。")

    def _sdk_function_call_out(
        self, part, call, candidate, allow_public_partial: bool, *, truncating: bool = False,
    ) -> list:
        partial = getattr(call, "partial_args", None)
        continuing = getattr(call, "will_continue", None)
        call_id = getattr(call, "id", None)
        if self._is_ignored_tool_call(call.name, call_id):
            if call.name:
                log.warn(f"[小猫套壳] 忽略模型重复调用开场工具 {call.name}。")
            if continuing is True:
                if call_id:
                    self._dropped_ignored_ids.add(_sdk_call_id_key(call_id))
                else:
                    self._dropping_ignored_call = True
            elif call_id:
                self._dropped_ignored_ids.discard(_sdk_call_id_key(call_id))
            else:
                self._dropping_ignored_call = False
            self.last_call_owned = True
            return []
        if (self.response_owner is None and not self.closed and isinstance(call, types.FunctionCall)
                and (self.seen or partial or continuing or call.name == self.tool_name)):
            self._check_sdk_fragment(call, getattr(candidate.content, "role", None))
        text = self.call(
            call.name, call.args, partial, continuing,
            call_id=call_id,
            allow_public_partial=allow_public_partial,
            truncating=truncating,
        )
        if text is None:
            return [part]
        if self.think_to_reasoning and self._last_segments is not None:
            return self._events_to_sdk_parts(self._drain_last_events())
        return [types.Part(text=text)] if text else []

    def _sdk_text_part_out(self, part, *, ordered_fallback: bool) -> list:
        # meow_wrap keeps its original direct-text fallback: stream plain text
        # right away (cleared if a real transport call follows) instead of
        # buffering it until STOP like the client-preset structured path.
        if self.soliumbra_schema is not None and not self.meow_wrap:
            if self.plain_reply and not self.seen:
                self._buffer_plain_text(part.text)
                self.pending_text.append(part)
            return []
        if self.seen:
            return []
        self._buffer_plain_text(part.text)
        if ordered_fallback or (self.meow_wrap and not self.response_owner):
            if self.tag_stop:
                piece = self.tag_stop.clip(part.text, "plain")
                out = []
                if piece:
                    out.append(part if piece == part.text else part.model_copy(update={"text": piece}))
                    self.visible = True
                if self.tag_stop.matched:
                    self.stopped_by_tag = True
                return out
            self.visible = True
            return [part]
        if not self.response_owner:
            self.pending_text.append(part)
        return []

    def _sdk_tail_part_out(self, part) -> list:
        if (not part.text and not getattr(part, "inline_data", None)
                and not getattr(part, "file_data", None)
                and part.thought_signature and self.last_call_owned
                and not (self.response_owner and part.thought is True and part.text == "")
                and not (self.preserve_exact_empty_thought and self.closed and _exact_signed_empty_thought(part))):
            # A bare late signature can belong to the private call. An
            # explicit empty thought can keep its own Part; Chat needs an
            # exact shape and a completed private call to tell them apart.
            return []
        self.last_call_owned = False
        if part.thought is True and part.text and not part.text.isspace():
            self._has_native_thought = True
            if self.response_owner or self.meow_wrap:
                self.visible_reasoning = True
        return [part]

    def _restore_sdk_candidate(self, candidate, *, allow_public_partial: bool):
        out = []
        parts = getattr(candidate.content, "parts", None) or []
        raw_reason = candidate.finish_reason
        reason_str = (
            str(getattr(raw_reason, "value", raw_reason) or "").upper()
            if raw_reason and raw_reason is not types.FinishReason.FINISH_REASON_UNSPECIFIED
            else ""
        )
        truncating = reason_str in FINISH_TRUNCATING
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
            call_active = (self.seen and not self.closed) or bool(self._active_public)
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
                out.extend(
                    self._sdk_function_call_out(
                        part, call, candidate, allow_public_partial, truncating=truncating,
                    )
                )
            elif part.text and not part.thought:
                out.extend(self._sdk_text_part_out(part, ordered_fallback=ordered_fallback))
            else:
                out.extend(self._sdk_tail_part_out(part))
            if self.stopped_by_tag:
                break

        if self.stopped_by_tag:
            self.finish_reason = "STOP"
            content = types.Content(role="model", parts=out)
            return candidate.model_copy(update={"content": content, "finish_reason": types.FinishReason.STOP})

        # The SDK can explicitly carry the enum default on an interim
        # chunk. Keep waiting for a real terminal (also checked at EOF).
        if reason_str:
            pending = self._clip_sdk_pending(self.finish(raw_reason))
            out.extend(pending)
            self.visible |= any(
                getattr(p, "text", None) and not getattr(p, "thought", False) for p in pending
            )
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
            self._restore_sdk_candidate(candidate, allow_public_partial=allow_public_partial)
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
        events = [("responses_discard_direct", None)] if (had_direct and (text or not self.meow_wrap)) else []
        if self.think_to_reasoning and self._last_segments is not None:
            return events + self._drain_last_events()
        if text:
            events.append(("text", text))
        return events

    def _clip_cookie_pending(self, pending: list) -> list:
        # Structured segments were already clipped by SoliumbraReply.
        if not self.tag_stop or not pending or self.soliumbra_reply is not None:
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

    def _cookie_call_event(self, status, data):
        if status == "responses_partial_call":
            name = data.get("name")
            if not self.response_owner.owns(name, data.get("id"),
                                            data.get("willContinue", data.get("will_continue")), True):
                self.last_call_owned = False
                self.real_tool = True
                return [(status, None)]  # Never present client-visible arguments as text.
            # Only this request's own private tool is a text transport. Preserve
            # its visible prefix; its private name, signatures and ID stay hidden.
            call = types.FunctionCall.model_validate(data)
            events = self._cookie_call_output(call.name, call.args, call.partial_args, call.will_continue)
            if self.stopped_by_tag:
                self.finish_reason = "STOP"
                return (events or []) + [("finish", "STOP")]
            return events
        if self.response_owner:
            self.response_owner.owns(data.get("name"), data.get("id"), False, False)
        if self._is_ignored_tool_call(data.get("name"), data.get("id")):
            log.warn(f"[小猫套壳] 忽略模型重复调用开场工具 {data.get('name') or 'context'}。")
            self.last_call_owned = True
            return []
        events = self._cookie_call_output(data.get("name"), data.get("args"))
        if events is None:
            return [(status, data)]
        if self.stopped_by_tag:
            self.finish_reason = "STOP"
            return events + [("finish", "STOP")]
        return events

    def _cookie_text_event(self, status, data):
        if self.seen or (self.soliumbra_schema is not None and not self.plain_reply):
            return []
        self._buffer_plain_text(data)
        if self.response_owner or self.meow_wrap:
            if self.tag_stop:
                piece = self.tag_stop.clip(data, "plain")
                out = [(status, piece)] if piece else []
                if self.tag_stop.matched:
                    self.stopped_by_tag = True
                    self.visible |= bool(piece)
                    self.finish_reason = "STOP"
                    return out + [("finish", "STOP")]
                if self.meow_wrap and not self.response_owner:
                    self.visible |= bool(piece)
                return out
            if self.meow_wrap and not self.response_owner:
                self.visible |= bool(data)
            return [(status, data)]  # Provisional only; Responses never streams this collector.
        self.pending_text.append((status, data))
        return []

    def _cookie_finish_event(self, status, data):
        pending = self.finish(data)
        if pending and not isinstance(pending[0], tuple):
            converted = []
            for p in pending:
                if getattr(p, "text", None):
                    converted.append(("thought" if getattr(p, "thought", False) else "text", p.text))
            pending = converted
        pending = self._clip_cookie_pending(pending)
        if self.response_owner and not self.seen and self.pending_size:
            self.visible = True
        self.visible |= any(kind == "text" and value for kind, value in pending)
        if self.stopped_by_tag:
            self.finish_reason = "STOP"
            return pending + [("finish", "STOP")]
        self.validate_end()
        return pending + [(status, data)]

    def cookie_event(self, status, data, *, buffered: bool = False):
        if self.stopped_by_tag:
            return [(status, data)] if buffered and status == "usage" else []
        if self.finish_reason and status in (
            "function_call", "responses_partial_call", "text", "thought", "image", "thought_image", "hidden_thought"
        ):
            raise AntiTruncationError("抗截断：结束标记之后仍有输出。")
        if status == "thought" and data and not data.isspace():
            self._has_native_thought = True
            if self.response_owner or self.meow_wrap:
                self.visible_reasoning = True
        if status in ("thought_image", "hidden_thought"):
            # A subsequent opaque signature belongs to this real source part,
            # not a private transport call from earlier in the response.
            self.last_call_owned = False
        if status in ("responses_partial_call", "function_call"):
            return self._cookie_call_event(status, data)
        if status == "text":
            return self._cookie_text_event(status, data)
        if status == "thought_signature":
            if self.last_call_owned and data.get("part_kind") == "signature_only":
                return []
            if data.get("part_kind") in ("thought", "image", "text"):
                self.last_call_owned = False
            if self.response_owner:
                # An attached signature follows its own source event. Direct
                # text suppressed after the private call has no public carrier.
                return [] if self.seen and data.get("part_kind") == "text" else [(status, data)]
            if not self.seen and self.pending_text:
                self.pending_text.append((status, data))
                return []
        if status == "finish":
            return self._cookie_finish_event(status, data)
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
                    # Cookie may send usage *after* finish, even in the same
                    # GraphQL record. Once finished it is safe to forward.
                    if status == "usage" and not self.finish_reason:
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
            yield sse_frame(chunk)
            chunk = dict(base, choices=[{"index": choice.get("index", 0), "delta": {},
                                         "finish_reason": choice["finish_reason"]}])
            yield sse_frame(chunk)
        if include_usage and payload.get("usage"):
            yield f"data: {json.dumps(dict(base, choices=[], usage=payload['usage']))}\n\n"
        yield "data: [DONE]\n\n"
    return StreamingResponse(generate(), media_type="text/event-stream")
