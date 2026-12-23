"""Anthropic Claude Messages API 兼容层：协议转换纯逻辑（无路由、无 IO）。

设计参照 vertex-master（Go 版）的 anthropic_handler / transform 包，整体管道：

    Anthropic 请求 JSON
      → anthropic_to_openai_request()          [Anthropic → 内部 OpenAIRequest]
      → 复用 /v1/chat/completions 同款上游管线  [Express Key / Cookie 双通道]
      → openai_completion_to_anthropic()        [OpenAI 非流式 → Anthropic message]
        或 ClaudeStreamState                    [OpenAI SSE chunk → Anthropic SSE 事件]

关键兼容口径（与 vertex-master 对齐）：
- max_tokens 必填（仅 /v1/messages；count_tokens 不要求）；
- thinking.budget_tokens 必须是 >= 1024 的整数，映射到内部 reasoning_effort
  （<=1024 → low，<=8192 → medium，>8192 → high；disabled → off；adaptive → 跟随默认）；
- 优先级：thinking.enabled/disabled 钉住档位，output_config.effort 仅在 thinking
  缺失或 adaptive 时生效（对齐 vertex-master：Go 版 convertChatRequest 中
  thinking 块在 reasoning_effort 之后处理且整写覆盖 thinkingConfig）；
- thinking.display=omitted → 响应侧不回传思考块（对齐 vertex-master
  includeThoughts = display != "omitted"；模型仍思考，用量照计）；
- 历史中 assistant 的 thinking / redacted_thinking 块静默丢弃：Gemini 无法消费
  Anthropic 的思考签名，保留相邻 text / tool_use 即可；
- 响应侧 thinking 块必须携带非空 signature（此处用 SHA-256 前 32 字节 hex 伪签），
  否则 Claude Code / SDK 下一轮会把历史判为非法；
- cache_control 全程剥离（不做显式缓存计费）；上游隐式缓存命中经
  prompt_tokens_details.cached_tokens 映射为 cache_read_input_tokens，并从
  input_tokens 中扣除，避免重复计数；cache_creation 恒 0；
- 中途 system 消息（Claude Code queued steering 场景）降级为 user 轮，保留新近性；
- tool_choice: auto→auto、any→required、none→none、tool→指定函数（未声明则 400）；
- stop_reason 映射：tool_use / max_tokens / refusal / end_turn；
- 上游错误如实透传，状态码 + Anthropic 错误类型（invalid_request_error 等）。
"""

import hashlib
import json
import math
import re
import secrets
from collections.abc import Callable, Mapping
from datetime import date
from functools import cache
from typing import Any, Optional

from catalog_pagination import anthropic_model_page
from model_capabilities import split_model_alias
from model_resource import model_id_for_policy
from models import OpenAIMessage, OpenAIRequest
from protocol_errors import anthropic_error_type as anthropic_error_type, new_request_id as new_request_id
from tool_arguments import parse_tool_arguments, plain_argument_is_blank
from tool_policy import validate_model_tool_choice
from response_validation import IncompleteResponseError
from thought_signatures import google_metadata, has_partial_projection, ordinary_part_metadata
from signature_origin import VisibleText, is_unrestorable_tool_terminal
from schema_validation import SchemaValidationError, validate_json_schema, sanitize_for_gemini, validate_tool_name_identity, validate_tool_strict

# ============================================================
# 错误与 ID 生成
# ============================================================

class ClaudeRequestError(Exception):
    """Anthropic 请求解析/校验失败：400 invalid_request_error（status 可覆盖）。"""

    def __init__(self, message: str, err_type: str = "invalid_request_error", status: int = 400):
        super().__init__(message)
        self.err_type = err_type
        self.status = status


def new_message_id() -> str:
    """Anthropic 消息 ID：msg_ + 24 位 hex（与官方格式同形）。"""
    return f"msg_{secrets.token_hex(12)}"


def new_tool_id() -> str:
    """流式中上游未给 id 时兜底生成的 tool_use ID（toolu_ 前缀）。"""
    return f"toolu_{secrets.token_hex(12)}"


def thinking_signature(thinking_text: str) -> str:
    """思考块伪签名：SHA-256(thinking) 前 32 字节的 hex（64 字符）。

    同文同签、异文异签、恒非空——满足 Claude SDK 对历史 thinking 块
    「signature 必须非空」的校验，但不与任何真实密钥相关。
    """
    return hashlib.sha256((thinking_text or "").encode("utf-8")).hexdigest()[:64]


# ============================================================
# 模型映射：claude-* → 内部 Gemini 模型
# ============================================================

# claude-* → 内部 Gemini 模型的静态映射表（键为小写模型名）。
# 命不中时走家族启发（resolve_claude_model）；非 claude-* 名字不查此表。
_CLAUDE_MODEL_ALIASES = {
    # Opus（最强）→ Pro
    "claude-opus-4-1": "gemini-3.1-pro-preview",
    "claude-opus-4-1-20250805": "gemini-3.1-pro-preview",
    "claude-opus-4": "gemini-3.1-pro-preview",
    "claude-opus-4-20250514": "gemini-3.1-pro-preview",
    "claude-3-opus-20240229": "gemini-3.1-pro-preview",
    "claude-3-opus-latest": "gemini-3.1-pro-preview",
    # Sonnet（均衡）→ 最新 Flash
    "claude-sonnet-4-5": "gemini-3.8-flash",
    "claude-sonnet-4-5-20250929": "gemini-3.8-flash",
    "claude-sonnet-4": "gemini-3.8-flash",
    "claude-sonnet-4-20250514": "gemini-3.8-flash",
    "claude-3-7-sonnet-latest": "gemini-3.8-flash",
    "claude-3-7-sonnet": "gemini-3.8-flash",
    "claude-3-7-sonnet-20250219": "gemini-3.8-flash",
    "claude-3-5-sonnet-latest": "gemini-3.8-flash",
    "claude-3-5-sonnet": "gemini-3.8-flash",
    "claude-3-5-sonnet-20241022": "gemini-3.8-flash",
    "claude-3-5-sonnet-20240620": "gemini-3.8-flash",
    "claude-3-sonnet-20240229": "gemini-3.8-flash",
    "claude-sonnet-latest": "gemini-3.8-flash",
    # Haiku（快/省）→ Flash-Lite
    "claude-haiku-4-5": "gemini-3.1-flash-lite",
    "claude-haiku-4-5-20251001": "gemini-3.1-flash-lite",
    "claude-3-5-haiku-latest": "gemini-3.1-flash-lite",
    "claude-3-5-haiku": "gemini-3.1-flash-lite",
    "claude-3-5-haiku-20241022": "gemini-3.1-flash-lite",
    "claude-3-haiku-20240307": "gemini-3.1-flash-lite",
    "claude-haiku-latest": "gemini-3.1-flash-lite",
}

# 家族兜底目标（内部模型清单不可用 / 静态映射未命中时）
_CLAUDE_FAMILY_FALLBACK = {
    "opus": "gemini-3.1-pro-preview",
    "sonnet": "gemini-3.8-flash",
    "haiku": "gemini-3.1-flash-lite",
}

# 模型列表（GET /v1/messages 的 Anthropic 格式目录 / Anthropic 客户端可见别名）
CANONICAL_CLAUDE_MODELS = (
    "claude-opus-4-1",
    "claude-sonnet-4-5",
    "claude-haiku-4-5",
    "claude-3-7-sonnet-latest",
    "claude-3-5-sonnet-latest",
    "claude-3-5-haiku-latest",
)


def _model_version(name: str) -> tuple[int, int]:
    m = re.search(r"gemini-(\d+)(?:\.(\d+))?", name or "")
    if not m:
        return (0, 0)
    return (int(m.group(1)), int(m.group(2) or 0))


def _is_chat_model(name: str) -> bool:
    """排除生图 / 视频等非对话模型：claude-* 只能映射到文本对话模型。"""
    n = name.lower()
    return not any(k in n for k in ("image", "nano-banana", "imagen", "veo", "embedding", "aqa", "live"))


def is_claude_catalog_alias_target(model: str) -> bool:
    """A known conversation model, not an opaque path or synthetic transport."""
    leaf = model_id_for_policy(model).lower()
    return ("/" not in leaf and leaf.startswith("gemini-") and _is_chat_model(leaf)
            and split_model_alias(leaf)[1] is None)


def _claude_family_groups(models: list[str]) -> dict[str, list[tuple[str, str]]]:
    # Classify the Google model ID, not project or location words. Keep the
    # original resource as the destination (an address, not a family marker).
    chat = []
    for model in models:
        leaf = model_id_for_policy(model).lower()
        if _is_chat_model(leaf):
            chat.append((model, leaf))
    lites = [item for item in chat if "flash-lite" in item[1]]
    flashes = [item for item in chat if "flash" in item[1] and "lite" not in item[1]]
    pros = [item for item in chat if "pro" in item[1]]
    return {"haiku": lites or flashes or chat, "opus": pros or flashes or chat,
            "sonnet": flashes or lites or pros or chat}


def _pick_family_model(family: str, groups: dict[str, list[tuple[str, str]]]) -> str | None:
    group = groups[family]
    return max(group, key=lambda item: _model_version(item[1]))[0] if group else None


def _static_claude_target(name: str) -> Optional[str]:
    if (target := _CLAUDE_MODEL_ALIASES.get(name)) is not None:
        return target  # An explicitly published ID outranks every suffix rule.

    match = re.search(r"-(\d{6}|[0-9]{8})$", name)
    if match:
        name = name[:match.start()]
        target = _CLAUDE_MODEL_ALIASES.get(name)
        if len(match[1]) == 8:
            # Only a real YYYYMMDD on a known version base, never stacked modifiers.
            if target is None or re.search(r"-(?:latest|\d{6}|\d{8})$", name):
                return None
            try:
                date.fromisoformat(match[1])
            except ValueError:
                return None
            return target
        if target is not None:
            return target
        # The legacy six-digit spelling also tries the base without "-latest".
    return _CLAUDE_MODEL_ALIASES.get(name[:-7]) if name.endswith("-latest") else None


def _claude_alias_target(lowered: str, available: list[str],
                        pick_family: Callable[[str], str | None]) -> str:
    static_hit = _static_claude_target(lowered)
    if static_hit and (not available or static_hit in available):
        return static_hit
    family = "opus" if "opus" in lowered else ("haiku" if "haiku" in lowered else "sonnet")
    return (pick_family(family) if available else None) or static_hit or _CLAUDE_FAMILY_FALLBACK[family]


def canonical_claude_targets(candidates: list[str]) -> dict[str, str]:
    # A fully static catalog needs no classification. On a miss, all families
    # share one ordered grouping, but only the requested families are ranked.
    groups = None

    @cache
    def pick(family: str) -> str | None:
        nonlocal groups
        if groups is None:
            groups = _claude_family_groups(candidates)
        return _pick_family_model(family, groups)

    return {alias: _claude_alias_target(alias, candidates, pick) for alias in CANONICAL_CLAUDE_MODELS}


def resolve_claude_model(raw_model: str, available: Optional[list] = None) -> tuple[str, str]:
    """解析请求模型名 → (display_model, internal_model)。

    - 非 claude-* 名字（gemini-*、带 -search / 抗截断后缀的）原样透传，
      Claude 客户端可直接使用 Gemini 模型及其全部后缀变体；
    - claude-*：静态别名表 → 去日期后缀 / 去 -latest 再试 → 家族启发
      （opus→Pro、haiku→Flash-Lite、其余→Flash），内部清单可用时优先
      在清单里挑同家族最新型号（vertexModels.json 会热刷新，静态表
      允许滞后）。
    """
    name = (raw_model or "").strip()
    lowered = name.lower()
    if not lowered.startswith("claude"):
        return name, name  # 透传

    models = [m for m in (available or []) if isinstance(m, str)]
    return name, _claude_alias_target(lowered, models,
                                     lambda family: _pick_family_model(family, _claude_family_groups(models)))


# ============================================================
# 请求转换：Anthropic → 内部 OpenAIRequest
# ============================================================

def _block_dict(block: Any, label: str) -> dict:
    if isinstance(block, dict):
        return block
    if hasattr(block, "model_dump"):  # 已被 pydantic 归一的对象
        dumped = block.model_dump()
        if isinstance(dumped, dict):
            return dumped
    raise ClaudeRequestError(f"{label} must be an object")


def _instruction_text(content: Any, label: str) -> str:
    """system 参数 / system、developer 消息的文本提取（string 或 text 块数组）。"""
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        texts = []
        for i, block in enumerate(content):
            block = _block_dict(block, f"{label}[{i}]")
            if block.get("type") != "text":
                raise ClaudeRequestError(f"{label}[{i}] has unsupported type {block.get('type')!r}")
            text = block.get("text")
            if text is None:  # 仅 cache_control 的占位块
                continue
            if not isinstance(text, str):
                raise ClaudeRequestError(f"{label}[{i}].text must be a string")
            texts.append(text)
        return "\n".join(texts)
    raise ClaudeRequestError(f"{label} must be a string or an array of content blocks")


def _strip_cache_control(content: Any) -> Any:
    """复杂 tool_result 内容透传前剥离 cache_control（兑现全程剥离承诺）。

    Anthropic 客户端会在 tool_result 的子块上打 cache_control 缓存标记；
    原样透传会以 JSON 形式混进 Gemini functionResponse，模型侧看到无意义
    的杂键。text/image 子块的 cache_control 只在顶层，一层剥离即可；
    非 dict 子块（字符串等）原样保留。
    """
    if not isinstance(content, list):
        return content
    cleaned: list[Any] = []
    for block in content:
        if isinstance(block, dict) and "cache_control" in block:
            block = {k: v for k, v in block.items() if k != "cache_control"}
        cleaned.append(block)
    return cleaned


def _tool_result_payload(content: Any, label: str) -> Any:
    """tool_result.content → 内部 tool 消息 content。

    纯文本块数组拼接为字符串（结构化 JSON 字符串会被下游还原成对象）；
    含图片等复杂块时剥离 cache_control 后整块透传为 JSON 值（与
    vertex-master 口径一致，Gemini functionResponse 以 {"result": [...]}
    形式可见，且不携带 Anthropic 专属的缓存标记键）。
    """
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        texts: list[str] = []
        text_only = True
        for block in content:
            block = _block_dict(block, f"{label}.content")
            if block.get("type") != "text":
                text_only = False
                continue
            text = block.get("text")
            if not isinstance(text, str):
                raise ClaudeRequestError(f"{label}.content text must be a string")
            texts.append(text)
        return "\n".join(texts) if text_only else _strip_cache_control(content)
    raise ClaudeRequestError(f"{label}.content must be a string or an array of content blocks")


def _append_user_blocks(label: str, content: list, openai_messages: list) -> None:
    """user 消息块数组 → 内部消息（text / image 累积，tool_result 独立成 tool 轮）。"""
    regular: list[dict] = []

    def flush():
        if not regular:
            return
        parts = [p for p in regular if p.get("type") != "text" or p.get("text")]
        regular.clear()
        if parts:
            openai_messages.append(OpenAIMessage(role="user", content=parts))

    for bi, block in enumerate(content):
        block_label = f"{label}.content[{bi}]"
        block = _block_dict(block, block_label)
        btype = block.get("type")
        if btype == "text":
            text = block.get("text")
            if not isinstance(text, str):
                raise ClaudeRequestError(f"{block_label}.text must be a string")
            regular.append({"type": "text", "text": text})
        elif btype == "image":
            source = block.get("source")
            if not isinstance(source, dict):
                raise ClaudeRequestError(f"{block_label}.source must be an object")
            stype = source.get("type")
            if stype == "base64":
                media_type, data = source.get("media_type"), source.get("data")
                if not isinstance(media_type, str) or not media_type or not isinstance(data, str) or not data:
                    raise ClaudeRequestError(f"{block_label}.source requires media_type and data")
                regular.append({"type": "image_url", "image_url": {"url": f"data:{media_type};base64,{data}"}})
            elif stype == "url":
                url = source.get("url")
                if not isinstance(url, str) or not url:
                    raise ClaudeRequestError(f"{block_label}.source.url is required")
                regular.append({"type": "image_url", "image_url": {"url": url}})
            else:
                raise ClaudeRequestError(f"{block_label}.source has unsupported type {stype!r}")
        elif btype == "tool_result":
            tool_use_id = block.get("tool_use_id")
            if not isinstance(tool_use_id, str) or not tool_use_id:
                raise ClaudeRequestError(f"{block_label} tool_result requires tool_use_id")
            is_error = block.get("is_error", False)
            if not isinstance(is_error, bool):
                raise ClaudeRequestError(f"{block_label}.is_error must be a boolean")
            result = _tool_result_payload(block.get("content"), block_label)
            if is_error:
                # Gemini FunctionResponse uses its error key to distinguish
                # execution failures from successful outputs. Preserve this
                # across both transports and the text compatibility fallback.
                try:
                    result = json.dumps({"error": result}, ensure_ascii=False, allow_nan=False)
                except (TypeError, ValueError, RecursionError):
                    raise ClaudeRequestError(f"{block_label}.content must contain valid JSON values") from None
            flush()  # 普通 blocks 与 tool_result 分属不同轮次
            openai_messages.append(OpenAIMessage(
                role="tool",
                content=result,
                tool_call_id=tool_use_id,
                extra_content={"anthropic": {"tool_result_is_error": is_error}},
            ))
        else:
            raise ClaudeRequestError(f"{block_label} has unsupported type {btype!r}")
    flush()


def _append_assistant_blocks(label: str, content: list, openai_messages: list) -> None:
    """assistant 消息块数组 → 内部消息（text 拼接 + tool_calls；thinking 丢弃）。"""
    texts: list[str] = []
    tool_calls: list[dict] = []
    ordinary, order = [], []
    observed_reasoning = None
    for bi, block in enumerate(content):
        block_label = f"{label}.content[{bi}]"
        block = _block_dict(block, block_label)
        btype = block.get("type")
        if btype == "text":
            text = block.get("text")
            if not isinstance(text, str):
                raise ClaudeRequestError(f"{block_label}.text must be a string")
            texts.append(text)
            order.append({"type": "ordinary", "index": len(ordinary)})
            ordinary.append(ordinary_part_metadata("text", text, None))
        elif btype == "tool_use":
            call_id = block.get("id")
            name = block.get("name")
            if not isinstance(call_id, str) or not call_id:
                raise ClaudeRequestError(f"{block_label} tool_use requires id")
            if not isinstance(name, str) or not name.strip():
                raise ClaudeRequestError(f"{block_label} tool_use requires name")
            args = block.get("input")
            if args is None:
                args = {}
            if not isinstance(args, dict):
                raise ClaudeRequestError(f"{block_label}.input must be an object")
            try:
                args_str = json.dumps(args, ensure_ascii=False, allow_nan=False)
            except (TypeError, ValueError, RecursionError):
                raise ClaudeRequestError(f"{block_label}.input must contain valid JSON values") from None
            order.append({"type": "tool_call", "index": len(tool_calls)})
            tool_calls.append({"id": call_id, "type": "function",
                               "function": {"name": name, "arguments": args_str}})
        elif btype in ("thinking", "redacted_thinking"):
            # Never send an Anthropic signature to Google. A private digest of
            # the visible thinking string can still identify this exact tool turn.
            if observed_reasoning is None:
                observed_reasoning = VisibleText()
            if btype != "thinking" or not isinstance(block.get("thinking"), str) or tool_calls:
                observed_reasoning.size = -1
            else:
                observed_reasoning.feed(block["thinking"])
            continue
        else:
            raise ClaudeRequestError(f"{block_label} has unsupported type {btype!r}")
    text = "".join(texts)  # 多 text 块直接拼接（对齐 vertex-master）
    if not text and not tool_calls:
        return  # 仅含 thinking 块的历史轮：整条跳过
    message = OpenAIMessage(
        role="assistant", content=text or None, tool_calls=tool_calls or None,
        extra_content={"google": {"ordinary_parts": ordinary, "part_order": order}} if tool_calls else None,
    )
    # Claude tool_use IDs are opaque, never the historical OpenAI ID+signature carrier.
    message._claude_literal_tool_ids = bool(tool_calls)
    if observed_reasoning is not None:
        message._signature_observed_reasoning = observed_reasoning.result()
    openai_messages.append(message)


def _convert_tools(raw_tools: Any) -> Optional[list[dict]]:
    if raw_tools is None:
        return None
    if not isinstance(raw_tools, list):
        raise ClaudeRequestError("tools must be an array")
    decls = []
    for ti, tool in enumerate(raw_tools):
        tool = _block_dict(tool, f"tools[{ti}]")
        # Only caller-owned custom tools can be converted into client functions.
        if tool.get("type", "custom") != "custom":
            raise ClaudeRequestError(f"tools[{ti}].type is unsupported; only custom tools are supported")
        # The translated declaration is immediately available for direct
        # client calls. Do not broaden a restricted caller or deferred tool.
        callers = tool.get("allowed_callers")
        if callers is not None and callers != ["direct"]:
            raise ClaudeRequestError(f"tools[{ti}].allowed_callers is unsupported unless it is ['direct']")
        deferred = tool.get("defer_loading")
        if deferred is not None and deferred is not False:
            raise ClaudeRequestError(f"tools[{ti}].defer_loading is unsupported unless it is false")
        name = tool.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ClaudeRequestError(f"tools[{ti}].name must be a non-empty string")
        try:
            validate_tool_name_identity(name, f"tools[{ti}].name")
            validate_tool_strict(tool.get("strict"), f"tools[{ti}].strict")
        except SchemaValidationError as exc:
            raise ClaudeRequestError(str(exc)) from None
        function: dict[str, Any] = {"name": name}
        description = tool.get("description")
        if description is not None and not isinstance(description, str):
            raise ClaudeRequestError(f"tools[{ti}].description must be a string")
        if isinstance(description, str) and description:
            function["description"] = description
        schema = tool.get("input_schema")
        if schema is not None and not isinstance(schema, dict):
            raise ClaudeRequestError(f"tools[{ti}].input_schema must be an object")
        function["parameters"] = schema if isinstance(schema, dict) and schema else {"type": "object", "properties": {}}
        decls.append({"type": "function", "function": function})
    return decls or None


def _convert_tool_choice(raw_choice: Any, tools: Optional[list[dict]]) -> Any:
    """Anthropic tool_choice → OpenAI tool_choice（auto/required/none/指定函数）。"""
    if raw_choice is None:
        return None
    if isinstance(raw_choice, str):
        raw_choice = {"type": raw_choice}
    if not isinstance(raw_choice, dict):
        raise ClaudeRequestError("tool_choice must be an object")
    ctype = raw_choice.get("type")
    if ctype == "auto":
        return "auto"
    if ctype == "any":
        return "required"
    if ctype == "none":
        return "none"
    if ctype == "tool":
        tool = raw_choice.get("tool") if isinstance(raw_choice.get("tool"), dict) else {}
        name = raw_choice.get("name") or tool.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ClaudeRequestError("tool_choice of type 'tool' requires a name")
        if not tools:
            raise ClaudeRequestError("tool_choice references tools but none were provided")
        if not any((t.get("function") or {}).get("name") == name for t in tools):
            raise ClaudeRequestError(f"tool_choice references unknown function: {name}")
        return {"type": "function", "function": {"name": name}}
    raise ClaudeRequestError(f"unsupported tool_choice type {ctype!r}")


def _optional_number(body: dict, key: str) -> Optional[float]:
    value = body.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ClaudeRequestError(f"{key} must be a number")
    try:
        value = float(value)
    except OverflowError:
        raise ClaudeRequestError(f"{key} must be a finite number") from None
    if not math.isfinite(value):
        raise ClaudeRequestError(f"{key} must be a finite number")
    return value


_EFFORT_UNSET = object()  # output_config 未提供 effort 的哨兵（区别于 None=auto）


def _parse_max_tokens(body: dict, require_max_tokens: bool) -> Optional[int]:
    """max_tokens 校验（拆分自 anthropic_to_openai_request）。

    必填性由调用方决定（/v1/messages 必填，count_tokens 不要求）。
    """
    max_tokens = body.get("max_tokens")
    if max_tokens is not None:
        if isinstance(max_tokens, bool) or not isinstance(max_tokens, (int, float)) \
                or (isinstance(max_tokens, float) and not float(max_tokens).is_integer()):
            raise ClaudeRequestError("max_tokens must be an integer >= 1")
        max_tokens = int(max_tokens)
        if max_tokens < 1:
            raise ClaudeRequestError("max_tokens must be an integer >= 1")
    elif require_max_tokens:
        raise ClaudeRequestError("max_tokens is required")
    return max_tokens


def _parse_thinking_block(body: dict) -> tuple[Optional[str], bool]:
    """thinking 块 → (reasoning_effort, 档位是否被钉住)。

    enabled/disabled 钉住档位：output_config.effort 不再覆盖（对齐
    vertex-master：Go 版 thinking 块后处理、整写覆盖 thinkingConfig；
    adaptive 是合并语义——effort 设的档保留，故 effort 仍生效）。
    budget → 档位映射对齐 vertex-master thinkingLevelForBudget
    （<=1024 → LOW，<=8192 → MEDIUM，其余 → HIGH）。
    """
    thinking = body.get("thinking")
    if thinking is None:
        return None, False
    if not isinstance(thinking, dict):
        raise ClaudeRequestError("thinking must be an object")
    ttype = str(thinking.get("type") or "").strip().lower()
    if ttype == "enabled":
        budget = thinking.get("budget_tokens")
        valid = (isinstance(budget, (int, float)) and not isinstance(budget, bool)
                 and (not isinstance(budget, float) or budget.is_integer()))
        if not valid or int(budget) < 1024:
            raise ClaudeRequestError("thinking.budget_tokens must be an integer >= 1024")
        budget = int(budget)
        effort = "low" if budget <= 1024 else ("medium" if budget <= 8192 else "high")
        # display 仅接受 summarized / omitted（对齐 vertex-master，其余 400）
        display = thinking.get("display")
        if display is not None:
            if not isinstance(display, str) or display.strip().lower() not in ("summarized", "omitted"):
                raise ClaudeRequestError(f"unsupported thinking.display {display!r}")
        return effort, True
    if ttype == "disabled":
        return "off", True
    if ttype == "adaptive":
        return None, False  # 交给控制台 / 模型默认档位动态思考（effort 仍可生效）
    raise ClaudeRequestError(f"unsupported thinking.type {ttype!r}")


def _parse_output_config(body: dict) -> tuple[Optional[dict], Any]:
    """output_config → (response_format, effort 意图)。

    effort 返回 _EFFORT_UNSET 表示未提供；None 表示 auto/default（不钉档）；
    校验始终执行（vertex-master 在 anthropicToChatRequest 里先行校验），
    档位应用由调用方结合 thinking_pinned 决定（Go 版后写覆盖的反向还原）。
    """
    response_format = None
    output_config = body.get("output_config")
    if output_config is None:
        return None, _EFFORT_UNSET
    if not isinstance(output_config, dict):
        raise ClaudeRequestError("output_config must be an object")
    output_format = output_config.get("format")
    if output_format is not None:
        if not isinstance(output_format, dict) or output_format.get("type") != "json_schema":
            raise ClaudeRequestError("output_config.format.type must be json_schema")
        schema = output_format.get("schema")
        try:
            validate_json_schema(schema, label="output_config.format.schema")
            sanitize_for_gemini(schema, label="output_config.format.schema")
        except SchemaValidationError as exc:
            raise ClaudeRequestError(str(exc)) from None
        response_format = {"type": "json_schema", "json_schema": {"name": "response", "schema": schema}}
    effort = output_config.get("effort")
    if effort is None:
        return response_format, _EFFORT_UNSET
    if not isinstance(effort, str) or not effort.strip():
        raise ClaudeRequestError("output_config.effort must be a non-empty string")
    normalized = effort.strip().lower()
    if normalized in ("low", "medium", "high"):
        return response_format, normalized
    if normalized in ("xhigh", "max"):
        # xhigh 是真实档位（Gemini 4 Neon / Hydrogen 官方四档的第四档），
        # 原样透传；不支持的模型在 resolve_thinking 按官方档位表就近压到 high。
        return response_format, "xhigh"
    if normalized in ("auto", "default"):
        return response_format, None  # 让模型/控制台自主决定思考强度
    raise ClaudeRequestError(f"unsupported output_config.effort {normalized!r}")


def _convert_claude_messages(raw_messages: Any, openai_messages: list[OpenAIMessage]) -> int | None:
    if not isinstance(raw_messages, list) or not raw_messages:
        raise ClaudeRequestError("messages must be a non-empty array")
    origin_cutoff = None
    seen_turn = False
    for mi, message in enumerate(raw_messages):
        label = f"messages[{mi}]"
        message = _block_dict(message, label)
        role = message.get("role")
        content = message.get("content")
        if role in ("system", "developer"):
            # 非标准但容忍：会话中途的 system 降级为 user 轮（保留新近性，
            # 对齐 vertex-master 的 queued steering 处理）
            text = _instruction_text(content, f"{label}.content")
            if not text:
                continue
            openai_messages.append(OpenAIMessage(
                role="user" if seen_turn else "system", content=text))
            continue
        if role not in ("user", "assistant"):
            raise ClaudeRequestError(f"{label}.role must be 'user' or 'assistant'")
        seen_turn = True
        if isinstance(content, str):
            openai_messages.append(OpenAIMessage(role=role, content=content))
            continue
        if content is None:
            raise ClaudeRequestError(f"{label}.content is required")
        if not isinstance(content, list):
            raise ClaudeRequestError(f"{label}.content must be a string or an array of content blocks")
        if role == "user":
            _append_user_blocks(label, content, openai_messages)
        else:
            before = len(openai_messages)
            _append_assistant_blocks(label, content, openai_messages)
            if before == len(openai_messages) and content and origin_cutoff is None:
                # A thinking-only turn is deliberately omitted from the Google
                # wire, but must not silently disappear from origin identity.
                origin_cutoff = before
    if not openai_messages:
        raise ClaudeRequestError("messages did not contain supported content")
    return origin_cutoff


def _parse_claude_tool_choice(raw_choice: Any, tools: list[dict], internal_model: str) -> tuple[Any, bool | None]:
    tool_choice = _convert_tool_choice(raw_choice, tools)
    parallel_tool_calls = None
    if isinstance(raw_choice, dict) and (disabled := raw_choice.get("disable_parallel_tool_use")) is not None:
        if not isinstance(disabled, bool):
            raise ClaudeRequestError("tool_choice.disable_parallel_tool_use must be a boolean")
        parallel_tool_calls = not disabled
    if tool_choice == "required" and not tools:
        raise ClaudeRequestError("tool_choice 'any' requires at least one tool")
    try:
        validate_model_tool_choice(internal_model, tool_choice)
    except SchemaValidationError as exc:
        raise ClaudeRequestError(str(exc)) from None
    return tool_choice, parallel_tool_calls


def anthropic_to_openai_request(body: dict, internal_model: str,
                                require_max_tokens: bool = True) -> OpenAIRequest:
    """Anthropic Messages 请求体 → 内部 OpenAIRequest。

    max_tokens 的必填性由调用方决定（/v1/messages 必填，count_tokens 不要求）。
    解析 / 校验失败抛 ClaudeRequestError（400 invalid_request_error）。
    """
    if not isinstance(body, dict):
        raise ClaudeRequestError("request body must be a JSON object")

    # ---- max_tokens：类型校验（必填性在路由层）----
    max_tokens = _parse_max_tokens(body, require_max_tokens)

    # ---- thinking：budget_tokens → reasoning_effort ----
    extras: dict[str, Any] = {}
    thinking_effort, thinking_pinned = _parse_thinking_block(body)
    if thinking_effort is not None:
        extras["reasoning_effort"] = thinking_effort

    # ---- output_config.effort → reasoning_effort（仅在 thinking 未钉住时生效，对齐 vertex-master）----
    response_format, effort_intent = _parse_output_config(body)
    if effort_intent is not _EFFORT_UNSET and not thinking_pinned:
        extras["reasoning_effort"] = effort_intent

    # ---- 顶层 system ----
    openai_messages: list[OpenAIMessage] = []
    system_text = _instruction_text(body.get("system"), "system")
    if system_text:
        openai_messages.append(OpenAIMessage(role="system", content=system_text))

    # ---- messages ----
    origin_cutoff = _convert_claude_messages(body.get("messages"), openai_messages)

    # ---- tools / tool_choice ----
    tools = _convert_tools(body.get("tools"))
    tool_choice, parallel_tool_calls = _parse_claude_tool_choice(body.get("tool_choice"), tools, internal_model)

    # ---- stop_sequences ----
    stop_sequences = body.get("stop_sequences")
    if stop_sequences is not None:
        if not isinstance(stop_sequences, list):
            raise ClaudeRequestError("stop_sequences must be an array of strings")
        for si, s in enumerate(stop_sequences):
            if not isinstance(s, str):
                raise ClaudeRequestError(f"stop_sequences[{si}] must be a string")

    top_k = body.get("top_k")
    if top_k is not None:
        if isinstance(top_k, bool) or not isinstance(top_k, int):
            raise ClaudeRequestError("top_k must be an integer")

    stream_flag = body.get("stream")
    stream = stream_flag is True or (isinstance(stream_flag, str) and stream_flag.strip().lower() == "true")

    request = OpenAIRequest(
        model=internal_model,
        messages=openai_messages,
        stream=stream,
        max_tokens=max_tokens,
        temperature=_optional_number(body, "temperature"),
        top_p=_optional_number(body, "top_p"),
        top_k=top_k,
        stop=stop_sequences or None,
        response_format=response_format,
        tools=tools,
        tool_choice=tool_choice,
        parallel_tool_calls=parallel_tool_calls,
        # Claude 协议的用量在 message_delta 里给出：内部流式开启 include_usage
        # 让上游在流末尾附带一个 usage-only 块（Express 真流式与假流式均支持）。
        stream_options={"include_usage": True} if stream else None,
        reasoning_effort=extras.get("reasoning_effort"),
    )
    # Only an explicit Claude thinking.type=disabled maps to this pinned effort.
    # Keep the visibility request independent of the console's level override.
    request._claude_disable_thinking = thinking_effort == "off"
    request._signature_origin_cutoff = origin_cutoff
    return request


# ============================================================
# 非流式响应转换：内部 OpenAI completion dict → Anthropic message
# ============================================================

def anthropic_omit_thinking(body: dict) -> bool:
    """thinking.display == "omitted" → 响应侧不回传思考块。

    对齐 vertex-master 的 includeThoughts = display != "omitted"：
    - omitted：模型照常思考（档位不变、reasoning_tokens 照计），
      但思考文本不下发给客户端；
    - summarized：Gemini 无法摘要思考，按完整回传（与 vertex-master
      同口径的有意偏差，请求侧校验已放行）。
    请求侧已保证 display 合法，这里仍做形状防御（不抛错、不压制）。
    """
    thinking = body.get("thinking")
    if isinstance(thinking, dict):
        display = thinking.get("display")
        return isinstance(display, str) and display.strip().lower() == "omitted"
    return False


def anthropic_stop_reason(finish_reason: Optional[str], has_tool_calls: bool) -> str:
    """OpenAI finish_reason → Anthropic stop_reason。"""
    if finish_reason == "length":
        return "max_tokens"
    if finish_reason == "content_filter":
        return "refusal"
    if has_tool_calls or finish_reason == "tool_calls":
        return "tool_use"
    return "end_turn"


def _parse_tool_arguments(raw: Any) -> dict:
    """Validate upstream arguments without inventing an executable replacement."""
    try:
        return parse_tool_arguments(raw)
    except SchemaValidationError:
        raise IncompleteResponseError("上游工具参数不是有效的 JSON 对象。") from None


def _tool_use_block(call):
    if not isinstance(call, dict) or not isinstance(call.get("function"), dict):
        raise IncompleteResponseError("上游工具调用缺少 function 对象。")
    function = call["function"]
    name = function.get("name")
    ident = call.get("id")
    if not isinstance(name, str) or not name.strip():
        raise IncompleteResponseError("上游工具调用缺少函数名称。")
    if ident is not None and not isinstance(ident, str):
        raise IncompleteResponseError("上游工具调用 ID 必须是字符串。")
    return {"type": "tool_use", "id": ident or new_tool_id(), "name": name,
            "input": _parse_tool_arguments(function.get("arguments"))}


def _ordered_completion_blocks(message, tools, omit_thinking):
    """Use exact bridge topology only when it covers the entire visible message."""
    metadata = google_metadata(message)
    ordinary, order = metadata.get("ordinary_parts"), metadata.get("part_order")
    if not isinstance(ordinary, list) or not isinstance(order, list):
        return None
    blocks, texts, thoughts = [], [], []
    for item in ordinary:
        if not isinstance(item, dict) or not isinstance(item.get("text"), str):
            return None
        kind, text = item.get("kind"), item["text"]
        if kind == "text":
            texts.append(text)
            blocks.append({"type": "text", "text": text} if text else None)
        elif kind == "thought":
            thoughts.append(text)
            blocks.append({"type": "thinking", "thinking": text, "signature": thinking_signature(text)}
                          if text and not omit_thinking else None)
        elif kind == "signature_only":
            blocks.append(None)
        else:
            return None  # Image/text extensions stay intact in the fallback.
    if ("".join(texts) != (message.get("content") or "")
            or "".join(thoughts) != (message.get("reasoning_content") or "")):
        return None
    sources = {"ordinary": blocks, "tool_call": tools}
    seen, result = set(), []
    for item in order:
        if not isinstance(item, dict):
            return None
        kind, index = item.get("type"), item.get("index")
        if (not isinstance(kind, str) or kind not in sources or type(index) is not int
                or not 0 <= index < len(sources[kind]) or (kind, index) in seen):
            return None
        seen.add((kind, index))
        block = sources[kind][index]
        if block is not None:
            result.append(block)
    return result if len(seen) == len(blocks) + len(tools) else None


def _count_value(value: Any) -> Optional[int]:
    """usage 数值字段的统一清洗（REQ-P3-10 收敛）：

    数值型且可有限转换为非负 int 则返回该值；其余（缺失 / 非数值 /
    bool / 溢出 float 如 inf / NaN）一律返回 None，语义部「字段缺失」。
    此前 pick 溢出换别名、detail 溢出归零、feed_usage 溢出跳过，
    三处各自手写同一套 try/int/max，口径靠注释对齐——现在单一实现。
    """
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            return max(0, int(value))
        except (ValueError, OverflowError):
            return None
    return None


def _anthropic_usage(usage: Any) -> dict:
    usage = usage if isinstance(usage, dict) else {}

    def pick(*keys: str) -> int:
        for key in keys:
            got = _count_value(usage.get(key))
            if got is not None:
                return got
        return 0

    def detail(field: str, key: str) -> int:
        block = usage.get(field)
        if isinstance(block, dict):
            got = _count_value(block.get(key))
            if got is not None:
                return got
        return 0

    total_input = pick("prompt_tokens", "input_tokens")
    cached_input = min(total_input, detail("prompt_tokens_details", "cached_tokens"))
    out = {
        # OpenAI prompt_tokens includes cache hits; Anthropic's input_tokens
        # and cache_read_input_tokens are disjoint components of total input.
        "input_tokens": total_input - cached_input,
        "output_tokens": pick("completion_tokens", "output_tokens"),
        "cache_creation_input_tokens": 0,
        "cache_read_input_tokens": cached_input,
    }
    thinking = detail("completion_tokens_details", "reasoning_tokens")
    if thinking:
        out["output_tokens_details"] = {"thinking_tokens": thinking}
    return out


def _completed_choice(choices: Any) -> tuple[dict, str, list]:
    """A Claude request has exactly one choice. Never infer a finish from HTTP 200."""
    if not isinstance(choices, list) or len(choices) != 1 or not isinstance(choices[0], dict):
        raise IncompleteResponseError("上游 OpenAI 响应需要且只能包含一个有效候选。")
    choice = choices[0]
    message = choice.get("message")
    if not isinstance(message, dict) or message.get("role", "assistant") != "assistant":
        raise IncompleteResponseError("上游 OpenAI 候选缺少有效的 assistant 消息。")
    finish = choice.get("finish_reason")
    if finish not in ("stop", "length", "content_filter", "tool_calls"):
        raise IncompleteResponseError("上游 OpenAI 候选缺少有效结束原因，回复可能不完整。")
    for field in ("content", "reasoning_content"):
        if message.get(field) is not None and not isinstance(message[field], str):
            raise IncompleteResponseError(f"上游 OpenAI 消息的 {field} 必须是字符串。")
    raw_calls = message.get("tool_calls")
    calls = [] if raw_calls is None else raw_calls
    if not isinstance(calls, list):
        raise IncompleteResponseError("上游 tool_calls 必须是数组。")
    if finish == "tool_calls" and not calls:
        raise IncompleteResponseError("上游标记工具调用结束，但未返回任何工具调用。")
    if finish == "stop" and not (message.get("content") or message.get("reasoning_content") or calls):
        raise IncompleteResponseError("上游标记正常结束，但未返回正文、思考或工具调用。")
    return message, finish, calls


def openai_completion_to_anthropic(payload: object, display_model: str, message_id: str,
                                   omit_thinking: bool = False) -> dict:
    """内部非流式 OpenAI 响应 → Anthropic message JSON。

    omit_thinking=True（thinking.display=omitted 或 type=disabled）：跳过 thinking 块，
    正文 / 工具 / 用量不受影响（reasoning_tokens 仍计入 usage）。
    """
    if not isinstance(payload, dict):
        raise IncompleteResponseError("上游 OpenAI 响应必须是有效的 JSON 对象。")
    message, finish, tool_calls = _completed_choice(payload.get("choices"))

    content_blocks: list[dict] = []
    reasoning = message.get("reasoning_content")
    if isinstance(reasoning, str) and reasoning and not omit_thinking:
        content_blocks.append({
            "type": "thinking", "thinking": reasoning, "signature": thinking_signature(reasoning),
        })
    text = message.get("content")
    if isinstance(text, str) and text:
        content_blocks.append({"type": "text", "text": text})
    elif not tool_calls:
        # 无工具调用时 Anthropic 必须至少一个 text 块（可为空串）
        content_blocks.append({"type": "text", "text": text if isinstance(text, str) else ""})
    tool_blocks = [_tool_use_block(call) for call in tool_calls]
    content_blocks.extend(tool_blocks)
    ordered = _ordered_completion_blocks(message, tool_blocks, omit_thinking)
    if ordered:
        content_blocks = ordered

    return {
        "id": message_id,
        "type": "message",
        "role": "assistant",
        "model": display_model,
        "content": content_blocks,
        "stop_reason": anthropic_stop_reason(finish, bool(tool_calls)),
        "stop_sequence": None,
        "usage": _anthropic_usage(payload.get("usage")),
    }


# ============================================================
# 流式转换：内部 OpenAI SSE chunk → Anthropic SSE 事件
# ============================================================

def _sse_event(name: str, data: dict) -> str:
    return f"event: {name}\ndata: {json.dumps(data, ensure_ascii=False)}\n\n"


PING_EVENT = _sse_event("ping", {"type": "ping"})


def error_event(err_type: str, message: str) -> str:
    return _sse_event("error", {"type": "error", "error": {"type": err_type, "message": message}})


# 工具参数流的上限与 tool_stream（Express 通道重组器）共用同一份定义
#（2026-11 审查收敛：此前双常量同值异名，改一处漏一处）。
from tool_stream import MAX_TOOL_CALLS, MAX_TOOL_STREAM_BYTES  # noqa: E402
MAX_STREAM_TOOL_CALLS = MAX_TOOL_CALLS


# A second, whole JSON frame is only appropriate for small, ordinary tool turns.
# Budget both visible text and its topology copy, plus actual encoded call data.
_FAKE_ORDER_MAX_CHARS = 64 * 1024
_FAKE_ORDER_MAX_SLOTS = 64


def _bounded_fake_tool_turn(message):
    calls = message.get("tool_calls")
    extra = message.get("extra_content")
    if not isinstance(extra, dict):
        return False
    # Dropping a hosted Part does not change the order of remaining public
    # blocks. This formatting-only exception is NOT an accepted origin shape.
    if extra.keys() != {"google"} and not (extra.keys() == {"google", "vertex2openai"}
            and has_partial_projection(extra) and len(extra["vertex2openai"]) == 1):
        return False
    google = google_metadata(message)
    parts, order = google.get("ordinary_parts"), google.get("part_order")
    if (message.get("role") != "assistant"
            or not message.keys() <= {"role", "content", "reasoning_content", "tool_calls", "extra_content"}
            or not isinstance(calls, list) or not calls or not isinstance(parts, list) or not parts
            or len(parts) + len(calls) > _FAKE_ORDER_MAX_SLOTS
            or not isinstance(order, list) or len(order) != len(parts) + len(calls)
            or set(google) != {"ordinary_parts", "part_order"}):
        return False
    # Narrow to the case which actually loses ordering: visible ordinary after
    # a tool. Unknown metadata, signed ordinary parts, image or empty carriers
    # retain the prior general/media route. Never encode them as Claude fields.
    next_slot = {"ordinary": 0, "tool_call": 0}
    reordered = False
    for slot in order:
        if (not isinstance(slot, dict) or set(slot) != {"type", "index"}
                or slot["type"] not in ("ordinary", "tool_call") or type(slot["index"]) is not int
                or slot["index"] != next_slot[slot["type"]]):
            return False
        if slot["type"] == "ordinary" and next_slot["tool_call"]:
            reordered = True
        next_slot[slot["type"]] += 1
    if not reordered or next_slot != {"ordinary": len(parts), "tool_call": len(calls)}:
        return False
    total = 0
    for field in ("content", "reasoning_content"):
        value = message.get(field)
        if value is not None:
            if not isinstance(value, str):
                return False
            total += len(value)
    for part in parts:
        if (not isinstance(part, dict) or set(part) != {"kind", "text"}
                or part["kind"] not in ("text", "thought") or not isinstance(part["text"], str)):
            return False
        total += len(part["text"])
    for call in calls:
        if (not isinstance(call, dict) or call.get("type") != "function"
                or not call.keys() <= {"id", "type", "function", "index", "extra_content"}
                or not isinstance(call.get("function"), dict) or set(call["function"]) != {"name", "arguments"}):
            return False
        fn = call["function"]
        extra = call.get("extra_content")
        if extra is not None and (not isinstance(extra, dict) or set(extra) != {"google"}
                                  or set(google_metadata(call)) != {"thought_signature"}):
            return False
        sig = google_metadata(call).get("thought_signature", "")
        for value in (call.get("id"), fn.get("name"), fn.get("arguments"), sig):
            if not isinstance(value, str):
                return False
            total += len(value)
    return total <= _FAKE_ORDER_MAX_CHARS


class ClaudeStreamState:
    """把内部 OpenAI 流式 chunk 逐帧翻译为 Anthropic SSE 事件序列。

    事件流（对齐 Anthropic 官方流式协议 / vertex-master 状态机）：

        message_start
        [content_block_start → content_block_delta* → content_block_stop]*   每块
        message_delta(stop_reason + 最终 usage)
        message_stop

    - thinking 块收尾时先发 signature_delta（伪签，见 thinking_signature）；
      累积期用增量 SHA-256 逐帧 update（不再保存全文再整体哈希：
      长思考下旧实现 buf += 是 O(n²) 拷贝且驻留整段思考文本）；
    - tool_use 块延迟到 finish_events 统一发射：分片参数先累积（list 追加，
      收尾 join 一次，避免大参数多分片时的反复拷贝），再以一条
      完整 input_json_delta 下发（对齐 vertex-master「完整 JSON 单条 delta」
      口径）。上游同一帧可能同时携带 content + tool_calls（_build_chunk_payload
      对 text part 与 functionCall part 合帧），且抗截断模式下参数跨帧分片、
      与文本块交错；立即开块会在交错时引用已关闭的块索引（协议违规），
      延迟发射对任意交错顺序都严格合法——Anthropic 客户端也要等
      content_block_stop 之后才能执行工具，无实际时序损失；
    - omit_thinking=True（thinking.display=omitted 或 type=disabled）：思考增量直接丢弃，
      不开 thinking 块也不能伪签；模型仍思考，usage.reasoning_tokens 照计
      （对齐 vertex-master includeThoughts=false 的响应侧口径）；
    - 期间上游的心跳注释帧由外层转换为 ping 事件（约 10s 一个）。
    """

    def __init__(self, display_model: str, message_id: Optional[str] = None,
                 omit_thinking: bool = False, projection=None, delivered_origin=None):
        self.model = display_model
        self.id = message_id or new_message_id()
        self.omit_thinking = omit_thinking
        self.projection = projection
        self.delivered_origin = delivered_origin
        self._next_index = 0
        self._open: Optional[dict] = None       # 当前打开的块 {"kind","index",...}
        self._tools: dict[int, dict] = {}        # OpenAI tool index → {id,name,parts}（按到达序）
        self.usage: dict = {"input_tokens": 0, "output_tokens": 0}
        self._usage_fields: dict = {}
        self.finish: Optional[str] = None
        self.has_tools = False
        self._tool_ids = {}
        self._tool_bytes = 0
        self._finished = False
        self._buffered_source = None
        self._buffered_blocks = None
        self._buffered_confirmed = False

    def select_buffered_order(self, payload: dict) -> bool:
        """Only called by completed fake producers, never inferred from a client setting/ID."""
        choices, source_id = payload.get("choices"), payload.get("id")
        if (self._next_index or self._tools or self.finish or self._buffered_blocks is not None
                or not isinstance(source_id, str) or not source_id
                or not isinstance(choices, list) or len(choices) != 1):
            return False
        choice = choices[0]
        if (not isinstance(choice, dict) or choice.get("finish_reason") not in ("stop", "tool_calls")
                or not isinstance(choice.get("message"), dict)
                or not _bounded_fake_tool_turn(choice["message"])):
            return False
        self._buffered_source = (source_id, choice["finish_reason"])
        return True

    def _consume_buffered_choice(self, choice, delta):
        # Both finite producers send exactly one complete delta in this mode.
        # Use bytes actually received, not just an earlier side-channel preview.
        if delta:
            if self._buffered_blocks is not None or self._next_index or self._tools:
                raise IncompleteResponseError("上游已完成的工具回复包含额外内容。")
            if not _bounded_fake_tool_turn(delta):
                raise IncompleteResponseError("上游已完成的工具回复缺少有效的分块信息。")
            tools, seen = [], set()
            for index, call in enumerate(delta["tool_calls"]):
                ident, raw = call["id"], call["function"]["arguments"]
                if (type(call.get("index")) is not int or call["index"] != index or not ident.strip()
                        or ident in seen or (plain_argument_is_blank(raw) if type(raw) is str else not raw.strip())):
                    raise IncompleteResponseError("上游已完成的工具调用缺少唯一 ID 或完整参数。")
                seen.add(ident)
                tool = _tool_use_block(call)  # Validate the whole batch before any tool_use.
                # Keep the accepted argument spelling and do not store a parsed JSON tree.
                tools.append({"type": "tool_use", "id": ident, "name": tool["name"], "arguments": raw})
            self._buffered_blocks = _ordered_completion_blocks(delta, tools, self.omit_thinking)
            if self.projection is not None:
                # This finite order mode is reserved for interleaved source
                # topology, which a digest of flattened display text cannot
                # independently prove. Keep the public rendering unchanged.
                self.projection.discard()
            if self._buffered_blocks is None:
                # Stale or incomplete topology: process this delta by the usual
                # validated tool-after-text path instead of trusting its order.
                self._buffered_source = None
                return False
        finish = choice.get("finish_reason")
        if finish is not None:
            if self._buffered_blocks is None or finish != self._buffered_source[1]:
                raise IncompleteResponseError("上游已完成的工具回复结束状态不一致。")
            self.finish = finish
            self.has_tools = self._buffered_confirmed = True
        return True

    # ---- 事件构造 ----
    def message_start_event(self) -> str:
        return _sse_event("message_start", {"type": "message_start", "message": {
            "id": self.id, "type": "message", "role": "assistant", "model": self.model,
            "content": [], "stop_reason": None, "stop_sequence": None,
            "usage": {"input_tokens": 0, "output_tokens": 0,
                      "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0},
        }})

    def _start_block(self, kind: str, content_block: dict) -> list[str]:
        events = self._close_block()
        index = self._next_index
        self._next_index += 1
        block: dict[str, Any] = {"kind": kind, "index": index}
        if kind == "thinking":
            # 增量伪签：逐帧 update，收尾取 hexdigest（与 thinking_signature 同值）
            block["hash"] = hashlib.sha256()
        self._open = block
        events.append(_sse_event("content_block_start", {
            "type": "content_block_start", "index": index, "content_block": content_block,
        }))
        return events

    def _close_block(self) -> list[str]:
        events: list[str] = []
        block, self._open = self._open, None
        if block is None:
            return events
        if block["kind"] == "thinking":
            # 收尾签名：整块思考的伪签，且必须在 content_block_stop 之前
            events.append(_sse_event("content_block_delta", {
                "type": "content_block_delta", "index": block["index"],
                "delta": {"type": "signature_delta", "signature": block["hash"].hexdigest()[:64]},
            }))
        events.append(_sse_event("content_block_stop", {
            "type": "content_block_stop", "index": block["index"],
        }))
        return events

    def _reserve_tool_bytes(self, value):
        try:
            # An ordinary ASCII fragment costs one byte per character; subclasses keep their encoder.
            size = len(value) if type(value) is str and value.isascii() else len(value.encode("utf-8"))
        except UnicodeError:
            raise IncompleteResponseError("上游工具调用包含无效的 Unicode。") from None
        if self._tool_bytes + size > MAX_TOOL_STREAM_BYTES:
            raise IncompleteResponseError("上游流式工具调用超过缓冲限制。")
        self._tool_bytes += size

    def _observe_signature_source(self, payload, choices, choice, delta):
        index = choice.get("index", 0)
        valid = len(choices) == 1 and type(index) is int and index == 0 and not self.finish
        after_tool = self._tools and (delta.get("content") or delta.get("reasoning_content"))
        if self.projection is not None and self.projection.prefix:
            if valid and not after_tool:
                self.projection.source(payload.get("id"))
            else:
                self.projection.discard()
        if self.delivered_origin is not None:
            if valid:
                self.delivered_origin.source(payload.get("id"))
                if after_tool:
                    self.delivered_origin.reject_terminal()
            else:
                self.delivered_origin.discard()

    # ---- 喂入 ----
    def feed_openai_chunk(self, payload: dict) -> list[str]:
        """单条 OpenAI chunk → Anthropic 事件。

        处理顺序固定为 思考 → 文本 → 工具（与 Gemini parts 的自然顺序一致：
        text part 在前、functionCall part 在后）。同一 delta 同时携带
        content 与 tool_calls 时（_build_chunk_payload 合帧），先发 text 块
        再累积工具，两者都不会丢失；finish_reason 恒被采集。
        """
        if self._finished:
            raise IncompleteResponseError("上游在消息结束后继续发送内容。")
        payload = payload if isinstance(payload, dict) else {}
        self.feed_usage(payload.get("usage"))
        choices = payload.get("choices") or []
        if not choices:
            return []
        choice = choices[0] if isinstance(choices[0], dict) else {}
        delta = choice.get("delta") if isinstance(choice.get("delta"), dict) else {}
        projection = self.projection
        if projection is not None or self.delivered_origin is not None:
            self._observe_signature_source(payload, choices, choice, delta)
        if self._buffered_source:
            if payload.get("id") == self._buffered_source[0]:
                if self._consume_buffered_choice(choice, delta):
                    return []
            elif self._buffered_blocks is not None:
                raise IncompleteResponseError("上游已完成的工具回复来源发生变化。")
        events = self._ordinary_events(delta)

        # 3) 工具调用：分片参数只累积，块事件延迟到 finish_events
        #    （交错场景下立即开块会引用已关闭的块索引，见类 docstring）
        self._accumulate_tool_calls(delta.get("tool_calls"), projection)

        if projection is not None:
            projection.check_order(delta.get("extra_content"))
        # 4) 结束原因
        finish = choice.get("finish_reason")
        if isinstance(finish, str) and finish:
            self.finish = finish
        return events

    def _accumulate_tool_calls(self, tool_calls, projection) -> None:
        if tool_calls is not None and not isinstance(tool_calls, list):
            raise IncompleteResponseError("上游流式 tool_calls 必须是数组。")
        if not tool_calls:
            return
        for tc in tool_calls:
            if not isinstance(tc, dict):
                raise IncompleteResponseError("上游流式工具调用必须是对象。")
            function = tc.get("function")
            if function is None:
                function = {}
            if not isinstance(function, dict):
                raise IncompleteResponseError("上游流式 function 必须是对象。")
            tc_index = tc.get("index", 0)
            if type(tc_index) is not int or tc_index < 0:
                raise IncompleteResponseError("上游工具调用索引必须是非负整数。")
            known = self._tools.get(tc_index)
            if known is None:
                if len(self._tools) >= MAX_STREAM_TOOL_CALLS:
                    raise IncompleteResponseError("上游流式工具调用数量超过限制。")
                known = {"id": None, "name": "", "parts": []}
                self._tools[tc_index] = known
            self._merge_tool_identity(known, tc_index, tc.get("id"), function.get("name"))
            arguments = function.get("arguments")
            if arguments is not None and not isinstance(arguments, str):
                raise IncompleteResponseError("上游流式工具参数必须是 JSON 字符串分片。")
            if arguments:
                self._reserve_tool_bytes(arguments)
                known["parts"].append(arguments)
            if projection is not None and projection.prefix:
                self._observe_tool_signature(known, tc, projection)
        self.has_tools = True

    def _merge_tool_identity(self, known: dict, tc_index: int, tc_id, name) -> None:
        if tc_id is not None and not isinstance(tc_id, str):
            raise IncompleteResponseError("上游工具调用 ID 必须是字符串。")
        if tc_id:
            if ((known["id"] and known["id"] != tc_id)
                    or self._tool_ids.get(tc_id, tc_index) != tc_index):
                raise IncompleteResponseError("上游流式工具调用 ID 与索引不一致。")
            # Late IDs fill the existing slot without resetting arguments.
            if known["id"] is None:
                self._reserve_tool_bytes(tc_id)
            known["id"] = tc_id
            self._tool_ids[tc_id] = tc_index
        if name is not None and not isinstance(name, str):
            raise IncompleteResponseError("上游工具函数名称必须是字符串。")
        if name:
            if known["name"] and known["name"] != name:
                raise IncompleteResponseError("同一流式工具调用的函数名称发生变化。")
            if not known["name"]:
                self._reserve_tool_bytes(name)
            known["name"] = name

    @staticmethod
    def _observe_tool_signature(known: dict, tc: dict, projection) -> None:
        # Upstream-generated metadata, not the signature_delta
        # emitted in the public Claude thinking format.
        extra = google_metadata(tc).get("thought_signature")
        if extra is None:
            return
        prior = known.get("thought_signature")
        if (not isinstance(extra, str)
                or len(extra) > projection.max_encoded_signature
                or prior is not None and prior != extra):
            projection.withhold()
        elif prior is not None or projection.reserve_signature(len(extra)):
            known["thought_signature"] = extra

    def _ordinary_events(self, delta):
        events: list[str] = []

        # 1) 思考增量（reasoning_content → thinking_delta）：逐帧喂增量哈希；
        #    omit_thinking（display=omitted）时直接丢弃，不开块、不哈希
        reasoning = delta.get("reasoning_content")
        if isinstance(reasoning, str) and reasoning and not self.omit_thinking:
            if not (self._open and self._open["kind"] == "thinking"):
                events += self._start_block("thinking", {
                    "type": "thinking", "thinking": "", "signature": "",
                })
            self._open["hash"].update(reasoning.encode("utf-8"))
            events.append(_sse_event("content_block_delta", {
                "type": "content_block_delta", "index": self._open["index"],
                "delta": {"type": "thinking_delta", "thinking": reasoning},
            }))

        # 2) 文本增量（content → text_delta）：先于工具处理
        content = delta.get("content")
        if isinstance(content, str) and content:
            opening = not (self._open and self._open["kind"] == "text")
            if self.projection is not None:
                self.projection.add_text(content, start=opening)
            if opening:
                events += self._start_block("text", {"type": "text", "text": ""})
            events.append(_sse_event("content_block_delta", {
                "type": "content_block_delta", "index": self._open["index"],
                "delta": {"type": "text_delta", "text": content},
            }))

        return events

    def feed_usage(self, usage: Any) -> None:
        if not isinstance(usage, dict):
            return
        # Usage chunks are cumulative snapshots, but an update may contain
        # only output tokens. Missing input/cache counters must not become 0.
        for canonical, alias in (("prompt_tokens", "input_tokens"), ("completion_tokens", "output_tokens")):
            got = _count_value(usage.get(canonical, usage.get(alias)))
            if got is not None:
                self._usage_fields[canonical] = got
        for field, key in (("prompt_tokens_details", "cached_tokens"),
                           ("completion_tokens_details", "reasoning_tokens")):
            detail_block = usage.get(field)
            if isinstance(detail_block, dict):
                got = _count_value(detail_block.get(key))
                if got is not None:
                    self._usage_fields[field] = {key: got}
        self.usage = _anthropic_usage(self._usage_fields)

    def _complete_tool_events(self, ident, name, args):
        index = self._next_index
        self._next_index += 1
        return [
            _sse_event("content_block_start", {
                "type": "content_block_start", "index": index,
                "content_block": {"type": "tool_use", "id": ident, "name": name, "input": {}},
            }),
            _sse_event("content_block_delta", {
                "type": "content_block_delta", "index": index,
                "delta": {"type": "input_json_delta", "partial_json": args},
            }),
            _sse_event("content_block_stop", {"type": "content_block_stop", "index": index}),
        ]

    # ---- 收尾 ----
    def finish_events(self) -> list[str]:
        if self._finished:
            return []
        if self._buffered_blocks is not None and not self._buffered_confirmed:
            raise IncompleteResponseError("上游已完成的工具回复未确认结束。")
        # Validate all calls before emitting any executable tool block. Truncated
        # streams retain their raw partial JSON and their max_tokens/refusal stop.
        calls = []
        terminal_without_bytes = is_unrestorable_tool_terminal(self.finish)
        for known in self._tools.values():
            if not known["name"].strip():
                raise IncompleteResponseError("上游流式工具调用缺少函数名称。")
            args = "".join(known["parts"]).strip()
            if not terminal_without_bytes:
                _parse_tool_arguments(args or "{}")
            calls.append((known, args))
        if self.delivered_origin is not None:
            # Confirm the tool blocks this adapter will actually emit, not
            # merely an accepted upstream candidate or a partial batch.
            count = len(calls) + sum(block["type"] == "tool_use" for block in self._buffered_blocks or ())
            self.delivered_origin.confirm_batch(self.finish, count)
        if self.projection is not None:
            if ((self.finish == "tool_calls" or terminal_without_bytes) and not self._buffered_blocks
                    and list(self._tools) == list(range(len(self._tools)))):
                self.projection.prepare(
                    ((known["id"], known["name"], args if terminal_without_bytes else args or "{}",
                      {"extra_content": {"google": known}}) for known, args in calls), finish_reason=self.finish,
                )
            else:
                self.projection.discard()
        self._finished = True
        events = self._close_block()
        # 延迟发射的全部 tool_use 块：start → 单条完整 input_json_delta → stop
        for block in self._buffered_blocks or ():
            if block["type"] == "tool_use":
                events.extend(self._complete_tool_events(block["id"], block["name"], block["arguments"]))
            else:
                field = "content" if block["type"] == "text" else "reasoning_content"
                events.extend(self._ordinary_events({field: block[block["type"]]}))
                events.extend(self._close_block())
        self._buffered_blocks = self._buffered_source = None
        for known, args in calls:
            events.extend(self._complete_tool_events(known["id"] or new_tool_id(), known["name"], args or "{}"))
        self._tools.clear()
        self._tool_ids.clear()
        self._tool_bytes = 0
        final_usage = dict(self.usage)
        final_usage.setdefault("cache_creation_input_tokens", 0)
        final_usage.setdefault("cache_read_input_tokens", 0)
        events.append(_sse_event("message_delta", {
            "type": "message_delta",
            "delta": {"stop_reason": anthropic_stop_reason(self.finish, self.has_tools),
                      "stop_sequence": None},
            "usage": final_usage,
        }))
        events.append(_sse_event("message_stop", {"type": "message_stop"}))
        return events


# ============================================================
# count_tokens：无本地精确分词器的粗略估算
# ============================================================

# CJK 字符区间（半角假名补充 / 假名 / 扩展 A / 基本汉字 / 谚文 / 兼容 / 全角形态）。
# 预编译正则一次性匹配全部区间：逐字符 any(lo<=code<=hi) 循环在 40 万字符
# 的大上下文上要 300ms+（Claude Code 每轮都调 count_tokens），正则只需 ~10ms。
# CJK 正则与 usage.estimate_token_count 共用同一份并集口径定义
# （2026-11 审查收敛：此前两处平行正则区间不同，同一文本 token 估算分叉）。
# QUA-P2-4：估算公式同样收敛到 usage 单实现（estimate_text_tokens 兼容包装
# 已于 2026-12 删除，模块外无调用方）。
from usage import estimate_token_count as _estimate_token_count, newline_fragments  # noqa: E402
from datetime import UTC


def _count_tool_json(value):
    try:
        return json.dumps(value or {}, ensure_ascii=False)
    except (TypeError, ValueError):
        return None


def _count_block_fields(items, note_image, *, tool_result=False):
    for block in items:
        if not isinstance(block, dict):
            continue
        kind = block.get("type")
        if kind == "text":
            yield block.get("text")
        elif kind == "image":
            data = block.get("source")
            if isinstance(data, dict):
                data = data.get("data")
            elif not tool_result:
                continue  # Only historical tool-result blocks also accept a direct data string.
            if isinstance(data, str) and data:
                note_image(data)
        elif not tool_result and kind == "tool_use":
            yield _count_tool_json(block.get("input"))
        elif not tool_result and kind == "tool_result":
            inner = block.get("content")
            if isinstance(inner, str):
                yield inner
            elif isinstance(inner, list):
                yield from _count_block_fields(inner, note_image, tool_result=True)


def _count_request_fields(body, note_image):
    """Yield potential text fields in count order; tally images separately."""
    system = body.get("system")
    if isinstance(system, str):
        yield system
    elif isinstance(system, list):
        yield from (block.get("text") for block in system if isinstance(block, dict))
    for message in body.get("messages") or []:
        if isinstance(message, dict):
            content = message.get("content")
            if isinstance(content, str):
                yield content
            elif isinstance(content, list):
                yield from _count_block_fields(content, note_image)
    for tool in body.get("tools") or []:
        if isinstance(tool, dict):
            yield tool.get("name")
            yield tool.get("description")
            yield _count_tool_json(tool.get("input_schema"))


def estimate_request_tokens(body: dict) -> int:
    """Count Anthropic system/messages/tools as newline-joined text, plus image data length / 4."""
    image_chars = 0

    def note_image(data):
        nonlocal image_chars
        image_chars += len(data)

    # The old join skipped empty/non-text fields, inserted one LF between the
    # rest and rounded once. Keep these boundaries without widening or copying
    # an entire conversation because a single turn contains CJK or an emoji.
    fields = (value for value in _count_request_fields(body, note_image) if isinstance(value, str) and value)
    text_tokens = _estimate_token_count(newline_fragments(fields))
    return max(1, text_tokens + round(image_chars / 4)) if image_chars else text_tokens


# ============================================================
# Anthropic 格式模型目录（Anthropic 客户端访问 /v1/models 时切换格式）
# ============================================================

def anthropic_models_payload(available_models: list, catalog_variants: Optional[list] = None, *,
                             alias_targets: Optional[dict[str, str]] = None,
                             page_query: Mapping[str, str] | None = None) -> dict:
    """Anthropic List Models 响应：claude 别名 + 内部 Gemini 模型并列展示。

    生产调用传入可选路变体和已解析的 Claude 别名；空映射表示没有
    已知可用的别名。单参数调用保留根据原始模型名展开的旧格式。
    """
    from datetime import datetime

    now = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    labels: dict[str, str] = {}  # insertion order: aliases first, then first occurrence of every variant

    for alias in CANONICAL_CLAUDE_MODELS:
        target = (resolve_claude_model(alias, available_models)[1] if alias_targets is None
                  else alias_targets.get(alias))
        if target:
            labels[alias] = f"Claude 别名 （映射 {target}）"
    for model in (catalog_variants if catalog_variants is not None else available_models):
        if isinstance(model, str) and model and (alias_targets is None or model not in CANONICAL_CLAUDE_MODELS):
            labels.setdefault(model, model)

    ids = list(labels)
    if page_query is None:
        page = {"data": ids, "first_id": ids[0] if ids else None, "has_more": False,
                "last_id": ids[-1] if ids else None}
    else:
        page = anthropic_model_page(ids, page_query, key=lambda model_id: model_id)
    page["data"] = [{"id": model_id, "display_name": labels[model_id], "type": "model", "created_at": now}
                    for model_id in page["data"]]
    return page
