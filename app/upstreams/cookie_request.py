"""Cookie batchGraphql 请求构造：消息、工具、模型参数与协议字段。"""

import base64
import json
import time
import uuid
from dataclasses import dataclass
from typing import Any, Optional

import config as app_config
import model_capabilities as mc
from channel_capabilities import COOKIE_STRUCTURED_OUTPUT_DISABLED_MESSAGE, cookie_feature_error, cookie_settings_model
from cookie_auth import (
    STREAM_GENERATE_OPERATION_NAME,
    get_graphql_settings,
)
from image_history import ManagedImageHistory
from logger import log
from media_tasks import prompt_needs_media_pool, run_media_task
from tool_arguments import parse_tool_arguments
from tool_history import (current_signature_turn_start, first_wire_call_index, gemini_history_with_ids,
                          has_tool_history, history_call_signature)
from message_processing import (
    anthropic_tool_result_is_error, openai_content_to_wire_parts, tool_observation_json, tool_response_with_media,
)
from models import OpenAIRequest, normalize_content_part
from ordinary_history import exact_ordinary_slots
from runtime_state import app_state
from schema_validation import SchemaValidationError, prepare_request_schema
from signature_destination import publisher_destination, studio_model_resource
from thought_signatures import (
    ordinary_signature,
    replay_tool_call_id,
    encode_thought_signature,
    google_metadata,
    is_thought_part,
    merge_replayed_parts,
    requires_signature,
    standalone_message_signature,
)
from tool_policy import (
    has_search_suffix,
    is_forced_builtin_search,
    is_builtin_search_tool,
    normalized_tool_name,
    search_suffix_has_priority,
)



def _get_experiment_flags() -> str:
    """获取 experimentFlagsBinary（Express Mode 权限的关键标识，可选，从配置读取）"""
    return app_config.EXPERIMENT_FLAGS or ""


# batchGraphql generationConfig 已验证可接受的字段族（超出者由调用方决定
# 是否透传/告警；真机验证记录见 CHANGES.md 各条“出站参数调试”）。
# 公开导出：Cookie 原生桥（cookie_native）直接用它做未知字段告警
# （2026-11 审查收敛：原先只包一层同名函数，徒增一次跳转）。
NATIVE_GENERATION_KEYS = frozenset({
    "temperature", "topP", "topK", "maxOutputTokens", "candidateCount",
    "stopSequences", "seed", "responseMimeType", "responseSchema",
    "responseModalities", "imageConfig", "mediaResolution", "thinkingConfig",
})


def _native_default_safety_settings() -> list:
    """Studio 两种请求构造器共用的文本分类；每次返回新列表，允许调用方追加图像分类。"""
    want_scores = bool(app_state.get_setting("safety_score", app_config.SAFETY_SCORE))
    threshold = "BLOCK_NONE" if want_scores else "OFF"
    return [
        {"category": "HARM_CATEGORY_HATE_SPEECH", "threshold": threshold},
        {"category": "HARM_CATEGORY_DANGEROUS_CONTENT", "threshold": threshold},
        {"category": "HARM_CATEGORY_SEXUALLY_EXPLICIT", "threshold": threshold},
        {"category": "HARM_CATEGORY_HARASSMENT", "threshold": threshold},
        {"category": "HARM_CATEGORY_JAILBREAK", "threshold": threshold},
    ]


def build_probe_body(project_id: str) -> dict:
    """零配额消耗的 Cookie 会话探测体：请求一个不存在的模型名。

    鉴权有效时上游返回 gRPC 5 NOT_FOUND（或 3 INVALID_ARGUMENT）——证明
    Cookie 通过了认证，只是模型不存在；Cookie 失效则返回 401/403 或
    gRPC 7/16。全程不触发生成、不消耗配额。供 /api/cookie-accounts/test 使用。
    """
    return build_graphql_body(project_id, {
        "contents": [{"role": "user", "parts": [{"text": "ping"}]}],
        "model": f"projects/{project_id}/locations/global/publishers/google/models/__cookie_health_probe__",
        "generationConfig": {"maxOutputTokens": 1},
    })


def _build_request_context(project_id: str, client_version: str) -> dict:
    return {
        "clientVersion": client_version,
        "pagePath": "/agent-platform/studio/multimodal",
        "pageViewId": int(time.time() * 1000) % (10**15),
        "trackingId": str(int(time.time() * 1000000) % (10**17)),
        "backendOverrides": {},
        "clientSessionId": str(uuid.uuid4()).upper(),
        "projectId": project_id,
        "selectedPurview": {"projectId": project_id},
        "jurisdiction": "global",
        "experimentFlagsBinary": _get_experiment_flags(),
        "localizationData": {"locale": "zh_CN", "timezone": "Asia/Hong_Kong"},
    }


def build_graphql_body(project_id: str, variables: dict) -> dict:
    """Wrap provider variables using one snapshot of the GraphQL settings."""
    signature, client_version = get_graphql_settings()
    return {
        "requestContext": _build_request_context(project_id, client_version),
        "querySignature": signature,
        "operationName": STREAM_GENERATE_OPERATION_NAME,
        "variables": variables,
    }


def _build_thinking_config(
    model_name: str, request: OpenAIRequest, prefill_active: bool = False, *, settings: dict | None = None,
    resolved: dict | None = None,
) -> Optional[dict]:
    """
    按模型能力档案 + 控制台设置 + 单次请求构建 thinkingConfig：
    - Gemini 3 及以上（含生图模型）：thinkingLevel
      （MINIMAL/LOW/MEDIUM/HIGH，4 Neon/Hydrogen 另有 XHIGH；生图默认 HIGH）
    - 其它：None
    prefill_active=True 时按控制台开关压制思考（见 mc.resolve_thinking）。
    """
    if resolved is None:  # Standalone builders have no admission snapshot.
        if settings is None:
            settings = app_state.get_model_settings(model_name)
        resolved = mc.resolve_thinking(model_name, request, settings, prefill_active=prefill_active)
    if resolved.get("mode") == "level":
        return {"thinkingLevel": resolved["level"].upper(), "includeThoughts": resolved.get("include_thoughts", True)}
    if resolved.get("mode") == "budget":
        return {"thinkingBudget": resolved["budget"], "includeThoughts": resolved.get("include_thoughts", True)}
    return None


def _structured_output(request: OpenAIRequest, profile: dict) -> dict | None:
    """response_format -> batchGraphql 结构化输出字段。

    返回值语义：
    - None：无结构化输出（不注入任何字段）；
    - {}：json_object（仅 responseMimeType）；
    - 非空 dict：UI Schema 形态的 responseSchema。

    私有协议对该字段族的接受度未经 Google 承诺：cookie_structured_output
    关闭时（默认）显式拒绝而非静默改变语义；开启前应先跑
    scripts/probe_cookie_structured_output.py 真机探测。转换链与工具参数
    完全一致：sanitize_for_gemini（OpenAI 宽松方言 -> Gemini 严格方言）
    -> _cookie_ui_schema（严格方言 -> Studio 私有 UI Schema）。
    """
    fmt = request.response_format or {}
    fmt_type = fmt.get("type")
    if fmt_type in (None, "text"):
        return None
    if fmt_type not in ("json_object", "json_schema"):
        raise SchemaValidationError(f"不支持的 response_format.type：{fmt_type}")

    if not app_state.get_setting("cookie_structured_output", False):
        raise SchemaValidationError(COOKIE_STRUCTURED_OUTPUT_DISABLED_MESSAGE)
    if profile.get("is_image"):
        raise SchemaValidationError("生图模型不支持 JSON 结构化输出（response_format）。")
    if fmt_type == "json_object":
        return {}

    json_schema = fmt.get("json_schema")
    schema = json_schema.get("schema") if isinstance(json_schema, dict) else None
    if not isinstance(schema, dict):
        # OpenAI 契约里 json_schema 类型必须带 schema 对象；与 Express 通道
        # 同口径（那边缺 schema 时仅发 mime 类型，这里保持一致不发 schema）。
        return {}
    return _cookie_ui_schema_node(prepare_request_schema(schema, strip_dialect=True))


def classify_tool_traffic(messages: list, tools: Any = None) -> dict:
    """识别搜索、自定义函数声明和工具历史，用于通道选择与预填充保护。"""
    declared = bool(tools)
    builtin_search = False
    custom_names: list = []
    for t in tools or []:
        if not isinstance(t, dict):
            continue
        fn = t.get("function") if isinstance(t.get("function"), dict) else {}
        name = str(fn.get("name") or t.get("name") or t.get("type") or "").strip()
        if is_builtin_search_tool(t):
            builtin_search = True
        elif name:
            custom_names.append(name)

    return {
        "declared": declared,
        "history": has_tool_history(messages or ()),
        "builtin_search": builtin_search,
        "custom_names": custom_names,
    }


_SCHEMA_TYPES = {
    "object": "OBJECT",
    "array": "ARRAY",
    "string": "STRING",
    "integer": "INTEGER",
    "number": "NUMBER",
    "boolean": "BOOLEAN",
    "null": "NULL",
}


def _cookie_ui_schema(schema: Any) -> Any:
    # Resolve references against the complete root before recursing into fields.
    return _cookie_ui_schema_node(prepare_request_schema(schema))


def _cookie_ui_schema_node(schema: Any) -> Any:
    """OpenAI JSON Schema -> Studio private UI Schema.

    The private batchGraphql input uses upper-case scalar names and encodes an
    object's property map as an ordered ``[{key, value}]`` list.  Recursion is
    required for both nested objects and array item schemas.
    """
    if not isinstance(schema, dict):
        return schema

    out = {}
    raw_type = schema.get("type")
    if not raw_type:
        if isinstance(schema.get("properties"), dict):
            raw_type = "object"
        elif "items" in schema:
            raw_type = "array"
    if raw_type:
        out["type"] = _SCHEMA_TYPES.get(str(raw_type).lower(), str(raw_type).upper())

    for key, value in schema.items():
        if key == "type":
            continue
        if key == "properties" and isinstance(value, dict):
            out[key] = [{"key": name, "value": _cookie_ui_schema_node(child)} for name, child in value.items()]
        elif key in {"items", "additionalProperties", "not"} and isinstance(value, dict):
            out[key] = _cookie_ui_schema_node(value)
        elif key in {"oneOf", "anyOf", "allOf", "prefixItems"} and isinstance(value, list):
            out[key] = [_cookie_ui_schema_node(item) for item in value]
        else:
            out[key] = value
    return out


def _tool_function(tool: Any) -> dict:
    return tool.get("function") if isinstance(tool, dict) and isinstance(tool.get("function"), dict) else {}


def _build_function_declarations(tools: Any) -> tuple[list[dict], bool]:
    declarations = []
    builtin_search = False
    for tool in tools or []:
        if not isinstance(tool, dict):
            continue
        if is_builtin_search_tool(tool):
            builtin_search = True
            continue
        name = normalized_tool_name(tool)
        if not name:
            continue
        fn = _tool_function(tool)
        declaration = {"name": name}
        if fn.get("description") is not None:
            declaration["description"] = fn["description"]
        declaration["parameters"] = _cookie_ui_schema(fn.get("parameters") or {"type": "object"})
        declarations.append(declaration)
    return declarations, builtin_search


def _build_tool_config(tool_choice: Any, function_names: list[str]) -> Optional[dict]:
    """Map OpenAI selection to Studio without naming built-in search as a function."""
    if tool_choice is None:
        mode, allowed = "AUTO", None
    elif isinstance(tool_choice, str):
        choice = tool_choice.lower()
        if choice == "none":
            mode, allowed = "NONE", None
        elif choice == "required":
            mode, allowed = "ANY", function_names or None
        else:  # auto and permissive handling of unknown OpenAI-compatible values
            mode, allowed = "AUTO", None
    elif isinstance(tool_choice, dict):
        name = normalized_tool_name(tool_choice)
        mode = "ANY"
        # googleSearch is a built-in Tool, not a FunctionDeclaration. Putting its
        # OpenAI alias in allowedFunctionNames makes the wire config self-invalid.
        allowed = (
            None
            if name not in function_names
            else ([name] if name else (function_names or None))
        )
    else:
        mode, allowed = "AUTO", None

    config = {"mode": mode}
    if allowed:
        config["allowedFunctionNames"] = allowed
    return {"functionCallingConfig": config}


def _text_parts(content: Any) -> list[str]:
    if isinstance(content, str):
        return [content]
    parts = (normalize_content_part(part) for part in content or [])
    return [part.get("text") or "" for part in parts if isinstance(part, dict) and part.get("type") == "text"]


def _plain_text_of(content: Any) -> str:
    if content is None:
        return ""
    out = _text_parts(content)
    if out:
        return "\n".join(out)
    try:
        return json.dumps(content, ensure_ascii=False)
    except (TypeError, ValueError, RecursionError):
        return str(content)


def _parse_function_args(value: Any) -> dict:
    return parse_tool_arguments(value, label="tool_call.function.arguments")


def _ordinary_wire_parts_from_extra(message: Any, history: ManagedImageHistory | None = None) -> Optional[list[dict]]:
    slots = exact_ordinary_slots(message, google_metadata(message).get("ordinary_parts"), history)
    if slots is None:
        return None
    parts = []
    for item, media in slots:
        if media is not None:
            part = next((p for p in openai_content_to_wire_parts([media], history)
                         if "inlineData" in p or "fileData" in p), None)
            if part is None:
                return None
            if item["kind"] == "thought" or item.get("thought") is True:
                part["thought"] = True
        else:
            part = {"text": item["text"]}
            if item["kind"] == "thought":
                part["thought"] = True
        if (signature := ordinary_signature(item.get("thought_signature"), wire=True)) is not None:
            part["thoughtSignature"] = signature
        parts.append(part)
    return parts


def _attach_message_signature(parts: list[dict], signature: bytes | None, kind: str | None) -> None:
    # A typed text or thought carrier is not interchangeable with another Part.
    encoded = encode_thought_signature(signature)
    if not encoded:
        return
    target = None
    if kind == "thought":
        target = next((p for p in reversed(parts) if "text" in p and is_thought_part(p)), None)
    elif kind == "text":
        target = next((p for p in reversed(parts) if "text" in p and not is_thought_part(p)), None)
    if target is None and kind in ("text", "thought"):
        return
    if target is None and kind != "signature_only":
        target = parts[-1] if parts else None
    if target is None:
        target = {"text": ""}
        parts.append(target)
    target["thoughtSignature"] = encoded


def _merge_cookie_turns(contents: list[dict]) -> list[dict]:
    """Merge an adjacent compatible run without ever rescanning its accumulated Parts."""
    merged = []
    previous_results = None
    for turn in contents:
        if not merged or merged[-1]["role"] != turn["role"]:
            merged.append(turn)
            previous_results = None
            continue
        previous_parts, parts = merged[-1]["parts"], turn["parts"]
        if previous_results is None:
            previous_results = bool(previous_parts) and all("functionResponse" in p for p in previous_parts)
        current_results = bool(parts) and all("functionResponse" in p for p in parts)
        if previous_results != current_results:
            # A fresh user message after parallel tool results is its own turn.
            merged.append(turn)
        else:
            if not current_results:
                previous_parts.append({"text": "\n\n"})
            previous_parts.extend(parts)
        previous_results = current_results
    return merged


def _tool_result_parts(content: Any, model: str, call_id: str, name: str | None,
                       native: bool, error_content: bool | None) -> list[dict]:
    """Preserve tool output media in both native and text fallback formats."""
    output, media = tool_response_with_media(content, model, error_content=error_content)
    media_parts = [
        {"inlineData": {"mimeType": mime, "data": base64.b64encode(raw).decode("ascii"), "displayName": display}}
        for raw, mime, display in media
    ]
    if native and name:
        response = {"name": name, "response": output}
        if media_parts:
            response["parts"] = media_parts
        if call_id:
            response["id"] = call_id
        return [{"functionResponse": response}]
    body = tool_observation_json(output, media, error_content) or _plain_text_of(content)
    return [{"text": f"[工具执行结果 · {name or 'tool'}]\n{body}"}, *media_parts]


@dataclass(frozen=True, slots=True)
class _ContentConvertContext:
    """单次消息转换中不变的参数与历史图像策略。"""

    model_name: str
    native_tools: bool
    history: Optional[ManagedImageHistory]
    literal_text: bool
    require_sig: bool
    turn_start: int
    destination: Optional[bytes]


def _register_tool_call_names(msg: Any, literal_ids: Any, call_names: dict) -> None:
    # Resolve against preceding calls only. A later turn may reuse a
    # client-generated id and must not rename an earlier tool result.
    for tc in msg.tool_calls or []:
        tc_id = str(tc.get("id") or "")
        fn_name = str((tc.get("function") or {}).get("name") or "")
        if tc_id and fn_name:
            call_names[tc_id] = fn_name
            call_names[replay_tool_call_id(tc_id, literal_ids)] = fn_name


def _tool_result_entry(
    ctx: _ContentConvertContext, msg: Any, content: Any, call_names: dict, literal_ids: Any,
) -> dict:
    call_id = replay_tool_call_id(msg.tool_call_id or "", literal_ids)
    name = msg.name or call_names.get(msg.tool_call_id or "") or call_names.get(call_id)
    parts = _tool_result_parts(content, ctx.model_name, call_id, name, ctx.native_tools,
                               anthropic_tool_result_is_error(msg))
    return {"role": "user", "parts": parts}


def _fallback_tool_turn_parts(ctx: _ContentConvertContext, msg: Any, content: Any, tool_calls: list) -> list[dict]:
    """native_tools=False 兼容降级：工具调用写成文本行，同时保留图片历史不转文本。"""
    lines = []
    for tc in tool_calls:
        fn = (tc or {}).get("function") or {}
        lines.append(f"[请求调用工具 · {fn.get('name', 'unknown')}] 参数：{fn.get('arguments', '{}')}")
    said = _plain_text_of(content)
    if ctx.history and ctx.history.pattern.search(said):
        # The compatibility transcript can omit native function
        # calls, but must not convert image history back to text.
        ordinary = _ordinary_wire_parts_from_extra(msg, ctx.history)
        if ordinary is None:
            ordinary = openai_content_to_wire_parts(content, ctx.history)
            _attach_message_signature(ordinary, *standalone_message_signature(msg))
        return [*ordinary, {"text": "\n".join(lines)}]
    if said:
        lines.insert(0, said)
    return [{"text": "\n".join(lines)}]


def _assistant_tool_turn(
    ctx: _ContentConvertContext, msg: Any, content: Any, tool_calls: list,
    index: int, literal_ids: Any,
) -> dict:
    """带 tool_calls 的 assistant/model 轮次 → model content（原生 functionCall 或文本降级）。"""
    if not ctx.native_tools:
        return {"role": "model", "parts": _fallback_tool_turn_parts(ctx, msg, content, tool_calls)}

    call_parts = []
    first = first_wire_call_index(msg)
    for tool_index, tc in enumerate(tool_calls):
        fn = (tc or {}).get("function") or {}
        call_id, signature = history_call_signature(
            msg, tool_index, ctx.require_sig and index >= ctx.turn_start, literal_ids,
            first=tool_index == first, destination=ctx.destination)
        part = {
            "functionCall": {
                "name": str(fn.get("name") or "unknown"),
                "args": _parse_function_args(fn.get("arguments", {})),
            }
        }
        if call_id:
            part["functionCall"]["id"] = call_id
        # thoughtSignature 是 GraphQL Bytes 标量：哨兵与真实签名一样
        # base64 编码——字面量会被校验层拒绝（"invalid value for type
        # Bytes"，真机对比实测见 signature_store 说明）。
        encoded = encode_thought_signature(signature)
        if encoded:
            part["thoughtSignature"] = encoded
        call_parts.append(part)

    ordinary_parts = _ordinary_wire_parts_from_extra(msg, ctx.history)
    exact_history = ordinary_parts is not None
    if ordinary_parts is None:
        ordinary_parts = []
        reasoning = getattr(msg, "reasoning_content", None)
        if reasoning:
            ordinary_parts.extend(openai_content_to_wire_parts(reasoning, ctx.history, thought=True))
        ordinary_parts.extend(openai_content_to_wire_parts(content, ctx.history, literal_text=ctx.literal_text))
        _attach_message_signature(ordinary_parts, *standalone_message_signature(msg))

    google = google_metadata(msg)
    # part_order 交错重组收敛到 merge_replayed_parts（剩余块兜底顺序保留 Cookie 既有行为：调用块在前）。
    parts = merge_replayed_parts(google, call_parts, ordinary_parts,
                                 exact_history=exact_history, remainder_calls_first=True)
    if parts is None:
        parts = call_parts + ordinary_parts
    return {"role": "model", "parts": parts}


def _ordinary_turn_parts(ctx: _ContentConvertContext, msg: Any, content: Any, role: str) -> list[dict]:
    """普通（无 tool_calls）user/assistant 轮次 → wire parts。"""
    assistant = role in ("assistant", "model")
    parts = _ordinary_wire_parts_from_extra(msg, ctx.history) if assistant else None
    if parts is not None:
        return parts
    parts = openai_content_to_wire_parts(content, ctx.history if assistant else None, literal_text=ctx.literal_text)
    if assistant:
        reasoning = msg.reasoning_content
        signature, kind = standalone_message_signature(msg)
        # Preserve a supplied signed thought even outside a tool turn.
        # Do not change the visibility of unsigned legacy thought text.
        if reasoning and (ctx.literal_text or signature and kind == "thought"
                          or "ordinary_parts" in google_metadata(msg)
                          or ctx.history and ctx.history.pattern.search(reasoning)):
            parts = openai_content_to_wire_parts(reasoning, ctx.history, thought=True) + parts
        _attach_message_signature(parts, signature, kind)
    return parts


def _convert_messages_to_contents(messages: list, model_name: str = "", native_tools: bool = True, *,
                                  destination: bytes | None = None, literal_text: bool = False) -> tuple:
    """OpenAI messages → batchGraphql contents.

    Native mode emits camelCase ``functionCall`` / ``functionResponse`` Parts.
    ``native_tools=False`` is the controlled compatibility fallback used only
    after a clear schema/model rejection from the upstream.
    """
    require_sig = requires_signature(model_name)
    ctx = _ContentConvertContext(
        model_name=model_name,
        native_tools=native_tools,
        history=None if literal_text else ManagedImageHistory.for_request(),
        literal_text=literal_text,
        require_sig=require_sig,
        turn_start=current_signature_turn_start(messages) if require_sig else 0,
        destination=destination,
    )
    contents: list[dict] = []
    system_parts: list[str] = []
    call_names: dict[str, str] = {}
    for i, (msg, literal_ids) in enumerate(gemini_history_with_ids(messages, native=native_tools)):
        role = msg.role
        content = msg.replay_content()
        if role in ("assistant", "model"):
            _register_tool_call_names(msg, literal_ids, call_names)
        tool_calls = getattr(msg, "tool_calls", None)
        if role in ("system", "developer"):
            system_parts.extend(_text_parts(content))
        elif role in ("tool", "function"):
            contents.append(_tool_result_entry(ctx, msg, content, call_names, literal_ids))
        elif role in ("assistant", "model") and tool_calls:
            contents.append(_assistant_tool_turn(ctx, msg, content, tool_calls, i, literal_ids))
        else:
            parts = _ordinary_turn_parts(ctx, msg, content, role)
            if parts:
                contents.append({"role": "user" if role == "user" else "model", "parts": parts})

    system_text = "\n".join(t for t in system_parts if t) if system_parts else None
    return _merge_cookie_turns(contents), system_text


def text_sampling_settings(settings: dict) -> dict:
    """Only these model settings enter a text body after thinking has been resolved."""
    return {key: settings.get(key) for key in
            ("sampling_policy", "default_temperature", "default_top_p", "default_max_tokens")}


async def build_request_body_async(
    project_id: str,
    model_name: str,
    request: OpenAIRequest,
    prefill_active: bool = False,
    force_search: bool = False,
    native_tools: bool = True,
    *, resolved_thinking: dict | None = None, settings: dict | None = None, real_stream: bool | None = None,
) -> dict:
    """在线程里构建请求体：内部有远程图片下载与 PIL 压缩，不能阻塞事件循环（P1-2）。"""
    return await run_media_task(
        build_request_body, project_id, model_name, request, prefill_active, force_search, native_tools,
        resolved_thinking=resolved_thinking, settings=settings, real_stream=real_stream,
        heavy=bool(request.tools or request.response_format) or prompt_needs_media_pool(request.messages, plain_only=True),
    )


def _image_generation_config(model_name: str, request: OpenAIRequest, settings: dict) -> dict:
    """生图档案：responseModalities + imageConfig（尺寸、比例）+ Nano Banana 的 mediaResolution；不发采样参数。"""
    gen_config: dict = {}
    # 生图：设 responseModalities + imageConfig + thinkingConfig；不发采样参数
    gen_config["responseModalities"] = ["TEXT", "IMAGE"]
    img_cfg = {}
    size = mc.resolve_image_size(model_name, request, settings)
    if size:
        img_cfg["imageSize"] = size
    ar = mc.resolve_aspect_ratio(model_name, request, settings)
    if ar:
        img_cfg["aspectRatio"] = ar
    if img_cfg:
        gen_config["imageConfig"] = img_cfg
    # 生图思考档位：三模型默认 HIGH（用户决策 2026-10-13）
    # Nano Banana 家族专属：media_resolution=HIGH（用户决策 2026-10-13）。
    # 枚举值必须是 GraphQL 枚举成员全名 MEDIA_RESOLUTION_HIGH：私有接口
    # 的类型 google_cloud_aiplatform_ui_GenerationConfig_MediaResolution
    # 只接受 UNSPECIFIED/LOW/MEDIUM/HIGH 四个全名成员，发 "HIGH" 会触发
    # "Invalid value for variable $generationConfig"（与官方 REST/SDK 的
    # types.MediaResolution.MEDIA_RESOLUTION_HIGH 取值一致）。
    if "nano-banana" in (model_name or "").lower():
        gen_config["mediaResolution"] = "MEDIA_RESOLUTION_HIGH"
    return gen_config


def _text_generation_config(model_name: str, request: OpenAIRequest, profile: dict, settings: dict,
                           real_stream: bool | None = None) -> dict:
    """文本/多模态档案：仅注入该模型支持且被显式设置（请求或控制台）的采样参数、结构化输出与 topK/seed/candidateCount。"""
    gen_config: dict = {}
    allowed = profile["allowed_sampling"]
    # 文本/多模态：仅注入该模型支持、且被显式设置（请求或控制台）的采样参数。
    # 与标准（Express）通道对齐：都未设置时**不发**该参数，交给模型默认——
    # 旧版会编造 temperature=1 / topP=0.95 / maxOutputTokens=65535 兜底值发出。
    if "temperature" in allowed:
        tv = (
            request.temperature
            if request.temperature is not None
            else settings.get("default_temperature")
        )
        if tv is not None:
            gen_config["temperature"] = tv
    if "top_p" in allowed:
        pv = request.top_p if request.top_p is not None else settings.get("default_top_p")
        if pv is not None:
            gen_config["topP"] = pv
    if "max_output_tokens" in allowed:
        mv = (
            request.max_tokens
            if request.max_tokens is not None
            else getattr(request, "max_completion_tokens", None)
        )
        if mv is None:
            mv = settings.get("default_max_tokens")
        if mv is not None:
            if real_stream is None:  # Standalone builders have no selected delivery yet.
                real_stream = bool(getattr(request, "stream", False) and not app_state.get_setting(
                    "fake_streaming", app_config.FAKE_STREAMING_ENABLED))
            clamped = mc.clamp_max_output_tokens(model_name or "", mv, real_stream)
            if clamped is not None:
                gen_config["maxOutputTokens"] = clamped
    # These are accepted by the shared OpenAI contract. Unsupported private
    # protocol fields must fail explicitly rather than silently change it.
    _structured = _structured_output(request, profile)
    if _structured is not None:
        gen_config["responseMimeType"] = "application/json"
        if _structured:
            gen_config["responseSchema"] = _structured
    for source, target in (("top_k", "topK"), ("seed", "seed"), ("n", "candidateCount")):
        capability = "candidate_count" if source == "n" else source
        value = getattr(request, source, None)
        if value is not None and capability in allowed:
            gen_config[target] = value
    return gen_config



def _generation_safety_settings(profile: dict, model_name: str) -> list:
    """默认安全阈值；Nano Banana 家族生图追加 4 个图像分类（阈值全 OFF）。"""
    safety_settings = _native_default_safety_settings()
    # Nano Banana 家族生图：追加 4 个图像安全分类，阈值全 OFF（官方示例基准）；
    # 旧生图模型维持 5 个文本分类不变（用户决策 2026-10-13）。
    if profile["is_image"] and "nano-banana" in (model_name or "").lower():
        safety_settings.extend(
            [
                {"category": "HARM_CATEGORY_IMAGE_HATE", "threshold": "OFF"},
                {"category": "HARM_CATEGORY_IMAGE_DANGEROUS_CONTENT", "threshold": "OFF"},
                {"category": "HARM_CATEGORY_IMAGE_HARASSMENT", "threshold": "OFF"},
                {"category": "HARM_CATEGORY_IMAGE_SEXUALLY_EXPLICIT", "threshold": "OFF"},
            ]
        )
    return safety_settings


def _attach_tools(variables: dict, request: OpenAIRequest, model_name: str, profile: dict,
                 native_tools: bool, force_search: bool) -> None:
    """按请求选择 functionDeclarations / googleSearch / 都不发；内建搜索与自定义函数不混用。"""
    # Live batchGraphql verification shows that custom functionDeclarations and
    # googleSearch are each supported, but mixing them in one request is rejected:
    # "Multiple tools are supported only when they are all search tools." Choose a
    # single upstream mode deterministically instead of sending a doomed payload.
    forced_search = is_forced_builtin_search(request)
    tools_disabled = isinstance(request.tool_choice, str) and request.tool_choice.lower() == "none"
    prefer_search = forced_search or search_suffix_has_priority(request)
    # Skip recursive Studio Schema conversion for functions that cannot be
    # sent. Search declarations remain available during function degradation.
    if native_tools and not (tools_disabled or profile["is_image"] or prefer_search):
        declarations, declared_search = _build_function_declarations(request.tools)
    else:
        declarations = []
        declared_search = any(is_builtin_search_tool(tool) for tool in request.tools or [])
    _wants_search = (
        force_search
        or declared_search
        or forced_search
        or has_search_suffix(request.model)
    )

    selected_declarations = []
    use_google_search = False
    if not tools_disabled:
        if prefer_search:
            # Built-in search has no functionDeclaration name, so it cannot be
            # referenced by allowedFunctionNames. Send googleSearch alone.
            use_google_search = bool(profile["supports_search"])
        elif declarations:
            # Preserve explicit custom selections, and the ordinary model's
            # legacy preference when search is only another declared tool.
            selected_declarations = declarations
        elif _wants_search and profile["supports_search"]:
            use_google_search = True

    if selected_declarations:
        variables["tools"] = [{"functionDeclarations": selected_declarations}]
        function_names = [item["name"] for item in selected_declarations]
        allowed_override = getattr(request, "_allowed_function_names", None)
        allowed_pool = (
            [name for name in allowed_override if name in function_names] or function_names
            if allowed_override
            else function_names
        )
        variables["toolConfig"] = _build_tool_config(request.tool_choice, allowed_pool)
        # 实测（2026-10-30）：batchGraphql 接受 streamFunctionCallArguments 但从不返回
        # partialArgs 分片，工具对象只在生成结束后整块到达；不再请求该字段。
        # Key/Express 通道的参数分片由官方 SDK 支持，不受影响。
    elif use_google_search:
        variables["tools"] = [{"googleSearch": {}}]
        log.info(f"🔎 [Studio 搜索] {model_name} | 已启用 Google Search 工具（是否执行搜索由模型决定）。")
    # With no upstream tools, omitting toolConfig is equivalent to NONE and avoids
    # applying custom functionCallingConfig to the built-in search protocol.
    if _wants_search and not use_google_search:
        if tools_disabled:
            reason = "tool_choice=none 已禁用全部工具"
        elif selected_declarations:
            reason = "batchGraphql 不支持内建搜索与自定义函数混用，本轮优先自定义函数"
        else:
            reason = "当前模型不支持内建搜索"
        log.warn(f"⚠️ [Studio 搜索] {model_name} | 忽略搜索：{reason}。")



def build_request_body(
    project_id: str,
    model_name: str,
    request: OpenAIRequest,
    prefill_active: bool = False,
    force_search: bool = False,
    native_tools: bool = True,
    *, resolved_thinking: dict | None = None, settings: dict | None = None, real_stream: bool | None = None,
) -> dict:
    error = cookie_feature_error(request, structured_output=app_state.get_setting("cookie_structured_output", False))
    if error:
        raise SchemaValidationError(error)
    # 生图分辨率别名（-1k/-2k/-4k/-512）从上游模型路径剥离（目录无此 ID，
    # 原样发送会 404）；幂等——调用方（cookie_proxy 解析处）已剥过也不受
    # 影响。档位由 resolve_image_size 从请求原始模型名解析（2026-11）。
    model_name = mc.strip_image_resolution_suffix(model_name)
    model_path = studio_model_resource(project_id, model_name)
    contents, system_text = _convert_messages_to_contents(
        request.messages, model_name=model_name, native_tools=native_tools,
        destination=publisher_destination(model_path), literal_text=request._completion_target == "responses",
    )

    if settings is None:  # Standalone and image builders use their existing model policy.
        settings = app_state.get_model_settings(cookie_settings_model(request.model, project_id, model_name))
    profile = mc.apply_sampling_policy(mc.get_profile(model_name), settings)
    allowed = profile["allowed_sampling"]

    if profile["is_image"]:
        gen_config = _image_generation_config(model_name, request, settings)
    else:
        gen_config = _text_generation_config(model_name, request, profile, settings, real_stream=real_stream)

    thinking_config = _build_thinking_config(
        model_name, request, prefill_active=prefill_active, settings=settings, resolved=resolved_thinking
    )
    if thinking_config:
        gen_config["thinkingConfig"] = thinking_config

    safety_settings = _generation_safety_settings(profile, model_name)

    variables = {
        "contents": contents,
        "model": model_path,
        "generationConfig": gen_config,
        "safetySettings": safety_settings,
    }

    if system_text and (not profile["is_image"] or settings.get("image_system_instruction", False)):
        variables["systemInstruction"] = {"parts": [{"text": system_text}]}

    if request.stop and "stop_sequences" in allowed:
        # 与 Express 通道（generation_config）同口径：stop=[""]/["a",""] 里的空串
        # 对 Gemini 是非法入参，成员级过滤后非空才下发，避免两通道行为分叉。
        if isinstance(request.stop, str):
            gen_config["stopSequences"] = [request.stop]
        else:
            seqs = [s for s in request.stop if s]
            if seqs:
                gen_config["stopSequences"] = seqs

    # Live batchGraphql verification shows that custom functionDeclarations and
    # googleSearch are each supported, but mixing them in one request is rejected:
    # "Multiple tools are supported only when they are all search tools." Choose a
    # single upstream mode deterministically instead of sending a doomed payload.
    _attach_tools(variables, request, model_name, profile, native_tools, force_search)

    return build_graphql_body(project_id, variables)


# 公共别名（2026-11 P2-7）：cookie_native 不再 import 下划线私有名；
# 引擎内部调用与既有测试 patch seam（原名）不受影响。
cookie_ui_schema = _cookie_ui_schema
native_default_safety_settings = _native_default_safety_settings
