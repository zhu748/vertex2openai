"""两条 OpenAI 上游共用的消息注入、预填充与小猫套壳/假流式准备。"""

from collections.abc import AsyncIterator, Callable
from typing import Any

import config
from anti_truncation import TextTransport, buffered_sse, prepare_meow_wrap_transport, strip_meow_sync_placeholder
from meow_wrapper import should_apply_meow_wrap, used_tool_names, wrap_meow_request
from models import OpenAIRequest, wants_json_output
from prefill import (
    DEFAULT_IMAGE_PREFILL_NUDGE,
    apply_console_injection,
    apply_prefill_compat,
)
from streaming import DONE_FRAME
from tool_history import has_tool_history
from logger import log
from upstreams.express_response import chunk_openai_response_dict_for_sse
from usage import make_usage_chunk, wants_usage


def _prefill_template(user_template: str, is_image: bool) -> str:
    # 生图默认要求输出图片；用户自定义模板始终优先。
    return (user_template or "").strip() or (DEFAULT_IMAGE_PREFILL_NUDGE if is_image else "")


def _prefill_log(mode: str, prefill_text: str) -> str:
    length = len(prefill_text)
    if mode == "keep_turn":
        return (
            f"🩹 [预填充兼容] 预填充（{length} 字）保留为 model 轮次，其后补一句续写推动语；"
            "输出会把它拼回开头。"
        )
    if mode == "minimal":
        return (
            "🩹 [预填充兼容] 仅补占位 user 保证不报错；预填充**不会**拼回输出开头"
            "（预设的思考开标签可能因此缺失，酒馆正则会抓不到）。"
        )
    return (
        f"🩹 [预填充兼容] 预填充（{length} 字）已并入末尾 user 消息作为续写指令，并将拼回输出开头。"
        "若预填充停在半截词/半截标签且模型接不上，可试试「保留模型轮次」。"
    )


def prepare_messages(
    request: OpenAIRequest,
    profile: dict,
    settings: dict,
    *,
    has_tools: bool | None = None,
) -> tuple[OpenAIRequest, str, bool]:
    """先注入控制台消息，再兼容末尾预填充，返回请求、回拼文本与激活状态。

    两条通道均保护历史工具往返；已分类的通道可复用结果，避免重复扫描。
    只有消息变化时才复制请求，调用方持有的原始请求不受影响。
    """
    request = strip_meow_sync_placeholder(request, settings)
    is_image = profile["is_image"]
    service_prefill = "" if wants_json_output(request) else settings.get("inject_prefill", "")
    if has_tools is None:
        has_tools = bool(request.tools or (service_prefill and has_tool_history(request.messages)))
    messages, notes = apply_console_injection(
        request.messages,
        system_text=settings.get("inject_system_instruction", ""),
        # A service-authored prefix would be spliced into the client's JSON document.
        # Do not disable a real assistant continuation or the independent system instruction.
        prefill_text=service_prefill,
        has_tools=has_tools,
        is_image_model=is_image,
        allow_image_prefill=bool(settings.get("inject_prefill_for_image", False)),
    )
    for note in notes:
        log.info(note)
    if messages is not request.messages:
        request = request.model_copy(update={"messages": messages})

    mode = settings.get("prefill_mode", config.DEFAULT_SETTINGS["prefill_mode"])
    if mode == "off":
        return request, "", False

    messages, prefill_text, active = apply_prefill_compat(
        request.messages,
        mode,
        allow_model_last=not profile["requires_user_last_turn"],
        instruction_template=_prefill_template(settings.get("prefill_instruction", ""), is_image),
        cot_guard=bool(settings.get("prefill_cot_guard", True)) and not is_image,
    )
    if messages is not request.messages:
        request = request.model_copy(update={"messages": messages})
        log.info(_prefill_log(mode, prefill_text))
    elif prefill_text:
        log.info(
            f"🩹 [预填充兼容] 该模型支持 model 结尾，预填充原生透传（{len(prefill_text)} 字），模型将直接续写。"
        )
    else:
        log.info("ℹ️ [预填充兼容] 未检测到可续写的 assistant 文本预填充。")
    if active and profile["thinking_kind"] == "level" and settings.get("prefill_suppress_thinking", True):
        log.info("🧠 [预填充兼容] 按预填充策略请求模型的最低合法思考档，并设置 includeThoughts=false。")
    return request, prefill_text, active


def prepare_meow_request(
    request: OpenAIRequest,
    base_model_name: str,
    settings: dict,
    *,
    is_image: bool = False,
    is_search: bool = False,
    native_stream: bool = False,
    preserve_exact_empty_thought: bool = False,
) -> tuple[OpenAIRequest, TextTransport] | None:
    """若请求适用小猫套壳则返回 ``(重写后请求, text_transport)``，否则返回 None。

    只封装 meow_wrap 分支；普通分支的 prepare_messages / prepare_transport 仍由
    调用方模块直接调用，保留各上游模块命名空间上的 patch seam。
    """
    if not should_apply_meow_wrap(
        request,
        settings,
        is_image=is_image,
        is_search=is_search,
    ):
        return None
    # Apply console system instruction injection inside <preset_system_instructions>
    # while explicitly logging that console prefill injection is skipped under meow_wrap.
    inj_system = (settings.get("inject_system_instruction") or "").strip()
    inj_prefill = (settings.get("inject_prefill") or "").strip()
    if inj_system:
        messages, notes = apply_console_injection(
            request.messages,
            system_text=inj_system,
            prefill_text="",
            has_tools=True,
            is_image_model=is_image,
        )
        for note in notes:
            log.info(note)
        if messages is not request.messages:
            request = request.model_copy(update={"messages": messages})
    if inj_prefill:
        log.info("ℹ️ [小猫套壳] 已启用小猫工具协议套壳，跳过控制台预填充注入。")
    request_obj, meow_schema = wrap_meow_request(request, base_model_name, settings)
    context_tool_name = getattr(request_obj, "_meow_context_tool_name", "")
    meow_aliases = getattr(request_obj, "_meow_wire_aliases", None)
    client_tool_names = frozenset(
        name
        for name in used_tool_names(request)
        if name and name != context_tool_name and name != "soliumbra_reply"
    )
    text_transport = prepare_meow_wrap_transport(
        request_obj,
        base_model_name,
        meow_schema,
        native_stream=native_stream,
        preserve_exact_empty_thought=preserve_exact_empty_thought,
        client_tool_names=client_tool_names,
        context_tool_name=context_tool_name,
        meow_aliases=meow_aliases,
        settings=settings,
    )
    return request_obj, text_transport


async def buffered_delivery(
    payload: dict,
    request_obj: OpenAIRequest,
    *,
    chunk_sse: Callable[..., AsyncIterator[str]] | None = None,
    on_done: Callable[[], Any] | None = None,
) -> AsyncIterator[str]:
    """把整取完成的 OpenAI payload 渲染为假流式 SSE 帧。

    命中 ``_select_buffered_order`` 的有限工具轮走 buffered_sse 单 delta 顺序，
    其余走逐块分帧；遇到非 JSON 数据帧且 strip 后等于 ``[DONE]`` 的控制帧时，
    先补 usage 尾块并触发 ``on_done`` 回调，再把原控制帧原样下发。
    ``chunk_sse`` 由调用方注入（传入调用方模块级符号以保留 patch seam）。
    """
    select_order = request_obj._select_buffered_order
    frames: AsyncIterator[str]
    if select_order is not None and select_order(payload):
        frames = buffered_sse(payload).body_iterator
    else:
        render = chunk_sse or chunk_openai_response_dict_for_sse
        frames = render(openai_response_dict=payload)
    include_usage = wants_usage(request_obj)
    async for frame in frames:
        if (not (type(frame) is str and frame.startswith("data: {"))
                and frame.strip() == DONE_FRAME.strip()):
            if include_usage:
                yield make_usage_chunk(
                    payload["id"],
                    request_obj.model,
                    payload.get("usage", {}),
                    created=payload["created"],
                )
            if on_done is not None:
                on_done()
        yield frame
