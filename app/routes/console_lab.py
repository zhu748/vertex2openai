"""Authenticated console probes using the regular chat generation pipeline."""

import json
from time import monotonic

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from admission import ManagedStreamingResponse
from model_catalog import listed_suffixes
from model_capabilities import (get_profile, resolve_aspect_ratio, resolve_image_size, resolve_thinking,
                                split_model_alias, translated_model_and_search)
from channel_capabilities import cookie_model_scope, cookie_scope_matches
from channel_dispatch import call_upstream
from console_auth import require_auth
from console_history import history
from credential_config import credential_target
from generation_policy import generation_settings_scope
from channel_capabilities import cookie_settings_model
from meow_wrapper import should_apply_meow_wrap, wrap_meow_request
from prefill import apply_console_injection, apply_prefill_compat
from models import OpenAIMessage, OpenAIRequest
from request_connection import ClientConnection
from request_tracking import configure as track_configure
from request_tracking import current_trace, redact
from runtime_state import app_state
from proxy_pool import available as proxy_available
from stream_cleanup import await_owned_close
from streaming import HEARTBEAT_FRAME, SSE_NO_BUFFER_HEADERS, close_stream_response, is_event_stream, sse_frames
from upstream_errors import extract_upstream_error

router = APIRouter()
NO_STORE = {"Cache-Control": "no-store"}
_HEARTBEAT_BYTES = HEARTBEAT_FRAME.encode("ascii")


class LabBody(BaseModel):
    model: str = Field(min_length=1, max_length=512)
    stream: bool = True
    prompt: str = Field("", max_length=131072)
    system: str = Field("", max_length=131072)
    prefill: str = Field("", max_length=131072)
    target: str = Field("auto", max_length=256)


def _targets():
    for index, record in enumerate(app_state.get_express_keys(), 1):
        suffix = "" if record.get("enabled", True) else " · 已停用"
        yield credential_target("express", record), f"Express Key #{index}{suffix}", "express", record
    for index, record in enumerate(app_state.get_cookie_accounts(), 1):
        if record["cookie"] and record["project_id"]:
            suffix = "" if record["enabled"] else " · 已停用"
            yield credential_target("cookie", record), f"Cookie 账号 #{index}{suffix}", "cookie", record


@router.get("/api/lab/targets")
def lab_targets(_auth: bool = Depends(require_auth)):
    targets = list(_targets())
    store = history.store
    usage = store.credential_stats([target[0] for target in targets]) if store and store.available else None
    return JSONResponse({"items": [
        {"id": id_, "label": label, "project_id": record.get("project_id", ""),
         **(usage.get(id_, {"calls": 0, "ok": 0, "err": 0}) if usage is not None else {"calls": None})}
        for id_, label, _, record in targets
    ]}, headers=NO_STORE)


def _prepare(body):
    target = next((item for item in _targets() if item[0] == body.target), None) if body.target != "auto" else None
    if body.target != "auto" and target is None:
        raise HTTPException(400, "该凭证已不存在，请重新选择。")
    credential = (target[2], target[3]) if target else None
    if credential and not proxy_available(app_state, credential[1]):
        raise HTTPException(409, "该凭证的固定代理已停用或等待分配。")
    mode = app_state.get_channel_mode()
    channel = credential[0] if credential else {"api_key": "express", "web_proxy": "cookie", "mixed": "mixed"}[mode]
    project = credential[1].get("project_id") if credential else None
    if channel == "cookie" and credential:
        scope = cookie_model_scope(body.model)
        if scope is not None and not cookie_scope_matches(scope, project):
            raise HTTPException(400, "所选 Cookie 的项目与模型资源路径不一致。")
    plain_model, suffix_mode = split_model_alias(body.model)
    model, search = translated_model_and_search(plain_model)
    settings_key = cookie_settings_model(body.model, project, model) if channel == "cookie" and project else model
    settings = app_state.get_model_settings(settings_key)
    profile = get_profile(model)
    image = bool(profile.get("is_image"))
    prompt = body.prompt.strip() or ("Draw a blue cloud on white." if image else "请简短回复：连通测试正常。")
    messages = [OpenAIMessage(role="system", content=body.system)] if body.system.strip() else []
    messages.append(OpenAIMessage(role="user", content=prompt))
    if body.prefill.strip():
        messages.append(OpenAIMessage(role="assistant", content=body.prefill))
    request = OpenAIRequest(model=body.model, stream=body.stream, messages=messages,
                            stream_options={"include_usage": True} if body.stream else None)
    label = target[1] if target else "跟随当前全局路由"
    meow_active = should_apply_meow_wrap(request, settings, is_image=image, is_search=search)
    preview_messages = list(messages)
    thinking_request = request
    if meow_active:
        inj_system = (settings.get("inject_system_instruction") or "").strip()
        if inj_system:
            preview_messages, _ = apply_console_injection(
                preview_messages, system_text=inj_system, prefill_text="", has_tools=True, is_image_model=image
            )
        wrapped_preview, _ = wrap_meow_request(request.model_copy(update={"messages": preview_messages}), model, settings)
        preview_messages = list(wrapped_preview.messages)
        thinking_request = wrapped_preview
        prefill_active = False
    else:
        inj_messages, _ = apply_console_injection(
            preview_messages,
            system_text=settings.get("inject_system_instruction", ""),
            prefill_text="" if image and not settings.get("inject_prefill_for_image", False) else settings.get("inject_prefill", ""),
            has_tools=bool(request.tools),
            is_image_model=image,
            allow_image_prefill=bool(settings.get("inject_prefill_for_image", False)),
        )
        preview_messages, _, prefill_active = apply_prefill_compat(
            inj_messages,
            settings.get("prefill_mode", "smart"),
            allow_model_last=not profile["requires_user_last_turn"],
        )
    transport = (suffix_mode if f"-antitruncation-{suffix_mode}" in listed_suffixes(model, settings)
                 and not search and not meow_active else None)
    transport_error = (
        "该模型的抗截断后缀未开启"
        if suffix_mode is not None and not meow_active and not search
        and f"-antitruncation-{suffix_mode}" not in listed_suffixes(model, settings)
        else None
    )
    payload = {
        "model": body.model, "channel": channel, "project_id": project, "stream": body.stream,
        "message_roles": [message.role for message in preview_messages],
        "thinking": resolve_thinking(model, thinking_request, settings, prefill_active),
        "search": search and profile["supports_search"],
        "anti_truncation": {
            "configured": settings.get("anti_truncation_mode"),
            "selected": transport,
            **({"error": transport_error} if transport_error else {}),
        },
        "meow_wrap": meow_active,
        "prefill_mode": settings.get("prefill_mode"), "prefill_active": prefill_active,
        "max_output_tokens": settings.get("default_max_tokens"),
        "first_reply_timeout_seconds": settings.get("first_reply_timeout_seconds"),
        "location": settings.get("express_location") if channel != "cookie" else None,
    }
    image_config = {"image_size": resolve_image_size(body.model, request, settings),
                    "aspect_ratio": resolve_aspect_ratio(body.model, request, settings)} if image else {}
    if image:
        payload["image_config"] = image_config
    mode_label = (
        "小猫套壳 (SoliUmbra)"
        if meow_active
        else (transport or ("Google Search" if payload["search"] else (f"未开启({suffix_mode})" if transport_error else "默认")))
    )
    cards = [{"k": key, "v": value} for key, value in (
        ("测试目标", label), ("模型", body.model), ("通道", channel),
        ("响应模式", "流式" if body.stream else "非流式"), ("消息数", str(len(preview_messages))),
        ("思考档位", payload["thinking"].get("level") or "由上游决定"),
        ("抗截断与搜索", mode_label),
    )]
    meta = {"channel": channel, "target_label": label, "targeted_single_shot": bool(target),
            "is_image": image, "image_config": image_config if image else {},
            "prefill_active": prefill_active, "sandbox_active": bool(transport),
            "meow_wrap": meow_active}
    return request, credential, {"cards": cards, "payload": payload}, meta


@router.post("/api/lab/inspect")
async def lab_inspect(body: LabBody, _auth: bool = Depends(require_auth)):
    _, _, inspection, _ = _prepare(body)
    return JSONResponse(inspection, headers=NO_STORE)


def _event(type_, **data):
    return "data: " + json.dumps({"type": type_, **data}, ensure_ascii=True) + "\n\n"


def _error_event(code, message, meta):
    title, hint = {
        400: ("请求参数不兼容", "查看配置预览，核对模型、预填充与生图设置。"),
        401: ("上游凭证无效或未配置", "检查选定账号的凭证并重新测试。"),
        403: ("上游权限不足", "核对项目归属、计费状态及模型访问权限。"),
        404: ("模型或端点不可用", "检查模型 ID、目标项目和区域。"),
        429: ("上游限流", "稍后重试，或在实验台选择另一个已保存账号。"),
        504: ("等待上游超时", "检查代理连通性和当前模型的超时设置。"),
    }.get(code, ("上游返回异常", "可从请求详情查看已记录的阶段和错误。"))
    return _event("error", code=code, message=redact(message), meta=meta,
                  diagnosis={"code": code, "title": title, "hint": hint})


async def _payloads(response, *, forward_heartbeats):
    if not isinstance(response, StreamingResponse):
        payload = getattr(response, "content", None)
        yield payload if isinstance(payload, dict) else json.loads(response.body)
        return
    async def bytes_chunks():
        async for part in response.body_iterator:
            yield part.encode("utf-8") if isinstance(part, str) else part

    async for frame in sse_frames(bytes_chunks()):
        # Replace the prior joined data even on comments, before a heartbeat write or next upstream read can block.
        data = b"\n".join(line[5:].lstrip(b" ") for line in frame.splitlines() if line.startswith(b"data:"))
        if data and data != b"[DONE]":
            yield json.loads(data)
        elif (forward_heartbeats and frame == _HEARTBEAT_BYTES
              and is_event_stream(response.headers.get("content-type", ""))):
            yield _HEARTBEAT_BYTES


def _usage(usage):
    completion = usage.get("completion_tokens", 0)
    thoughts = (usage.get("completion_tokens_details") or {}).get("reasoning_tokens", 0)
    return {"prompt_tokens": usage.get("prompt_tokens", 0),
            "cached_tokens": (usage.get("prompt_tokens_details") or {}).get("cached_tokens", 0),
            "thoughts_tokens": thoughts, "output_tokens": max(0, completion - thoughts),
            "estimated": bool(usage.get("estimated")), "available": bool(usage)}


@router.post("/api/lab/run")
async def lab_run(body: LabBody, request: Request, _auth: bool = Depends(require_auth)):
    req_obj, credential, inspection, meta = _prepare(body)
    track_configure(model=req_obj.model, protocol="openai", stream=body.stream, channel=meta["channel"])

    async def events():
        started = monotonic()
        first = first_text = last_text = None
        response = None
        payloads = None
        usage, finish = {}, None
        yield _event("inspect", inspect=inspection)
        try:
            with generation_settings_scope(single_attempt=credential is not None) as policy:
                response = await call_upstream(req_obj, request, credential=credential)
            payloads = _payloads(response, forward_heartbeats=body.stream)
            while True:
                with generation_settings_scope(snapshot=policy):
                    payload = await anext(payloads, None)
                if payload is None:
                    break
                if payload is _HEARTBEAT_BYTES:
                    yield payload
                    continue
                if trace := current_trace.get():
                    meta["channel"] = trace.data["channel"] or meta["channel"]
                    meta["upstream_model"] = trace.data.get("upstream_model")
                    meta["project_id"] = trace.data.get("project_id")
                if error := payload.get("error"):
                    code = error.get("code") if isinstance(error, dict) else None
                    message = error.get("message") if isinstance(error, dict) else str(error)
                    if type(code) is not int:
                        code = response.status_code if response.status_code >= 400 else 502
                    if trace := current_trace.get():
                        trace.note_error(message, code)
                    yield _error_event(code, message, meta)
                    return
                usage = payload.get("usage") or usage
                for choice in payload.get("choices") or ():
                    finish = choice.get("finish_reason") or finish
                    part = choice.get("delta") or choice.get("message") or {}
                    if thought := part.get("reasoning_content"):
                        first = first or monotonic()
                        yield _event("thought", delta=thought)
                    if content := part.get("content"):
                        last_text = monotonic()
                        first = first or last_text
                        first_text = first_text or last_text
                        yield _event("content", delta=content)
            if finish is None:
                message = "上游响应缺少结束状态。"
                if trace := current_trace.get():
                    trace.note_error(message, 502)
                yield _error_event(502, message, meta)
                return
            total = monotonic() - started
            seconds = (last_text - first_text) if first_text is not None else 0
            counts = _usage(usage)
            yield _event("done", finish_reason=finish, meta=meta, usage=counts, timing={
                "conn": (first - started) if first is not None else total,
                "think": (first_text - first) if first_text is not None else 0,
                "gen": seconds, "total": total,
                "tps": counts["output_tokens"] / seconds if seconds > 0 and not counts["estimated"] else None,
            })
        except Exception as error:
            code, message = extract_upstream_error(error)
            if trace := current_trace.get():
                trace.note_error(message, code)
            yield _error_event(code, message, meta)
        finally:
            try:
                if payloads is not None:
                    await payloads.aclose()
            finally:
                if isinstance(response, StreamingResponse):
                    await await_owned_close(close_stream_response(response))

    response = ManagedStreamingResponse(events(), media_type="text/event-stream",
                                        headers={**SSE_NO_BUFFER_HEADERS, **NO_STORE})
    response.client_connection = ClientConnection.for_request(request)
    return response
