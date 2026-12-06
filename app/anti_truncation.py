"""Opt-in synthetic text transport for the SDK and Studio channels.

Design references: ken050210/vertex-streaming-anti-truncation and
Xeltra233/Antigravity-gateway (see README for attribution). No tool is executed.
Decode native argument objects directly rather than reparsing OpenAI JSON/SSE.
"""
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


# 后缀表与别名拆分自 2026-11 P3-2 起住在 model_capabilities（能力档案层，
# 见其注释）；此处 re-export 保持 `from anti_truncation import SUFFIX_MODES /
# split_model_alias` 的历史路径与 patch seam。
from model_capabilities import SUFFIX_MODES, split_model_alias, supports_transport  # noqa: F401
from model_catalog import listed_suffixes
from model_resource import model_id_for_policy
# Preserve existing imports while new directory consumers use the owning module.
from model_catalog import catalog_variant_ids, search_variant_available  # noqa: F401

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

    def decoder(self, *, allow_empty_incomplete=False):
        return TextDecoder(self.tool_name, self.client_tool_names, allow_empty_incomplete=allow_empty_incomplete,
                           preserve_exact_empty_thought=self.preserve_exact_empty_thought)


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
    reason = None
    extra = request.model_extra or {}
    selector = request.tool_choice
    if isinstance(selector, str):
        selector = selector.lower()
    if not supports_transport(base_model):
        reason = "该模型不支持文本函数传输"
    elif search:
        reason = "搜索与合成函数传输不能可靠混用"
    elif selector not in (None, "auto"):
        reason = "本轮明确指定了 tool_choice，保留客户端工具选择"
    elif request.response_format and request.response_format.get("type") not in (None, "text"):
        reason = "本轮使用结构化输出"
    elif (request.n not in (None, 1) or extra.get("best_of") not in (None, 1)):
        # best_of 用 not in (None, 1)：JSON "best_of": null 会以 None 落进
        # model_extra，旧写法 extra.get("best_of", 1) != 1 把它误判成多候选。
        reason = "本轮请求多个候选"
    elif extra.get("functions") or extra.get("function_call") or any(
            m.role == "function" or (m.model_extra or {}).get("function_call") for m in request.messages):
        reason = "本轮使用旧版 functions 协议"
    elif any(t.get("type", "function") != "function" for t in (request.tools or [])):
        reason = "本轮包含内建搜索或非函数工具"
    if reason:
        print(f"ℹ️ [抗截断] 本轮跳过：{reason}。")
        return request, None

    names = {(t.get("function") or {}).get("name") for t in (request.tools or [])}
    for _ in range(8):
        name = "v2o_emit_" + secrets.token_hex(12)
        if name not in names:
            break
    else:
        raise AntiTruncationError("抗截断：无法生成不冲突的临时函数名。")
    tool = {"type": "function", "function": {
        "name": name,
        "description": "Deliver the complete user-visible reply as text. No external action is performed.",
        "parameters": {"type": "object", "properties": {"content": {"type": "string"}},
                       "required": ["content"]},
    }}
    control = (f"Reply transport: put all user-visible answer text in the content string of exactly one "
               f"{name} call. Preserve the requested language, formatting, markup and sections. "
               "This function only delivers text and performs no external action. "
               "Use genuine tools normally when needed; never put their calls inside the content string.")
    if prefill:
        control += (" Continue the existing reply from its exact end. Deliver only new text to append; "
                    "do not repeat or restart the existing prefix. Complete unfinished markup normally.")
    messages = [*request.messages, OpenAIMessage(role="user", content=control)]
    choice = "required" if request.tools else {"type": "function", "function": {"name": name}}
    # Native argument streaming is used only for our one private function. The
    # existing real-tool stream indexer must never see partial genuine tool calls.
    history = any(m.tool_calls or m.role == "tool" for m in request.messages)
    incremental = bool(native_stream and request.stream and mode == "stream"
                       and not request.tools and not history and supports_argument_stream(base_model))
    transport = TextTransport(name, mode, incremental, frozenset(names),
                              preserve_exact_empty_thought=preserve_exact_empty_thought)
    print(f"🛡️ [抗截断] {base_model} | {mode} | "
          f"{'真流式支持原生增量参数' if incremental else '完整函数参数还原'}。")
    return request.model_copy(update={"messages": messages,
                                      "tools": [*(request.tools or []), tool],
                                      "tool_choice": choice}), transport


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


def _content_argument_path(path: str) -> bool:
    if path == "$.content":
        return True
    try:
        return partial_argument_path(path) == ("content",)
    except ValueError:
        return False


class TextDecoder:
    """One attempt, one synthetic call; bounded state for native partialArgs.

    Direct text is held until the outcome is known, avoiding duplicate preambles
    when a synthetic call follows. Genuine tool calls and thoughts pass through.
    No upstream signatures from a synthetic call are attached to rewritten text.
    """
    def __init__(self, tool_name: str, client_tool_names=None, *, allow_empty_incomplete=False,
                 preserve_exact_empty_thought: bool = False):
        self.response_owner = ResponsesTextCallOwner(tool_name) if allow_empty_incomplete else None
        self.preserve_exact_empty_thought = preserve_exact_empty_thought
        self.tool_name = tool_name
        self.client_tool_names = client_tool_names
        self.seen = False
        self.closed = False
        self.string_closed = False
        self.pending_high = ""
        self.finish_reason = None
        self.real_tool = False
        self.last_call_owned = False
        self.visible = False
        self.visible_reasoning = False
        self.pending_text = []
        self.pending_size = 0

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

    def call(self, name, args, partial=None, will_continue=None) -> str | None:
        if name != self.tool_name and not (not name and self.seen and not self.closed):
            if not name or partial is not None or will_continue:
                raise AntiTruncationError("抗截断：收到无法关联的增量函数调用。")
            if self.client_tool_names is not None and name not in self.client_tool_names:
                raise AntiTruncationError("抗截断：上游返回了未声明的函数调用。")
            self.real_tool = True
            self.last_call_owned = False
            return None
        if self.closed:
            raise AntiTruncationError("抗截断：上游重复调用了正文传输函数。")
        self.seen = True
        self.last_call_owned = True
        self.pending_text.clear()
        self.pending_size = 0
        out = []
        if args is not None and (args or (partial is None and will_continue is not True)):
            if self.string_closed or not isinstance(args, dict) or not isinstance(args.get("content"), str):
                raise AntiTruncationError("抗截断：正文函数的 content 必须是字符串。")
            out.append(self._unicode(args["content"]))
            self.string_closed = True
        for item in partial or []:
            path = getattr(item, "json_path", None)
            value = getattr(item, "string_value", None)
            if self.string_closed or not _content_argument_path(path) or not isinstance(value, str):
                raise AntiTruncationError("抗截断：上游增量函数参数的路径或类型不正确。")
            out.append(self._unicode(value))
            if getattr(item, "will_continue", None) is not True:
                self.string_closed = True
        if will_continue is not True:
            if not self.string_closed or self.pending_high:
                raise AntiTruncationError("抗截断：正文函数参数未完整结束。")
            self.closed = True
        text = "".join(out)
        self.visible |= bool(text)
        return text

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

    # Used only while checking ordinary Express SDK Parts. Cookie has its own
    # event parser; buffered Responses validates the unmodified source first.
    _sdk_private_id: str | bytes | None = None

    def _check_sdk_fragment(self, call: types.FunctionCall, role: str | None) -> None:
        active = self.seen  # Called only before the private call is closed.
        owned = call.name == self.tool_name or (active and not call.name)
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
        if owned and any(arg.bool_value is not None or arg.number_value is not None
                         or "null_value" in arg.model_fields_set for arg in call.partial_args or ()):
            # An explicit ProtoJSON nullValue is active, even when its value
            # is null. Ordinary null number/bool fields are unset.
            raise AntiTruncationError("抗截断：正文增量参数必须具有唯一的字符串值。")

    def restore_sdk(self, response):
        candidates = []
        for candidate in response.candidates or []:
            out = []
            parts = getattr(candidate.content, "parts", None) or []
            # Only Responses supplies a complete buffered candidate here. If it
            # contains no private call, its original Parts are the fallback. Do
            # not move direct text (or its signature) past a real tool/thought.
            ordered_fallback = self.response_owner is not None and not any(
                getattr(getattr(part, "function_call", None), "name", None) == self.tool_name for part in parts)
            for part in parts:
                if self.finish_reason:
                    raise AntiTruncationError("抗截断：结束标记之后仍有输出。")
                call = sdk_function_call(part, active=self.seen and not self.closed)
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
                    text = self.call(call.name, call.args, partial, continuing)
                    if text is None:
                        out.append(part)
                    elif text:
                        out.append(types.Part(text=text))
                elif part.text and not part.thought:
                    if not self.seen:
                        self.pending_size += len(part.text)
                        if self.pending_size > 8 * 1024 * 1024:
                            raise AntiTruncationError("抗截断：未按正文函数输出的文本超出缓冲上限。")
                        if ordered_fallback:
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
            # The SDK can explicitly carry the enum default on an interim
            # chunk. Keep waiting for a real terminal (also checked at EOF).
            if (reason := candidate.finish_reason) and reason is not types.FinishReason.FINISH_REASON_UNSPECIFIED:
                pending = self.finish(reason)
                out.extend(pending)
                self.visible |= any(p.text for p in pending)
                self.validate_end()
            content = types.Content(role="model", parts=out)
            candidates.append(candidate.model_copy(update={"content": content}))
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

    def cookie_event(self, status, data):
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
            return self._cookie_call_output(call.name, call.args, call.partial_args, call.will_continue)
        if status == "function_call":
            if self.response_owner:
                self.response_owner.owns(data.get("name"), data.get("id"), False, False)
            events = self._cookie_call_output(data.get("name"), data.get("args"))
            return [(status, data)] if events is None else events
        if status == "text":
            if not self.seen:
                self.pending_size += len(data)
                if self.pending_size > 8 * 1024 * 1024:
                    raise AntiTruncationError("抗截断：未按正文函数输出的文本超出缓冲上限。")
                if self.response_owner:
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
            if self.response_owner and not self.seen and self.pending_size:
                self.visible = True
            self.visible |= any(kind == "text" and value for kind, value in pending)
            self.validate_end()
            return pending + [(status, data)]
        return [(status, data)]

    async def cookie_stream(self, events):
        try:
            async for status, data in events:
                for event in self.cookie_event(status, data):
                    yield event
            self.validate_end()
        except AntiTruncationError as exc:
            yield "transport_error", str(exc)
        finally:
            close = getattr(events, "aclose", None)
            if close is not None:
                await close()

    def cookie_events(self, events):
        for status, data in events:
            yield from self.cookie_event(status, data)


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
