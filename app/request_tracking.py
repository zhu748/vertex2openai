"""Bounded, process-local request diagnostics, separate from aggregate statistics.

Context follows async tasks and to_thread preparation. A frontend connection and
its upstream generation have separate lifetimes: disconnecting a buffered reader
must not make a still-running generation disappear from the console.
"""
from collections import OrderedDict, deque
from contextvars import ContextVar
import json
import math
import re
import secrets
import threading
import time


current_trace = ContextVar("request_trace", default=None)
_attempt_started = ContextVar("attempt_started", default=None)
MAX_INSPECTION_BYTES = 2 * 1024 * 1024

from response_validation import KNOWN_PROMPT_BLOCK_REASONS, native_function_call_has_reply, native_other_part_has_reply
from streaming import sse_separator
from usage import NATIVE_USAGE_COUNTERS, merge_usage_metadata

# redact 在每条日志/每个 SSE 块上都会执行，必须用预编译 pattern。
_RE_URL_CREDS = re.compile(r"(?i)(?<![a-z0-9+.-])([a-z][a-z0-9+.-]{0,31})://[^/\s@]+@")
_RE_QUERY_KEY = re.compile(r"(?i)([?&](?:key|api_key|apikey|token|access_token)=)[^&\s'\"]+")
_RE_BEARER = re.compile(r"(?i)\b((?:bearer|sapisidhash|sapisid[13]phash)[ \t]+)[^\s'\",;]+")
_RE_GOOGLE_KEY = re.compile(r"AIza[\w\-]{20,}")
_RE_ACCESS_TOKEN = re.compile(r"\b(?:ya29\.[\w.-]{12,}|AQ\.[\w.-]{10,}|sk-[\w-]{16,})")
_RE_AUTH_COOKIE = re.compile(
    r"(?i)(\b(?:__Secure-[13]P(?:APISID|SID|SIDCC|PSID|SIDTS)|SAPISID|HSID|SSID|APISID|SID|SIDCC)=)[^;\s'\"<>]+")
# 孤立代理字符清洗正则（公开导出）：tool_stream / anti_truncation 的文本
# 净化共用同一份定义（2026-11 审查收敛：此前三处平行定义）。
SURROGATE_RE = re.compile(r"[\ud800-\udfff]")
_RE_SURROGATES = SURROGATE_RE


def numeric_usage(usage):
    return {redact(k)[:100]: v for k, v in usage.items() if isinstance(v, int) or isinstance(v, float) and math.isfinite(v)}


def redact(text):
    text = str(text)
    if not text.isascii():
        text = _RE_SURROGATES.sub("\ufffd", text)
    text = _RE_URL_CREDS.sub(r"\1://***@", text)
    text = _RE_QUERY_KEY.sub(r"\1***", text)
    text = _RE_BEARER.sub(r"\1***", text)
    text = _RE_AUTH_COOKIE.sub(r"\1***", text)
    text = _RE_ACCESS_TOKEN.sub("***", text)
    text = _RE_GOOGLE_KEY.sub("***API_KEY***", text)
    return text


def _anthropic_sent_counts(payload: dict) -> tuple[int, int, bool]:
    """Count visible Messages blocks, not the envelope, signature, or ping."""
    event = payload.get("type")
    if event == "message" and payload.get("role") == "assistant":
        blocks = payload.get("content")
        if not isinstance(blocks, list):
            return 0, 0, False
    elif event == "content_block_start":
        blocks = (payload.get("content_block"),)
    elif event == "content_block_delta":
        blocks = (payload.get("delta"),)
    else:
        return 0, 0, False
    content = reasoning = 0
    tool = False
    for block in blocks:
        if not isinstance(block, dict):
            continue
        kind = block.get("type")
        if kind in ("text", "text_delta"):
            text = block.get("text")
            if isinstance(text, str):
                content += len(text)
        elif kind in ("thinking", "thinking_delta"):
            thinking = block.get("thinking")
            if isinstance(thinking, str):
                reasoning += len(thinking)
        elif kind in ("tool_use", "server_tool_use", "input_json_delta"):
            value = block.get("partial_json" if kind == "input_json_delta" else "name")
            tool |= isinstance(value, str) and bool(value) and not value.isspace()
    return content, reasoning, tool


def _responses_call_present(item):
    return (isinstance(item, dict) and item.get("type") == "function_call"
            and isinstance((name := item.get("name")), str) and bool(name) and not name.isspace())


def _responses_part_chars(parts, kinds):
    if not isinstance(parts, list):
        return 0
    chars = 0
    for part in parts:
        if not isinstance(part, dict):
            continue
        kind = part.get("type")
        if kind in kinds and isinstance((text := part.get("refusal" if kind == "refusal" else "text")), str):
            chars += len(text)
    return chars


def _responses_sent_counts(payload: dict) -> tuple[int, int, bool]:
    """Count public JSON items or incremental SSE, never repeated end snapshots."""
    event = payload.get("type")
    delta = payload.get("delta")
    if event in ("response.output_text.delta", "response.refusal.delta"):
        return len(delta) if isinstance(delta, str) else 0, 0, False
    if event in ("response.reasoning_text.delta", "response.reasoning_summary_text.delta"):
        return 0, len(delta) if isinstance(delta, str) else 0, False
    if event == "response.output_item.added":
        return 0, 0, _responses_call_present(payload.get("item"))
    if event == "response.function_call_arguments.delta":
        return 0, 0, isinstance(delta, str) and bool(delta) and not delta.isspace()
    if event is not None or payload.get("object") != "response":
        return 0, 0, False

    content = reasoning = 0
    tool = False
    output = payload.get("output")
    for item in output if isinstance(output, list) else ():
        if not isinstance(item, dict):
            continue
        kind = item.get("type")
        if kind == "message" and item.get("role") == "assistant":
            content += _responses_part_chars(item.get("content"), ("output_text", "refusal"))
        elif kind == "reasoning":
            reasoning += _responses_part_chars(item.get("content"), ("reasoning_text",))
            reasoning += _responses_part_chars(item.get("summary"), ("summary_text",))
        elif kind == "function_call":
            tool |= _responses_call_present(item)
    return content, reasoning, tool


class RequestTrace:
    def __init__(self, path, on_completed=None):
        self.id = "trace-" + secrets.token_hex(8)
        self._lock = threading.RLock()
        self.started = time.monotonic()
        self.ended = None
        self.data = {
            "id": self.id, "path": path, "model": "", "protocol": "", "channel": "",
            "stream": False, "mode": "", "phase": "received", "outcome": None,
            "created_at": time.time(), "finished_at": None,
            "http_active": True, "generation_active": False, "connection": "open",
            "http_status": None, "generation_id": None, "parent_id": None, "detached": False,
            "disconnected_at": None,
            "attempts": 0, "retries": 0, "retry_at": None, "last_error": None,
            "generated_frames": 0, "sent_frames": 0, "generated_bytes": 0, "sent_bytes": 0,
            "content_chars": 0, "reasoning_chars": 0, "tool_deltas": 0,
            "sent_content_chars": 0, "sent_reasoning_chars": 0,
            "usage": {}, "finish_reasons": [], "inspection_skipped_bytes": 0,
        }
        self._on_completed = on_completed
        self._native_usage = False
        self._retry_expedited = False
        self._selected_credential = ""
        self.timings = {}
        self._upstream_fragments = None
        self.events = deque(maxlen=160)
        self.logs = deque(maxlen=200)
        self.retained_bytes = 0
        self._failed_bodies = None
        self.event("received", "请求已接收，等待鉴权与参数校验。")

    def event(self, kind, message, *, phase=None):
        with self._lock:
            if phase:
                self.data["phase"] = phase
            item = {"kind": kind, "at": time.time(), "elapsed_ms": round((time.monotonic() - self.started) * 1000),
                    "message": redact(str(message)[:2000])[:1200]}
            self._append(self.events, item)
        print(f"🧭 [请求跟踪] [{self.id}] {item['message']}")

    def configure(self, **values):
        with self._lock:
            if "credential_target" in values:
                self._selected_credential = values["credential_target"]
            for key in ("model", "protocol", "channel", "stream", "mode", "generation_id", "parent_id", "detached",
                        "thinking_level", "include_thoughts", "max_output_tokens", "upstream_model", "project_id",
                        "thinking_source"):
                if key in values:
                    value = values[key]
                    self.data[key] = redact(value[:500]) if isinstance(value, str) else value

    def _append(self, target, item):
        def size(entry):
            # ASCII 快速路径（CPython 位标志 O(1)）：日志绝大多数为 ASCII +
            # emoji 之外的中文也只需精确路径一次；免去每条消息两遍全量
            # UTF-8 编码只为测长的临时 bytes 分配。
            message = entry["message"]
            return (len(message) + 128) if message.isascii() else len(message.encode("utf-8")) + 128
        if len(target) == target.maxlen:
            self.retained_bytes -= size(target[0])
        target.append(item)
        self.retained_bytes += size(item)

    def log(self, message):
        with self._lock:
            self._append(self.logs, {"at": time.time(), "message": redact(str(message)[:3000])[:2000]})

    def milestone(self, key, message, *, phase=None):
        with self._lock:
            if key in self.timings:
                return
            self.timings[key] = {"at": time.time(), "elapsed_ms": round((time.monotonic() - self.started) * 1000)}
        self.event(key, message, phase=phase)

    def start_generation(self):
        with self._lock:
            self.ended = None
            self.data["finished_at"] = None
            self.data["generation_active"] = True
        self.milestone("generation_start", "已取得上游并发名额，正在准备消息与连接。", phase="preparing")

    def attempt(self):
        with self._lock:
            # Sparse native counters belong to one attempt, not a retry or fallback.
            if self._native_usage:
                self.data["usage"] = {}
                self._native_usage = False
            self.data["attempts"] += 1
            self.data["credential_target"] = self._selected_credential
            attempt = self.data["attempts"]
            self.data["retry_at"] = None
            self.data["can_expedite_retry"] = False
            self._retry_expedited = False
        self.event("attempt", f"第 {attempt} 次上游调用已发起，等待响应。", phase="waiting_upstream")

    def retry(self, delay, error, *, expedite_allowed=False):
        with self._lock:
            self.data["retry_at"] = time.time() + delay
            self.data["can_expedite_retry"] = expedite_allowed and delay > 0
            self._retry_expedited = False
            self.data["last_error"] = redact(str(error)[:2000])[:1200]
            self.data["first_reply_deadline"] = None
        self.event("retry_wait", f"上游失败，{delay:.1f} 秒后重试：{redact(str(error)[:600])[:400]}", phase="retry_wait")

    def expedite_retry(self) -> bool:
        with self._lock:
            if (not self.data["generation_active"] or self.data["phase"] != "retry_wait"
                    or not self.data.get("can_expedite_retry") or self.data["retry_at"] <= time.time()):
                return False
            self.data["can_expedite_retry"] = False
            self.data["retry_at"] = time.time()
            self._retry_expedited = True
        self.event("console_retry", "管理员提前结束了本地退避等待。")
        return True

    @property
    def retry_expedited(self) -> bool:
        return self._retry_expedited

    def add_retry(self):
        with self._lock:
            self.data["retries"] += 1

    def upstream_chunk(self, *, kinds=(), tool_names=(), finish_reasons=()):
        with self._lock:
            elapsed_ms = round((time.monotonic() - self.started) * 1000)
            self.timings["last_upstream"] = {"at": time.time(), "elapsed_ms": elapsed_ms}
            if kinds:
                if self._upstream_fragments is None:
                    self._upstream_fragments = {
                        "total": 0, "first": kinds, "last": kinds, "counts": {},
                        "tool_names": [], "finish_reasons": [],
                    }
                fragments = self._upstream_fragments
                fragments["total"] += 1
                fragments["last"] = kinds
                for kind in kinds:
                    fragments["counts"][kind] = fragments["counts"].get(kind, 0) + 1
                    if kind == "tool_arguments":
                        fragments["last_tool_arguments_ms"] = elapsed_ms
                for name in tool_names:
                    if len(fragments["tool_names"]) >= 8:
                        break
                    name = redact(name[:128])
                    if name not in fragments["tool_names"]:
                        fragments["tool_names"].append(name)
                for reason in finish_reasons:
                    if reason not in fragments["finish_reasons"]:
                        fragments["finish_reasons"].append(reason)
        self.milestone("first_upstream", "收到首个上游分片；它可能仅包含思考、签名或用量。", phase="receiving")

    def pending_upstream_tools(self, count):
        with self._lock:
            if self._upstream_fragments is not None:
                self._upstream_fragments["pending_tools"] = count

    def upstream_wait_summary(self):
        with self._lock:
            if self._upstream_fragments is None:
                return ""
            fragments = self._upstream_fragments
            elapsed_ms = (time.monotonic() - self.started) * 1000
            idle = max(0, elapsed_ms - self.timings["last_upstream"]["elapsed_ms"]) / 1000
            pending = fragments.get("pending_tools", 0)
            summary = (f"上游累计 {fragments['total']} 个分片，最近类型 {' / '.join(fragments['last'])}，"
                       f"距最近分片 {idle:.1f} 秒")
            if pending:
                summary += f"，待合并工具调用 {pending} 个"
            if (args_ms := fragments.get("last_tool_arguments_ms")) is not None:
                summary += f"，距最近工具参数分片 {max(0, elapsed_ms - args_ms) / 1000:.1f} 秒"
            return summary + "。"

    def note_error(self, message, code=None):
        """Record a known failure without adding a payload observation event."""
        with self._lock:
            self.data["outcome"] = "error"
            self.data["last_error"] = redact(str(message)[:2000])[:1200]
            if isinstance(code, int) and 400 <= code <= 599:
                self.data["error_code"] = code

    def fail(self, message, code=None):
        if code == 499 and self.data.get("console_cancelled"):
            return
        self.note_error(message, code)
        self.event("error", f"请求失败：{redact(str(message)[:900])[:600]}", phase="error")

    def cancel(self, message, *, by_console=False):
        with self._lock:
            if by_console:
                self.data["console_cancelled"] = True
            self.data["outcome"] = "cancelled"
        self.event("cancelled", message, phase="cancelling" if self.data["generation_active"] else "cancelled")

    @property
    def has_failed_body_capture(self) -> bool:
        return self._failed_bodies is not None

    def capture_failed_body(self, store) -> None:
        with self._lock:
            self._failed_bodies = store

    def _settle(self):
        if not self.data["http_active"] and not self.data["generation_active"] and self.ended is None:
            self.ended = time.monotonic()
            self.data["finished_at"] = time.time()
            self.data["outcome"] = self.data["outcome"] or "succeeded"
            self.data["phase"] = self.data["outcome"]
            if self._failed_bodies is not None:
                failed = (self.data["outcome"] == "error" and self.data["http_status"] != 499
                          and self.data.get("error_code") != 499)
                self._failed_bodies.finish(self.id, failed=failed)
                self._failed_bodies = None
            if self._on_completed is not None:
                self._on_completed(self.data, self.timings, self.ended - self.started)

    def end_generation(self, outcome="succeeded", message=None):
        with self._lock:
            if not self.data["generation_active"]:
                return
            self.data["generation_active"] = False
            self._retry_expedited = False
            self.data["can_expedite_retry"] = False
            self.data["retry_at"] = None
            self.data["first_reply_deadline"] = None
            if self.data["outcome"] != "error" and not self.data.get("console_cancelled"):
                self.data["outcome"] = outcome
            if message:
                self.data["last_error"] = redact(str(message)[:2000])[:1200]
            self._settle()
        self.event("generation_end", f"上游生成结束：{self.data['outcome']}。",
                   phase=self.data["outcome"] if not self.data["http_active"] else "delivery")

    def end_connection(self, disconnected=False):
        with self._lock:
            if not self.data["http_active"]:
                return
            self.data["http_active"] = False
            self.data["connection"] = "disconnected" if disconnected else "completed"
            if disconnected:
                self.data["disconnected_at"] = time.time()
                # The direct wait is over even if transport cleanup still owns
                # a lease. A detached generation still has its own live wait.
                if not self.data["detached"] and self.data.get("first_reply_deadline") is not None:
                    self.data["first_reply_deadline"] = None
            if disconnected and not self.data["generation_active"] and not self.data["outcome"]:
                self.data["outcome"] = "cancelled"
            self._settle()
            reply_retained = bool(self.data["generation_id"])
            background = self.data["generation_active"] and self.data["detached"]
        message = "前端连接已断开。" if disconnected else "前端响应发送结束。"
        if background:
            message += "后台上游仍在运行。"
        if disconnected and reply_retained:
            message += "可在续传窗口内尝试恢复。"
        self.event("connection_end", message)

    def _set_usage_locked(self, usage, *, native=False):
        snapshot = numeric_usage(usage)
        if native:
            # Keep at most the six known cumulative counters from older frames.
            # Unknown numeric fields are visible only in their current snapshot;
            # nested application data and non-numeric metadata are never retained.
            previous = self.data["usage"] if self._native_usage else {}
            counts = {k: previous[k] for k in NATIVE_USAGE_COUNTERS.values() if k in previous}
            snapshot = merge_usage_metadata(counts, snapshot)
        elif self.data["path"] in ("/v1/chat/completions", "/api/lab/run") and usage.get("estimated") is not True:
            # Only these measured leaves belong in translated Chat diagnostics.
            for group, counter in (("prompt_tokens_details", "cached_tokens"),
                                   ("completion_tokens_details", "reasoning_tokens")):
                details = usage.get(group)
                if isinstance(details, dict):
                    value = details.get(counter)
                    if type(value) is int and value >= 0:
                        snapshot[group] = {counter: value}
        self.data["usage"] = snapshot
        self._native_usage = native

    def _observe_sent(self, content, reasoning, tools, other_reply=False):
        with self._lock:
            self.data["sent_content_chars"] += content
            self.data["sent_reasoning_chars"] += reasoning
        if content or reasoning or tools or other_reply:
            self.milestone("first_sent_reply", "首个有效模型回复已通过服务端 ASGI 发送。")
        if content:
            self.milestone("first_sent_content", "首段正文已通过服务端 ASGI 发送；不代表客户端已渲染。")

    @staticmethod
    def _accumulate_choice_counts(payload, reasons):
        """Count Chat-style choices; return (content, reasoning, tools)."""
        content = reasoning = tools = 0
        for choice in payload.get("choices") or []:
            delta = choice.get("delta") or choice.get("message") or {}
            content += len(delta.get("content") or "")
            reasoning += len(delta.get("reasoning_content") or "")
            tools += len(delta.get("tool_calls") or [])
            if choice.get("finish_reason"):
                reasons.append(redact(choice["finish_reason"])[:100])
        return content, reasoning, tools

    @staticmethod
    def _accumulate_candidate_counts(payload, reasons):
        """Count native Gemini candidates; return (content, reasoning, tools, other_reply)."""
        content = reasoning = tools = 0
        other_reply = False
        for candidate in payload.get("candidates") or []:
            for part in (candidate.get("content") or {}).get("parts") or []:
                text = part.get("text")
                if isinstance(text, str):
                    if part.get("thought"):
                        reasoning += len(text)
                    else:
                        content += len(text)
                tools += int(native_function_call_has_reply(part))
                other_reply = other_reply or native_other_part_has_reply(part)
            if candidate.get("finishReason"):
                reasons.append(redact(candidate["finishReason"])[:100])
        return content, reasoning, tools, other_reply

    def inspect_payload(self, payload, *, sent=False):
        if not isinstance(payload, dict):
            return
        error = payload.get("error")
        if error:
            if isinstance(error, dict):
                # Formatting all details is the fallback only when the message is absent.
                self.fail(error["message"] if "message" in error else str(error), error.get("code"))
            else:
                self.fail(error)
            return
        # Generation observes the internal Chat/Gemini reply. Responses wire
        # output has its own typed items and must not count repeated snapshots.
        if sent and self.data["path"] == "/v1/responses":
            self._observe_sent(*_responses_sent_counts(payload))
            return
        content, reasoning, tools = (_anthropic_sent_counts(payload)
                                     if sent and "type" in payload else (0, 0, 0))
        reasons = []
        content_delta, reasoning_delta, tools_delta = self._accumulate_choice_counts(payload, reasons)
        content += content_delta
        reasoning += reasoning_delta
        tools += tools_delta
        content_delta, reasoning_delta, tools_delta, other_reply = self._accumulate_candidate_counts(payload, reasons)
        content += content_delta
        reasoning += reasoning_delta
        tools += tools_delta
        if sent:
            self._observe_sent(content, reasoning, tools, other_reply)
            return
        with self._lock:
            if content:
                if not self.data.get("content_fragments"):
                    self.data["first_content_chars"] = content
                self.data["content_fragments"] = self.data.get("content_fragments", 0) + 1
                self.timings["last_content"] = {
                    "at": time.time(), "elapsed_ms": round((time.monotonic() - self.started) * 1000),
                }
            self.data["content_chars"] += content
            self.data["reasoning_chars"] += reasoning
            self.data["tool_deltas"] += tools
            self.data["finish_reasons"] = sorted(set(self.data["finish_reasons"] + reasons))
            if self.data["protocol"] == "gemini" and isinstance(feedback := payload.get("promptFeedback"), dict):
                reason = feedback.get("blockReason")
                if type(reason) is str and reason in KNOWN_PROMPT_BLOCK_REASONS:
                    self.data["prompt_block_reason"] = reason
            if isinstance(usage := payload.get("usage"), dict) and usage:
                self._set_usage_locked(usage)
            elif isinstance(usage := payload.get("usageMetadata"), dict):
                self._set_usage_locked(usage, native=True)
        if content or reasoning or tools or other_reply:
            self.milestone("first_reply", "收到模型首个有效回复，首回复计时结束。")
        if reasoning:
            self.milestone("first_reasoning", "开始返回思考内容。", phase="thinking")
        if content:
            self.milestone("first_content", "开始返回正文（服务端首字）。", phase="streaming")
        if tools:
            self.milestone("first_tool", "开始返回工具调用。", phase="streaming")

    def snapshot(self, detail=False):
        with self._lock:
            result = dict(self.data)
            result.pop("credential_target", None)
            result["active"] = result["http_active"] or result["generation_active"]
            result["status"] = "running" if result["active"] else result["outcome"]
            result["duration_ms"] = round(((self.ended or time.monotonic()) - self.started) * 1000)
            result["timings"] = {k: dict(v) for k, v in self.timings.items()}
            result["idle_ms"] = max(0, result["duration_ms"] - self.timings.get("last_upstream", {}).get("elapsed_ms", 0))
            if detail:
                result["events"], result["logs"] = list(self.events), list(self.logs)
                if self._upstream_fragments is not None:
                    fragments = self._upstream_fragments
                    result["upstream_fragments"] = {
                        **fragments, "counts": dict(fragments["counts"]),
                        "tool_names": list(fragments["tool_names"]), "finish_reasons": list(fragments["finish_reasons"]),
                    }
            return result



def console_request_actions(row: dict) -> dict[str, bool]:
    generating = row["generation_active"]
    return {
        "can_abort": bool(row["detached"] and row["generation_id"] and row["outcome"] is None
                          and (generating or row["phase"] == "preparing")),
        "can_retry": bool(generating and row["phase"] == "retry_wait" and row.get("can_expedite_retry")),
    }


class PayloadObserver:
    """Inspect bounded SSE/JSON copies, never keep prompt or generated text."""
    def __init__(self, trace, *, sent=False, sse=True, inspect=None, inspect_errors=False):
        self.trace, self.sent, self.sse = trace, sent, sse
        self.buffer = bytearray()
        self.skipping = False
        # 已确认无分隔符的前缀长度：下个块从末尾 3 字节重叠处继续扫，
        # 避免每块都从 0 重扫整个缓冲（最坏 O(n²)）。
        self._scan = 0
        # PRF-P1-4：帧载荷检查（json.loads + inspect_payload）可经
        # request_diagnostics 设置关闭——诊断层此前无开关无采样，每帧
        # 15-30µs 的检查费在帧吞吐与帧大小线性放大时是隐形税；关闭后
        # 仍保留字节数与帧数计数，仅牺牲内容/用量/里程碑类细粒度。
        # 每观察者只读一次设置（观察者生命周期 = 单请求）。
        if inspect is None:
            try:
                from runtime_state import app_state as _app_state
                inspect = bool(_app_state.get_setting("request_diagnostics", True))
            except Exception:
                inspect = True
        self._inspect = inspect
        self._inspect_errors = inspect_errors

    def feed(self, chunk, final=False):
        raw = chunk.encode("utf-8") if isinstance(chunk, str) else bytes(chunk)
        with self.trace._lock:
            self.trace.data["sent_bytes" if self.sent else "generated_bytes"] += len(raw)
        if not self.sse and not (self._inspect or self._inspect_errors):
            # Byte accounting needs no copy of a non-streaming response when
            # payload inspection is disabled (up to 2 MiB per observer).
            return
        if not self.sse:
            if self.skipping or len(self.buffer) + len(raw) > MAX_INSPECTION_BYTES:
                self._skipped(len(raw) + len(self.buffer))
                self.buffer.clear()
                self.skipping = True
                return
            if final and not self.buffer and type(raw) is bytes:
                # Whole plain bytes need no assembly copy. Keep the old
                # normalization for fragments and custom byte types.
                self._payload(raw)
                return
            self.buffer.extend(raw)
            if final:
                self._payload(bytes(self.buffer))
                self.buffer.clear()
            return
        # Bound working copies independently of network chunk size. A large
        # chunk containing many small frames is valid and must be inspected.
        step = min(64 * 1024, max(1, MAX_INSPECTION_BYTES))
        for offset in range(0, len(raw), step):
            self.buffer.extend(raw[offset:offset + step])
            self._ingest_sse()
        if final and self.buffer:
            self._ingest_sse(final=True)

    def _skipped(self, count):
        with self.trace._lock:
            self.trace.data["inspection_skipped_bytes"] += count

    def _ingest_sse(self, *, final=False):
        start = 0
        scan = self._scan
        while match := sse_separator(self.buffer, scan, final=final):
            end = match.end()
            if self.skipping or end - start > MAX_INSPECTION_BYTES:
                self._skipped(end - start)
            else:
                frame = bytes(self.buffer[start:match.start()])
                data = b"\n".join(line[5:].lstrip() for line in frame.splitlines() if line.startswith(b"data:"))
                if data and data != b"[DONE]":
                    with self.trace._lock:
                        self.trace.data["sent_frames" if self.sent else "generated_frames"] += 1
                    self._payload(data)
            self.skipping = False
            start = scan = end
        remaining = len(self.buffer) - start
        if self.skipping or remaining > MAX_INSPECTION_BYTES:
            # Preserve the delimiter overlap even when first crossing the
            # budget. Otherwise a split \r\n\r\n can swallow the next frame.
            keep = min(3, remaining)
            self._skipped(remaining - keep)
            tail = self.buffer[-keep:] if keep else b""
            self.buffer.clear()
            self.buffer.extend(tail)
            self.skipping = True
            self._scan = 0
        else:
            # Compact once per bounded input slice, not once per frame.
            if start:
                del self.buffer[:start]
            self._scan = max(0, len(self.buffer) - 3)

    def _payload(self, raw):
        if not self._inspect:
            if not self._inspect_errors:
                return
            # Capture only reacts to an "error" member. These two-byte JSON
            # prefixes exclude UTF-16/32; an escaped spelling needs a Unicode
            # escape. Ambiguous payloads still go through the regular parser.
            if (not self.sse and type(raw) is bytes and len(raw) >= 4096
                    and raw.startswith((b'{"', b'[{')) and b'"error"' not in raw and b"\\u" not in raw):
                return
        try:
            payload = json.loads(raw)
        except (ValueError, TypeError, RecursionError, OverflowError):
            return
        self._inspect_payload(payload)

    def feed_complete_payload(self, payload: dict, size: int):
        with self.trace._lock:
            self.trace.data["sent_bytes" if self.sent else "generated_bytes"] += size
        if self._inspect or self._inspect_errors:
            if size > MAX_INSPECTION_BYTES:
                self._skipped(size)
            else:
                self._inspect_payload(payload)

    def _inspect_payload(self, payload):
        try:
            for item in payload if isinstance(payload, list) else [payload]:
                if self._inspect:
                    self.trace.inspect_payload(item, sent=self.sent)
                if self._inspect_errors and isinstance(item, dict):
                    if self._inspect and item.get("error"):
                        continue  # Normal diagnostics already classified this.
                    nested = item.get("response") if item.get("type") == "response.failed" else None
                    error = item.get("error") or (nested.get("error") if isinstance(nested, dict) else None)
                    if error:
                        code = error.get("code") if isinstance(error, dict) else None
                        # Capture must not newly write caller/upstream text to logs.
                        self.trace.fail("流式响应包含错误事件。", code)
        except (ValueError, TypeError, AttributeError, RecursionError, OverflowError):
            # Diagnostics must never change protocol delivery.
            return


class RequestRegistry:
    def __init__(self, max_completed=500, ttl_seconds=3600, max_bytes=16 * 1024 * 1024):
        self.max_completed, self.ttl_seconds = max_completed, ttl_seconds
        self.max_bytes = max_bytes
        self._records = OrderedDict()
        self._lock = threading.Lock()
        # 摊销计数：create() 热路径每 _PRUNE_EVERY 次才做一次 O(N) 全表扫
        # 描；list()/get()（控制台驱动，低频）始终全扫保证上限语义精确。
        # 旧行为是每个请求 create()/get() 都扫全表 + 求和，高 RPS 下是纯
        # 浪费的锁内 O(N) 开销（2026-10 优化）。
        self._since_prune = 0
        self.on_completed = None

    _PRUNE_EVERY = 8

    def _prune(self):
        finished = [(key, trace) for key, trace in self._records.items() if trace.ended is not None]
        excess = len(finished) - self.max_completed
        for index, (key, trace) in enumerate(finished):
            if index < excess or time.monotonic() - trace.ended > self.ttl_seconds:
                self._records.pop(key, None)
        # 字节预算只统计**已结束**的 trace：活动请求的跟踪数据无法回收，
        # 计入预算的话活动集合一旦超限，会把全部历史记录一次性清空（控制台
        # 历史被破坏）而注册表仍在增长——两头落空。活动集合由并发上限与
        # per-trace 事件/日志上限自然约束。
        used = sum(trace.retained_bytes for trace in self._records.values()
                   if trace.ended is not None)
        for key, trace in finished:
            if used <= self.max_bytes:
                break
            if key in self._records:
                used -= trace.retained_bytes
                self._records.pop(key)
        # 活跃 trace 的保底时限：任何上游代码路径泄漏 lease（release 未被
        # 调用、挂死的后台生成）时，_settle 永不落 ended，TTL/数量/字节三重
        # 上限全部失效（慢泄漏且不可自愈）。最长的合法生成性下游可达
        # 7200s + 重试窗口，取 max(4×TTL, 4h) 作硬上限，超限强制退场并
        # 留下诊断事件，正常请求永不受影响（2026-10 兑底）。
        stuck_limit = max(4 * self.ttl_seconds, 4 * 3600)
        now = time.monotonic()
        for key, trace in list(self._records.items()):
            if trace.ended is None and now - trace.started > stuck_limit:
                trace.event("evicted", "请求跟踪记录超过活跃保底时限，已从监控历史退场"
                            "（上游任务可能未正常释放，请结合运行日志排查）。")
                self._records.pop(key, None)

    def create(self, path):
        trace = RequestTrace(path, self.on_completed)
        with self._lock:
            self._since_prune += 1
            if self._since_prune >= self._PRUNE_EVERY:
                self._since_prune = 0
                self._prune()
            self._records[trace.id] = trace
        return trace

    def get(self, request_id):
        with self._lock:
            self._prune()
            return self._records.get(request_id)

    def list(self, *, status="all", query="", offset=0, limit=50, recent_seconds=0):
        with self._lock:
            self._prune()
            records = list(reversed(self._records.values()))
        # Scan only scalar fields for filtering/counts. Build timings and the
        # full public snapshot for this page alone, outside the registry lock.
        summary = {key: 0 for key in ("connections", "generations", "background", "retry_wait", "active")}
        query = query.casefold()
        recent_cutoff = time.time() - recent_seconds if recent_seconds > 0 else None
        matches = []
        for trace in records:
            with trace._lock:
                data = trace.data
                connected, generating = data["http_active"], data["generation_active"]
                active = connected or generating
                summary["connections"] += connected
                summary["generations"] += generating
                summary["background"] += generating and not connected
                summary["retry_wait"] += generating and data["phase"] == "retry_wait"
                summary["active"] += active
                state = "running" if active else data["outcome"]
                recently_finished = (recent_cutoff is not None and not active and
                                     data["finished_at"] is not None and data["finished_at"] >= recent_cutoff)
                if recent_cutoff is not None and (data["parent_id"] or not data["model"]):
                    continue
                if not (status == "all" or (status == "active" and (active or recently_finished))
                        or (status == "completed" and not active) or state == status):
                    continue
                if query and query not in f"{data['id']} {data['model']} {data['generation_id'] or ''}".casefold():
                    continue
                matches.append((trace, active))
        matches.sort(key=lambda row: not row[1])
        rows = [trace.snapshot() for trace, _ in matches[offset:offset + limit]]
        return {"summary": summary, "total": len(matches), "items": rows,
                "offset": offset, "limit": limit, "retention": {"completed": self.max_completed, "seconds": self.ttl_seconds,
                                                                  "bytes": self.max_bytes}}

    def summary(self):
        """概览面板专用的轻量汇总：不构造任何 snapshot。

        /api/stats 每 3 秒轮询一次，旧行为为了 5 个计数把全部 trace 各拷一
        份 ~30 键 dict + timings 深拷贝再丢弃（列表接口另有专用路径），
        并与每个请求的 create() 共用同一把全局锁。直接读活跃标志位即可，
        快照语义与 list()["summary"] 完全一致（2026-10 优化）。
        """
        with self._lock:
            self._prune()
            connections = generations = background = retry_wait = active = 0
            for trace in self._records.values():
                data = trace.data
                http_active = data["http_active"]
                gen_active = data["generation_active"]
                connections += http_active
                generations += gen_active
                background += gen_active and not http_active
                active += http_active or gen_active
                retry_wait += gen_active and data["phase"] == "retry_wait"
        return {"connections": connections, "generations": generations,
                "background": background, "retry_wait": retry_wait, "active": active}

    def recent_metrics(self, window_seconds=900):
        """A bounded sample of retained primary requests, never a durable history."""
        now = time.time()
        success = errors = cancelled = running = 0
        replies = []
        channels = {}
        with self._lock:
            self._prune()
            records = list(self._records.values())
        for trace in records:
            with trace._lock:
                data = trace.data
                if data["created_at"] < now - window_seconds or data["parent_id"]:
                    continue
                channel = data["channel"] or "unknown"
                counts = channels.setdefault(channel, {"success": 0, "error": 0, "active": 0})
                if data["http_active"] or data["generation_active"]:
                    running += 1
                    counts["active"] += 1
                elif data["outcome"] == "error":
                    errors += 1
                    counts["error"] += 1
                elif data["outcome"] == "succeeded":
                    success += 1
                    counts["success"] += 1
                else:
                    cancelled += 1
                reply = trace.timings.get("first_reply", {}).get("elapsed_ms")
                if reply is not None:
                    replies.append(reply)
        replies.sort()
        def percentile(fraction):
            return replies[max(0, math.ceil(len(replies) * fraction) - 1)] if replies else None
        return {"window_seconds": window_seconds, "success": success, "error": errors,
                "cancelled": cancelled, "active": running,
                "sample_count": success + errors + cancelled + running,
                "reply_samples": len(replies), "first_reply_p50_ms": percentile(.5),
                "first_reply_p95_ms": percentile(.95), "channels": channels,
                "retained_sample": True}


request_registry = RequestRegistry()


def configure(**values):
    if trace := current_trace.get():
        trace.configure(**values)


def upstream_attempt():
    # 每次真实发起上游调用（含同 key 换出口）都刷新起点：日志里的
    # “第 N 次尝试等待 X 秒”应归因到当前出口，而不是把已失败出口的
    # 等待时间累加进来。
    _attempt_started.set(time.monotonic())
    if trace := current_trace.get():
        trace.attempt()


def attempt_started_at():
    """最近一次上游尝试（当前出口）的单调钟起点；尚未发起过则为 None。"""
    return _attempt_started.get()


def upstream_chunk():
    if trace := current_trace.get():
        trace.upstream_chunk()


def retry_wait(delay, error, *, expedite_allowed=False):
    if trace := current_trace.get():
        trace.retry(delay, error, expedite_allowed=expedite_allowed)


def retry_expedited() -> bool:
    trace = current_trace.get()
    return trace is not None and trace.retry_expedited


def record_usage(usage):
    if trace := current_trace.get():
        with trace._lock:
            trace._set_usage_locked(usage)
