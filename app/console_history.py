"""Write redacted, bounded call summaries away from the generation hot path."""

import asyncio
from datetime import datetime
from pathlib import Path
from queue import Empty, Full, Queue
from threading import Lock

from config import state_dir
from metrics_store import MetricsStore
from usage import map_usage, NATIVE_USAGE_COUNTERS


def trace_seconds(timings, key):
    value = timings.get(key, {}).get("elapsed_ms")
    return value / 1000 if value is not None else None


def token_counts(usage):
    """Return prompt (including tools), cached, reasoning and visible output counts."""
    if "prompt_tokens" not in usage and "input_tokens" not in usage and any(
        field in usage for field in NATIVE_USAGE_COUNTERS.values()
    ):
        usage = map_usage(usage)

    def count(value):
        return min(max(0, int(value)), 2**40) if type(value) in (int, float) else 0

    prompt = count(usage.get("prompt_tokens", usage.get("input_tokens")))
    cache = max(count(usage.get("cache_read_input_tokens")),
                count((usage.get("prompt_tokens_details") or {}).get("cached_tokens")))
    thoughts = count((usage.get("completion_tokens_details") or {}).get("reasoning_tokens"))
    output = count(usage.get("output_tokens"))
    if "completion_tokens" in usage:
        output = max(0, count(usage["completion_tokens"]) - thoughts)
    return prompt, min(cache, prompt), thoughts, output


class ConsoleHistory:
    def __init__(self):
        self.store = None
        self.pending = Queue(maxsize=1024)
        self._write_lock = Lock()
        self.stop_event = None
        self.worker = None
        self.dropped = 0

    async def start(self):
        self.store = await asyncio.to_thread(MetricsStore, str(Path(state_dir()) / "metrics.db"))
        self.stop_event = asyncio.Event()
        self.dropped = 0
        self.worker = asyncio.create_task(self._run())

    def submit(self, data, timings, duration):
        if not (self.store and self.store.available) or data["parent_id"] or not data["attempts"]:
            return
        measured_usage = data["usage"] if data["usage"].get("estimated") is not True else {}
        prompt, cache, thoughts, output = token_counts(measured_usage)
        first = trace_seconds(timings, "first_reply")
        thought = trace_seconds(timings, "first_reasoning")
        content = trace_seconds(timings, "first_content")
        last = trace_seconds(timings, "last_content")
        is_stream = data["mode"] == "stream"
        body_time = max(0, last - content) if is_stream and content is not None and last is not None else 0
        think_time = max(0, (content if content is not None else duration) - thought) if thought is not None else 0
        # A unary response provides no measured duration for its hidden thinking.
        # A streamed first reasoning part does separate it from the reply wait.
        conn_time = first
        first_chars = data.get("first_content_chars", 0)
        chars = data["content_chars"]
        post_first_ratio = (chars - first_chars) / chars if chars else 0
        measured_speed = data.get("content_fragments", 0) >= 3 and body_time >= 0.35 and post_first_ratio >= 0.3
        tps = None
        if measured_speed and output:
            tps = round(output * post_first_ratio / body_time, 1)
        elif thoughts + output and duration >= 0.1:
            tps = round((thoughts + output) / duration, 1)
        date = datetime.fromtimestamp(data["created_at"])
        entry = {
            "time": date.strftime("%H:%M:%S"), "full_time": date.isoformat(sep=" ", timespec="seconds"),
            "model": data["model"], "mode": data["mode"], "trace_id": data["id"],
            "code": data.get("error_code") or data["http_status"], "thinking": data.get("thinking_level"),
            "cred": {"express": "Express", "cookie": "Cookie"}.get(data["channel"], "未确定"),
            "group": {"succeeded": "ok", "error": "err"}.get(data["outcome"], "cancel"),
            "retries": data["retries"], "finish_reason": next(iter(data["finish_reasons"]), ""),
            "out_chars": data["content_chars"], "has_usage": bool(measured_usage),
            "p_tk": prompt, "cached_tk": cache, "th_tk": thoughts, "out_tk": output,
            "cache_pct": 100 * cache / prompt if prompt else None,
            "ttft": content if is_stream else None, "conn_time": conn_time, "think_time": think_time,
            "body_time": body_time, "total_time": duration, "tps": tps,
            "tps_approx": tps is not None and not (measured_speed and output),
            "tool_calls": data["tool_deltas"],
            "detail": f"HTTP {data['error_code']}" if data.get("error_code") else "",
        }
        try:
            self.pending.put_nowait((entry, data["channel"], data["created_at"], data.get("credential_target", "")))
        except Full:
            self.dropped += 1

    def _flush(self):
        for _ in range(self.pending.maxsize):
            try:
                entry, channel, created, credential = self.pending.get_nowait()
            except Empty:
                break
            if self.store.record_call(entry, channel=channel, created_at=created, credential=credential) is None:
                self.dropped += 1

    def flush(self):
        with self._write_lock:
            self._flush()

    def clear_records(self):
        with self._write_lock:
            self._flush()
            self.store.clear_call_records()

    async def _run(self):
        while not self.stop_event.is_set():
            try:
                await asyncio.wait_for(self.stop_event.wait(), timeout=0.5)
            except TimeoutError:
                pass
            await asyncio.to_thread(self.flush)

    async def stop(self):
        if self.worker is None:
            return
        self.stop_event.set()
        await self.worker
        await asyncio.to_thread(self.store.close)
        self.store = self.worker = self.stop_event = None


history = ConsoleHistory()
