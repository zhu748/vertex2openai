"""Request diagnostics across real ASGI delivery, detached streams and retries."""
from settings_fixture import saved_settings
import asyncio
import json
from types import SimpleNamespace
import unittest
from unittest import mock


import httpx
from fastapi.responses import JSONResponse, StreamingResponse
from google.genai import types

import upstreams.express_pipeline as api_helpers
import config
import console_auth
import main
import middleware
import request_tracking as tracking
import resumable
from logger import ProxyStats
import channel_dispatch
import auth
import translated_catalog
from routes import chat_api, console, gemini_native
from starlette.requests import ClientDisconnect  # B017 断言收窄用
from upstreams import native_passthrough


def frame(text="answer", reasoning=None, finish=None):
    delta = {"reasoning_content": reasoning} if reasoning else {"content": text}
    return 'data: ' + json.dumps({"choices": [{"delta": delta, "finish_reason": finish}]}, ensure_ascii=False) + '\n\n'


class DiagnosticTests(unittest.TestCase):
    def test_explicit_error_message_does_not_format_unrelated_details(self):
        class UnusedDetails(list):
            def __repr__(self):
                raise AssertionError("error details were formatted despite an explicit message")

        for message in ("offline Bearer fixture-token", "", None, False, 0, {"context": "sample"}):
            with self.subTest(message=message):
                trace = tracking.RequestTrace("/v1/chat/completions")
                trace.inspect_payload({"error": {"message": message, "code": 429, "details": UnusedDetails()}})
                expected = tracking.redact(str(message))
                self.assertEqual((trace.data["error_code"], trace.data["last_error"]), (429, expected))
                self.assertEqual(trace.events[-1]["message"], "请求失败：" + expected)

    def test_error_without_message_preserves_existing_diagnostic_fallback(self):
        for error in ({"code": 503, "details": ["offline Bearer fixture-token"]}, "ordinary fixture"):
            with self.subTest(error=error):
                trace = tracking.RequestTrace("/v1/responses")
                trace.inspect_payload({"error": error}, sent=True)
                self.assertEqual(trace.data.get("error_code"), 503 if isinstance(error, dict) else None)
                self.assertEqual(trace.data["last_error"], tracking.redact(str(error)))
                self.assertEqual(trace.events[-1]["message"], "请求失败：" + tracking.redact(str(error)))

    def test_anthropic_control_frames_are_not_replies_and_tool_only_replies_are(self):
        control = [
            {"type": "message_start", "message": {"content": [], "usage": {"output_tokens": 1}}},
            {"type": "ping"},
            {"type": "content_block_start", "content_block": {"type": "text", "text": ""}},
            {"type": "content_block_start", "content_block": {"type": "thinking", "thinking": ""}},
            {"type": "content_block_delta", "delta": {"type": "signature_delta", "signature": "sig"}},
            {"type": "content_block_delta", "delta": {"type": "input_json_delta", "partial_json": ""}},
            {"type": "content_block_start", "content_block": {"type": "tool_use", "id": "id-only"}},
            {"type": "message_delta", "delta": {"stop_reason": "end_turn"}},
            {"type": "message_stop"},
        ]
        call = {"type": "tool_use", "id": "id", "name": "weather", "input": {}}
        for event in (
            {"type": "content_block_start", "content_block": call},
            {"type": "content_block_delta", "delta": {"type": "input_json_delta", "partial_json": "{}"}},
            {"type": "message", "role": "assistant", "content": [call]},
        ):
            with self.subTest(event=event["type"]):
                trace = tracking.RequestTrace("/v1/messages")
                observer = tracking.PayloadObserver(trace, sent=True)
                for scaffold in control:
                    observer.feed(f"data: {json.dumps(scaffold)}\n\n")
                self.assertNotIn("first_sent_reply", trace.timings)
                observer.feed(f"data: {json.dumps(event)}\n\n")
                self.assertIn("first_sent_reply", trace.timings)
                self.assertNotIn("first_sent_content", trace.timings)
                self.assertNotIn("first_reply", trace.timings)
                self.assertEqual(trace.data["sent_content_chars"], 0)
                self.assertEqual(trace.data["sent_reasoning_chars"], 0)
                self.assertEqual(trace.data["tool_deltas"], 0)

    def test_anthropic_nonempty_start_blocks_and_deltas_count_only_their_visible_fields(self):
        trace = tracking.RequestTrace("/v1/messages")
        pairs = (
            ("start", {"type": "thinking", "thinking": "想"}),
            ("delta", {"type": "thinking_delta", "thinking": "想"}),
            ("delta", {"type": "signature_delta", "signature": "not visible"}),
            ("start", {"type": "redacted_thinking", "data": "not visible"}),
        )
        for phase, block in pairs:
            key = "content_block" if phase == "start" else "delta"
            trace.inspect_payload({"type": "content_block_" + phase, key: block}, sent=True)
        self.assertEqual(trace.data["sent_reasoning_chars"], 2)
        self.assertIn("first_sent_reply", trace.timings)
        self.assertNotIn("first_sent_content", trace.timings)
        trace.inspect_payload({"type": "content_block_start", "content_block": {"type": "text", "text": "是"}}, sent=True)
        trace.inspect_payload({"type": "content_block_delta", "delta": {"type": "text_delta", "text": "的"}}, sent=True)
        self.assertEqual(trace.data["sent_content_chars"], 2)
        self.assertIn("first_sent_content", trace.timings)

    def test_disabled_nonstream_inspection_counts_bytes_without_retaining_body(self):
        for sent in (False, True):
            with self.subTest(sent=sent):
                trace = tracking.RequestTrace("/v1/chat/completions")
                observer = tracking.PayloadObserver(trace, sse=False, sent=sent, inspect=False)
                chunk = b"x" * (1024 * 1024)
                for _ in range(8):
                    observer.feed(chunk)
                    self.assertFalse(observer.buffer)
                observer.feed(b"", final=True)
                self.assertEqual(trace.data["sent_bytes" if sent else "generated_bytes"], 8 * len(chunk))
                self.assertNotIn("first_reply", trace.timings)

    def test_whole_json_at_inspection_limit_borrows_bytes(self):
        body = '{"choices":[{"message":{"content":"结果🌱"}}]}'.encode()
        with mock.patch.object(tracking, "MAX_INSPECTION_BYTES", len(body)):
            for sent in (False, True):
                for raw in (body, b""):
                    with self.subTest(sent=sent, empty=not raw):
                        trace = tracking.RequestTrace("/v1/chat/completions")
                        observer = tracking.PayloadObserver(trace, sse=False, sent=sent, inspect=True)
                        with mock.patch.object(observer, "_payload", wraps=observer._payload) as payload:
                            observer.feed(raw, final=True)
                        payload.assert_called_once()
                        self.assertIs(payload.call_args.args[0], raw)
                        self.assertFalse(observer.buffer)
                        self.assertEqual(trace.data["sent_bytes" if sent else "generated_bytes"], len(raw))
                        self.assertEqual(trace.data["sent_content_chars" if sent else "content_chars"], 3 if raw else 0)
                        self.assertEqual(trace.data["inspection_skipped_bytes"], 0)

    def test_nonstream_custom_bytes_keep_builtin_decoding(self):
        class WrappedBytes(bytes):
            def __bytes__(self):
                return self

            def decode(self, *args, **kwargs):
                raise AssertionError("diagnostics should read the underlying bytes")

        trace = tracking.RequestTrace("/v1/chat/completions")
        body = WrappedBytes(b'{"choices":[{"message":{"content":"ready"}}]}')
        tracking.PayloadObserver(trace, sse=False, inspect=True).feed(body, final=True)
        self.assertEqual(trace.data["content_chars"], 5)

    def test_nonstream_partial_json_still_assembles_or_skips_before_inspection(self):
        body = '{"choices":[{"message":{"content":"结果🌱"}}]}'.encode()
        split = body.index("结".encode()) + 1
        for limit in (len(body), len(body) - 1):
            with self.subTest(limit=limit), mock.patch.object(tracking, "MAX_INSPECTION_BYTES", limit):
                trace = tracking.RequestTrace("/v1/chat/completions")
                observer = tracking.PayloadObserver(trace, sse=False, inspect=True)
                with mock.patch.object(observer, "_payload", wraps=observer._payload) as payload:
                    observer.feed(body[:split])
                    payload.assert_not_called()
                    self.assertEqual(observer.buffer, body[:split])
                    observer.feed(body[split:], final=True)
                    if limit == len(body):
                        payload.assert_called_once_with(body)
                        self.assertEqual(trace.data["content_chars"], 3)
                    else:
                        observer.feed(b"", final=True)
                        payload.assert_not_called()
                        self.assertTrue(observer.skipping)
                self.assertFalse(observer.buffer)
                self.assertEqual(trace.data["generated_bytes"], len(body))
                self.assertEqual(trace.data["inspection_skipped_bytes"], 0 if limit == len(body) else len(body))

    def test_split_utf8_and_heartbeats_do_not_produce_false_first_text(self):
        trace = tracking.RequestTrace("/v1/chat/completions")
        observer = tracking.PayloadObserver(trace)
        observer.feed(': keep-alive\n\ndata: {"choices":[{"delta":{"role":"assistant","content":""}}]}\n\n')
        self.assertNotIn("first_content", trace.timings)
        observer.feed(frame(reasoning="thought"))
        self.assertNotIn("first_content", trace.timings)
        raw = frame("你好").encode()
        split = raw.index('你'.encode()) + 1
        observer.feed(raw[:split])
        self.assertNotIn("first_content", trace.timings)
        observer.feed(raw[split:])
        self.assertEqual(trace.data["content_chars"], 2)
        self.assertEqual(trace.data["reasoning_chars"], 7)
        self.assertLessEqual(trace.timings["first_reasoning"]["elapsed_ms"], trace.timings["first_content"]["elapsed_ms"])

    def test_native_events_preserve_separate_thought_and_body_metrics(self):
        trace = tracking.RequestTrace("/v1beta/models/m:streamGenerateContent")
        observer = tracking.PayloadObserver(trace)
        observer.feed('data: ' + json.dumps({"candidates": [{"content": {"parts": [
            {"text": "think", "thought": True}, {"text": "body"}]}, "finishReason": "STOP"}],
            "usageMetadata": {"promptTokenCount": 10}}) + '\n\n')
        self.assertEqual(trace.data["content_chars"], 4)
        self.assertEqual(trace.data["reasoning_chars"], 5)
        self.assertEqual(trace.data["usage"], {"promptTokenCount": 10})
        self.assertEqual(trace.data["finish_reasons"], ["STOP"])

    def test_chat_usage_keeps_only_known_detail_counters_in_fresh_objects(self):
        trace = tracking.RequestTrace("/v1/chat/completions")
        prompt_details = {"cached_tokens": 0, "unknown_tokens": 52, "note": "local fixture"}
        completion_details = {"reasoning_tokens": 4, "other": {"total": 10}}
        trace.inspect_payload({"usage": {
            "prompt_tokens": 12, "completion_tokens": 7, "total_tokens": 20,
            "prompt_tokens_details": prompt_details,
            "completion_tokens_details": completion_details,
            "extra_details": {"unknown_tokens": 12},
        }})
        snapshot = trace.snapshot()["usage"]
        self.assertIsNot(snapshot["prompt_tokens_details"], prompt_details)
        self.assertIsNot(snapshot["completion_tokens_details"], completion_details)
        prompt_details["cached_tokens"] = 35
        completion_details.clear()
        self.assertEqual(snapshot, {
            "prompt_tokens": 12, "completion_tokens": 7, "total_tokens": 20,
            "prompt_tokens_details": {"cached_tokens": 0},
            "completion_tokens_details": {"reasoning_tokens": 4},
        })
        trace.inspect_payload({"usage": {"total_tokens": 20}})
        self.assertEqual(trace.snapshot()["usage"], {"total_tokens": 20})

    def test_chat_usage_does_not_coerce_nested_values(self):
        class IntSubclass(int):
            pass

        for value in (None, True, False, -2, 3.0, "3", [3], {"value": 3}, IntSubclass(3)):
            with self.subTest(value=value, kind=type(value).__name__):
                trace = tracking.RequestTrace("/v1/chat/completions")
                trace.inspect_payload({"usage": {
                    "total_tokens": 20,
                    "prompt_tokens_details": {"cached_tokens": value},
                    "completion_tokens_details": {"reasoning_tokens": value},
                }})
                self.assertEqual(trace.snapshot()["usage"], {"total_tokens": 20})

    def test_nested_usage_details_do_not_expand_other_paths_or_estimates(self):
        details = {"prompt_tokens_details": {"cached_tokens": 5},
                   "completion_tokens_details": {"reasoning_tokens": 2}}
        for path in ("/v1/messages", "/v1/responses", "/v1/chat/completions/"):
            with self.subTest(path=path):
                trace = tracking.RequestTrace(path)
                trace.inspect_payload({"usage": {"total_tokens": 20, **details}})
                self.assertEqual(trace.snapshot()["usage"], {"total_tokens": 20})
        trace = tracking.RequestTrace("/v1/chat/completions")
        trace.inspect_payload({"usageMetadata": {"cachedContentTokenCount": 5, "totalTokenCount": 20, **details}})
        self.assertEqual(trace.snapshot()["usage"], {"cachedContentTokenCount": 5, "totalTokenCount": 20})
        trace.inspect_payload({"usage": {"estimated": True, "total_tokens": 20, **details}})
        self.assertEqual(trace.snapshot()["usage"], {"estimated": True, "total_tokens": 20})

    def test_stream_error_remains_error_after_successful_http_delivery(self):
        trace = tracking.RequestTrace("/v1/chat/completions")
        trace.start_generation()
        tracking.PayloadObserver(trace).feed('data: {"error":{"code":429,"message":"busy"}}\n\n')
        trace.end_generation()
        trace.end_connection()
        self.assertEqual(trace.snapshot()["status"], "error")
        self.assertEqual(trace.snapshot()["error_code"], 429)

    def test_history_limits_keep_live_background_requests(self):
        registry = tracking.RequestRegistry(max_completed=1, max_bytes=1024)
        active = registry.create("/chat")
        active.start_generation()
        active.end_connection(disconnected=True)
        for _ in range(3):
            trace = registry.create("/chat")
            trace.log("x" * 2000)
            trace.end_connection()
        rows = registry.list()
        self.assertIsNotNone(registry.get(active.id))
        self.assertLessEqual(len(rows["items"]), 2)
        self.assertEqual(rows["summary"]["background"], 1)
        self.assertEqual(rows["summary"]["connections"], 0)
        self.assertEqual(rows["summary"]["generations"], 1)

    def test_diagnostics_are_bounded_and_redact_credentials(self):
        trace = tracking.RequestTrace("/chat")
        secret = "https://user:password@proxy.test/?key=private&access_token=token Bearer secret"
        for _ in range(220):
            trace.log(secret + "x" * 10000)
        self.assertEqual(len(trace.logs), 200)
        self.assertTrue(all(len(item["message"]) <= 2000 for item in trace.logs))
        result = str(trace.snapshot(detail=True))
        for value in ("user:password", "key=private", "access_token=token", "Bearer secret"):
            self.assertNotIn(value, result)
        self.assertLess(trace.retained_bytes, 500000)

    def test_oversized_event_does_not_block_following_diagnostics(self):
        trace = tracking.RequestTrace("/chat")
        observer = tracking.PayloadObserver(trace)
        with mock.patch.object(tracking, "MAX_INSPECTION_BYTES", 100):
            observer.feed(b'data: ' + b'x' * 200 + b'\n\n')
        observer.feed(frame("ok"))
        self.assertEqual(trace.data["content_chars"], 2)
        self.assertGreater(trace.data["inspection_skipped_bytes"], 0)

    def test_malformed_diagnostics_cannot_interrupt_delivery_or_poison_json(self):
        trace = tracking.RequestTrace("/chat")
        observer = tracking.PayloadObserver(trace)
        for data in ('{"choices":[null]}', '[' * 2000 + '0' + ']' * 2000,
                     '{"usage":{"invalid":NaN,"total_tokens":2}}'):
            observer.feed('data: ' + data + '\n\n')
        observer.feed(frame("still running"))
        self.assertEqual(trace.data["content_chars"], 13)
        self.assertEqual(trace.data["usage"], {"total_tokens": 2})
        json.dumps(trace.snapshot(detail=True), allow_nan=False)


class MiddlewareErrorTests(unittest.IsolatedAsyncioTestCase):
    async def test_upstream_oserror_is_not_misclassified_as_frontend_disconnect(self):
        registry, stats = tracking.RequestRegistry(), ProxyStats()
        async def app(scope, receive, send):
            raise OSError("upstream socket failed before response")
        async def noop(*args):
            pass
        with mock.patch.object(middleware, "request_registry", registry):
            with self.assertRaises(OSError):
                await middleware.StatsMiddleware(app, stats)({
                    "type": "http", "method": "POST", "path": "/v1/chat/completions", "query_string": b"",
                    "headers": [(b"authorization", b"Bearer " + config.API_KEY.encode())]}, noop, noop)
        self.assertEqual(stats.error_requests, 1)
        self.assertEqual(registry.list()["items"][0]["status"], "error")


class LifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.registry = tracking.RequestRegistry()
        self.store = resumable.ResumableStore()
        self.addAsyncCleanup(self.store.aclose)
        for patch in (
            mock.patch.object(middleware, "request_registry", self.registry),
            mock.patch.object(console, "request_registry", self.registry),
            mock.patch.object(chat_api, "resumable_store", self.store),
            mock.patch.object(chat_api.app_state, "is_web_proxy_enabled", return_value=False),
            mock.patch.object(chat_api, "resumable_enabled", return_value=True),
        ):
            patch.start()
            self.addCleanup(patch.stop)
        self.payload = {"model": "gemini-test", "messages": [{"role": "user", "content": "hi"}], "stream": True}
        self.headers = {"Authorization": "Bearer " + config.API_KEY}

    async def asgi(self, send, headers=None):
        body = json.dumps(self.payload).encode()
        consumed = False

        async def receive():
            nonlocal consumed
            if not consumed:
                consumed = True
                return {"type": "http.request", "body": body, "more_body": False}
            await asyncio.Event().wait()

        values = {"content-type": "application/json", "authorization": "Bearer " + config.API_KEY, **(headers or {})}
        scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"},
                 "http_version": "1.1", "method": "POST", "scheme": "http", "path": "/v1/chat/completions",
                 "raw_path": b"/v1/chat/completions", "query_string": b"", "root_path": "",
                 "headers": [(k.encode(), v.encode()) for k, v in values.items()],
                 "client": ("127.0.0.1", 1), "server": ("test", 80)}
        return await main.app(scope, receive, send)

    async def test_messages_asgi_sent_text_and_thinking_follow_the_converted_wire(self):
        text, thought = "答🌱", "推理ABC"

        async def upstream(obj, _request):
            if not obj.stream:
                return JSONResponse({"choices": [{"message": {"content": text, "reasoning_content": thought},
                                                  "finish_reason": "stop"}]})
            async def chunks():
                yield ": keep-alive\n\n"
                yield frame(reasoning=thought)
                yield frame(text=text, finish="stop")
                yield resumable.DONE_FRAME
            return StreamingResponse(chunks(), media_type="text/event-stream")

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
            with mock.patch.object(translated_catalog, "available_models", return_value=["gemini-test"]), \
                 mock.patch.object(channel_dispatch, "dispatch_upstream", side_effect=upstream):
                for stream in (False, True):
                    for omit in (False, True):
                        with self.subTest(stream=stream, omit=omit):
                            payload = {**self.payload, "max_tokens": 2048, "stream": stream}
                            if omit:
                                payload["thinking"] = {"type": "enabled", "budget_tokens": 1024, "display": "omitted"}
                            response = await client.post("/v1/messages", json=payload, headers=self.headers)
                            self.assertEqual(response.status_code, 200, response.text)
                            self.assertIn(text, response.text)
                            self.assertEqual(thought in response.text, not omit)
                            trace = self.registry.get(response.headers["x-trace-id"])
                            self.assertEqual(trace.data["content_chars"], len(text))
                            self.assertEqual(trace.data["reasoning_chars"], len(thought))
                            self.assertEqual(trace.data["sent_content_chars"], len(text))
                            self.assertEqual(trace.data["sent_reasoning_chars"], 0 if omit else len(thought))
                            self.assertIn("first_sent_content", trace.timings)
                            self.assertIn("first_sent_reply", trace.timings)

    async def test_disconnect_background_generation_and_replay_have_distinct_lifetimes(self):
        release = asyncio.Event()
        started = asyncio.Event()
        response_headers = {}

        async def upstream(*args):
            async def chunks():
                started.set()
                await release.wait()
                tracking.upstream_chunk()
                yield frame("后台回复", finish="stop")
                yield resumable.DONE_FRAME
            return StreamingResponse(chunks(), media_type="text/event-stream")

        async def broken_send(message):
            if message["type"] == "http.response.start":
                response_headers.update(dict(message["headers"]))
            if message["type"] == "http.response.body":
                await started.wait()
                raise OSError("frontend disappeared")

        with mock.patch.object(channel_dispatch.express_upstream, "chat_completions", side_effect=upstream) as call:
            # B017：断言收窄到实际抛出的 ClientDisconnect（ASGI 断连经中间件归一）
            with self.assertRaises(ClientDisconnect):
                await asyncio.wait_for(self.asgi(broken_send), 2)
            original = self.registry.get(response_headers[b"x-trace-id"].decode())
            self.assertTrue(original.snapshot()["generation_active"])
            self.assertEqual(self.registry.list()["summary"]["background"], 1)
            release.set()
            await asyncio.wait_for(asyncio.gather(*list(self.store._all_pumps)), 2)
            self.assertEqual(original.snapshot()["status"], "succeeded")
            self.assertEqual(original.snapshot()["content_chars"], 4)
            self.assertNotIn("first_sent_content", original.timings)
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
                replay = await client.post("/v1/chat/completions", json=self.payload, headers=self.headers)
            follower = self.registry.get(replay.headers["x-trace-id"])
            self.assertEqual(follower.data["parent_id"], original.id)
            self.assertIn("first_sent_content", follower.timings)
            self.assertEqual(follower.data["generated_frames"], 0)
            self.assertEqual(call.await_count, 1)
            self.assertEqual(self.registry.list()["summary"]["active"], 0)

    async def test_direct_disconnect_cancels_generation_and_releases_counters(self):
        closed = asyncio.Event()

        async def upstream(*args):
            async def chunks():
                try:
                    yield frame("first")
                    await asyncio.Event().wait()
                finally:
                    closed.set()
            return StreamingResponse(chunks(), media_type="text/event-stream")

        async def broken_send(message):
            if message["type"] == "http.response.body" and b'first' in message.get("body", b""):
                raise OSError("send failed")

        with mock.patch.object(channel_dispatch.express_upstream, "chat_completions", side_effect=upstream):
            # B017：断言收窄到实际抛出的 ClientDisconnect（ASGI 断连经中间件归一）
            with self.assertRaises(ClientDisconnect):
                await asyncio.wait_for(self.asgi(broken_send, {"x-resumable": "false"}), 2)
        await asyncio.wait_for(closed.wait(), 1)
        record = self.registry.list()["items"][0]
        self.assertFalse(record["generation_active"])
        self.assertEqual(record["status"], "cancelled")
        self.assertNotIn("first_sent_content", record["timings"])

    async def test_monitor_endpoints_require_console_session_and_correlate_logs(self):
        async def upstream(*args):
            print("diagnostic request marker")
            async def chunks():
                yield frame("answer", finish="stop")
                yield resumable.DONE_FRAME
            return StreamingResponse(chunks(), media_type="text/event-stream")

        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
            for path in ("/api/requests", "/api/requests/unknown"):
                self.assertEqual((await client.get(path)).status_code, 401)
            with mock.patch.object(channel_dispatch.express_upstream, "chat_completions", side_effect=upstream):
                response = await client.post("/v1/chat/completions", json=self.payload, headers={**self.headers, "Origin": "https://frontend.test"})
            request_id = response.headers["x-trace-id"]
            # SEC-P3-1：默认同源部署不附 CORS 头；跨源部署（ALLOWED_ORIGINS
            # 显式放行 frontend.test）浏览器可读 x-trace-id —— 组件级验证。
            self.assertNotIn("access-control-expose-headers", response.headers)
            from fastapi.middleware.cors import CORSMiddleware
            cors_app = CORSMiddleware(
                app=main.app, allow_origins=["https://frontend.test"], allow_credentials=False,
                allow_methods=["*"], allow_headers=["*"],
                expose_headers=["X-Resume-Id", "X-Resumable-Replay", "X-Trace-Id", "Retry-After"])
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=cors_app), base_url="http://test") as cors_client:
                with mock.patch.object(channel_dispatch.express_upstream, "chat_completions", side_effect=upstream):
                    cors_response = await cors_client.post("/v1/chat/completions", json=self.payload,
                                                           headers={**self.headers, "Origin": "https://frontend.test"})
            self.assertIn("x-trace-id", cors_response.headers["access-control-expose-headers"].lower())
            client.cookies.set(console_auth.AUTH_COOKIE, console_auth.issue_session())
            detail = (await client.get("/api/requests/" + request_id)).json()
            self.assertEqual(detail["model"], "gemini-test")
            self.assertEqual(detail["status"], "succeeded")
            self.assertTrue(any("diagnostic request marker" in entry["message"] for entry in detail["logs"]))
            self.assertEqual((await client.get("/api/requests", params={"q": request_id})).json()["total"], 1)
            self.assertEqual((await client.get("/api/requests/unknown")).status_code, 404)

    async def test_concurrent_requests_and_thread_logs_remain_isolated(self):
        release, first_headers = asyncio.Event(), asyncio.Event()

        async def upstream(obj, request):
            name = obj.messages[0].content
            await asyncio.to_thread(print, f"thread marker: {name}")
            async def chunks():
                if name == "hi":
                    await release.wait()
                yield frame(name, finish="stop")
                yield resumable.DONE_FRAME
            return StreamingResponse(chunks(), media_type="text/event-stream")

        async def send(message):
            if message["type"] == "http.response.start":
                first_headers.set()

        with mock.patch.object(channel_dispatch.express_upstream, "chat_completions", side_effect=upstream):
            first = asyncio.create_task(self.asgi(send))
            try:
                await asyncio.wait_for(first_headers.wait(), 2)
                short = dict(self.payload, messages=[{"role": "user", "content": "short"}])
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
                    response = await asyncio.wait_for(client.post("/v1/chat/completions", json=short, headers=self.headers), 2)
                self.assertEqual(response.status_code, 200)
                self.assertFalse(first.done())
                self.assertEqual(self.registry.list()["summary"]["generations"], 1)
                self.assertEqual(self.registry.list()["summary"]["connections"], 1)
            finally:
                release.set()
                await asyncio.wait_for(first, 2)
        traces = [self.registry.get(row["id"]) for row in self.registry.list()["items"]]
        for trace in traces:
            markers = [line["message"] for line in trace.logs if "thread marker:" in line["message"]]
            self.assertEqual(len(markers), 1)
            self.assertIn(trace.id, markers[0])
        self.assertEqual(self.registry.list()["summary"]["active"], 0)

    async def test_native_route_retries_and_records_first_text(self):
        calls = 0
        def respond(request):
            nonlocal calls
            calls += 1
            if calls == 1:
                return httpx.Response(429, json={"error": {"code": 429, "message": "busy"}})
            payload = {"candidates": [{"content": {"parts": [{"text": "native text"}]}, "finishReason": "STOP"}]}
            return httpx.Response(200, content='data: ' + json.dumps(payload) + '\n\n', headers={"content-type": "text/event-stream"})

        manager = SimpleNamespace(get_total_keys=lambda: 1,
                                  get_express_record=lambda **kwargs: {"key": "fake-key", "project_id": "fake-project"})
        settings = dict(config.DEFAULT_SETTINGS, retry_max=1, retry_backoff_seconds=0, express_location="")
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as upstream:
            with mock.patch.object(main.app.state, "express_key_manager", manager), \
                 mock.patch.object(auth, "API_KEY", "native-client"), \
                 mock.patch.object(native_passthrough, "passthrough_client_pool", SimpleNamespace(get=lambda *args: upstream)), \
                 mock.patch.object(gemini_native.app_state, "get_settings", return_value=settings), \
                 saved_settings(gemini_native.app_state, settings):
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
                    response = await client.post('/v1beta/models/gemini-test:streamGenerateContent?alt=sse',
                                                 headers={"x-goog-api-key": "native-client"}, json={"contents": []})
        self.assertEqual(response.status_code, 200)
        trace = self.registry.get(response.headers["x-trace-id"])
        self.assertEqual(trace.data["protocol"], "gemini")
        self.assertEqual(trace.data["attempts"], 2)
        self.assertEqual(trace.data["retries"], 1)
        self.assertEqual(trace.data["content_chars"], 11)
        self.assertIn("first_content", trace.timings)
        self.assertIn("first_sent_content", trace.timings)
        self.assertEqual(trace.snapshot()["status"], "succeeded")

    async def test_sdk_retry_has_attempts_first_chunk_and_usage_without_usage_tail(self):
        trace = self.registry.create("/chat")
        token = tracking.current_trace.set(trace)
        self.addCleanup(tracking.current_trace.reset, token)
        calls = 0
        stats = ProxyStats()

        async def generate(**kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                error = RuntimeError("quota busy")
                error.code = 429
                raise error
            async def chunks():
                yield types.GenerateContentResponse(candidates=[types.Candidate(
                    content=types.Content(parts=[types.Part(text="hello")]), finish_reason="STOP")],
                    usage_metadata=types.GenerateContentResponseUsageMetadata(prompt_token_count=10, candidates_token_count=5))
            return chunks()

        client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(generate_content_stream=generate)))
        obj = api_helpers.OpenAIRequest(**self.payload)
        settings = {"fake_streaming": False, "retry_max": 1, "retry_backoff_seconds": 0, "retry_jitter_seconds": 0}
        with mock.patch.object(api_helpers, "stats", stats), saved_settings(api_helpers.app_state, settings):
            response = await api_helpers.execute_gemini_call(client, obj.model, lambda messages: [], {}, obj)
            async for _ in response.body_iterator:
                pass
        self.assertEqual(trace.data["attempts"], 2)
        self.assertEqual(trace.data["retries"], 1)
        self.assertIn("first_upstream", trace.timings)
        self.assertEqual(trace.data["usage"]["prompt_tokens"], 10)
        self.assertTrue(any(e["kind"] == "retry_wait" for e in trace.events))


if __name__ == "__main__":
    unittest.main()
