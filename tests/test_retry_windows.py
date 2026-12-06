"""First model reply deadlines and reconnect windows, without upstream traffic."""
from settings_fixture import saved_settings
import asyncio
import json
from types import SimpleNamespace
import unittest
from unittest import mock


import httpx
from google.genai import types

import upstreams.express_pipeline as api_helpers
import config
import first_reply
import main
import middleware
import request_tracking
import retry_policy
import resumable
from logger import ProxyStats
from request_connection import ClientConnection
import auth
from routes import gemini_native
from upstreams import native_passthrough
from settings_validation import validate_settings_patch
from upstreams import cookie_transport


def text_chunk(text="answer", thought=False, finish="STOP"):
    return types.GenerateContentResponse(candidates=[types.Candidate(
        content=types.Content(parts=[types.Part(text=text, thought=thought)]), finish_reason=finish)])


class FirstReplyTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.settings = dict(config.DEFAULT_SETTINGS, retry_max=1, retry_backoff_seconds=0,
                             retry_jitter_seconds=0, fake_streaming=False, fake_streaming_interval=0)
        self.stats = ProxyStats()
        for patch in (
            mock.patch.object(first_reply, "timeout_seconds", return_value=.02),
            # The SDK adapter imports this function into its own module. Follow
            # the shared mock dynamically so per-test overrides to zero still
            # disable deadlines instead of waiting for the real 15s default.
            mock.patch.object(api_helpers, "timeout_seconds",
                              side_effect=lambda model: first_reply.timeout_seconds(model)),
            mock.patch.object(cookie_transport, "timeout_seconds",
                              side_effect=lambda model: first_reply.timeout_seconds(model)),
            mock.patch.object(api_helpers, "stats", self.stats),
            saved_settings(api_helpers.app_state, self.settings),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    async def stream(self, generate):
        client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(generate_content_stream=generate)))
        obj = api_helpers.OpenAIRequest(model="gemini-test", messages=[], stream=True)
        response = await api_helpers.execute_gemini_call(client, obj.model, lambda messages: [], {}, obj)
        return ''.join([chunk async for chunk in response.body_iterator])

    async def native_request(self, respond, query="?alt=sse"):
        manager = SimpleNamespace(get_total_keys=lambda: 1, get_express_record=lambda **kwargs: {"key": "fake", "project_id": "p"})
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as upstream:
            with mock.patch.object(main.app.state, "express_key_manager", manager), \
                 mock.patch.object(auth, "API_KEY", "test-client"), \
                 mock.patch.object(native_passthrough, "passthrough_client_pool", SimpleNamespace(get=lambda *args: upstream)), \
                 mock.patch.object(gemini_native.app_state, "get_settings", return_value=self.settings):
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url="http://test") as client:
                    return await asyncio.wait_for(client.post('/v1beta/models/gemini-test:streamGenerateContent' + query,
                        headers={"x-goog-api-key": "test-client"}, json={"contents": []}), 1)

    async def test_inner_network_timeout_is_not_misreported_as_first_reply_deadline(self):
        trace = request_tracking.RequestTrace('/test')
        token = request_tracking.current_trace.set(trace)
        error = TimeoutError('inner pool timeout')
        async def call():
            raise error
        try:
            with self.assertRaises(TimeoutError) as caught:
                await first_reply.FirstReplyGuard('gemini-test').wait(call())
        finally:
            request_tracking.current_trace.reset(token)
        self.assertIs(caught.exception, error)
        self.assertTrue(retry_policy.is_retryable_exception(error))
        self.assertFalse(any(event['kind'] == 'first_reply_timeout' for event in trace.events))

    async def test_disabled_deadline_still_discards_metadata_and_retries_before_output(self):
        calls = 0
        async def generate(**kwargs):
            nonlocal calls
            calls += 1
            async def chunks():
                if calls == 1:
                    yield types.GenerateContentResponse(candidates=[types.Candidate(
                        content=types.Content(parts=[types.Part(thought_signature=b"discard-me")]))])
                    raise httpx.ReadTimeout('network timeout')
                yield text_chunk()
            return chunks()
        with mock.patch.object(first_reply, "timeout_seconds", return_value=0):
            body = await self.stream(generate)
        self.assertEqual(calls, 2)
        self.assertNotIn('ZGlzY2FyZC1tZQ==', body)
        self.assertIn('answer', body)

    async def test_single_key_first_reply_timeout_closes_before_retry(self):
        calls, closed = 0, asyncio.Event()
        async def generate(**kwargs):
            nonlocal calls
            calls += 1
            if calls > 1:
                self.assertTrue(closed.is_set())
            async def chunks():
                if calls == 1:
                    try:
                        await asyncio.Event().wait()
                    finally:
                        closed.set()
                yield text_chunk()
            return chunks()
        body = await self.stream(generate)
        self.assertEqual(calls, 2)
        self.assertEqual(self.stats.retry_counts, 1)
        self.assertIn('answer', body)
        self.assertNotIn('"error"', body)

    async def test_thought_is_first_reply_and_does_not_time_out_waiting_for_body(self):
        generate = mock.AsyncMock()
        async def chunks():
            yield text_chunk("thinking", thought=True, finish=None)
            await asyncio.sleep(.05)
            yield text_chunk()
        generate.return_value = chunks()
        body = await self.stream(generate)
        self.assertIn('"reasoning_content": "thinking"', body)
        self.assertIn('answer', body)
        self.assertEqual(generate.await_count, 1)

    async def test_usage_and_signature_only_do_not_satisfy_first_reply(self):
        calls = 0
        async def generate(**kwargs):
            nonlocal calls
            calls += 1
            async def chunks():
                if calls == 1:
                    yield types.GenerateContentResponse(candidates=[types.Candidate(
                        content=types.Content(parts=[types.Part(thought_signature=b"discard-me")]))])
                    while True:
                        yield types.GenerateContentResponse(usage_metadata=types.GenerateContentResponseUsageMetadata(prompt_token_count=2))
                        await asyncio.sleep(.003)
                yield text_chunk()
            return chunks()
        body = await self.stream(generate)
        self.assertEqual(calls, 2)
        self.assertNotIn('ZGlzY2FyZC1tZQ==', body)
        self.assertIn('answer', body)

    async def test_deadline_disabled_keeps_slow_first_reply(self):
        async def generate(**kwargs):
            async def chunks():
                await asyncio.sleep(.04)
                yield text_chunk()
            return chunks()
        with mock.patch.object(first_reply, "timeout_seconds", return_value=0):
            body = await self.stream(generate)
        self.assertIn('answer', body)
        self.assertEqual(self.stats.retry_counts, 0)

    async def test_retry_budget_exhaustion_returns_504_and_done(self):
        calls = 0
        async def generate(**kwargs):
            nonlocal calls
            calls += 1
            async def chunks():
                await asyncio.Event().wait()
                yield text_chunk()
            return chunks()
        body = await self.stream(generate)
        self.assertEqual(calls, 2)
        self.assertIn('"code": 504', body)
        self.assertIn('data: [DONE]', body)
        self.assertEqual(self.stats.retry_counts, 1)

    async def test_tool_call_is_first_reply(self):
        async def generate(**kwargs):
            async def chunks():
                yield types.GenerateContentResponse(candidates=[types.Candidate(content=types.Content(parts=[
                    types.Part(function_call=types.FunctionCall(name="weather", args={"city": "NYC"}))]))])
                await asyncio.sleep(.04)
                yield types.GenerateContentResponse(candidates=[types.Candidate(finish_reason="STOP")])
            return chunks()
        body = await self.stream(generate)
        self.assertIn('"name": "weather"', body)
        self.assertNotIn('"error"', body)
        self.assertEqual(self.stats.retry_counts, 0)

    async def test_nonstream_and_fake_stream_skip_first_reply_window(self):
        """整取路径（非流式 / 假流式）不参与首回复计时（2026-11 语义）：
        窗口远小于上游耗时时不超时、不重试、一次成功——首回复窗口只
        约束真流式（首个有效分片），整取要等完整响应才有首回复可言，
        把窗口套上去等于用 15s 卡整段生成时间（慢思考/长输出必 504）。"""
        for stream in (False, True):
            calls = 0
            async def generate(**kwargs):
                nonlocal calls
                calls += 1
                await asyncio.sleep(.3)  # 远超 0.02s 窗口；完整响应最后才到
                return text_chunk()
            client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(generate_content=generate)))
            obj = api_helpers.OpenAIRequest(model="gemini-test", messages=[], stream=stream)
            self.settings["fake_streaming"] = True
            response = await api_helpers.execute_gemini_call(client, obj.model, lambda messages: [], {}, obj)
            body = ''.join([chunk async for chunk in response.body_iterator]) if stream else response.body.decode()
            self.assertIn('answer', body)
            self.assertEqual(calls, 1)
            self.assertEqual(self.stats.retry_counts, 0)

    async def test_cookie_timeout_becomes_retryable_event_and_closes_source(self):
        closed = asyncio.Event()
        async def source(*args, **kwargs):
            try:
                yield "usage", {"promptTokenCount": 1}
                await asyncio.Event().wait()
            finally:
                closed.set()
        with mock.patch.object(cookie_transport, "_execute_stream_request_generator_raw", side_effect=source):
            events = [item async for item in cookie_transport.stream_events(None, {}, {}, model="gemini-test")]
        self.assertTrue(closed.is_set())
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0][0], 'retryable_error')
        self.assertEqual(events[0][1].status_code, 504)

    async def test_native_stream_timeout_retries_and_thought_accepts_deadline(self):
        calls, closed = 0, asyncio.Event()
        class NativeBytes(httpx.AsyncByteStream):
            def __init__(self, first):
                self.first = first
            async def __aiter__(self):
                if self.first:
                    await asyncio.Event().wait()
                yield b'data: {"candidates":[{"content":{"parts":[{"text":"thinking","thought":true}]}}]}\n\n'
                await asyncio.sleep(.04)
                yield b'data: {"candidates":[{"content":{"parts":[{"text":"answer"}]},"finishReason":"STOP"}]}\n\n'
            async def aclose(self):
                if self.first:
                    closed.set()
        def respond(request):
            nonlocal calls
            calls += 1
            if calls > 1:
                self.assertTrue(closed.is_set())
            return httpx.Response(200, stream=NativeBytes(calls == 1), headers={"content-type": "text/event-stream"})
        response = await self.native_request(respond)
        self.assertEqual(calls, 2)
        self.assertIn('thinking', response.text)
        self.assertIn('answer', response.text)

    async def test_native_terminal_prompt_block_is_not_replayed_waiting_for_eof(self):
        payload = b'{"promptFeedback":{"blockReason":"SAFETY","blockReasonMessage":"Original decision"}}'
        for query, content_type, head, tail in (
                ("?alt=sse", "text/event-stream", b"data: " + payload + b"\n\n", b""),
                ("", "application/json", b"[" + payload, b"]")):
            with self.subTest(query=query):
                calls = []
                class Blocked(httpx.AsyncByteStream):
                    async def __aiter__(self):
                        yield head
                        # EOF/array closure arrives after the first-token deadline.
                        await asyncio.sleep(.08)
                        if tail:
                            yield tail

                def respond(request):
                    calls.append(request)
                    return httpx.Response(200, stream=Blocked(), headers={"content-type": content_type})

                response = await self.native_request(respond, query=query)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(len(calls), 1)
                if query:
                    self.assertIn(head, response.content)
                    self.assertNotIn(b'"error"', response.content)
                else:
                    self.assertEqual(response.content, head + tail)

    def test_native_prompt_block_releases_only_the_gate_not_first_token_telemetry(self):
        trace = request_tracking.RequestTrace("/native")
        token = request_tracking.current_trace.set(trace)
        self.addCleanup(request_tracking.current_trace.reset, token)
        guard = first_reply.FirstReplyGuard("test", seconds=1)
        state = native_passthrough.NativeStreamState(guard)
        for unconfirmed in (None, {}, "BLOCKED_REASON_UNSPECIFIED", "UNRECOGNIZED", 1):
            state.inspect({"promptFeedback": {"blockReason": unconfirmed}})
            self.assertFalse(guard.ready)
        state.inspect({"promptFeedback": {"blockReason": "SAFETY"}})
        self.assertTrue(guard.ready)
        self.assertIsNone(trace.data["first_reply_deadline"])
        self.assertNotIn("first_reply", trace.timings)

    async def test_native_error_before_first_reply_keeps_status_payload_and_retry_after(self):
        for timeout in (0, .02):
            for code in (400, 429):
                with self.subTest(timeout=timeout, code=code):
                    calls, closed = 0, set()
                    payload = {"error": {"code": code, "message": "original upstream error", "details": [{"reason": "test"}]}}
                    class NativeErrorBytes(httpx.AsyncByteStream):
                        def __init__(self, call):
                            self.call = call
                        async def __aiter__(self):
                            yield b'data: ' + json.dumps(payload).encode() + b'\n\n'
                        async def aclose(self):
                            closed.add(self.call)
                    def respond(request):
                        nonlocal calls
                        if calls:
                            self.assertIn(calls, closed)
                        calls += 1
                        return httpx.Response(200, stream=NativeErrorBytes(calls),
                            headers={"content-type": "text/event-stream", "retry-after": "0"})
                    with mock.patch.object(first_reply, 'timeout_seconds', return_value=timeout), \
                         mock.patch.object(native_passthrough, '_retry_delay', wraps=native_passthrough._retry_delay) as delay:
                        response = await self.native_request(respond)
                    self.assertEqual(response.status_code, code)
                    self.assertEqual(response.json(), payload)
                    self.assertEqual(response.headers['retry-after'], '0')
                    self.assertEqual(calls, 2 if code == 429 else 1)
                    if code == 429:
                        self.assertEqual(delay.call_args.args[0], '0')

    async def test_native_json_array_metadata_is_not_reply_and_split_utf8_is_preserved(self):
        class NativeBytes(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b'[{"usageMetadata":{"promptTokenCount":1}},'
                yield b'{"candidates":[{"content":{"parts":[{"text":"\xe6'
                yield b'\x80\x9d\xe8\x80\x83","thought":true}]},"finishReason":"STOP"}]}'
                await asyncio.sleep(.04)
                yield b']'
        response = httpx.Response(200, stream=NativeBytes())
        guard = first_reply.FirstReplyGuard('gemini-test')
        source = native_passthrough.native_json_chunks(response, guard)
        stream = await guard.prefetch(source, lambda _chunk: guard.ready)
        self.assertTrue(guard.ready)
        body = b''.join([part async for part in stream])
        self.assertIn('思考', body.decode())
        self.assertTrue(body.endswith(b']'))
        await stream.aclose()

        class OnlyMetadata(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b'[{"usageMetadata":{"promptTokenCount":1}},'
                await asyncio.Event().wait()
        response = httpx.Response(200, stream=OnlyMetadata())
        guard = first_reply.FirstReplyGuard('gemini-test')
        with self.assertRaises(first_reply.FirstReplyTimeout):
            await guard.prefetch(native_passthrough.native_json_chunks(response, guard), lambda _chunk: guard.ready)


class ReconnectTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.store = resumable.ResumableStore()
        self.addAsyncCleanup(self.store.aclose)
        patch = mock.patch.object(resumable, "disconnect_grace_seconds", return_value=10)
        patch.start()
        self.addCleanup(patch.stop)

    async def buffer(self):
        return (await self.store.get_or_create_request("same", model="m", kind="stream", fingerprint_key="fingerprint"))[0]

    async def test_within_window_reuses_and_last_reader_starts_clock(self):
        buf = await self.buffer()
        first, second = ClientConnection(), ClientConnection()
        buf.attach_client(first)
        buf.attach_client(second)
        first.finish(True)
        self.assertIsNone(buf.last_disconnect_monotonic)
        self.assertIs(await self.buffer(), buf)
        second.finish(True)
        self.assertIsNotNone(buf.last_disconnect_monotonic)
        self.assertIs(await self.buffer(), buf)
        third = ClientConnection()
        buf.attach_client(third)
        self.assertIsNone(buf.last_disconnect_monotonic)

    async def test_expired_request_cancels_old_and_admits_one_new_generation(self):
        buf = await self.buffer()
        connection = ClientConnection()
        buf.attach_client(connection)
        started, closed = asyncio.Event(), asyncio.Event()
        async def worker():
            try:
                started.set()
                await asyncio.Event().wait()
            finally:
                closed.set()
        task = asyncio.create_task(worker())
        self.store.register_pump(buf.id, task, buffer=buf)
        await started.wait()
        connection.finish(True)
        buf.last_disconnect_monotonic -= 11
        first, second = await asyncio.gather(self.buffer(), self.buffer())
        self.assertTrue(closed.is_set())
        self.assertIs(first, second)
        self.assertNotEqual(first.id, buf.id)
        self.assertIs(await self.store.get_exact(buf.id), buf)  # bounded receipt remains gone (410)
        self.assertTrue(buf.resume_expired())
        self.assertEqual(buf.status_code, 410)

    async def test_zero_grace_replaces_immediately_and_delivered_idempotency_is_retained(self):
        buf = await self.buffer()
        connection = ClientConnection()
        buf.attach_client(connection)
        with mock.patch.object(resumable, "disconnect_grace_seconds", return_value=0):
            connection.finish(True)
            fresh = await self.buffer()
        self.assertNotEqual(buf.id, fresh.id)
        fresh.mark_delivered()
        same, new = await self.store.get_or_create_request("same", model="m", kind="stream", fingerprint_key="fingerprint", idempotent=True)
        self.assertIs(same, fresh)
        self.assertFalse(new)

    async def test_late_client_registration_uses_observed_disconnect_time_and_fixed_window(self):
        buf = await self.buffer()
        connection = ClientConnection()
        connection.finish(True)
        connection.disconnected_monotonic -= 11
        buf.attach_client(connection)
        with mock.patch.object(resumable, "disconnect_grace_seconds", return_value=100):
            self.assertTrue(buf.resume_expired())
            self.assertNotEqual((await self.buffer()).id, buf.id)

    async def test_replacement_is_attributed_to_old_trace(self):
        owner, incoming = request_tracking.RequestTrace('/old'), request_tracking.RequestTrace('/new')
        token = request_tracking.current_trace.set(owner)
        try:
            buf = await self.buffer()
        finally:
            request_tracking.current_trace.reset(token)
        connection = ClientConnection()
        buf.attach_client(connection)
        connection.finish(True)
        buf.last_disconnect_monotonic -= 11
        token = request_tracking.current_trace.set(incoming)
        try:
            await self.buffer()
        finally:
            request_tracking.current_trace.reset(token)
        self.assertEqual(owner.data['outcome'], 'cancelled')
        self.assertIsNone(incoming.data['outcome'])
        self.assertEqual(len(incoming.logs), 0)

    async def test_explicit_expiry_is_repeatable_and_blocks_overlapping_replacement(self):
        connection = ClientConnection()

        async def resolve(headers=None, *, owner="key", body="body", client=None):
            request = SimpleNamespace(headers=headers or {}, query_params={},
                                      scope={"state": {"client_connection": client}})
            return await resumable.resolve_buffer(self.store, request, owner, body, model="m", kind="stream")

        old, _, _, _ = await resolve(client=connection)
        closed, draining, release, started = (asyncio.Event() for _ in range(4))

        async def upstream():
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                draining.set()
                await release.wait()
                closed.set()

        task = asyncio.create_task(upstream())
        self.store.register_pump(old.id, task, buffer=old)
        await started.wait()
        connection.finish(True)
        old.last_disconnect_monotonic -= 11
        cursor = {"x-resume-id": old.id, "last-event-id": "0"}

        async def stale_status(expected, **kwargs):
            with self.assertRaises(resumable.ResumeRequestError) as error:
                await resolve(cursor, **kwargs)
            self.assertEqual(error.exception.code, expected)

        try:
            await stale_status(410)
            await asyncio.wait_for(draining.wait(), 1)
            await stale_status(410)
            await stale_status(404, owner="different")
            await stale_status(409, body="different")
            old.mark_delivered()  # A delayed delivery acknowledgement cannot revive the receipt.
            await stale_status(410)
            # A timed-out waiter, unrelated capacity pressure and a TTL sweep
            # must not unlink the draining owner, even after its normal lifetime.
            with mock.patch.object(resumable, "SETUP_CLOSE_TIMEOUT_SECONDS", 0.02), \
                    mock.patch.object(resumable, "max_streams", return_value=1):
                with self.assertRaises(resumable.BufferCapacityError):
                    await resolve()
                old.finished_monotonic -= 3600
                self.assertEqual(await self.store.sweep(), 0)
                with self.assertRaises(resumable.BufferCapacityError):
                    await resolve(body="unrelated")
            first = asyncio.create_task(resolve())
            second = asyncio.create_task(resolve())
            await asyncio.sleep(0)  # both reached the old pump before we release it
            self.assertFalse(first.done() or second.done())
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)
        results = await asyncio.gather(first, second)
        self.assertTrue(closed.is_set())
        self.assertEqual(sum(new for _, new, _, _ in results), 1)
        self.assertIs(results[0][0], results[1][0])
        self.assertNotEqual(results[0][0].id, old.id)
        await stale_status(410)
        await stale_status(404, owner="different")
        self.assertEqual(await self.store.sweep(), 1)
        await stale_status(404)
        self.assertIs((await resolve())[0], results[0][0])  # old eviction preserves the new mapping

    async def test_cancelled_replacement_waiter_does_not_remove_old_guard(self):
        buf = await self.buffer()
        connection = ClientConnection()
        buf.attach_client(connection)
        cleanup_started, cleanup_release, started = asyncio.Event(), asyncio.Event(), asyncio.Event()
        async def worker():
            try:
                started.set()
                await asyncio.Event().wait()
            finally:
                cleanup_started.set()
                await cleanup_release.wait()
        task = asyncio.create_task(worker())
        self.store.register_pump(buf.id, task, buffer=buf)
        await started.wait()
        connection.finish(True)
        buf.last_disconnect_monotonic -= 11
        replace = asyncio.create_task(self.buffer())
        await cleanup_started.wait()
        replace.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await replace
        try:
            self.assertEqual([meta["id"] for meta in await self.store.list_meta()], [buf.id])
            next_attempt = asyncio.create_task(self.buffer())
            await asyncio.sleep(0)
            self.assertFalse(next_attempt.done())
        finally:
            cleanup_release.set()
            await asyncio.gather(task, return_exceptions=True)
        self.assertNotEqual((await next_attempt).id, buf.id)


class ConnectionAndSettingsTests(unittest.IsolatedAsyncioTestCase):
    async def test_receive_transport_failure_is_reported_as_disconnect(self):
        connection = ClientConnection()
        callback = mock.Mock()
        async def receive():
            raise OSError('socket closed')
        receiver = middleware.ConnectionReceiver(receive, connection, callback)
        await receiver.watch()
        self.assertTrue(connection.disconnected)
        callback.assert_called_once()

    def test_native_image_counts_as_generated_and_sent_first_reply(self):
        trace = request_tracking.RequestTrace('/native')
        payload = {'candidates': [{'content': {'parts': [{'inlineData': {'mimeType': 'image/png', 'data': 'test'}}]}}]}
        trace.inspect_payload(payload)
        trace.inspect_payload(payload, sent=True)
        self.assertIn('first_reply', trace.timings)
        self.assertIn('first_sent_reply', trace.timings)
        self.assertNotIn('first_content', trace.timings)

    async def test_disconnect_is_visible_while_application_is_still_waiting(self):
        registry, stats = request_tracking.RequestRegistry(), ProxyStats()
        incoming = asyncio.Queue()
        await incoming.put({"type": "http.request", "body": b"one", "more_body": True})
        await incoming.put({"type": "http.request", "body": b"two", "more_body": False})
        started, release = asyncio.Event(), asyncio.Event()
        async def app(scope, receive, send):
            body = (await receive())["body"] + (await receive())["body"]
            self.assertEqual(body, b"onetwo")
            trace = request_tracking.current_trace.get()
            trace.start_generation()
            started.set()
            await release.wait()
            trace.end_generation()
        async def send(message):
            pass
        with mock.patch.object(middleware, "request_registry", registry):
            task = asyncio.create_task(middleware.StatsMiddleware(app, stats)(
                {"type": "http", "method": "POST", "path": "/v1/chat/completions", "query_string": b"",
                 "headers": [(b"authorization", b"Bearer " + config.API_KEY.encode())]}, incoming.get, send))
            try:
                await asyncio.wait_for(started.wait(), 1)
                await incoming.put({"type": "http.disconnect"})
                for _ in range(50):
                    if registry.list()["summary"]["connections"] == 0:
                        break
                    await asyncio.sleep(.001)
                self.assertFalse(task.done())
                self.assertEqual(registry.list()["summary"]["background"], 1)
                self.assertIsNotNone(registry.list()["items"][0]["disconnected_at"])
            finally:
                release.set()
                await task

    def test_settings_validate_and_model_override_zero_is_supported(self):
        for key in ('first_reply_timeout_seconds', 'resumable_disconnect_grace_seconds'):
            for value in (0, .5, 10, 7200):
                self.assertIsNone(validate_settings_patch({key: value}))
            for value in (-1, float('nan'), True, 7201):
                self.assertIsNotNone(validate_settings_patch({key: value}))
        with mock.patch.object(first_reply.app_state, 'get_model_settings', return_value={'first_reply_timeout_seconds': 0}):
            self.assertEqual(first_reply.timeout_seconds('model-override'), 0)


if __name__ == '__main__':
    unittest.main()
