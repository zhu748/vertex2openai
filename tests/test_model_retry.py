"""模型请求与重试边界回归：模拟 SDK、HTTP 和 Key 池，无外网调用。"""
from settings_fixture import saved_settings
from response_harness import image_generation
import asyncio
from contextlib import asynccontextmanager
import json
from types import SimpleNamespace
import unittest
from unittest import mock


import httpx
from curl_cffi.requests.exceptions import Timeout as CurlTimeout
from google.genai import types
from google import genai

import upstreams.express_pipeline as api_helpers
from upstreams.express_response import sse_frame  # noqa: E402
import express_endpoint
import retry_policy
import upstream_errors
import config
from express_key_manager import ExpressKeyManager
from logger import ProxyStats
from request_tracking import RequestTrace, current_trace
from retry_policy import retry_delay
from upstreams import express_sdk
from upstreams import cookie_transport, cookie_delivery, cookie_proxy
from http_options import get_http_options


def api_error(code, message="upstream error", headers=None):
    error = Exception(message)
    error.code = code
    error.response = httpx.Response(code, headers=headers or {})
    return error


def text_response(text="answer"):
    return types.GenerateContentResponse(candidates=[types.Candidate(
        content=types.Content(role="model", parts=[types.Part(text=text)]), finish_reason="STOP")])


class StreamRetryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.stats = ProxyStats()
        self.settings = {"retry_max": 1, "retry_backoff_seconds": 0,
                         "fake_streaming": False, "fake_streaming_interval": 0}
        for patch in (
            mock.patch.object(api_helpers, "stats", self.stats),
            saved_settings(api_helpers.app_state, self.settings),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    async def stream(self, factory, prefill="", **kwargs):
        client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(generate_content_stream=factory)))
        obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[], stream=True)
        result = await api_helpers.execute_gemini_call(
            client, obj.model, lambda messages: [], {}, obj, prefill_text=prefill, **kwargs)
        return "".join([chunk async for chunk in result.body_iterator])

    async def test_prefill_does_not_disable_retry_before_upstream_content(self):
        calls = []

        async def factory(**kwargs):
            calls.append(kwargs)

            async def iterate():
                if len(calls) == 1:
                    raise api_error(429)
                yield text_response()
            return iterate()

        body = await self.stream(factory, prefill="prefix:")
        self.assertEqual(len(calls), 2)
        self.assertEqual(body.count("prefix:"), 1)
        self.assertIn("answer", body)
        self.assertEqual(self.stats.retry_counts, 1)

    async def test_usage_only_chunk_does_not_disable_retry(self):
        calls = []

        async def factory(**kwargs):
            calls.append(kwargs)

            async def iterate():
                if len(calls) == 1:
                    yield types.GenerateContentResponse(usage_metadata=types.GenerateContentResponseUsageMetadata(prompt_token_count=2))
                    raise api_error(503)
                yield text_response()
            return iterate()

        body = await self.stream(factory)
        self.assertEqual(len(calls), 2)
        self.assertIn("answer", body)

    async def test_error_after_content_is_reported_without_replaying(self):
        calls = []

        async def factory(**kwargs):
            calls.append(kwargs)

            async def iterate():
                yield text_response("partial")
                raise api_error(429)
            return iterate()

        body = await self.stream(factory)
        errors = [json.loads(line[6:])["error"] for line in body.splitlines()
                  if line.startswith("data: {") and "error" in json.loads(line[6:])]
        self.assertEqual(len(calls), 1)
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0]["code"], 429)
        self.assertEqual(self.stats.error_requests, 1)

    async def test_finish_only_response_is_not_a_successful_answer(self):
        for reason in ("STOP", "MAX_TOKENS"):
            with self.subTest(reason=reason):
                async def factory(**kwargs):
                    async def iterate():
                        yield types.GenerateContentResponse(candidates=[types.Candidate(finish_reason=reason)])
                    return iterate()

                generate = mock.AsyncMock(side_effect=factory)
                body = await self.stream(generate)
                errors = [json.loads(line[6:])["error"] for line in body.splitlines()
                          if line.startswith("data: {") and "error" in json.loads(line[6:])]
                first_data = next(json.loads(line[6:]) for line in body.splitlines() if line.startswith("data: {"))
                self.assertIn("error", first_data)
                self.assertIn('"code": 502', body)
                self.assertIn("没有正文、思考或工具调用", errors[0]["message"])
                self.assertIn("data: [DONE]", body)
                self.assertEqual(generate.await_count, 1)
                self.assertEqual(self.stats.success_requests, 0)
                if reason == "MAX_TOKENS":
                    self.assertIn("输出 token 上限", errors[0]["message"])

    async def test_signature_only_response_is_not_a_successful_answer(self):
        async def factory(**kwargs):
            async def iterate():
                yield types.GenerateContentResponse(candidates=[types.Candidate(
                    content=types.Content(parts=[types.Part(thought_signature=b"signature")]), finish_reason="STOP")])
            return iterate()

        body = await self.stream(factory)
        self.assertIn('"code": 502', body)

    async def test_thought_only_response_is_preserved_with_diagnostic(self):
        async def factory(**kwargs):
            async def iterate():
                yield types.GenerateContentResponse(candidates=[types.Candidate(
                    content=types.Content(parts=[types.Part(text="thinking", thought=True)]), finish_reason="MAX_TOKENS")])
            return iterate()

        with mock.patch("builtins.print") as output, mock.patch.object(api_helpers.log, "warn") as warned:
            body = await self.stream(factory)
        self.assertIn('"reasoning_content": "thinking"', body)
        self.assertNotIn('"error":', body)
        self.assertTrue(any("上游仅返回思考" in str(call) for call in output.call_args_list + warned.call_args_list))

    async def test_content_filter_can_end_without_text(self):
        async def factory(**kwargs):
            async def iterate():
                yield types.GenerateContentResponse(candidates=[types.Candidate(finish_reason="SAFETY")])
            return iterate()

        body = await self.stream(factory)
        self.assertIn('"finish_reason": "content_filter"', body)
        self.assertNotIn('"error":', body)

    async def test_permanent_status_overrides_quota_text(self):
        for code in (400, 401, 403, 404):
            self.assertFalse(retry_policy.is_retryable_exception(api_error(code, "quota model-429")))

    async def test_no_enabled_key_stops_retry_without_counting_unsent_attempts(self):
        for mode in ("json", "stream", "fake"):
            with self.subTest(mode=mode):
                self.settings.update(retry_max=5, fake_streaming=mode == "fake")
                error = api_error(429)
                generate = mock.AsyncMock(side_effect=error)
                select = mock.AsyncMock(return_value=None)
                models = SimpleNamespace(generate_content=generate, generate_content_stream=generate)
                client = SimpleNamespace(aio=SimpleNamespace(models=models))
                obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[], stream=mode != "json")
                call = api_helpers.execute_gemini_call(
                    client, obj.model, lambda _: [], {}, obj, retry_target_factory=select)
                if obj.stream:
                    response = await call
                    body = "".join([chunk async for chunk in response.body_iterator])
                    self.assertIn('"code": 429', body)
                    self.assertEqual(body.count("[DONE]"), 1)
                else:
                    with self.assertRaises(type(error)) as raised:
                        await call
                    self.assertIs(raised.exception, error)
                self.assertEqual(generate.await_count, 1)
                select.assert_awaited_once_with(error=error)
                self.assertEqual(self.stats.retry_counts, 0)

    async def test_failed_key_preparation_spends_budget_but_does_not_count_a_send(self):
        for mode in ("json", "stream", "fake"):
            for limit in (1, 2):
                with self.subTest(mode=mode, limit=limit):
                    self.settings.update(retry_max=limit, fake_streaming=mode == "fake")
                    before = self.stats.retry_counts
                    obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[], stream=mode != "json")
                    generate = mock.AsyncMock(side_effect=[api_error(429), text_response()])

                    async def stream(**kwargs):
                        response = await generate(**kwargs)

                        async def chunks():
                            yield response
                        return chunks()

                    models = SimpleNamespace(generate_content=generate, generate_content_stream=stream)
                    client = SimpleNamespace(aio=SimpleNamespace(models=models))
                    setup_error = httpx.ConnectError("temporary connection failure")
                    select = mock.AsyncMock(side_effect=[setup_error, (client, obj.model, None)])
                    call = api_helpers.execute_gemini_call(
                        client, obj.model, lambda _: [], {}, obj, retry_target_factory=select)
                    if obj.stream:
                        result = await call
                        body = "".join([frame async for frame in result.body_iterator])
                        self.assertIn('"error"' if limit == 1 else "answer", body)
                        self.assertEqual(body.count("[DONE]"), 1)
                    elif limit == 1:
                        with self.assertRaises(httpx.ConnectError) as raised:
                            await call
                        self.assertIs(raised.exception, setup_error)
                    else:
                        self.assertEqual((await call).status_code, 200)
                    self.assertEqual(select.await_count, limit)
                    self.assertEqual(generate.await_count, limit)
                    self.assertEqual(self.stats.retry_counts - before, limit - 1)

    async def test_closing_fake_stream_at_heartbeat_joins_inflight_call(self):
        self.settings.update(fake_streaming=True, fake_streaming_interval=1)
        started, finished = asyncio.Event(), asyncio.Event()

        async def generate(**kwargs):
            try:
                started.set()
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(0)
                finished.set()

        client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(generate_content=generate)))
        obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[], stream=True)
        response = await api_helpers.execute_gemini_call(client, obj.model, lambda _: [], {}, obj)
        frames = response.body_iterator
        try:
            self.assertEqual(await anext(frames), api_helpers.HEARTBEAT_FRAME)
            await asyncio.wait_for(started.wait(), 2)
        finally:
            await frames.aclose()
        self.assertTrue(finished.is_set())
        self.assertEqual(self.stats.retry_counts, 0)

    async def test_failed_stream_is_closed_before_backoff(self):
        # backoff=5（窗口 4.5~5.5s）：上游提示 0.25s 比窗口短，照常采纳
        self.settings["retry_backoff_seconds"] = 5
        closed = []
        calls = []

        class FailedStream:
            def __aiter__(self):
                return self

            async def __anext__(self):
                raise api_error(429, headers={"retry-after": "0.25"})

            async def aclose(self):
                closed.append(True)

        async def factory(**kwargs):
            calls.append(kwargs)
            return FailedStream()

        async def wait(request, delay):
            self.assertTrue(closed)
            self.assertGreater(delay, 0)
            self.assertLessEqual(delay, 0.25)  # only the remaining backoff is slept
            return False

        with mock.patch.object(api_helpers, "wait_for_retry", side_effect=wait):
            await self.stream(factory)
        self.assertEqual(len(calls), 1)
        self.assertEqual(self.stats.retry_counts, 0)

    async def test_stream_retry_uses_wall_time_while_consumer_holds_heartbeat(self):
        self.settings.update(retry_backoff_seconds=8, retry_jitter_seconds=0)
        # Normal waiter, partial pause, pause beyond the deadline, disconnected while paused.
        for pause, gone, waits_wanted, retries_at, heartbeat_count in (
            (0, False, [3, 3, 2], [0, 8], 2),
            (1, False, [3, 3, 1], [0, 8], 2),
            (12, False, [3], [0, 15], 1),
            (12, True, [3], [0], 1),
        ):
            with self.subTest(pause=pause, gone=gone):
                now, waits, calls = [0.0], [], []
                request = SimpleNamespace(is_disconnected=mock.AsyncMock(return_value=False))
                async def wait(_request, delay):
                    waits.append(delay)
                    now[0] += delay
                    return True
                async def factory(**kwargs):
                    calls.append(now[0])
                    if len(calls) == 1:
                        raise api_error(429)
                    async def chunks():
                        yield text_response()
                    return chunks()
                client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(generate_content_stream=factory)))
                obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[], stream=True)
                clock = SimpleNamespace(monotonic=lambda: now[0], time=lambda: now[0])
                with mock.patch.object(api_helpers, "time", clock), mock.patch.object(api_helpers, "wait_for_retry", wait):
                    result = await api_helpers.execute_gemini_call(
                        client, obj.model, lambda _: [], {}, obj, fastapi_request=request)
                    frames = result.body_iterator
                    self.assertEqual(await anext(frames), ": keep-alive\n\n")  # opening frame
                    self.assertEqual(await anext(frames), ": keep-alive\n\n")  # first retry heartbeat
                    self.assertEqual(now[0], 3)
                    now[0] += pause
                    request.is_disconnected.return_value = gone
                    remaining = [frame async for frame in frames]
                self.assertEqual(waits, waits_wanted)
                self.assertEqual(calls, retries_at)
                self.assertEqual(1 + remaining.count(": keep-alive\n\n"), heartbeat_count)
                self.assertEqual(sum("answer" in frame for frame in remaining), int(not gone))

    async def test_fake_stream_sends_heartbeats_until_console_expedites_backoff(self):
        self.settings.update(retry_backoff_seconds=15, retry_jitter_seconds=0, fake_streaming_interval=0.01)
        generate = mock.AsyncMock(side_effect=[api_error(503), text_response()])
        client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(generate_content=generate)))
        obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[], stream=True)
        trace = RequestTrace("/v1/chat/completions")
        trace.start_generation()
        token = current_trace.set(trace)
        generation = api_helpers.SDKGeneration(
            current_client=client, model_to_call=obj.model, gen_config_dict={}, request_obj=obj,
            actual_prompt_for_call=[], fastapi_request=None, prefill_text="",
            fallback_model=None, fallback_client_factory=None, retry_target_factory=None,
            text_transport=None, credential_describer=None,
        )
        frames = generation._fake_stream_frames()

        async def collect():
            return "".join([frame async for frame in frames])

        try:
            self.assertEqual(await anext(frames), api_helpers.HEARTBEAT_FRAME)
            self.assertEqual(await asyncio.wait_for(anext(frames), 3), api_helpers.HEARTBEAT_FRAME)
            self.assertEqual(generate.await_count, 1)
            self.assertTrue(trace.expedite_retry())
            self.assertIn("answer", await asyncio.wait_for(collect(), 3))
            self.assertEqual(generate.await_count, 2)
        finally:
            await frames.aclose()
            current_trace.reset(token)

    async def test_nonstream_backoff_stops_on_disconnect(self):
        generate = mock.AsyncMock(side_effect=api_error(429))
        client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(generate_content=generate)))
        obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[])
        request = SimpleNamespace(is_disconnected=mock.AsyncMock(return_value=False))
        with mock.patch.object(api_helpers, "wait_for_retry", return_value=False):
            result = await api_helpers.execute_gemini_call(
                client, obj.model, lambda messages: [], {}, obj, fastapi_request=request)
        self.assertEqual(result.status_code, 499)
        self.assertEqual(generate.await_count, 1)
        self.assertEqual(self.stats.retry_counts, 0)

    async def test_nonstream_uses_retry_after_header(self):
        # backoff=5（窗口 4.5~5.5s）：上游提示 2.5s 比窗口短，照常采纳
        self.settings["retry_backoff_seconds"] = 5
        generate = mock.AsyncMock(side_effect=[api_error(429, headers={"retry-after": "2.5"}), text_response()])
        client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(generate_content=generate)))
        obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[])
        with mock.patch.object(api_helpers, "wait_for_retry", return_value=True) as wait:
            result = await api_helpers.execute_gemini_call(client, obj.model, lambda messages: [], {}, obj)
        self.assertEqual(result.status_code, 200)
        self.assertEqual(wait.await_args.args[1], 2.5)
        self.assertEqual(self.stats.retry_counts, 1)

    async def test_empty_stream_is_not_counted_as_success(self):
        async def factory(**kwargs):
            async def iterate():
                if False:
                    yield
            return iterate()
        body = await self.stream(factory)
        self.assertIn('"error"', body)
        self.assertEqual(self.stats.success_requests, 0)
        self.assertEqual(self.stats.error_requests, 1)

    async def test_silent_stream_truncation_is_not_a_success_or_retried(self):
        async def factory(**kwargs):
            async def iterate():
                yield types.GenerateContentResponse(candidates=[types.Candidate(
                    content=types.Content(parts=[types.Part(text="partial")]))])
            return iterate()
        generate = mock.AsyncMock(side_effect=factory)
        body = await self.stream(generate)
        self.assertIn("partial", body)
        self.assertIn('"code": 502', body)
        self.assertEqual(body.count("data: [DONE]"), 1)
        self.assertEqual(generate.await_count, 1)
        self.assertEqual(self.stats.success_requests, 0)
        self.assertEqual(self.stats.error_requests, 1)

    async def test_each_candidate_needs_its_own_terminal_marker(self):
        async def factory(**kwargs):
            async def iterate():
                yield types.GenerateContentResponse(candidates=[
                    types.Candidate(index=0, content=types.Content(parts=[types.Part(text="first")]), finish_reason="STOP"),
                    types.Candidate(index=1, content=types.Content(parts=[types.Part(text="partial")]))])
            return iterate()
        body = await self.stream(factory)
        self.assertIn('"code": 502', body)
        self.assertEqual(self.stats.success_requests, 0)

    async def test_buffered_sdk_requires_terminal_marker(self):
        for fake_stream in (False, True):
            with self.subTest(fake_stream=fake_stream):
                self.settings["fake_streaming"] = fake_stream
                partial = text_response().model_copy(update={"candidates": [types.Candidate(
                    content=types.Content(parts=[types.Part(text="partial")]))]})
                client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(
                    generate_content=mock.AsyncMock(return_value=partial))))
                obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[], stream=fake_stream)
                if fake_stream:
                    response = await api_helpers.execute_gemini_call(client, obj.model, lambda messages: [], {}, obj)
                    body = "".join([frame async for frame in response.body_iterator])
                    self.assertIn('"code": 502', body)
                else:
                    with self.assertRaises(Exception) as raised:
                        await api_helpers.execute_gemini_call(client, obj.model, lambda messages: [], {}, obj)
                    self.assertEqual(raised.exception.code, 502)
                self.assertEqual(self.stats.success_requests, 0)

    async def test_length_and_filter_terminations_are_preserved(self):
        for reason, expected in (("MAX_TOKENS", "length"), ("SAFETY", "content_filter")):
            async def factory(**kwargs):
                async def iterate():
                    yield text_response().model_copy(update={"candidates": [types.Candidate(
                        content=types.Content(parts=[types.Part(text="answer")] ), finish_reason=reason)]})
                return iterate()
            body = await self.stream(factory)
            self.assertIn(f'"finish_reason": "{expected}"', body)
            self.assertNotIn('"error"', body)

    async def test_fake_stream_empty_response_is_an_error(self):
        self.settings["fake_streaming"] = True
        client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(
            generate_content=mock.AsyncMock(return_value=types.GenerateContentResponse()))))
        obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[], stream=True)
        response = await api_helpers.execute_gemini_call(client, obj.model, lambda messages: [], {}, obj)
        body = "".join([chunk async for chunk in response.body_iterator])
        self.assertIn('"error"', body)
        self.assertEqual(self.stats.success_requests, 0)
        self.assertEqual(self.stats.error_requests, 1)

    async def test_real_sdk_respects_wire_attempt_budget(self):
        for retries in (0, 2):
            self.settings["retry_max"] = retries
            calls = []

            def handle(request):
                calls.append(request)
                return httpx.Response(429, json={"error": {"code": 429, "message": "quota exhausted"}})

            options = get_http_options() or types.HttpOptions()
            options.async_client_args = {"transport": httpx.MockTransport(handle)}
            client = genai.Client(vertexai=True, api_key="test-key", http_options=options)
            obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[])
            try:
                with self.assertRaises(Exception) as raised:
                    await api_helpers.execute_gemini_call(client, obj.model, lambda messages: [
                        types.Content(role="user", parts=[types.Part(text="hi")])], {}, obj)
                self.assertEqual(getattr(raised.exception, "code", None), 429, str(raised.exception))
                self.assertEqual(len(calls), retries + 1)
            finally:
                await client.aio.aclose()
                client.close()


class CookieRetryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.stats = ProxyStats()
        self.settings = dict(config.DEFAULT_SETTINGS, retry_max=2, retry_backoff_seconds=0, prefill_mode="off")
        self.client = SimpleNamespace(post=mock.AsyncMock(return_value=httpx.Response(200, json={})))
        self.request = SimpleNamespace(is_disconnected=mock.AsyncMock(return_value=False))

        @asynccontextmanager
        async def open_client(kwargs):
            yield self.client

        class FakeTextCursor:
            """拉取式解析游标桩：复刻旧 iter_json_objects 桩（产一个空对象后结束）。"""

            def __init__(self, text, limit=None):
                self._objs = [{}]

            def next_object(self):
                return self._objs.pop(0) if self._objs else None

        for patch in (
            mock.patch.object(cookie_delivery, "stats", self.stats),
            mock.patch.object(cookie_proxy.credential_manager, "get_cookie_record",
                              return_value={"cookie": "test-cookie", "project_id": "test-project", "id": "test"}),
            mock.patch.object(cookie_proxy, "build_headers", return_value={"authorization": "test-auth"}),
            mock.patch.object(cookie_delivery, "build_headers", return_value={"authorization": "test-auth"}),
            mock.patch.object(cookie_delivery, "open_upstream_client", side_effect=open_client),
            mock.patch.object(cookie_delivery, "build_request_body_async", return_value={"variables": {}}),
            mock.patch.object(cookie_delivery, "CompleteTextObjectCursor", FakeTextCursor),
            mock.patch.object(cookie_delivery, "extract_events", return_value=[("error", {"code": 429, "message": "quota exhausted"})]),
            saved_settings(cookie_proxy.app_state, self.settings),
            mock.patch.object(cookie_proxy.app_state, "get_model_settings",
                              side_effect=lambda model: self.settings.copy()),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    async def test_exhausted_api_error_is_not_successful_text(self):
        obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[])
        response = await cookie_proxy.CookieProxyUpstream().chat_completions(obj, self.request)
        self.assertEqual(response.status_code, 429)
        self.assertEqual(self.client.post.await_count, 3)
        self.assertEqual(self.stats.success_requests, 0)
        self.assertEqual(self.stats.retry_counts, 2)

    async def test_permanent_api_error_with_quota_word_is_not_retried(self):
        obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[])
        with mock.patch.object(cookie_delivery, "extract_events", return_value=[("error", {"code": 403, "message": "quota denied"})]):
            response = await cookie_proxy.CookieProxyUpstream().chat_completions(obj, self.request)
        self.assertEqual(response.status_code, 403)
        self.assertEqual(self.client.post.await_count, 1)
        self.assertEqual(self.stats.success_requests, 0)

    async def test_image_collection_reports_exhausted_api_error(self):
        obj = api_helpers.OpenAIRequest(model="gemini-3.1-flash-image", messages=[])
        result = await cookie_delivery.collect_image_response(image_generation(obj, self.request))
        self.assertEqual(result["kind"], "error")
        self.assertEqual(result["code"], 429)

    async def test_image_collection_records_auth_failure_on_http_401(self):
        # 2026-11 P1-1 回归：生图整取路径的 HTTP 401/403 必须向
        # credential_manager 记账（坏账号进冷却隔离），不能只返回错误。
        obj = api_helpers.OpenAIRequest(model="gemini-3.1-flash-image", messages=[])
        self.client.post = mock.AsyncMock(return_value=httpx.Response(401, text="unauthenticated"))
        record = object()
        with mock.patch.object(cookie_proxy.credential_manager, "record_cookie_auth_failure") as fail:
            result = await cookie_delivery.collect_image_response(
                image_generation(obj, self.request, account_id="acct-1", record=record))
        self.assertEqual(result["kind"], "error")
        self.assertEqual(result["code"], 401)
        fail.assert_called_once_with("acct-1", credential=record)

    async def test_image_collection_records_auth_failure_on_graphql_permission_text(self):
        # 2026-11 P2-1 回归：GraphQL 错误块无 code 字段、仅权限类文案时，
        # api_error_details 文本兜底归类 403，生图整取路径同样记账。
        obj = api_helpers.OpenAIRequest(model="gemini-3.1-flash-image", messages=[])
        record = object()
        with mock.patch.object(cookie_delivery, "extract_events",
                               return_value=[("error", {"message": "Request failed: permission denied for project"})]), \
             mock.patch.object(cookie_proxy.credential_manager, "record_cookie_auth_failure") as fail:
            result = await cookie_delivery.collect_image_response(
                image_generation(obj, self.request, account_id="acct-2", record=record))
        self.assertEqual(result["kind"], "error")
        self.assertEqual(result["code"], 403)
        fail.assert_called_once_with("acct-2", credential=record)

    async def test_image_collection_without_account_id_skips_accounting(self):
        # 未传记账句柄（如旧调用形态/测试桩）时不得触碰 credential_manager。
        obj = api_helpers.OpenAIRequest(model="gemini-3.1-flash-image", messages=[])
        self.client.post = mock.AsyncMock(return_value=httpx.Response(403, text="forbidden"))
        with mock.patch.object(cookie_proxy.credential_manager, "record_cookie_auth_failure") as fail:
            result = await cookie_delivery.collect_image_response(image_generation(obj, self.request))
        self.assertEqual(result["kind"], "error")
        self.assertEqual(result["code"], 403)
        fail.assert_not_called()

    async def test_thought_only_response_clears_cookie_failure_count(self):
        # 2026-11 C-2 回归：上游成功返回但仅有思考（无正文）时不记成功，
        # 但必须清零账号失败计数——收到过思考即证明 Cookie 有效，否则
        # 正文被剥离/安全拦截的账号会因历史失败累计被误冷却 600 秒。
        obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[])
        with mock.patch.object(cookie_delivery, "extract_events",
                               return_value=[("thought", "let me think"), ("finish", "STOP")]), \
             mock.patch.object(cookie_proxy.credential_manager, "record_cookie_success") as ok:
            response = await cookie_proxy.CookieProxyUpstream().chat_completions(obj, self.request)
        self.assertEqual(response.status_code, 200)  # 无正文 → 诊断提示正文
        self.assertEqual(self.stats.error_requests, 1)  # 无正文仍计错误
        ok.assert_called_once()

    async def test_empty_response_does_not_clear_cookie_failures(self):
        # 对照组：完全空响应（连思考都没有）不能清失败计数——Cookie 是否
        # 有效无证据，维持既有失败累计。
        obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[])
        with mock.patch.object(cookie_delivery, "extract_events",
                               return_value=[("finish", "STOP")]), \
             mock.patch.object(cookie_proxy.credential_manager, "record_cookie_success") as ok:
            response = await cookie_proxy.CookieProxyUpstream().chat_completions(obj, self.request)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.stats.error_requests, 1)
        ok.assert_not_called()

    async def test_http_502_504_retry_and_honor_retry_after(self):
        # backoff=5（窗口 4.5~5.5s）：上游提示 2.5s 比窗口短，照常采纳
        self.settings["retry_backoff_seconds"] = 5
        obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[])
        self.client.post.side_effect = [httpx.Response(502, headers={"retry-after": "2.5"}), httpx.Response(504), httpx.Response(200, json={})]
        with mock.patch.object(cookie_transport, "wait_for_retry", return_value=True) as wait, \
             mock.patch.object(cookie_delivery, "extract_events", return_value=[("text", "answer"), ("finish", "STOP")]):
            response = await cookie_proxy.CookieProxyUpstream().chat_completions(obj, self.request)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.client.post.await_count, 3)
        self.assertEqual(wait.await_args_list[0].args[1], 2.5)
        self.assertEqual(self.stats.retry_counts, 2)

    async def test_disconnect_during_backoff_does_not_count_unsent_retry(self):
        obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[])
        self.client.post.return_value = httpx.Response(429)
        with mock.patch.object(cookie_transport, "wait_for_retry", return_value=False):
            response = await cookie_proxy.CookieProxyUpstream().chat_completions(obj, self.request)
        self.assertEqual(response.status_code, 499)
        self.assertEqual(self.client.post.await_count, 1)
        self.assertEqual(self.stats.retry_counts, 0)

    async def test_stream_http_status_classification(self):
        for code, expected in ((502, "retryable_error"), (504, "retryable_error"), (400, "fatal_error")):
            async with httpx.AsyncClient(transport=httpx.MockTransport(
                    lambda request: httpx.Response(code, headers={"retry-after": "2.5"},
                                                   json={"error": "quota model-429"}))) as client:
                events = [event async for event in cookie_transport._execute_stream_request_generator_once(client, {}, {})]
            self.assertEqual(events[0][0], expected)
            self.assertEqual(events[0][1].retry_after, "2.5")

    async def test_stream_api_error_after_content_is_not_counted_as_success(self):
        async def events(*args, **kwargs):
            yield "text", "partial"
            yield "api_error_text", "connection interrupted"

        obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[], stream=True)
        with mock.patch.object(cookie_delivery, "stream_events", side_effect=events):
            response = await cookie_proxy.CookieProxyUpstream().chat_completions(obj, self.request)
            body = "".join([chunk async for chunk in response.body_iterator])
        self.assertIn('"error"', body)
        self.assertIn("partial", body)
        self.assertEqual(self.stats.success_requests, 0)
        self.assertEqual(self.stats.error_requests, 1)


class KeyRotationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.records = [{"key": "key-1", "project_id": "project-1"},
                        {"key": "key-2", "project_id": "project-2"}]
        self.settings = dict(config.DEFAULT_SETTINGS, retry_max=1, retry_backoff_seconds=0,
                             fake_streaming_interval=0, express_location="global", prefill_mode="off")
        self.stats = ProxyStats()
        for patch in (
            mock.patch.object(api_helpers, "stats", self.stats),
            mock.patch.object(api_helpers.app_state, "get_express_keys", side_effect=lambda: list(self.records)),
            saved_settings(api_helpers.app_state, self.settings),
            mock.patch.object(api_helpers.app_state, "get_model_settings",
                              side_effect=lambda model: self.settings.copy()),
            mock.patch.object(express_sdk, "_log_resolved_endpoint"),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    async def test_sdk_rotates_key_and_pin_fallback_stays_with_selected_project(self):
        for mode in ("json", "stream", "fake"):
            with self.subTest(mode=mode):
                calls = []
                self.settings.update(roundrobin=True, fake_streaming=mode == "fake")
                manager = ExpressKeyManager()

                def client_for(key, key_proxy=None):
                    async def generate(**kwargs):
                        model = kwargs["model"]
                        calls.append((key, model))
                        if model.startswith("projects/"):
                            raise api_error(404, "Publisher model was not found")
                        if key == "key-1":
                            raise api_error(429)
                        return text_response()

                    async def stream(**kwargs):
                        result = await generate(**kwargs)

                        async def iterate():
                            yield result
                        return iterate()
                    return SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(
                        generate_content=generate, generate_content_stream=stream)))

                obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[], stream=mode != "json")
                request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(express_key_manager=manager)),
                                          is_disconnected=mock.AsyncMock(return_value=False))
                with mock.patch.object(express_sdk, "get_pooled_express_client", side_effect=client_for):
                    result = await express_sdk.ExpressSDKUpstream().chat_completions(obj, request)
                    body = ("".join([c async for c in result.body_iterator])
                            if hasattr(result, "body_iterator") else result.body.decode())
                self.assertIn("answer", body)
                self.assertEqual([key for key, _ in calls], ["key-1", "key-1", "key-2", "key-2"])
                self.assertIn("/project-1/", calls[0][1])
                self.assertIn("/project-2/", calls[2][1])
        self.assertEqual(self.stats.retry_counts, 3)
        self.assertEqual(self.stats.success_requests, 3)

    async def test_random_selection_excludes_failed_key_if_alternative_exists(self):
        self.settings["roundrobin"] = False
        manager = ExpressKeyManager()
        with mock.patch("express_key_manager._sysrand.choice", side_effect=lambda records: records[0]):
            self.assertEqual(manager.get_express_record()["key"], "key-1")
            self.assertEqual(manager.get_express_record(exclude_key="key-1")["key"], "key-2")

    async def test_single_key_retries_repeated_429_and_keeps_bare_fallback(self):
        self.records[:] = self.records[:1]
        self.settings.update(retry_max=10, roundrobin=True)
        for mode in ("json", "stream", "fake"):
            with self.subTest(mode=mode):
                calls = []
                bare_attempts = 0
                self.settings["fake_streaming"] = mode == "fake"

                async def generate(**kwargs):
                    nonlocal bare_attempts
                    model = kwargs["model"]
                    calls.append(model)
                    if model.startswith("projects/"):
                        raise api_error(404, "Publisher model was not found")
                    bare_attempts += 1
                    if bare_attempts <= 10:
                        raise api_error(429)
                    return text_response()

                async def stream(**kwargs):
                    response = await generate(**kwargs)

                    async def iterate():
                        yield response
                    return iterate()

                client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(
                    generate_content=generate, generate_content_stream=stream)))
                obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[], stream=mode != "json")
                request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(express_key_manager=ExpressKeyManager())),
                                          is_disconnected=mock.AsyncMock(return_value=False))
                with mock.patch.object(express_sdk, "get_pooled_express_client", return_value=client):
                    response = await express_sdk.ExpressSDKUpstream().chat_completions(obj, request)
                    body = ("".join([chunk async for chunk in response.body_iterator])
                            if hasattr(response, "body_iterator") else response.body.decode())
                self.assertIn("answer", body)
                self.assertEqual(len(calls), 12)  # 一次路径兜底 + 首次生成及十次重试
                self.assertEqual(calls[1:], ["gemini-3.6-flash"] * 11)
        self.assertEqual(self.stats.retry_counts, 30)
        self.assertEqual(self.stats.success_requests, 3)

    async def test_shared_single_key_concurrent_requests_have_independent_budgets(self):
        self.records[:] = self.records[:1]
        self.settings.update(retry_max=2, roundrobin=False, fake_streaming=False, express_location="")
        attempts = {}

        async def generate(**kwargs):
            text = kwargs["contents"][0].parts[0].text
            attempts[text] = attempts.get(text, 0) + 1
            await asyncio.sleep(0)
            if attempts[text] <= 2:
                raise api_error(429)
            return text_response("answer-" + text)

        client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(generate_content=generate)))
        manager = ExpressKeyManager()
        request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(express_key_manager=manager)),
                                  is_disconnected=mock.AsyncMock(return_value=False))
        upstream = express_sdk.ExpressSDKUpstream()
        with mock.patch.object(express_sdk, "get_pooled_express_client", return_value=client):
            responses = await asyncio.gather(*[
                upstream.chat_completions(api_helpers.OpenAIRequest(
                    model="gemini-3.6-flash", messages=[{"role": "user", "content": f"user-{i}"}]), request)
                for i in range(6)])
        self.assertTrue(all(response.status_code == 200 for response in responses))
        self.assertEqual(attempts, {f"user-{i}": 3 for i in range(6)})
        self.assertEqual(self.stats.retry_counts, 12)
        self.assertEqual(self.stats.success_requests, 6)

    async def test_single_key_can_repeat_and_disabled_keys_are_skipped(self):
        manager = ExpressKeyManager()
        self.records[1]["enabled"] = False
        self.assertEqual(manager.get_express_record(exclude_key="key-1")["key"], "key-1")
        self.records[0]["enabled"] = False
        self.assertIsNone(manager.get_express_record(exclude_key="key-1"))

    async def test_revisited_key_skips_known_bad_pin_path(self):
        """REQ-P1-1：换 Key 重选到「钉定路径已失败」的 Key 时直接用裸模型名。

        旧实现每次重访都重打已知 404 的 projects/locations 路径再免费回退，
        不消耗重试预算——多 Key 轮询下同一逻辑请求的上游调用量最坏放大
        3 倍。修复后每把 Key 的钉定路径至多被真实调用一次。
        """
        for mode in ("json", "stream", "fake"):
            with self.subTest(mode=mode):
                self.settings.update(retry_max=5, fake_streaming=mode == "fake")
                pinned_calls, bare_calls = [], []

                def client_for(key, key_proxy=None):
                    async def generate(**kwargs):
                        model = kwargs["model"]
                        if model.startswith("projects/"):
                            pinned_calls.append(key)
                            raise api_error(404, "Publisher model was not found")
                        bare_calls.append(key)
                        if len(bare_calls) <= 5:
                            raise api_error(429)
                        return text_response()

                    async def stream(**kwargs):
                        result = await generate(**kwargs)

                        async def iterate():
                            yield result
                        return iterate()

                    return SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(
                        generate_content=generate, generate_content_stream=stream)))

                obj = api_helpers.OpenAIRequest(model="gemini-3.6-flash", messages=[], stream=mode != "json")
                request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(express_key_manager=ExpressKeyManager())),
                                          is_disconnected=mock.AsyncMock(return_value=False))
                with mock.patch.object(express_sdk, "get_pooled_express_client", side_effect=client_for):
                    result = await express_sdk.ExpressSDKUpstream().chat_completions(obj, request)
                    body = ("".join([chunk async for chunk in result.body_iterator])
                            if hasattr(result, "body_iterator") else result.body.decode())
                self.assertIn("answer", body)
                # 每把 Key 的钉定路径只被真实调用一次；此后重访直接走裸模型名。
                self.assertEqual(sorted(pinned_calls), ["key-1", "key-2"])
                # 裸模型名调用共 6 次（两把 Key 首访免费回退 + 各 2 次重访），
                # 第 6 次成功；随机调度下起始 Key 不定，按计数断言。
                self.assertEqual(len(bare_calls), 6)
                self.assertEqual(bare_calls.count("key-1"), 3)
                self.assertEqual(bare_calls.count("key-2"), 3)


class RetryPolicyTests(unittest.TestCase):
    def test_sparse_candidate_indices_keep_separate_tool_call_indices(self):
        indexer = api_helpers.ToolCallIndexer()
        for candidate_index in (3, 4):
            response = types.GenerateContentResponse(candidates=[types.Candidate(
                index=candidate_index, content=types.Content(role="model", parts=[types.Part(
                    function_call=types.FunctionCall(name="lookup", args={}))]))])
            chunk = json.loads(sse_frame(api_helpers.build_chunk_payload(response, "gemini-test", "id", indexer=indexer))[6:])
            self.assertEqual(chunk["choices"][0]["index"], candidate_index)
            self.assertEqual(chunk["choices"][0]["delta"]["tool_calls"][0]["index"], 0)

    def test_retry_after_supports_http_dates_and_past_dates(self):
        with mock.patch("retry_policy.time.time", return_value=1000):
            # HTTP 日期（未来 20s）解析成功，但被钳位到固定窗口上限：5 + 1/2
            self.assertEqual(retry_delay("Thu, 01 Jan 1970 00:17:00 GMT", 5), 5.5)
            # 过去日期 → 立即重试
            self.assertEqual(retry_delay("Thu, 01 Jan 1970 00:10:00 GMT", 5), 0)
            # 短于窗口的秒数提示原样生效
            self.assertEqual(retry_delay("2", 5), 2)

    def test_permanent_local_errors_are_not_retryable(self):
        self.assertFalse(retry_policy.is_retryable_exception(ValueError("bad quota model-429")))
        self.assertFalse(retry_policy.is_retryable_exception(httpx.LocalProtocolError("Invalid header")))
        self.assertTrue(retry_policy.is_retryable_exception(CurlTimeout("Operation timed out")))
        self.assertEqual(upstream_errors.extract_upstream_error(CurlTimeout("Operation timed out"))[0], 504)

    def test_error_status_survives_httpx_and_timeout_exceptions(self):
        response = httpx.Response(429, request=httpx.Request("POST", "https://example.test"))
        self.assertEqual(upstream_errors.extract_upstream_error(httpx.HTTPStatusError("rate limit", request=response.request, response=response))[0], 429)
        self.assertEqual(upstream_errors.extract_upstream_error(httpx.ReadTimeout("timeout"))[0], 504)

    def test_model_whitespace_and_full_resource_paths(self):
        for name in ("", "   ", "-search", "[EXPRESS] "):
            self.assertIsNotNone(express_sdk.normalize_model_name(name)[2])
        self.assertEqual(express_sdk.normalize_model_name(" [EXPRESS]  gemini-test-search ")[:2], ("gemini-test", True))
        for path in ("tunedModels/custom", "endpoints/custom"):
            self.assertEqual(express_endpoint.resolve_express_model_path(path, {"express_location": "global"}, "project"), path)


if __name__ == "__main__":
    unittest.main()
