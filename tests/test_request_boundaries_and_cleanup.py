"""Request boundaries, bounded auxiliary traffic and cancellation cleanup."""

import asyncio
import json
import unittest
from unittest import mock


import httpx
from fastapi.responses import StreamingResponse

import config
import console_auth
import express_key_probe
import keepalive
import lifecycle
import main
import middleware
import model_loader
import streaming
from http_io import read_limited_bytes
from request_errors import declared_body_exceeds
from request_tracking import redact
from settings_validation import validate_global_settings_patch
from upstream_errors import create_openai_error_response, extract_upstream_error


class RequestBoundaryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(main.app), base_url="http://test")
        self.addAsyncCleanup(self.client.aclose)

    async def test_declared_oversize_keeps_each_client_protocol_and_cors(self):
        for path, protocol in (("/v1/chat/completions", "openai"),
                               ("/v1/messages", "claude"),
                               ("/v1/messages/count_tokens", "claude"),
                               ("/v1/models/test:generateContent", "gemini"),
                               ("/v1beta/models/test:generateContent", "gemini")):
            with self.subTest(path=path), mock.patch.object(middleware, "MAX_CHAT_BODY_BYTES", 128):
                response = await self.client.post(path, content=b"{}", headers={
                    "Content-Length": "129", "Origin": "https://client.example"})
                self.assertEqual(response.status_code, 413)
                # SEC-P3-1：CORS 默认同源（不装中间件），不再回
                # access-control-allow-origin: *；错误形状与缓存头不受影响。
                self.assertNotIn("access-control-allow-origin", response.headers)
                self.assertEqual(response.headers["cache-control"], "no-store")
                self.assert_protocol(response.json(), protocol)

    def assert_protocol(self, body, protocol):
        if protocol == "claude":
            self.assertEqual(body["type"], "error")
            self.assertEqual(body["error"]["type"], "invalid_request_error")
            self.assertIn("request_id", body)
        elif protocol == "gemini":
            self.assertEqual(body["error"]["status"], "RESOURCE_EXHAUSTED")
            self.assertEqual(body["error"]["code"], 413)
        else:
            self.assertEqual(body["error"]["type"], "invalid_request_error")

    async def test_chunked_limits_survive_json_parser_exception_handlers(self):
        async def chunks():
            yield b'{"padding":"'
            yield b"x" * 256
            yield b'"}'

        paths = (("/v1/chat/completions", "openai"), ("/v1/messages", "claude"),
                 ("/v1/messages/count_tokens", "claude"),
                 ("/v1beta/models/test:generateContent", "gemini"),
                 ("/api/settings", "openai"), ("/api/model-overrides/test", "openai"),
                 ("/api/express-keys", "openai"), ("/api/login", "openai"))
        with mock.patch.dict(main.app.dependency_overrides, {console_auth.require_auth: lambda: True}), \
             mock.patch.multiple(middleware, MAX_CHAT_BODY_BYTES=128, MANAGEMENT_BODY_BYTES=128, LOGIN_BODY_BYTES=128):
            for path, protocol in paths:
                with self.subTest(path=path):
                    response = await self.client.post(path, content=chunks(), headers={
                        "content-type": "application/json", "authorization": f"Bearer {config.API_KEY}"})
                    self.assertEqual(response.status_code, 413, response.text)
                    self.assert_protocol(response.json(), protocol)

    async def test_management_rejects_declared_oversize_before_auth_or_parsing(self):
        with mock.patch.object(middleware, "MANAGEMENT_BODY_BYTES", 128):
            response = await self.client.post("/api/cookie-accounts", content=b"invalid JSON",
                                              headers={"content-length": "129"})
        self.assertEqual(response.status_code, 413)

    async def test_extreme_content_length_never_causes_integer_conversion_error(self):
        response = await self.client.post("/v1/chat/completions", content=b"{}",
                                          headers={"content-length": "9" * 5000})
        self.assertEqual(response.status_code, 413)
        response = await self.client.post("/v1/chat/completions", content=b"{}",
                                          headers=[(b"content-length", b"\xb2")])
        self.assertLess(response.status_code, 500)

    async def test_non_finite_input_returns_a_serializable_validation_error(self):
        for number in ("NaN", "Infinity", "-Infinity"):
            with self.subTest(number=number):
                response = await self.client.post("/v1/chat/completions", content=(
                    '{"model":"test","messages":[],"temperature":' + number + '}'), headers={
                        "content-type": "application/json", "authorization": f"Bearer {config.API_KEY}"})
                self.assertEqual(response.status_code, 422)
                self.assertEqual(response.json()["error"]["type"], "invalid_request_error")
                self.assertEqual(response.json()["detail"][0]["loc"], ["body", "temperature"])

    async def test_validation_errors_do_not_echo_passwords_or_whole_request_bodies(self):
        for path, payload in (("/api/login", {"password": {"secret": "private-login-value"}}),
                              ("/v1/chat/completions", {"messages": [], "secret": "private-login-value"})):
            with self.subTest(path=path):
                response = await self.client.post(path, json=payload, headers={
                    "authorization": f"Bearer {config.API_KEY}"})
                self.assertEqual(response.status_code, 422)
                self.assertNotIn("private-login-value", response.text)
                self.assertNotIn("input", response.json()["detail"][0])

    def test_content_length_comparison_handles_leading_zeroes(self):
        self.assertFalse(declared_body_exceeds("0" * 5000 + "128", 128))
        self.assertTrue(declared_body_exceeds("0" * 5000 + "129", 128))
        for invalid in ("", "²", "-1", "1.5", "NaN"):
            self.assertFalse(declared_body_exceeds(invalid, 128))


class TrackedStream(httpx.AsyncByteStream):
    def __init__(self, chunks=(), *, wait=False, forbid_read=False):
        self.chunks = chunks
        self.wait = wait
        self.forbid_read = forbid_read
        self.reads = 0
        self.closed = asyncio.Event()

    async def __aiter__(self):
        if self.forbid_read:
            raise AssertionError("response body must not be read")
        for chunk in self.chunks:
            self.reads += 1
            yield chunk
        if self.wait:
            await asyncio.Event().wait()

    async def aclose(self):
        self.closed.set()


class AuxiliaryIOTests(unittest.IsolatedAsyncioTestCase):
    async def test_response_budget_stops_chunked_read_and_closes_connection(self):
        source = TrackedStream([b"x" * 32] * 100)
        async with httpx.AsyncClient(transport=httpx.MockTransport(
                lambda request: httpx.Response(200, stream=source))) as client:
            async with client.stream("GET", "https://test.example") as response:
                with self.assertRaises(ValueError):
                    await read_limited_bytes(response, 100)
        self.assertLessEqual(source.reads, 4)
        self.assertTrue(source.closed.is_set())

    async def test_declared_large_response_is_rejected_without_reading_body(self):
        source = TrackedStream(forbid_read=True)
        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(
                200, headers={"content-length": "99999999999999999999999"}, stream=source))) as client:
            async with client.stream("GET", "https://test.example") as response:
                with self.assertRaises(ValueError):
                    await read_limited_bytes(response, 100)
        self.assertTrue(source.closed.is_set())

    async def test_model_refresh_preserves_cache_on_oversize_or_endless_body(self):
        original_client = httpx.AsyncClient
        for source in (TrackedStream([b"x" * 64] * 10), TrackedStream(wait=True)):
            with self.subTest(endless=source.wait):
                def client(**kwargs):
                    return original_client(**kwargs, transport=httpx.MockTransport(
                        lambda request: httpx.Response(200, stream=source)))
                with mock.patch.object(model_loader.app_config, "MODELS_CONFIG_URL", "https://catalog.example/models"), \
                     mock.patch.object(model_loader.httpx, "AsyncClient", side_effect=client), \
                     mock.patch.multiple(model_loader, MAX_MODELS_CONFIG_BYTES=128,
                                         MODELS_FETCH_TIMEOUT_SECONDS=.03, _next_refresh_allowed=0,
                                         _model_cache={"models": ["previous"]}), \
                     mock.patch("proxy_failover.resolve_proxy_uri_async", mock.AsyncMock(return_value="")):
                    self.assertFalse(await model_loader.refresh_models_config_cache())
                    self.assertEqual(await model_loader.get_models_config(), {"models": ["previous"]})
                self.assertTrue(source.closed.is_set())

    async def test_valid_model_response_still_loads_and_normalizes(self):
        original_client = httpx.AsyncClient
        source = TrackedStream([b'{"models":[" a ","a","b"]}'])
        def client(**kwargs):
            return original_client(**kwargs, transport=httpx.MockTransport(
                lambda request: httpx.Response(200, stream=source)))
        with mock.patch.object(model_loader.app_config, "MODELS_CONFIG_URL", "https://catalog.example/models"), \
             mock.patch.object(model_loader, "_LOCAL_MODEL_FILE_CANDIDATES", []), \
             mock.patch.object(model_loader.httpx, "AsyncClient", side_effect=client), \
             mock.patch("proxy_failover.resolve_proxy_uri_async", mock.AsyncMock(return_value="")):
            self.assertEqual(await model_loader.fetch_and_parse_models_config(), {"models": ["a", "b"]})
        self.assertTrue(source.closed.is_set())

    async def test_keepalive_follows_redirects_without_reading_any_body(self):
        original_client = httpx.AsyncClient
        sources = [TrackedStream(forbid_read=True), TrackedStream(forbid_read=True)]
        urls, options = [], []
        def handle(request):
            urls.append(str(request.url))
            if len(urls) == 1:
                return httpx.Response(302, headers={"location": "/healthz"}, stream=sources[0])
            return httpx.Response(200, stream=sources[1])
        def client(**kwargs):
            options.append(kwargs)
            return original_client(**kwargs, transport=httpx.MockTransport(handle))
        service = keepalive.KeepAliveService()
        with mock.patch.object(keepalive.httpx, "AsyncClient", side_effect=client):
            task = asyncio.create_task(service._run("https://health.example/start", 3600, False))
            try:
                await asyncio.wait_for(sources[1].closed.wait(), 1)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.assertEqual(urls, ["https://health.example/start", "https://health.example/healthz"])
        self.assertTrue(all(source.closed.is_set() for source in sources))
        self.assertFalse(options[0]["trust_env"])


class ProbeConcurrencyTests(unittest.IsolatedAsyncioTestCase):
    async def test_oversize_probe_response_is_closed_and_reported_as_failure(self):
        original_client = httpx.AsyncClient
        source = TrackedStream([b"x" * 32] * 100)
        def client(**kwargs):
            return original_client(**kwargs, transport=httpx.MockTransport(
                lambda request: httpx.Response(404, stream=source)))
        with mock.patch.object(express_key_probe.httpx, "AsyncClient", side_effect=client), \
             mock.patch.object(express_key_probe, "MAX_PROBE_RESPONSE_BYTES", 100), \
             mock.patch("proxy_failover.resolve_proxy_uri_async", mock.AsyncMock(return_value="")):
            project, message = await express_key_probe.probe_project_id("offline-key")
        self.assertIsNone(project)
        self.assertIn("ValueError", message)
        self.assertTrue(source.closed.is_set())
        self.assertLessEqual(source.reads, 4)

    async def test_large_batch_bounds_workers_preserves_order_and_isolates_errors(self):
        active = maximum = task_count = 0
        async def probe(key, **kwargs):
            nonlocal active, maximum, task_count
            active += 1
            maximum = max(maximum, active)
            task_count = max(task_count, len(asyncio.all_tasks()))
            try:
                await asyncio.sleep(.001)
                if key == "key-9":
                    raise ValueError("offline failure")
                return {"key": key, "ok": True}
            finally:
                active -= 1
        keys = [f"key-{index}" for index in range(100)]
        with mock.patch.object(express_key_probe, "probe_and_store", side_effect=probe):
            results = await express_key_probe.probe_all(keys=keys)
        self.assertEqual([row["key"] for row in results], keys)
        self.assertLessEqual(maximum, express_key_probe.MAX_CONCURRENT_PROBES)
        self.assertLess(task_count, 15)
        self.assertFalse(results[9]["ok"])
        self.assertEqual(sum(row["ok"] for row in results), 99)

    async def test_simultaneous_single_probes_share_network_limit(self):
        original_client = httpx.AsyncClient
        active = maximum = 0
        async def handle(request):
            nonlocal active, maximum
            active += 1
            maximum = max(maximum, active)
            try:
                await asyncio.sleep(.005)
                return httpx.Response(404, text="projects/offline-project/locations/global/models/test not found")
            finally:
                active -= 1
        def client(**kwargs):
            return original_client(**kwargs, transport=httpx.MockTransport(handle))
        with mock.patch.object(express_key_probe.httpx, "AsyncClient", side_effect=client), \
             mock.patch.object(express_key_probe, "_probe_semaphore", asyncio.Semaphore(4)), \
             mock.patch("proxy_failover.resolve_proxy_uri_async", mock.AsyncMock(return_value="")):
            results = await asyncio.gather(*(express_key_probe.probe_project_id(f"key-{i}") for i in range(12)))
        self.assertTrue(all(project == "offline-project" for project, _ in results))
        self.assertLessEqual(maximum, 4)


class KeepAliveConfigTests(unittest.IsolatedAsyncioTestCase):
    async def test_redirect_loop_is_bounded_without_downloading_redirect_bodies(self):
        original_client = httpx.AsyncClient
        sources = [TrackedStream(forbid_read=True) for _ in range(3)]
        requests = []
        def handle(request):
            source = sources[len(requests)]
            requests.append(request)
            return httpx.Response(302, headers={"location": "/loop"}, stream=source)
        def client(**kwargs):
            return original_client(**kwargs, transport=httpx.MockTransport(handle))
        service = keepalive.KeepAliveService()
        with mock.patch.object(keepalive.httpx, "AsyncClient", side_effect=client), \
             mock.patch.object(keepalive, "_MAX_REDIRECTS", 2):
            task = asyncio.create_task(service._run("https://test.example/loop", 3600, False))
            try:
                await asyncio.wait_for(sources[-1].closed.wait(), 1)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.assertEqual(len(requests), 3)
        self.assertTrue(all(source.closed.is_set() for source in sources))

    def test_malformed_http_urls_are_rejected_on_save(self):
        for url in ("https://", "http:///healthz", "https://host:wrong", "https://host:99999", "https://host/a\nb"):
            with self.subTest(url=url):
                self.assertIsNotNone(validate_global_settings_patch({"keepalive_url": url}))

    async def test_invalid_legacy_interval_does_not_break_startup(self):
        service = keepalive.KeepAliveService()
        with mock.patch.object(keepalive.app_state, "get_committed_settings", return_value={
                "keepalive_url": "https://test.example", "keepalive_interval": "broken",
                "keepalive_allow_private": False}):
            await service.start()
        self.assertFalse(service.is_running)

    async def test_concurrent_restarts_never_leave_duplicate_tasks(self):
        service = keepalive.KeepAliveService()
        active = maximum = 0
        async def run(*args):
            nonlocal active, maximum
            active += 1
            maximum = max(maximum, active)
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(.001)
                active -= 1
        with mock.patch.object(service, "_current_config", return_value=("https://test.example", 60, False)), \
             mock.patch.object(service, "_run", side_effect=run):
            await service.start()
            await asyncio.sleep(0)
            try:
                await asyncio.gather(*(service.restart() for _ in range(10)))
                await asyncio.sleep(0)
                self.assertTrue(service.is_running)
                self.assertEqual(maximum, 1)
            finally:
                await service.stop()
        self.assertEqual(active, 0)


class CleanupAndRedactionTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancel_resistant_setup_has_bounded_wait_and_late_result_is_closed(self):
        cancelled, release, closed = asyncio.Event(), asyncio.Event(), asyncio.Event()
        response = StreamingResponse(iter([b"unused"]))
        response.aclose = mock.AsyncMock(side_effect=closed.set)
        async def setup():
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                await release.wait()
                return response
        task = asyncio.create_task(setup())
        await asyncio.sleep(0)
        try:
            with mock.patch.object(streaming, "SETUP_CLOSE_TIMEOUT_SECONDS", .02):
                await asyncio.wait_for(streaming.close_setup_task(task), .5)
            self.assertTrue(cancelled.is_set())
            self.assertFalse(task.done())
            release.set()
            await asyncio.wait_for(closed.wait(), 1)
            response.aclose.assert_awaited_once()
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)
            await asyncio.gather(*list(lifecycle._background_tasks), return_exceptions=True)

    async def test_finished_setup_exception_is_retrieved(self):
        async def setup():
            raise ValueError("expected failure")
        task = asyncio.create_task(setup())
        await asyncio.sleep(0)
        await streaming.close_setup_task(task)

    def test_upstream_errors_hide_all_proxy_schemes_and_full_bearer_tokens(self):
        message = "turns://user:secret@proxy.example sstp://user:password@vpn.example Bearer 密钥+/= https://upstream/?access_token=hidden"
        for rendered in (redact(message), json.dumps(create_openai_error_response(502, message, "upstream_error")),
                         extract_upstream_error(httpx.ConnectError(message))[1]):
            for secret in ("user:secret", "user:password", "密钥", "+/=", "access_token=hidden"):
                self.assertNotIn(secret, rendered)
        self.assertEqual(redact(redact(message)), redact(message))


class HotPathOptimizationTests(unittest.TestCase):
    """2026-11 O 批次（审查报告性能优化项）的行为锁定回归。"""

    def test_request_fingerprint_folds_long_strings_stably(self):
        # O-4：超长字符串折叠为长度+摘要——同请求同指纹、异内容异指纹，
        # 且不再出现 20MB 级的 json.dumps 全量物化。
        from routes.chat_api import _request_fingerprint
        from models import OpenAIRequest

        def request_with(image_data):
            return OpenAIRequest(model="gemini-3.1-flash-image", messages=[{
                "role": "user", "content": [
                    {"type": "text", "text": "画一只猫"},
                    {"type": "image_url", "image_url": {"url": f"data:image/png;base64,{image_data}"}},
                ]}])

        big = "QUJD" * 5000
        fp_same_a = _request_fingerprint(request_with(big))
        fp_same_b = _request_fingerprint(request_with(big))
        fp_other = _request_fingerprint(request_with("WFla" * 5000))
        self.assertEqual(fp_same_a, fp_same_b)
        self.assertNotEqual(fp_same_a, fp_other)
        # 折叠生效：指纹不含原始 base64，只含摘要。
        self.assertNotIn(big, fp_same_a)
        self.assertEqual(len(fp_same_a), 64)
        # 短文本也完整参与同一规范 JSON 摘要，不保留明文。
        short = OpenAIRequest(model="gemini-3.6-flash",
                              messages=[{"role": "user", "content": "你好"}])
        short_fp = _request_fingerprint(short)
        short.messages[0].content = "您好"
        self.assertNotEqual(short_fp, _request_fingerprint(short))

    def test_sse_frame_kind_fast_path_matches_parsed_semantics(self):
        # O-7：子串快筛与完整解析口径一致——内容帧零解析直通，空串内容
        # 帧（Express 真实存在）不得误判为内容（否则锁死跨通道兜底）。
        from routes.chat_api import _sse_frame_kind
        cases = [
            ('data: {"choices":[{"delta":{"content":"hello"}}]}\n\n', "content"),
            ('data: {"choices":[{"delta":{"content":""}}]}\n\n', "other"),
            ('data: {"choices":[{"delta":{"reasoning_content":"think"}}]}\n\n', "content"),
            ('data: {"choices":[{"delta":{"reasoning_content":""}}]}\n\n', "other"),
            ('data: {"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}\n\n', "content"),
            ('data: {"choices":[{"delta":{"tool_calls":[]}}]}\n\n', "other"),
            ('data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n', "other"),
            ('data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n', "finish"),
            ('data: {"error":{"code":429,"message":"quota"}}\n\n', "error"),
            ('data: [DONE]\n\n', "done"),
            (': keep-alive\n\n', "keepalive"),
            # REQ-P3-7：假流式心跳改注释帧后，chatcmpl-keepalive data 帧
            # 不再由任何生产方产生，分类器不再特判（旧形状归 other）。
            ('data: {"id":"chatcmpl-keepalive","choices":[]}\n\n', "other"),
            ('data: {"choices":[],"usage":{"total_tokens":1}}\n\n', "other"),
        ]
        for frame, expected in cases:
            with self.subTest(frame=frame[:60]):
                self.assertEqual(_sse_frame_kind(frame)[0], expected)
                # bytes 帧归一化后同口径。
                self.assertEqual(_sse_frame_kind(frame.encode())[0], expected)

    def test_proxy_list_parse_cache_follows_value_changes(self):
        # O-3：按输入值缓存，保存设置 / 运行期改写环境值都要立即生效。
        import runtime_state as rs
        with mock.patch.object(rs.app_state, "get_raw_stored_setting", return_value=None):
            with mock.patch.object(config, "PROXY_URL", "socks5://cache-a:1080"), \
                 mock.patch.object(config, "PROXY_URLS", None):
                self.assertEqual(rs.get_effective_proxy_urls(), ["socks5://cache-a:1080"])
            with mock.patch.object(config, "PROXY_URL", "socks5://cache-b:1080"), \
                 mock.patch.object(config, "PROXY_URLS", None):
                self.assertEqual(rs.get_effective_proxy_urls(), ["socks5://cache-b:1080"])
            # 存储值优先于环境值，保存动作换键失效。
            with mock.patch.object(rs.app_state, "get_raw_stored_setting", return_value="http://saved:8080"):
                self.assertEqual(rs.get_effective_proxy_urls(), ["http://saved:8080"])
            with mock.patch.object(rs.app_state, "get_raw_stored_setting", return_value=[]):
                self.assertEqual(rs.get_effective_proxy_urls(), [])

    def test_usage_snapshot_short_circuit_keeps_counter_merges(self):
        # O-5：计数器未变的快照跳过 merge；变化（含新增计数器）时正常合并。
        from usage import map_usage, merge_usage_metadata, usage_snapshot_unchanged
        first = merge_usage_metadata(None, {"promptTokenCount": 10, "candidatesTokenCount": 5})
        same = {"promptTokenCount": 10, "candidatesTokenCount": 5}
        self.assertTrue(usage_snapshot_unchanged(first, same))
        grown = {"promptTokenCount": 10, "candidatesTokenCount": 8}
        self.assertFalse(usage_snapshot_unchanged(first, grown))
        # previous 缺失的计数器出现 = 变化（merge 会补录）。
        added = {"promptTokenCount": 10, "candidatesTokenCount": 5, "thoughtsTokenCount": 3}
        self.assertFalse(usage_snapshot_unchanged(first, added))
        second = merge_usage_metadata(first, grown)
        self.assertEqual(map_usage(second)["completion_tokens"], 8)

    def test_count_tokens_image_estimation_uses_counter_not_padding(self):
        # O-10：图片估算走计数器（无 "x" 占位串物化），量级与旧口径一致。
        import tracemalloc
        from claude_protocol import estimate_request_tokens
        body = {"messages": [{"role": "user", "content": [
            {"type": "text", "text": "hi"},
            {"type": "image", "source": {"type": "base64", "media_type": "image/png",
                                         "data": "QUJD" * (1024 * 1024)}},
        ]}]}
        tracemalloc.start()
        tokens = estimate_request_tokens(body)
        _, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        # 1MiB base64 → 折半字节的图片 ≈ 26 万 token 量级；瞬时峰值应远
        # 小于旧实现的「等长占位串 + join」（>1MiB）。
        self.assertGreater(tokens, 200_000)
        self.assertLess(peak, 512 * 1024)


if __name__ == "__main__":
    unittest.main()
