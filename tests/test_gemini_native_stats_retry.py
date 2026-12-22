"""Gemini 原生接口统计和重试回归：python tests/test_gemini_native_stats_retry.py。

通过实际 FastAPI 路由和统计中间件发请求，上游完全使用 MockTransport。
"""
from settings_fixture import saved_settings
import asyncio
import codecs
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import time
import types
import unittest
from unittest import mock


import httpx
import anyio
from fastapi.testclient import TestClient
from starlette.requests import ClientDisconnect

import config
import main
from failed_request_bodies import FailedRequestBodies
from logger import ProxyStats
from request_tracking import MAX_INSPECTION_BYTES, request_registry
import auth
from routes import gemini_native
from upstreams import native_passthrough
from upstreams import native_catalog
import retry_policy
import runtime_state

COMPLETE_SSE = b'data: {"candidates": [{"content": {"parts": [{"text": "ok"}]}, "finishReason": "STOP"}]}\n\n'


class KeyManager:
    def __init__(self, keys=("key-1",)):
        self.records = [{"key": key, "project_id": f"project-{i}"}
                        for i, key in enumerate(keys)]
        self.index = 0

    def get_total_keys(self):
        return len(self.records)

    def get_express_record(self, exclude_key=None):
        if not self.records:
            return None
        record = self.records[self.index % len(self.records)]
        self.index += 1
        return record.copy()


class NativeStatsRetryTests(unittest.TestCase):
    def setUp(self):
        self.stats = ProxyStats()
        self.settings = dict(config.DEFAULT_SETTINGS, retry_max=2,
                             retry_backoff_seconds=0, express_location="")
        self.requests = []
        self.manager = KeyManager()
        self.responder = lambda request: httpx.Response(200, json={"candidates": []})

        def handler(request):
            self.requests.append(request)
            return self.responder(request)

        self.upstream = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        patches = [
            mock.patch.object(main, "stats", self.stats),
            mock.patch.object(gemini_native, "stats", self.stats), mock.patch.object(native_passthrough, "stats", self.stats),
            mock.patch.object(auth, "API_KEY", "client-key"),
            mock.patch.object(main.app.state, "express_key_manager", self.manager),
            mock.patch.object(native_passthrough, "passthrough_client_pool",
                              types.SimpleNamespace(get=lambda factory, proxy_uri=None: self.upstream)),
            mock.patch.object(gemini_native.app_state, "get_settings",
                              side_effect=lambda: self.settings.copy()),
            saved_settings(gemini_native.app_state, self.settings),
        ]
        for patch in patches:
            patch.start()
            self.addCleanup(patch.stop)
        self.addCleanup(lambda: asyncio.run(self.upstream.aclose()))
        # 不进入 lifespan：不启动真实上游探测、模型刷新等后台网络任务。
        self.client = TestClient(main.app)
        self.addCleanup(self.client.close)

    def post(self, action="generateContent", prefix="v1beta", **kwargs):
        kwargs.setdefault("headers", {"x-goog-api-key": "client-key"})
        if "content" not in kwargs:
            kwargs.setdefault("json", {"contents": [{"parts": [{"text": "hi"}]}]})
        return self.client.post(f"/{prefix}/models/gemini-test:{action}", **kwargs)

    def assert_stats(self, total=1, success=1, error=0, retries=0):
        values = self.stats.get_json_stats()
        self.assertEqual({key: values[key] for key in ("total", "success", "error", "retries")},
                         dict(total=total, success=success, error=error, retries=retries))

    def test_native_actions_and_prefixes_count_once(self):
        def responder(request):
            if ":streamGenerateContent" in str(request.url):
                return httpx.Response(200, content=COMPLETE_SSE,
                                      headers={"content-type": "text/event-stream"})
            return httpx.Response(200, json={"candidates": []})

        self.responder = responder
        count = 0
        for prefix in ("v1beta", "v1"):
            for action in ("generateContent", "streamGenerateContent", "countTokens", "embedContent"):
                with self.subTest(prefix=prefix, action=action):
                    self.assertEqual(self.post(action, prefix).status_code, 200)
                    count += 1
                    self.assert_stats(total=count, success=count)

    def test_whole_provider_error_in_http_200_keeps_wire_and_reports_one_failure(self):
        original = b' { "contents": [{"parts":[{"text":"count this offline request"}]}] }\n'
        wire = (b' { "usageMetadata": {"totalTokenCount": 9}, "error" : {"code":429, "message":"fixture detail",'
                b' "status": "RESOURCE_EXHAUSTED"} }\r\n')
        ctype = "application/json; charset=utf-8"
        self.responder = lambda _: httpx.Response(200, content=wire, headers={
            "content-type": ctype, "retry-after": "13"})
        store = FailedRequestBodies()
        n = 0
        with (mock.patch.object(runtime_state.app_state, "failed_request_bodies", store),
              mock.patch.object(native_passthrough, "log_native_usage", wraps=native_passthrough.log_native_usage) as usage):
            for diagnostics in (False, True):
                for capture in (False, True):
                    with self.subTest(diagnostics=diagnostics, capture=capture):
                        self.settings["request_diagnostics"] = diagnostics
                        store.set_enabled(capture)
                        response = self.post(content=original)
                        n += 1
                        self.assertEqual((response.status_code, response.content, response.headers["content-type"],
                                          response.headers["retry-after"]), (200, wire, ctype, "13"))
                        usage.assert_called_with({"totalTokenCount": 9})
                        self.assert_stats(total=n, success=0, error=n)
                        self.assertEqual([r.content for r in self.requests], [original] * n)
                        trace_id = response.headers["x-trace-id"]
                        trace = request_registry.get(trace_id).snapshot(detail=True)
                        self.assertEqual((trace["http_status"], trace["outcome"], trace["error_code"],
                                          trace["connection"], trace["active"], trace["attempts"], trace["retries"]),
                                         (200, "error", 429, "completed", False, 1, 0))
                        self.assertEqual([e["message"] for e in trace["events"] if e["kind"] == "generation_end"],
                                         ["上游生成结束：error。"])
                        self.assertEqual(store.get(trace_id), original if capture else None)
                        if not diagnostics:
                            self.assertNotIn("fixture detail", str(trace))

    def test_only_final_http_200_with_an_exact_google_json_code_changes_aggregate(self):
        self.settings.update(request_diagnostics=False, retry_max=0)
        store = FailedRequestBodies()
        store.set_enabled(True)
        body = b'{"contents":[{"parts":[{"text":"offline control"}]}]}'
        typed = b'{"error":{"code":429}}'
        cases = (
            (200, b'{"candidates":[{"content":{"parts":[{"functionCall":{"name":"echo",'
                  b'"args":{"error":{"code":429}}}}]},"finishReason":"STOP"}]}', "application/json", None),
            (200, b'[{"error":{"code":429}}]', "application/json", None),
            (200, typed, "text/plain", None),
            (200, b'{"error":{"code":"429"}}', "application/json", None),
            (200, b'{"error":{"code":false}}', "application/json", None),
            (200, b'{"error":{"code":600}}', "application/json", None),
            (200, typed + b'!', "application/json", None),
            (200, b'{"error":{"code":499}}', "application/json", 499),
            (201, typed, "application/json", None),
            (400, b'{"error":{"code":400}}', "application/json", 400),
        )
        success = errors = 0
        with mock.patch.object(runtime_state.app_state, "failed_request_bodies", store):
            for status, wire, ctype, expected in cases:
                with self.subTest(status=status, wire=wire, content_type=ctype):
                    self.responder = lambda _: httpx.Response(status, content=wire, headers={"content-type": ctype})
                    response = self.post(content=body)
                    self.assertEqual((response.status_code, response.content), (status, wire))
                    success += expected is None
                    errors += expected is not None
                    self.assert_stats(total=success + errors, success=success, error=errors)
                    # Only a genuine 499 is excluded by the existing failed-request capture policy.
                    if expected is not None:
                        trace_id = response.headers["x-trace-id"]
                        trace = request_registry.get(trace_id).snapshot()
                        self.assertEqual((trace["outcome"], trace["error_code"], trace["connection"]),
                                         ("error", expected, "completed"))
                        self.assertEqual(store.get(trace_id), None if expected == 499 else body)

    def test_other_whole_native_actions_keep_status_based_accounting(self):
        self.settings["request_diagnostics"] = False
        wire = b'{"error":{"code":429}}'
        self.responder = lambda _: httpx.Response(200, content=wire, headers={"content-type": "application/json"})
        for n, action in enumerate(("countTokens", "embedContent"), 1):
            with self.subTest(action=action):
                response = self.post(action)
                self.assertEqual((response.status_code, response.content), (200, wire))
                self.assert_stats(total=n, success=n)

    def test_mixed_sse_terminators_are_relayed_byte_exactly(self):
        first = b'data: {"candidates":[{"content":{"parts":[{"text":"hello"}]}}]}\n\r\n'
        final = b'data: {"candidates":[{"finishReason":"STOP"}]}\r\n\r'

        async def stream():
            for part in (first[:-1], first[-1:] + final[:-1], final[-1:]):
                yield part

        self.responder = lambda _: httpx.Response(
            200, content=stream(), headers={"content-type": "text/event-stream"})
        response = self.post("streamGenerateContent?alt=sse")
        self.assertEqual(response.status_code, 200)
        self.assertIn(first + final, response.content)
        self.assert_stats()

    def test_initial_split_bom_preserves_content_in_direct_and_buffered_delivery(self):
        bom = codecs.BOM_UTF8
        event = COMPLETE_SSE.replace(b"ok", b"kept" + bom + b"text")

        async def stream():
            for piece in (b"", bom[:1], bom[1:2], bom[2:] + event):
                yield piece

        self.responder = lambda _: httpx.Response(
            200, content=stream(), headers={"content-type": "text/event-stream"})
        with mock.patch.object(gemini_native, "resumable_enabled", return_value=True):
            for buffered in ("0", "1"):
                with self.subTest(buffered=buffered):
                    response = self.post("streamGenerateContent?alt=sse",
                                         headers={"x-goog-api-key": "client-key", "x-resumable": buffered})
                    self.assertEqual(response.status_code, 200)
                    self.assertIn(event, response.content)
                    self.assertNotIn(b'"error"', response.content)
                    self.assertEqual(response.content.count(bom), 1)  # only model-authored text
                    if buffered == "1":
                        rid = response.headers["x-resume-id"].encode()
                        self.assertIn(b"id: " + rid + b":0\n" + event, response.content)
        self.assertEqual(len(self.requests), 2)

    def test_positive_503_advisory_preserves_native_http_error_without_exit_switch(self):
        self.settings.update(retry_max=0)
        payload = {"error": {"code": 503, "message": "original advised error"}}
        for action in ("generateContent", "streamGenerateContent?alt=sse"):
            with self.subTest(action=action):
                self.requests.clear()
                self.responder = lambda _: httpx.Response(503, headers={"retry-after": "45"}, json=payload)
                with mock.patch("proxy_failover.get_effective_proxy_uris_for_account",
                                return_value=["http://first.test", "http://second.test"]):
                    response = self.post(action, headers={"x-goog-api-key": "client-key", "x-resumable": "0"})
                self.assertEqual((response.status_code, response.json(), response.headers["retry-after"]),
                                 (503, payload, "45"))
                self.assertEqual(len(self.requests), 1)

    def test_native_pinned_failure_respects_minimum_wait_before_attempting_bare_path(self):
        self.settings.update(retry_max=0, express_location="global")
        payload = {"error": {"code": 404, "message": "Publisher model was not found"}}
        for hint, hold in (("45", True), ("Fri, 01 Jan 2100 00:00:00 GMT", True),
                           ("0", False), ("invalid", False), (None, False)):
            for action in ("generateContent", "streamGenerateContent?alt=sse"):
                with self.subTest(hint=hint, action=action):
                    self.requests.clear()
                    def respond(request):
                        if "/projects/" in request.url.path:
                            return httpx.Response(404, headers={"retry-after": hint} if hint else {}, json=payload)
                        return httpx.Response(200, content=COMPLETE_SSE, headers={"content-type": "text/event-stream"})
                    self.responder = respond
                    result = self.post(action, headers={"x-goog-api-key": "client-key", "x-resumable": "0"})
                    self.assertEqual(result.status_code, 404 if hold else 200)
                    self.assertEqual(len(self.requests), 1 if hold else 2)
                    if hold:
                        self.assertEqual(result.headers["retry-after"], hint)
                        self.assertEqual(result.json(), payload)

    def test_slow_native_sse_never_loses_real_error_to_malformed_advisory(self):
        payload = b'{"error":{"code":429,"message":"original quota","status":"RESOURCE_EXHAUSTED"}}'
        class Slow(httpx.AsyncByteStream):
            async def __aiter__(self):
                await asyncio.sleep(0.3)  # cross the fast HTTP error window
                yield payload
        self.settings.update(retry_max=0)
        for hint, expected in ((b"45", b"45"), (b"0", b"0"),
                               (b"Fri, 01 Jan 2100 00:00:00 GMT", b"Fri, 01 Jan 2100 00:00:00 GMT"),
                               (None, None), (b"not-a-date", None), (b"9" * 140, None), (b"tempor\xe9", None)):
            with self.subTest(hint=hint):
                self.requests.clear()
                headers = [(b"content-type", b"application/json")]
                if hint is not None:
                    headers.append((b"retry-after", hint))
                self.responder = lambda _: httpx.Response(429, headers=headers, stream=Slow())
                result = self.post("streamGenerateContent?alt=sse",
                                   headers={"x-goog-api-key": "client-key", "x-resumable": "0"})
                self.assertEqual((result.status_code, len(self.requests)), (200, 1))
                lines = result.content.splitlines()
                self.assertEqual([line for line in lines if line.startswith(b": upstream-status")],
                                 [b": upstream-status 429"])
                self.assertEqual([line for line in lines if line.startswith(b": retry-after")],
                                 [] if expected is None else [b": retry-after " + expected])
                self.assertEqual([line[6:] for line in lines if line.startswith(b"data: ")], [payload])

    def test_single_key_429_retries_for_both_formats(self):
        for action in ("generateContent", "streamGenerateContent"):
            with self.subTest(action=action):
                self.requests.clear()
                self.responder = lambda request: (
                    httpx.Response(429, json={"error": {"code": 429}})
                    if len(self.requests) == 1 else
                    httpx.Response(200, content=COMPLETE_SSE,
                                   headers={"content-type": "text/event-stream"}))
                response = self.post(action)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(len(self.requests), 2)
                self.assertEqual({r.headers["x-goog-api-key"] for r in self.requests}, {"key-1"})
        self.assert_stats(total=2, success=2, retries=2)

    def test_single_key_repeated_429_keeps_bare_fallback_and_full_budget(self):
        self.settings.update(retry_max=10, express_location="global")
        for action in ("generateContent", "streamGenerateContent"):
            with self.subTest(action=action):
                self.requests.clear()
                bare_attempts = 0

                def responder(request):
                    nonlocal bare_attempts
                    if "/projects/" in request.url.path:
                        return httpx.Response(404, json={"error": {"message": "Publisher model was not found"}})
                    bare_attempts += 1
                    if bare_attempts <= 10:
                        return httpx.Response(429, json={"error": {"code": 429}})
                    return httpx.Response(200, content=COMPLETE_SSE,
                                          headers={"content-type": "text/event-stream"})

                self.responder = responder
                self.assertEqual(self.post(action).status_code, 200)
                self.assertEqual(len(self.requests), 12)
                self.assertTrue(all("/projects/" not in req.url.path for req in self.requests[1:]))
                self.assertEqual({req.headers["x-goog-api-key"] for req in self.requests}, {"key-1"})
        self.assert_stats(total=2, success=2, retries=20)

    def test_pool_can_wrap_until_configured_budget_exhausted(self):
        self.manager.records.append({"key": "key-2", "project_id": "project-2"})
        self.settings["retry_max"] = 3
        body = b'{"error":{"code":429,"message":"quota"}}'
        self.responder = lambda request: httpx.Response(429, content=body,
                                                       headers={"retry-after": "0"})
        response = self.post()
        self.assertEqual(response.status_code, 429)
        self.assertEqual(response.content, body)
        self.assertEqual(response.headers["retry-after"], "0")
        self.assertEqual([r.headers["x-goog-api-key"] for r in self.requests],
                         ["key-1", "key-2", "key-1", "key-2"])
        self.assert_stats(success=0, error=1, retries=3)

    def test_zero_retries_still_sends_one_request(self):
        self.settings["retry_max"] = 0
        self.responder = lambda request: httpx.Response(429, json={"error": {"code": 429}})
        self.assertEqual(self.post().status_code, 429)
        self.assertEqual(len(self.requests), 1)
        self.assert_stats(success=0, error=1)

    def test_non_retryable_error_is_counted_once(self):
        self.responder = lambda request: httpx.Response(400, json={"error": {"code": 400}})
        self.assertEqual(self.post().status_code, 400)
        self.assertEqual(len(self.requests), 1)
        self.assert_stats(success=0, error=1)

    def test_no_keys_is_counted_as_error(self):
        self.manager.records.clear()
        self.assertEqual(self.post().status_code, 403)
        self.assertEqual(len(self.requests), 0)
        self.assert_stats(success=0, error=1)

    def test_auth_and_invalid_body_are_counted(self):
        self.assertEqual(self.post(headers={"x-goog-api-key": "wrong"}).status_code, 401)
        self.assertEqual(self.post(content=b"not-json").status_code, 400)
        self.assertEqual(len(self.requests), 0)
        self.assert_stats(total=2, success=0, error=2)

    def test_health_and_model_list_do_not_count(self):
        self.assertEqual(self.client.get("/healthz").status_code, 200)
        with mock.patch.object(gemini_native, "get_express_models", return_value=["gemini-test"]):
            response = self.client.get("/v1beta/models", headers={"x-goog-api-key": "client-key"})
            self.assertEqual(response.status_code, 200)
        self.assert_stats(total=0, success=0)

    def test_openai_route_still_counts(self):
        self.assertEqual(self.client.post("/v1/chat/completions", json={}).status_code, 401)
        self.assert_stats(success=0, error=1)


    def test_configured_backoff_and_retry_after(self):
        self.settings["retry_backoff_seconds"] = 7
        self.settings["retry_jitter_seconds"] = 1  # 固定 7s ± 0.5s 抖动，不随次数增长
        # 超过本地等待上限的提示原样返回，不把 300s 缩短到 7.5s 再重发。
        for header, expected in ((None, 7), ("0.25", 0.25), ("invalid", 7),
                                 ("-1", 7), ("NaN", 7), ("Infinity", 7), ("300", None)):
            with self.subTest(retry_after=header):
                self.requests.clear()

                def responder(request):
                    if len(self.requests) == 1:
                        return httpx.Response(429, json={"error": {"code": 429}},
                                              headers={"retry-after": header} if header is not None else {})
                    return httpx.Response(200, json={})

                self.responder = responder
                with mock.patch.object(native_passthrough, "_wait_for_retry", return_value=True) as wait:
                    response = self.post()
                    if expected is None:
                        self.assertEqual(response.status_code, 429)
                        self.assertEqual(response.headers["retry-after"], header)
                        wait.assert_not_awaited()
                        continue
                    self.assertEqual(response.status_code, 200)
                    delay = wait.await_args.args[1]
                    if expected == 7:
                        # 固定间隔 7s ± 0.5s 抖动窗口
                        self.assertGreaterEqual(delay, 6.5)
                        self.assertLessEqual(delay, 7.5)
                    else:
                        self.assertEqual(delay, expected)
        self.assert_stats(total=7, success=6, error=1, retries=6)

    def test_server_errors_use_same_retry_budget(self):
        for status in (500, 502, 503, 504):
            with self.subTest(status=status):
                self.requests.clear()

                def responder(request):
                    if len(self.requests) == 1:
                        return httpx.Response(status, json={"error": {"code": status}})
                    return httpx.Response(200, json={})

                self.responder = responder
                self.assertEqual(self.post().status_code, 200)
                self.assertEqual(len(self.requests), 2)
        self.assert_stats(total=4, success=4, retries=4)

    def test_network_timeout_retries_single_key(self):
        def responder(request):
            if len(self.requests) == 1:
                raise httpx.ReadTimeout("timeout", request=request)
            return httpx.Response(200, json={})
        self.responder = responder
        self.assertEqual(self.post().status_code, 200)
        self.assertEqual(len(self.requests), 2)
        self.assert_stats(retries=1)

    def test_pin_fallback_then_429_rotates_key_and_resolves_its_project(self):
        self.settings["express_location"] = "global"
        self.manager.records.append({"key": "key-2", "project_id": "project-2"})

        def responder(request):
            if len(self.requests) == 1:
                return httpx.Response(404, json={"error": {"message": "Publisher model was not found"}})
            if len(self.requests) == 2:
                return httpx.Response(429, json={"error": {"code": 429}})
            return httpx.Response(200, json={})
        self.responder = responder
        self.assertEqual(self.post().status_code, 200)
        self.assertEqual(len(self.requests), 3)
        self.assertIn("/projects/project-0/", self.requests[0].url.path)
        self.assertNotIn("/projects/", self.requests[1].url.path)
        self.assertIn("/projects/project-2/", self.requests[2].url.path)
        self.assertEqual([r.headers["x-goog-api-key"] for r in self.requests],
                         ["key-1", "key-1", "key-2"])
        self.assert_stats(retries=1)

    def test_native_location_snapshot_survives_a_committed_update_and_retry(self):
        self.settings.update(retry_max=1, native_thinking_mode="request")
        self.manager.records.append({"key": "key-2", "project_id": "project-2"})
        directory = self.enterContext(TemporaryDirectory())
        self.enterContext(mock.patch.object(runtime_state, "STATE_FILE", str(Path(directory) / "state.json")))
        state = runtime_state.AppState()
        state.update_settings({"express_location": "us-central1"})
        original_settings = runtime_state.app_state.get_committed_settings

        pin_keys = ("express_location", "express_location_fallback_enabled", "express_location_fallbacks")

        def committed(*keys):
            if keys == pin_keys:
                return state.get_committed_settings(*keys)
            return original_settings(*keys)

        first_attempt, release = Event(), Event()

        def responder(_request):
            if len(self.requests) == 1:
                first_attempt.set()
                self.assertTrue(release.wait(5))
                return httpx.Response(503, json={"error": {"code": 503, "message": "Transient offline response"}})
            return httpx.Response(200, content=COMPLETE_SSE, headers={"content-type": "text/event-stream"})

        self.responder = responder
        raw = (b'{"contents":[{"role":"user","parts":[{"text":"Check the revised figures."}]}],'
               b'"generationConfig":{"temperature":0.250000000000000000001}}')
        request = {"content": raw, "headers": {"x-goog-api-key": "client-key", "x-resumable": "0",
                                               "content-type": "application/json"}}
        action = "streamGenerateContent?alt=sse"
        with (mock.patch.object(runtime_state.app_state, "get_committed_settings", side_effect=committed) as snapshot,
              mock.patch.object(runtime_state.app_state, "get_settings",
                                side_effect=AssertionError("Native routing should not copy all settings")),
              ThreadPoolExecutor(max_workers=1) as worker):
            pending = worker.submit(self.post, action, **request)
            try:
                self.assertTrue(first_attempt.wait(5))
                state.update_settings({"express_location": "europe-west1"})
            finally:
                release.set()
            first = pending.result(5)
            next_request = self.post(action, **request)
        self.assertEqual(sum(call.args == pin_keys for call in snapshot.call_args_list), 2)
        self.assertEqual([r.url.path for r in self.requests], [
            f"/v1beta1/projects/{project}/locations/{location}/publishers/google/models/gemini-test:streamGenerateContent"
            for project, location in (("project-0", "us-central1"), ("project-2", "us-central1"),
                                      ("project-0", "europe-west1"))
        ])
        self.assertEqual([r.content for r in self.requests], [raw] * 3)
        self.assertEqual([r.headers["x-goog-api-key"] for r in self.requests], ["key-1", "key-2", "key-1"])
        for result, attempts in ((first, 2), (next_request, 1)):
            self.assertEqual(result.status_code, 200)
            # The slow setup wrapper may add its own leading keepalive.
            self.assertIn(result.content, (b"\n\n" + COMPLETE_SSE, b"\n\n\n\n" + COMPLETE_SSE))
            trace = request_registry.get(result.headers["x-trace-id"]).snapshot()
            self.assertEqual((trace["attempts"], trace["retries"], trace["outcome"]),
                             (attempts, attempts - 1, "succeeded"))
        self.assert_stats(total=2, success=2, retries=1)

    def test_disconnect_during_backoff_stops_without_counting_retry(self):
        self.responder = lambda request: httpx.Response(429, json={"error": {"code": 429}})
        with mock.patch.object(native_passthrough, "_wait_for_retry", return_value=False):
            self.assertEqual(self.post().status_code, 499)
        self.assertEqual(len(self.requests), 1)
        self.assert_stats(success=0, error=1)

    def test_stream_failure_counts_error_and_closes_upstream(self):
        async def broken_stream():
            yield b'data: {"candidates": []}\n\n'
            raise httpx.ReadError("stream interrupted")

        upstream = httpx.Response(200, content=broken_stream(),
                                  headers={"content-type": "text/event-stream"})

        async def run():
            response = await native_passthrough.relay_stream(upstream)
            with self.assertRaises(httpx.ReadError):
                async for _ in response.body_iterator:
                    pass
        asyncio.run(run())
        self.assertTrue(upstream.is_closed)
        self.assert_stats(total=0, success=0, error=1)

    def test_resumable_slow_setup_failure_is_counted_as_error(self):
        # 2026-11 P2-8 回归：续传慢路径（setup 超过 50ms 窗口）以 200+SSE
        # 错误帧交付，middleware 看不到状态码——done-callback 必须补记一次
        # error，否则 total ≠ success + error 永久漂移（chat_api 同模式）。
        self.settings["resumable_enabled"] = True

        async def slow_passthrough(request, model, action, query, payload):
            await asyncio.sleep(0.15)  # 异步延迟：超过 0.05s 快路径窗口
            return gemini_native._native_error(500, "boom")

        with mock.patch.object(native_passthrough, "passthrough_request", side_effect=slow_passthrough):
            response = self.post("streamGenerateContent", params={"alt": "sse"},
                                 headers={"x-goog-api-key": "client-key", "x-resumable": "1"})
        self.assertEqual(response.status_code, 200)  # 慢路径：SSE 先行
        self.assertIn("boom", response.text)
        # done-callback 在事件循环内即刻调度；短暂轮询等统计落地。
        for _ in range(50):
            if self.stats.error_requests:
                break
            time.sleep(0.02)
        self.assert_stats(total=1, success=0, error=1)

    def test_resumable_slow_setup_success_is_counted_once(self):
        # 对照组：慢 setup 但最终成功——内层 _relay 记一次 success，
        # setup 的 done-callback 不得补 error（无双计）。
        self.settings["resumable_enabled"] = True
        upstream = httpx.Response(200, content=COMPLETE_SSE,
                                  headers={"content-type": "text/event-stream"})

        async def slow_passthrough(request, model, action, query, payload):
            await asyncio.sleep(0.15)
            return await native_passthrough.relay_stream(upstream)

        with mock.patch.object(native_passthrough, "passthrough_request", side_effect=slow_passthrough):
            response = self.post("streamGenerateContent", params={"alt": "sse"},
                                 headers={"x-goog-api-key": "client-key", "x-resumable": "1"})
        self.assertEqual(response.status_code, 200)
        self.assertIn("ok", response.text)
        for _ in range(50):
            if self.stats.success_requests:
                break
            time.sleep(0.02)
        self.assert_stats(total=1, success=1, error=0)

    def test_429_stream_response_is_closed_before_retry(self):
        closed = []

        class ErrorStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b'{"error":{"code":429}}'

            async def aclose(self):
                closed.append(True)

        def responder(request):
            if len(self.requests) == 1:
                return httpx.Response(429, stream=ErrorStream())
            self.assertEqual(closed, [True])
            return httpx.Response(200, content=COMPLETE_SSE,
                                  headers={"content-type": "text/event-stream"})
        self.responder = responder
        response = self.post("streamGenerateContent")
        self.assertEqual(response.content, COMPLETE_SSE)
        self.assert_stats(retries=1)

    def test_metadata_only_stream_is_never_counted_as_success(self):
        self.responder = lambda request: httpx.Response(
            200, content=b'data: {"usageMetadata": {"totalTokenCount": 42}}\n\n',
            headers={"content-type": "text/event-stream"})
        response = self.post("streamGenerateContent")
        self.assertEqual(response.status_code, 502)
        self.assertEqual(response.json()["error"]["code"], 502)
        self.assertEqual(len(self.requests), 1)
        self.assert_stats(success=0, error=1)

    def test_explicit_sse_request_rejects_non_sse_upstream(self):
        response = self.client.post("/v1beta/models/gemini-test:streamGenerateContent?alt=sse",
                                    json={}, headers={"x-goog-api-key": "client-key"})
        self.assertEqual(response.status_code, 502)
        self.assertIn("SSE", response.json()["error"]["message"])
        self.assert_stats(success=0, error=1)

    def test_full_resource_model_paths_are_routable(self):
        for path in ("projects/project/locations/global/publishers/google/models/gemini-test",
                     "publishers/google/models/gemini-test", "tunedModels/custom"):
            with self.subTest(path=path):
                response = self.client.post(f"/v1beta/models/{path}:generateContent", json={},
                                            headers={"x-goog-api-key": "client-key"})
                self.assertEqual(response.status_code, 200)
                self.assertEqual(self.requests[-1].url.path, f"/v1beta1/{path}:generateContent")
        self.assert_stats(total=3, success=3)

    def test_invalid_local_request_error_is_not_retried(self):
        def responder(request):
            raise ValueError("Invalid header for quota model-429")
        self.responder = responder
        self.assertEqual(self.post().status_code, 502)
        self.assertEqual(len(self.requests), 1)
        self.assert_stats(success=0, error=1)

    def test_network_failure_returns_native_json_instead_of_plain_text(self):
        self.settings["retry_max"] = 0
        def responder(request):
            raise httpx.ConnectError("socket failed", request=request)
        self.responder = responder
        response = self.post()
        self.assertEqual(response.status_code, 502)
        self.assertEqual(response.json()["error"]["code"], 502)
        self.assert_stats(success=0, error=1)

    def test_broken_error_body_keeps_status_with_a_readable_json_error(self):
        self.settings["retry_max"] = 0
        closed = []
        class Broken(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b'{"error":'
                raise httpx.ReadError("error body interrupted")
            async def aclose(self):
                closed.append(True)
        self.responder = lambda request: httpx.Response(503, stream=Broken())
        response = self.post("streamGenerateContent")
        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json()["error"]["code"], 503)
        self.assertTrue(closed)
        self.assert_stats(success=0, error=1)

    def test_key_pool_removed_after_empty_429_keeps_error_code_consistent(self):
        def responder(request):
            self.manager.records.clear()
            return httpx.Response(429, content=b"")
        self.responder = responder
        response = self.post()
        self.assertEqual(response.status_code, 429)
        self.assertEqual(response.json()["error"]["code"], 429)
        self.assertEqual(response.json()["error"]["status"], "RESOURCE_EXHAUSTED")
        self.assert_stats(success=0, error=1)

    def test_upstream_base_url_trailing_slash_is_normalized(self):
        with mock.patch.object(native_catalog, "EXPRESS_BASE", "https://example.test/"):
            self.assertEqual(native_catalog.build_upstream_url("gemini-test", "countTokens"),
                             "https://example.test/v1beta1/publishers/google/models/gemini-test:countTokens")


class BufferedErrorInspectionTests(unittest.TestCase):
    def _record(self, body, *, action="generateContent", status=200, mime="application/json"):
        with (mock.patch.object(native_passthrough.json, "loads", wraps=json.loads) as loads,
              mock.patch.object(native_passthrough, "stats") as stats, mock.patch.object(native_passthrough, "log_native_usage") as log):
            native_passthrough._record_buffered_outcome("fixture", action, 0, status, mime, body)
        log.assert_called_once()
        return loads.call_count, log.call_args.args[0], stats.method_calls

    def test_one_decode_for_signed_call_with_nested_error_or_real_root_error(self):
        usage = {"promptTokenCount": 4, "totalTokenCount": 7}
        for fields, disposition in (
            ({"candidates": [{"content": {"role": "model", "parts": [{
                "functionCall": {"id": "c1", "name": "summarize", "args": {"error": {"code": 429}}},
                "thoughtSignature": "c2lnbmVk"}]}, "finishReason": "STOP"}]}, mock.call.add_success()),
            ({"error": {"code": 429, "status": "RESOURCE_EXHAUSTED"}}, mock.call.add_error()),
            ({"candidates": [{"content": {"parts": [{"text": "café"}]}}]}, mock.call.add_success()),
        ):
            with self.subTest(disposition=disposition, fields=tuple(fields)):
                wire = json.dumps({**fields, "usageMetadata": usage}).encode()
                self.assertEqual(self._record(wire), (1, usage, [disposition]))

    def test_usage_log_and_status_keep_their_independent_gates(self):
        usage = {"totalTokenCount": 3}
        typed = b'{"error":{"code":503},"usageMetadata":{"totalTokenCount":3}}'
        escaped = typed.replace(b"usageMetadata", br"usage\u004detadata")
        for wire, options, count, expected_usage, error in (
            (escaped, {}, 1, None, True),
            (escaped[:-1] + b',"note":"usageMetadata"}', {}, 1, usage, True),
            (typed.decode().encode("utf-16"), {}, 1, None, True),
            (typed, {"mime": "text/plain"}, 1, usage, False),
            (typed, {"status": 201}, 1, usage, False),
            (typed, {"action": "countTokens"}, 1, usage, False),
            (typed + b" " * native_passthrough.MAX_INSPECTION_BYTES, {}, 1, usage, False),
            (b'[{"error":{"code":503},"usageMetadata":{}}]', {}, 1, None, False),
            (b'{"candidates":[]}', {}, 0, None, False),
        ):
            with self.subTest(size=len(wire), options=options, expected_usage=expected_usage):
                expected = mock.call.add_error() if error else mock.call.add_success()
                self.assertEqual(self._record(wire, **options), (count, expected_usage, [expected]))

    def test_recognizes_json_encodings_without_regenerating_the_document(self):
        document = r'{"\u0065rror":{"\u0063ode":503}}'
        for encoding in ("utf-8-sig", "utf-16-le", "utf-32"):
            with self.subTest(encoding=encoding):
                self.assertEqual(native_passthrough._buffered_error_metadata(
                    "Application/JSON; charset=" + encoding, document.encode(encoding)), (503, None))

    def test_does_not_parse_oversize_or_obviously_unrelated_native_results(self):
        wire = b'{"error":{"code":503},"padding":"'
        with mock.patch.object(native_passthrough.json, "loads", side_effect=AssertionError("unneeded parse")):
            for raw in (wire + b"x" * MAX_INSPECTION_BYTES + b'"}',
                        b'{"candidates":[{"content":{"parts":[{"text":"ordinary reply"}]}}]}'):
                self.assertIsNone(native_passthrough._buffered_error_metadata("application/json", raw))


class RetryWaitTests(unittest.IsolatedAsyncioTestCase):
    async def test_disconnect_is_checked_during_backoff(self):
        request = types.SimpleNamespace(is_disconnected=mock.AsyncMock(side_effect=[False, True]))
        with mock.patch.object(retry_policy.asyncio, "sleep", new_callable=mock.AsyncMock) as sleep:
            self.assertFalse(await native_passthrough._wait_for_retry(request, 60))
        sleep.assert_awaited_once()
        self.assertLessEqual(sleep.await_args.args[0], 0.5)


class NativeResponseLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancelled_error_body_read_always_closes_response(self):
        for code, retries in ((400, 0), (429, 1)):
            with self.subTest(code=code, retries=retries):
                started, closed = asyncio.Event(), asyncio.Event()
                class Waiting(httpx.AsyncByteStream):
                    async def __aiter__(self):
                        started.set()
                        await asyncio.Event().wait()
                        yield b"unused"
                    async def aclose(self):
                        await asyncio.sleep(0)
                        closed.set()
                upstream = httpx.Response(code, stream=Waiting())
                manager = KeyManager()
                request = types.SimpleNamespace(
                    app=types.SimpleNamespace(state=types.SimpleNamespace(express_key_manager=manager)),
                    is_disconnected=mock.AsyncMock(return_value=False))
                async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: upstream)) as client:
                    with mock.patch.object(native_passthrough, "get_retry_settings", return_value=(retries, 0, 0)), \
                         mock.patch.object(native_catalog, "resolve_upstream_model_path", return_value="gemini-test"), \
                         mock.patch("proxy_failover.get_effective_proxy_uris_for_account", return_value=[""]), \
                         mock.patch.object(native_passthrough, "passthrough_client_pool", types.SimpleNamespace(get=lambda *args: client)):
                        task = asyncio.create_task(native_passthrough.passthrough_request(
                            request, "gemini-test", "streamGenerateContent", "alt=sse", b"{}"))
                        await asyncio.wait_for(started.wait(), 1)
                        task.cancel()
                        with self.assertRaises(asyncio.CancelledError):
                            await task
                self.assertTrue(closed.is_set())
                self.assertTrue(upstream.is_closed)

    async def test_asgi_send_failure_before_or_after_first_read_closes_upstream(self):
        for fail_at in ("http.response.start", "http.response.body"):
            with self.subTest(fail_at=fail_at):
                closed = asyncio.Event()
                class Waiting(httpx.AsyncByteStream):
                    async def __aiter__(self):
                        yield b'data: {"text":"partial"}\n\n'
                        await asyncio.Event().wait()
                    async def aclose(self):
                        await asyncio.sleep(0)
                        closed.set()
                upstream = httpx.Response(200, stream=Waiting(), headers={"content-type": "text/event-stream"})
                stats = ProxyStats()
                async def send(message):
                    if message["type"] == fail_at:
                        raise OSError("disconnected")
                with mock.patch.object(gemini_native, "stats", stats), mock.patch.object(native_passthrough, "stats", stats):
                    response = await native_passthrough.relay_stream(upstream)
                    with self.assertRaises((OSError, ClientDisconnect)):
                        await response({"type": "http", "asgi": {"spec_version": "2.4"}}, mock.AsyncMock(), send)
                self.assertTrue(closed.is_set())
                self.assertTrue(upstream.is_closed)
                self.assertEqual(stats.error_requests, 1)
                self.assertEqual(stats.success_requests, 0)

    async def test_cancel_scope_does_not_interrupt_upstream_close(self):
        closed = asyncio.Event()
        class Waiting(httpx.AsyncByteStream):
            async def __aiter__(self):
                await asyncio.Event().wait()
                yield b"unused"
            async def aclose(self):
                await asyncio.sleep(0)
                closed.set()
        upstream = httpx.Response(200, stream=Waiting(), headers={"content-type": "text/event-stream"})
        with mock.patch.object(gemini_native, "stats", ProxyStats()), mock.patch.object(native_passthrough, "stats", ProxyStats()):
            response = await native_passthrough.relay_stream(upstream)
            with anyio.CancelScope() as scope:
                async def send(message):
                    scope.cancel()
                await response({"type": "http", "asgi": {"spec_version": "2.4"}}, mock.AsyncMock(), send)
        self.assertTrue(closed.is_set())


if __name__ == "__main__":
    unittest.main()
