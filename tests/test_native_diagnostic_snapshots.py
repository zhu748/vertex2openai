"""Bounded trace metadata for already-delivered native replies, not token billing."""
import json
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import httpx
import pytest

import config
from main import app
import middleware
import request_tracking
from request_tracking import RequestRegistry, RequestTrace, current_trace, record_usage, request_registry
from test_gemini_native_stats_retry import KeyManager
from test_native_sdk_sse_keepalive import MODEL, PADDING, PATH, PROMPT, NativeSDKHarness, encoded, mime
from test_req_round15_contracts import chunks
from upstreams import native_passthrough


@pytest.mark.parametrize("part,substantive", [
    ({"executableCode": {"language": "PYTHON", "code": "1 + 1"}}, True),
    ({"codeExecutionResult": {"outcome": "OUTCOME_OK"}}, True),
    ({"codeExecutionResult": {"outcome": "OUTCOME_DEADLINE_EXCEEDED"}}, True),
    ({"codeExecutionResult": {"outcome": "OUTCOME_UNSPECIFIED"}}, False),
    ({"executableCode": {"language": "PYTHON", "code": " "}}, False),
    ({"thoughtSignature": "c2ln"}, False),
])
def test_sent_code_observation_does_not_count_text_tools_or_generation(part, substantive):
    trace = RequestTrace("/native")
    trace.inspect_payload({"candidates": [{"content": {"parts": [part]}}]}, sent=True)
    assert ("first_sent_reply" in trace.timings) == substantive
    assert "first_reply" not in trace.timings and "first_sent_content" not in trace.timings
    assert (trace.data["sent_content_chars"], trace.data["sent_reasoning_chars"], trace.data["tool_deltas"]) == (0, 0, 0)


def test_native_cumulative_counters_are_bounded_and_attempt_local():
    trace = RequestTrace("/native")
    trace.attempt()
    trace.inspect_payload({"usageMetadata": {"promptTokenCount": 8, "totalTokenCount": 8,
        "details": {"private": "ignored"}, "extra1": 1}})
    assert trace.data["usage"] == {"promptTokenCount": 8, "totalTokenCount": 8, "extra1": 1}
    trace.inspect_payload({"usageMetadata": {"candidates_token_count": 3, "extra2": 2}})
    assert trace.data["usage"] == {"promptTokenCount": 8, "candidatesTokenCount": 3, "extra2": 2}
    trace.inspect_payload({"usageMetadata": {"totalTokenCount": 11}}, sent=True)
    assert "totalTokenCount" not in trace.data["usage"]  # a sent or replay observer never updates generated usage
    trace.inspect_payload({"usageMetadata": {"promptTokenCount": False, "totalTokenCount": 11}})
    assert trace.data["usage"] == {"promptTokenCount": 8, "candidatesTokenCount": 3, "totalTokenCount": 11}
    trace.attempt()
    assert trace.data["usage"] == {}
    trace.inspect_payload({"usageMetadata": {"candidatesTokenCount": 2}})
    assert trace.data["usage"] == {"candidatesTokenCount": 2}
    # Legacy direct/OpenAI usage does not change spelling or start merging snapshots.
    token = current_trace.set(trace)
    try:
        record_usage({"prompt_tokens": 4})
    finally:
        current_trace.reset(token)
    trace.attempt()
    assert trace.data["usage"] == {"prompt_tokens": 4}
    trace.inspect_payload({"usage": {"total_tokens": 9}})
    assert trace.data["usage"] == {"total_tokens": 9}


@pytest.mark.parametrize("protocol,sent,feedback,expected", [
    ("gemini", False, {"blockReason": "SAFETY"}, "SAFETY"),
    ("gemini", True, {"blockReason": "SAFETY"}, None),
    ("openai", False, {"blockReason": "SAFETY"}, None),
    ("gemini", False, {"blockReason": "BLOCKED_REASON_UNSPECIFIED"}, None),
    ("gemini", False, {"blockReason": "safety"}, None),
    ("gemini", False, {"blockReason": 1}, None),
    ("gemini", False, {"blockReason": ["SAFETY"]}, None),
    ("gemini", False, ["SAFETY"], None),
])
def test_prompt_block_diagnostics_use_only_exact_generation_side_reason(protocol, sent, feedback, expected):
    trace = RequestTrace("/native")
    trace.configure(protocol=protocol)
    trace.inspect_payload({"promptFeedback": feedback, "usageMetadata": {"totalTokenCount": 4}}, sent=sent)
    snapshot = trace.snapshot()
    assert snapshot.get("prompt_block_reason") == expected
    assert ("prompt_block_reason" in snapshot) == (expected is not None)
    assert snapshot["finish_reasons"] == []
    assert snapshot["usage"] == ({} if sent else {"totalTokenCount": 4})
    assert "first_reply" not in snapshot["timings"] and "first_sent_reply" not in snapshot["timings"]


class NativePromptBlockTelemetryTests(NativeSDKHarness):
    async def test_mounted_native_block_diagnostics_ignore_other_feedback_data(self):
        usage = {"promptTokenCount": 5, "totalTokenCount": 5}
        note = "offline provider block advisory"
        rating = {"category": "HARM_CATEGORY_HARASSMENT", "probability": "HIGH", "blocked": True}
        known = {"promptFeedback": {"blockReason": "SAFETY", "blockReasonMessage": note, "safetyRatings": [rating]}}
        candidate = {"candidates": [{"index": 0, "finishReason": "SAFETY"}]}
        future = {"promptFeedback": {"blockReason": "FUTURE_TEST_BLOCK"}}
        cases = (("prompt", known, True, "SAFETY", []), ("candidate", candidate, True, None, ["SAFETY"]),
                 ("unknown", future, True, None, []), ("disabled", known, False, None, []))
        for studio in (False, True):
            self.channel = "web_proxy" if studio else "api_key"
            for stream in (False, True):
                path = PATH + "?alt=sse" if stream else f"/v1beta/models/{MODEL}:generateContent"
                for name, result, diagnostics, block, reasons in cases:
                    with self.subTest(channel=self.channel, stream=stream, case=name):
                        self.settings["request_diagnostics"] = diagnostics
                        payload = {**result, "usageMetadata": usage}
                        response_body = (encoded(payload, studio=studio) if stream or studio else
                                         json.dumps(payload, indent=2).encode())
                        async with self.provider(lambda *_: httpx.Response(
                                200, content=response_body, headers=mime(studio or not stream))) as requests:
                            response = await self.client.post(path, json={"contents": PROMPT})
                        self.assertEqual((response.status_code, len(requests)), (200, 1), response.text)
                        if not studio:
                            self.assertEqual(response.content, (PADDING if stream else b"") + response_body)
                            self.assertEqual(requests[0].content, response.request.content)
                        frames = chunks(response.text) if stream else [response.json()]
                        for key, value in result.items():
                            observed = next(frame[key] for frame in frames if key in frame)
                            if key == "candidates":
                                item, = observed
                                # Cookie JSON can include the empty model Content.
                                observed = [{field: item[field] for field in value[0]}]
                            self.assertEqual(observed, value)
                        self.assertEqual(next(frame["usageMetadata"] for frame in frames if "usageMetadata" in frame), usage)
                        trace = request_registry.get(response.headers["x-trace-id"]).snapshot(detail=True)
                        self.assertEqual((trace["status"], trace["attempts"], trace["retries"]), ("succeeded", 1, 0))
                        self.assertIsNotNone(trace["finished_at"])
                        self.assertEqual(trace["finish_reasons"], reasons)
                        self.assertEqual(trace.get("prompt_block_reason"), block)
                        self.assertEqual("prompt_block_reason" in trace, block is not None)
                        self.assertNotIn(note, repr(trace))
                        self.assertNotIn(rating["category"], repr(trace))
                        self.assertNotIn("first_reply", trace["timings"])
                        self.assertNotIn("first_sent_reply", trace["timings"])
                        self.assertEqual(trace["usage"], usage if diagnostics else {})


class NativeCodeTelemetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_successful_native_utilities_do_not_supply_model_first_reply_samples(self):
        reg = RequestRegistry()
        calls = []
        replies = {
            "countTokens": b'{"totalTokens":7}',
            "embedContent": b'{"embedding":{"values":[0.125,-0.5]}}',
            "generateContent": b'{"candidates":[{"content":{"parts":[{"text":"real reply"}]},"finishReason":"STOP"}]}',
        }

        async def wire(req):
            action = req.url.path.rpartition(":")[2]
            calls.append(action)
            return httpx.Response(200, content=replies[action], headers={"content-type": "application/json"})

        transport = httpx.MockTransport(wire)
        upstream = await self.enterAsyncContext(httpx.AsyncClient(transport=transport))
        client = await self.enterAsyncContext(httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test"))
        with (patch.object(middleware, "request_registry", reg),
              patch.object(app.state, "express_key_manager", KeyManager()),
              patch.object(native_passthrough.app_state, "get_channel_mode", return_value="api_key"),
              patch.object(native_passthrough.first_reply_module, "timeout_seconds", return_value=5),
              patch.object(native_passthrough, "passthrough_client_pool", SimpleNamespace(get=lambda *_, **__: upstream))):
            for index, (action, expected) in enumerate(replies.items(), 1):
                with self.subTest(action=action):
                    generated = action == "generateContent"
                    model = "text-embedding-005" if action == "embedContent" else "gemini-2.5-flash"
                    content = {"parts": [{"text": "offline utility/generation fixture"}]}
                    prompt = {"content": content} if action == "embedContent" else {"contents": [content]}
                    response = await client.post(f"/v1beta/models/{model}:{action}",
                                                 headers={"x-goog-api-key": config.API_KEY}, json=prompt)
                    self.assertEqual((response.status_code, response.content), (200, expected))
                    trace = reg.get(response.headers["x-trace-id"]).snapshot()
                    self.assertEqual((trace["status"], trace["attempts"], trace["retries"]), ("succeeded", 1, 0))
                    self.assertEqual(trace["first_reply_timeout_seconds"], 0)
                    self.assertIsNone(trace["first_reply_deadline"])
                    self.assertIn("first_upstream", trace["timings"])
                    self.assertEqual("first_reply" in trace["timings"], generated)
                    self.assertEqual("first_sent_reply" in trace["timings"], generated)
                    metrics = reg.recent_metrics()
                    self.assertEqual((metrics["sample_count"], metrics["success"], metrics["reply_samples"]),
                                     (index, index, int(generated)))
                    expected_latency = trace["timings"]["first_reply"]["elapsed_ms"] if generated else None
                    self.assertEqual((metrics["first_reply_p50_ms"], metrics["first_reply_p95_ms"]),
                                     (expected_latency, expected_latency))
        self.assertEqual(calls, list(replies))

    async def test_express_whole_model_latency_requires_observed_output(self):
        def candidate(*parts):
            return {"candidates": [{"index": 0, "finishReason": "STOP",
                                    "content": {"role": "model", "parts": list(parts)}}]}

        usage = {"promptTokenCount": 5, "totalTokenCount": 5}
        text = candidate({"text": "real reply"})
        samples = (
            ("prompt refusal", {"promptFeedback": {"blockReason": "SAFETY"}}, True, False, False),
            ("candidate refusal", {"candidates": [{"index": 0, "finishReason": "SAFETY"}]}, True, False, False),
            ("empty", candidate({"text": ""}), True, False, False),
            ("signed empty", candidate({"text": "", "thought": True, "thoughtSignature": "AQI="}), True, False, False),
            ("signature only", candidate({"thoughtSignature": "AQI="}), True, False, False),
            ("text", text, True, False, True),
            ("thought", candidate({"text": "reason", "thought": True}), True, False, True),
            ("media", candidate({"fileData": {"mimeType": "image/png", "fileUri": "gs://fixture/image.png"}}),
             True, False, True),
            ("tool", candidate({"functionCall": {"name": "weather", "id": "one", "args": {"city": "Paris"}}}),
             True, False, True),
            ("diagnostics off", text, False, False, False),
            ("body over inspection limit", text, True, True, False),
        )
        reg = RequestRegistry()
        calls = []
        parsed_bodies = []
        diagnostics = True
        get_setting = native_passthrough.app_state.get_setting
        inspect_payload = request_tracking.PayloadObserver._payload

        def setting(key, default=None):
            return diagnostics if key == "request_diagnostics" else get_setting(key, default)

        def observe_payload(observer, raw):
            parsed_bodies.append((observer.sent, raw))
            inspect_payload(observer, raw)

        def wire(req):
            calls.append(req)
            return httpx.Response(200, content=expected, headers={"content-type": "application/json"})

        upstream = await self.enterAsyncContext(httpx.AsyncClient(transport=httpx.MockTransport(wire)))
        client = await self.enterAsyncContext(httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test"))
        with (patch.object(middleware, "request_registry", reg),
              patch.object(app.state, "express_key_manager", KeyManager()),
              patch.object(native_passthrough.app_state, "get_channel_mode", return_value="api_key"),
              patch.object(native_passthrough.app_state, "get_setting", side_effect=setting),
              patch.object(native_passthrough.first_reply_module, "timeout_seconds", return_value=5),
              patch.object(request_tracking.PayloadObserver, "_payload", observe_payload),
              patch.object(native_passthrough.passthrough_client_pool, "get", return_value=upstream)):
            reply_samples = 0
            for n, (name, result, diagnostics, oversized, substantive) in enumerate(samples, 1):
                with self.subTest(name=name):
                    parsed_bodies.clear()
                    expected = json.dumps({**result, "usageMetadata": usage}, indent=2).encode()
                    model = "gemini-2.5-flash"
                    prompt = {"contents": [{"parts": [{"text": "offline latency fixture"}]}]}
                    if name == "tool":
                        prompt["tools"] = [{"functionDeclarations": [{"name": "weather", "parameters": {
                            "type": "OBJECT", "properties": {"city": {"type": "STRING"}}, "required": ["city"]}}]}]
                    elif name == "media":
                        model = "gemini-3.1-flash-image"
                        prompt["generationConfig"] = {"responseModalities": ["TEXT", "IMAGE"]}
                    # Exercise the real observer's over-limit path without a large fixture.
                    limit = len(expected) - 1 if oversized else request_tracking.MAX_INSPECTION_BYTES
                    with patch.object(request_tracking, "MAX_INSPECTION_BYTES", limit):
                        response = await client.post(f"/v1beta/models/{model}:generateContent",
                            headers={"x-goog-api-key": config.API_KEY}, json=prompt)
                    self.assertEqual((response.status_code, response.content, len(calls)), (200, expected, n))
                    self.assertEqual([sent for sent, _ in parsed_bodies], [False, True] if diagnostics and not oversized else [])
                    for _, raw in parsed_bodies:
                        self.assertIs(raw, expected)
                    trace = reg.get(response.headers["x-trace-id"]).snapshot()
                    self.assertEqual((trace["status"], trace["attempts"], trace["retries"]), ("succeeded", 1, 0))
                    self.assertEqual((trace["first_reply_timeout_seconds"], trace["first_reply_deadline"]), (0, None))
                    self.assertIn("first_upstream", trace["timings"])
                    self.assertEqual("first_reply" in trace["timings"], substantive)
                    self.assertEqual("first_sent_reply" in trace["timings"], substantive)
                    self.assertEqual((trace["generated_bytes"], trace["sent_bytes"]), (len(expected), len(expected)))
                    self.assertEqual(bool(trace["inspection_skipped_bytes"]), oversized)
                    self.assertEqual(trace["usage"], usage if diagnostics and not oversized else {})
                    reply_samples += int(substantive)
                    metrics = reg.recent_metrics()
                    self.assertEqual((metrics["sample_count"], metrics["success"], metrics["reply_samples"]),
                                     (n, n, reply_samples))

    async def test_native_wire_code_and_fragmented_usage_reach_the_trace(self):
        samples = [
            {"candidates": [{"content": {"parts": [{"executableCode": {"language": "PYTHON", "code": "1 + 1"}}]}}],
             "usageMetadata": {"promptTokenCount": 8}},
            {"candidates": [{"finishReason": "STOP"}], "usageMetadata": {"candidatesTokenCount": 3, "totalTokenCount": 11}},
        ]
        reg = RequestRegistry()
        async def wire(req):
            if req.url.params["alt"] == "sse":
                events = b"".join(b"data: " + json.dumps(frame).encode() + b"\n\n" for frame in samples)
                return httpx.Response(200, content=events, headers={"content-type": "text/event-stream"})
            return httpx.Response(200, json=samples)

        upstream = await self.enterAsyncContext(httpx.AsyncClient(transport=httpx.MockTransport(wire)))
        client = await self.enterAsyncContext(httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test"))
        with (patch.object(middleware, "request_registry", reg),
              patch.object(app.state, "express_key_manager", KeyManager()),
              patch.object(native_passthrough, "passthrough_client_pool", SimpleNamespace(get=lambda *_, **__: upstream))):
            for alt in ("sse", "json"):
                with self.subTest(alt=alt):
                    res = await client.post(f"/v1beta/models/gemini-2.5-flash:streamGenerateContent?alt={alt}",
                        headers={"x-goog-api-key": config.API_KEY}, json={"contents": [{"parts": [{"text": "example"}]}]})
                    self.assertEqual(res.status_code, 200)
                    self.assertIn(b"executableCode", res.content)
                    trace = reg.get(res.headers["x-trace-id"])
                    self.assertEqual(trace.snapshot()["status"], "succeeded")
                    self.assertIn("first_reply", trace.timings)
                    self.assertIn("first_sent_reply", trace.timings)
                    self.assertNotIn("first_sent_content", trace.timings)
                    self.assertEqual((trace.data["sent_content_chars"], trace.data["tool_deltas"]), (0, 0))
                    self.assertEqual(trace.data["usage"], {"promptTokenCount": 8, "candidatesTokenCount": 3, "totalTokenCount": 11})
