"""The pinned SDK must not spend a second generation on a translated terminal."""

import json
from contextlib import asynccontextmanager
from unittest.mock import patch

import httpx
from google import genai
from google.genai import types
from request_tracking import request_registry
from test_native_sdk_sse_keepalive import MODEL, PROMPT, NativeSDKHarness, encoded
from test_schema_contract_fidelity import SchemaRouteHarness
from upstreams import express_sdk

LIMIT = 18
TOKEN = "AQJj"
FIRST = {"text": "The reviewed sales were steady across the morning, with no change since last week.",
         "thoughtSignature": "AQI="}
NEXT = {"text": " The daily report is complete.", "thoughtSignature": "AwQ="}
ROUTES = {
    "chat": ("/v1/chat/completions", "max_completion_tokens", "length", "stop"),
    "claude": ("/v1/messages", "max_tokens", "max_tokens", "end_turn"),
    "responses": ("/v1/responses", "max_output_tokens", "incomplete", "completed"),
}


class PhysicalBody(httpx.AsyncByteStream):
    def __init__(self, wire):
        self.wire = wire
        self.closes = 0

    async def __aiter__(self):
        yield self.wire

    async def aclose(self):
        self.closes += 1


class Provider:
    def __init__(self, *, continuation=False, retry_first=False):
        self.continuation = continuation
        self.retry_first = retry_first
        self.requests = []
        self.bodies = []

    def reply(self, request, _attempt=None):
        self.requests.append(request)
        stream = request.url.path.endswith(":streamGenerateContent")
        if self.retry_first and len(self.requests) == 1:
            response = {"error": {"code": 503, "status": "UNAVAILABLE", "message": "Fixture is temporarily busy."}}
            code, media = 503, "application/json"
        else:
            follow = json.loads(request.content).get("continuationToken") == TOKEN
            should_continue = self.continuation and not follow
            prompt, completion = (0, 5) if follow else (5, LIMIT)
            candidate = {"index": 0, "content": {"role": "model", "parts": [NEXT if follow else FIRST]},
                         "finishReason": "CONTINUATION" if should_continue else "STOP"}
            if should_continue:
                candidate["continuationToken"] = TOKEN
            response = {"candidates": [candidate], "usageMetadata": {
                "promptTokenCount": prompt, "candidatesTokenCount": completion, "totalTokenCount": prompt + completion,
            }}
            code, media = 200, ("text/event-stream" if stream else "application/json")
        wire = encoded(response, studio=False) if media == "text/event-stream" else json.dumps(response).encode()
        body = PhysicalBody(wire)
        self.bodies.append(body)
        return httpx.Response(code, headers={"content-type": media}, stream=body)


class TranslatedContinuationTests(SchemaRouteHarness):
    @asynccontextmanager
    async def sdk_provider(self, provider):
        sdk = genai.Client(enterprise=True, api_key="offline-fixture", http_options=types.HttpOptions(
            retry_options=types.HttpRetryOptions(attempts=1),
            async_client_args={"transport": httpx.MockTransport(provider.reply)}))
        try:
            with patch.object(express_sdk, "get_pooled_express_client", return_value=sdk):
                yield
        finally:
            await sdk.aio.aclose()
            sdk.close()

    async def generate(self, protocol, mode, provider):
        self.settings["fake_streaming"] = mode == "fake"
        stream = mode != "json"
        path, cap, *_ = ROUTES[protocol]
        body = {"model": MODEL, "stream": stream, cap: LIMIT}
        if protocol == "responses":
            body["input"] = PROMPT[0]["parts"][0]["text"]
        else:
            body["messages"] = [{"role": "user", "content": PROMPT[0]["parts"][0]["text"]}]
            if protocol == "chat" and stream:
                body["stream_options"] = {"include_usage": True}
        async with self.sdk_provider(provider):
            reply = await self.client.post(path, json=body)
        self.assertEqual(reply.status_code, 200, reply.text)
        return reply

    def assert_provider(self, reply, provider, *, upstream_sse, attempts=1):
        self.assertEqual(len(provider.requests), attempts)
        self.assertEqual([body.closes for body in provider.bodies], [1] * attempts)
        trace = request_registry.get(reply.headers["x-trace-id"]).snapshot()
        self.assertEqual((trace["attempts"], trace["retries"]), (attempts, attempts - 1))
        first = provider.requests[0]
        self.assertTrue(first.url.path.endswith(":streamGenerateContent" if upstream_sse else ":generateContent"))
        for request in provider.requests:
            self.assertEqual(request.content, first.content)
        payload = json.loads(first.content)
        self.assertEqual(payload["contents"], PROMPT)
        self.assertEqual(payload["generationConfig"]["maxOutputTokens"], LIMIT)
        self.assertNotIn("continuationToken", payload)
        for name in (b"automatic_continuation", b"automaticContinuation"):
            self.assertNotIn(name, first.content)

    def assert_public(self, protocol, mode, reply, *, truncated):
        _, _, partial, complete = ROUTES[protocol]
        expected = partial if truncated else complete
        self.assertNotIn(TOKEN, reply.text)
        self.assertNotIn(NEXT["text"], reply.text)
        values = reply.json() if mode == "json" else None
        frames = [] if values is not None else [
            json.loads(line[6:]) for line in reply.text.splitlines() if line.startswith("data: ") and line != "data: [DONE]"]
        if protocol == "chat":
            if values is not None:
                choice, = values["choices"]
                messages = [choice["message"]]
                usage = values["usage"]
                finishes = [choice["finish_reason"]]
            else:
                choices = [choice for frame in frames for choice in frame["choices"]]
                messages = [choice["delta"] for choice in choices]
                usage, = [frame["usage"] for frame in frames if frame.get("usage") is not None]
                finishes = [choice["finish_reason"] for choice in choices if choice["finish_reason"] is not None]
                self.assertEqual(reply.text.count("data: [DONE]"), 1)
            self.assertEqual(finishes, [expected])
            self.assertEqual("".join(message.get("content") or "" for message in messages), FIRST["text"])
            self.assertEqual((usage["prompt_tokens"], usage["completion_tokens"], usage["total_tokens"]),
                             (5, LIMIT, 5 + LIMIT))
            signatures = [part for message in messages
                          for part in message.get("extra_content", {}).get("google", {}).get("ordinary_parts", ())]
            self.assertIn({"kind": "text", "text": FIRST["text"], "thought_signature": FIRST["thoughtSignature"]},
                          signatures)
        elif protocol == "claude":
            if values is not None:
                reason, usage, blocks = values["stop_reason"], values["usage"], values["content"]
            else:
                self.assertEqual(frames[-1]["type"], "message_stop")
                final, = [frame for frame in frames if frame["type"] == "message_delta"]
                reason, usage = final["delta"]["stop_reason"], final["usage"]
                blocks = [frame["delta"] for frame in frames if frame["type"] == "content_block_delta"]
            self.assertEqual((reason, usage["input_tokens"], usage["output_tokens"]), (expected, 5, LIMIT))
            self.assertEqual("".join(block["text"] for block in blocks), FIRST["text"])
            self.assertNotIn(FIRST["thoughtSignature"], reply.text)  # Anthropic text has no native Part carrier.
        else:
            if values is None:
                self.assertEqual(frames[-1]["type"], f"response.{expected}")
                values = frames[-1]["response"]
            self.assertEqual(values["status"], expected)
            self.assertEqual(values["incomplete_details"], {"reason": "max_output_tokens"} if truncated else None)
            item, = values["output"]
            self.assertEqual(item["content"], [{"type": "output_text", "text": FIRST["text"],
                                               "annotations": [], "logprobs": []}])
            usage = values["usage"]
            self.assertEqual((usage["input_tokens"], usage["output_tokens"], usage["total_tokens"]),
                             (5, LIMIT, 5 + LIMIT))
            if truncated:
                self.assertNotIn("extra_content", item)  # Incomplete Responses do not authorize signature replay.

    async def test_continuation_is_one_truncated_translation_with_only_first_hop_artifacts(self):
        for protocol in ROUTES:
            modes = ("json", "true") if protocol == "responses" else ("json", "true", "fake")
            for mode in modes:
                with self.subTest(protocol=protocol, mode=mode):
                    continuation = Provider(continuation=True)
                    stopped = Provider()
                    for provider in (continuation, stopped):
                        reply = await self.generate(protocol, mode, provider)
                        self.assert_provider(reply, provider, upstream_sse=mode == "true" and protocol != "responses")
                        self.assert_public(protocol, mode, reply, truncated=provider.continuation)
                    self.assertEqual(continuation.requests[0].content, stopped.requests[0].content)

    async def test_explicit_app_retry_remains_owned_and_counted(self):
        self.settings["retry_max"] = 1
        for mode in ("json", "true", "fake"):
            with self.subTest(mode=mode):
                provider = Provider(retry_first=True)
                reply = await self.generate("chat", mode, provider)
                self.assert_provider(reply, provider, upstream_sse=mode == "true", attempts=2)
                self.assert_public("chat", mode, reply, truncated=False)


class NativeContinuationControl(NativeSDKHarness):
    async def test_pinned_native_client_can_follow_the_same_opaque_token(self):
        for stream in (False, True):
            with self.subTest(stream=stream):
                provider = Provider(continuation=True)
                sdk = self.api(lambda _: None)
                config = types.GenerateContentConfig(max_output_tokens=LIMIT)
                async with self.provider(provider.reply) as requests:
                    if stream:
                        chunks = await sdk.aio.models.generate_content_stream(model=MODEL, contents=PROMPT, config=config)
                        replies = [chunk async for chunk in chunks]
                    else:
                        replies = [await sdk.aio.models.generate_content(model=MODEL, contents=PROMPT, config=config)]
                self.assertEqual(len(requests), 2)
                first, follow = (json.loads(request.content) for request in requests)
                self.assertEqual(follow.pop("continuationToken"), TOKEN)
                self.assertEqual(follow, first)
                self.assertEqual([body.closes for body in provider.bodies], [1, 1])
                parts = [part for reply in replies for part in reply.candidates[0].content.parts]
                self.assertEqual([part.text for part in parts], [FIRST["text"], NEXT["text"]])
                self.assertEqual([part.thought_signature for part in parts], [b"\x01\x02", b"\x03\x04"])
                self.assertEqual(replies[-1].candidates[0].finish_reason, types.FinishReason.STOP)
                self.assertEqual(replies[-1].usage_metadata.candidates_token_count, LIMIT + 5)
