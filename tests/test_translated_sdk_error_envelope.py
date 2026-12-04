"""A physical HTTP 200 Gemini event can carry a typed provider failure."""
import asyncio
from unittest.mock import patch

import httpx
from google import genai
from google.genai import errors

from admission import generation_limiter
from http_options import get_http_options
from protocol_errors import anthropic_error_type
from request_tracking import request_registry
from sdk_stream import open_sdk_stream
from sse_payloads import chunks
from test_bounded_signature_origins import MODEL
from test_parallel_tool_controls import _request
from test_schema_contract_fidelity import SchemaRouteHarness
from test_translated_sdk_sse_lines import Body, frame
from upstreams import express_sdk


SIGNED = {"candidates": [{"content": {"role": "model", "parts": [
    {"text": "Reading.", "thoughtSignature": "AQI="},
    {"functionCall": {"id": "call-read", "name": "weather", "args": {"city": "Xi'an"}},
     "thoughtSignature": "AwQ="}]}}]}
STOP = {"candidates": [{"finishReason": "STOP"}],
        "usageMetadata": {"promptTokenCount": 4, "candidatesTokenCount": 2, "totalTokenCount": 6}}
EXTRA = {"modelVersion": "fixture", "candidates": [{"finishReason": "STOP", "content": {
    "role": "model", "parts": [{"text": "same-frame sibling must not escape", "thoughtSignature": "BQY="}]}}]}


class TranslatedProviderEnvelope(SchemaRouteHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.settings.update(retry_max=0, cross_channel_fallback=False, fake_streaming=False)
        self.bodies = []
        self.wire = b""
        self.media = "text/event-stream"

        def provider(request):
            self.assertTrue(request.url.path.endswith(":streamGenerateContent"))
            stream = Body(self.wire, 17)
            self.bodies.append(stream)
            return httpx.Response(200, stream=stream, headers={"content-type": self.media, "retry-after": "3600"})

        opts = get_http_options(proxy_url="direct")
        opts.async_client_args["transport"] = httpx.MockTransport(provider)
        self.sdk = genai.Client(enterprise=True, api_key="offline-fixture", http_options=opts)
        self.addCleanup(self.sdk.close)
        self.addAsyncCleanup(self.sdk.aio.aclose)
        self.enterContext(patch.object(express_sdk, "get_pooled_express_client", return_value=self.sdk))

    def set_frames(self, *events):
        self.wire = b"".join(frame(doc, b"\n") for doc in events)

    async def test_physical_error_first_middle_last_before_after_signed_and_stop(self):
        for protocol in ("openai", "claude"):
            path, request = _request(protocol, "auto", stream=True)
            for before in ([], [SIGNED], [SIGNED, STOP]):
                for key in (0, 1, 2):
                    for code in (400, 429, 499, 503):
                        with self.subTest(protocol=protocol, prefix=len(before), error_position=key, code=code):
                            fields = list(EXTRA.items())
                            fields.insert(key, ("error", {"code": code, "message": "provider status"}))
                            self.set_frames(*before, dict(fields))
                            self.bodies.clear()
                            active = generation_limiter.active
                            response = await self.client.post(path, json=request)
                            event, = [row["error"] for row in chunks(response.text) if "error" in row]
                            self.assertEqual(event["message"], "provider status")
                            if protocol == "claude":
                                self.assertEqual(event["type"], anthropic_error_type(code))
                            else:
                                self.assertEqual(event["code"], code)
                            self.assertNotIn("same-frame sibling", response.text)
                            trace = request_registry.get(response.headers["x-trace-id"]).snapshot()
                            self.assertEqual((trace["outcome"], trace["error_code"], trace["attempts"],
                                              trace["retries"]), ("error", code, 1, 0))
                            self.assertEqual(([b.closes for b in self.bodies], generation_limiter.active), ([1], active))

    async def test_only_exact_top_level_int_and_only_the_owned_attempt(self):
        generate = self.sdk.aio.models.generate_content_stream
        args = {"model": MODEL, "contents": "Read.", "config": {"automatic_function_calling": {"disable": True}}}

        async def consume(owned):
            stream = await open_sdk_stream(generate, **args) if owned else await generate(**args)
            try:
                return [chunk async for chunk in stream]
            except errors.APIError as exc:
                return exc
            finally:
                await stream.aclose()

        for media in ("text/event-stream", "application/json"):
            self.media = media
            for code in (429, True, "429", 429.0, 399, 600, None):
                with self.subTest(media=media, code=repr(code)):
                    self.bodies.clear()
                    self.set_frames(SIGNED, STOP, {"responseId": "fixture", "error": {"code": code, "message": "busy"}})
                    owned, stock = await asyncio.gather(consume(True), consume(False))
                    self.assertEqual(len(stock), 3)
                    if media == "text/event-stream" and type(code) is int and code == 429:
                        self.assertIsInstance(owned, errors.ClientError)
                        self.assertEqual((owned.code, owned.message, owned.response.headers["retry-after"]),
                                         (429, "busy", "3600"))
                    else:
                        self.assertEqual(owned, stock)
                    self.assertEqual([b.closes for b in self.bodies], [1, 1])

    async def test_existing_instance_model_api_and_decoder_hooks_still_run(self):
        self.set_frames(SIGNED, STOP)
        models = self.sdk.aio.models
        api = models._api_client

        async def run():
            stream = await open_sdk_stream(models.generate_content_stream, model=MODEL, contents="Read.")
            try:
                replies = [chunk async for chunk in stream]
            finally:
                await stream.aclose()
            self.assertEqual(replies[-1].candidates[0].finish_reason.value, "STOP")

        for obj, name in ((models, "_generate_content_stream_with_continuation"), (api, "async_request_streamed")):
            with self.subTest(hook=name), patch.object(obj, name, wraps=getattr(obj, name)) as observed:
                await run()
                self.assertEqual(observed.call_count, 1)
        original = api._async_request
        parsed = []

        async def observed_response(**kwargs):
            response = await original(**kwargs)
            decode = response._load_json_from_response

            def observed(data):
                parsed.append(True)
                return decode(data)

            response._load_json_from_response = observed
            return response

        with patch.object(api, "_async_request", observed_response):
            await run()
        self.assertEqual(parsed, [True, True])
        self.assertEqual([b.closes for b in self.bodies], [1, 1, 1])
