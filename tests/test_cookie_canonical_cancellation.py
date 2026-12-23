"""Provider cancellation is a typed failure, not a retry, an auth hint, or a client disconnect."""
import asyncio
import json
from contextlib import asynccontextmanager
from functools import partial
from unittest.mock import patch

import httpx
from failed_request_bodies import FailedRequestBodies
from google.genai import errors
from http_io import BoundedAsyncClient
from proxy_failover import FailoverHTTPClient
from request_tracking import request_registry
from routes import responses_api
from runtime_state import app_state
from test_native_cookie_provider_499 import counts
from test_native_sdk_sse_keepalive import MODEL, PROMPT, GatedBody, NativeSDKHarness
from test_parallel_tool_controls import _request
from upstreams import cookie_delivery, cookie_native, cookie_proxy
from upstreams.cookie_transport import (
    api_error_details,
    is_native_tool_error_response,
    is_native_tool_rejection,
)

TEXT = "already delivered"
HEAD = {"candidates": [{"index": 0, "content": {"role": "model", "parts": [
    {"text": TEXT, "thoughtSignature": "+/8="}]}}]}
MESSAGE = "Provider cancelled; permission denied; too many requests; FunctionDeclaration not supported."
PLAIN = "Provider cancelled."
HTTP = b'{ "error": { "code": 499, "message": "Provider cancelled.", "status": "CANCELLED" } }'
ACTIONS = ("generateContent", "streamGenerateContent?alt=sse", "streamGenerateContent?alt=json")


def grpc(code, message=PLAIN):
    return {"message": message, "extensions": {"status": {"code": code}}}


def envelope(error, *, late=False):
    results = [{"data": HEAD}] if late else []
    return {"results": [*results, {"errors": [error]}]}


def frames(response):
    return [json.loads(line[6:]) for line in response.content.splitlines() if line.startswith(b"data: {")]


class CanonicalCancellation(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.channel = "web_proxy"
        self.settings["request_diagnostics"] = False
        self.store = FailedRequestBodies()
        self.store.set_enabled(True)
        self.enterContext(patch.object(app_state, "failed_request_bodies", self.store))
        self.auth_failure = self.enterContext(patch.object(cookie_native.credential_manager, "record_cookie_auth_failure"))
        self.enterContext(patch("runtime_state.get_effective_proxy_route_for_account",
                                return_value=([{"uri": uri, "node_id": "", "version": ""}
                                               for uri in ("http://first.invalid:80", "http://second.invalid:80")], None)))
        self.calls = 0

        def wire(_):
            self.calls += 1
            return self.reply()

        upstream = await self.enterAsyncContext(BoundedAsyncClient(transport=httpx.MockTransport(wire)))

        @asynccontextmanager
        async def opened(options):
            yield FailoverHTTPClient(options["_proxy_chain"], lambda *_: upstream)

        for module in (cookie_native, cookie_delivery):
            self.enterContext(patch.object(module, "open_upstream_client", opened))
        for module in (cookie_native, cookie_proxy):
            self.enterContext(patch.object(module, "get_retry_settings", return_value=(2, 0, 0)))

    def assert_terminal(self, response):
        identifier = response.headers["x-trace-id"]
        trace = request_registry.get(identifier).snapshot()
        self.assertEqual((self.calls, trace["attempts"], trace["retries"], trace["connection"], trace["outcome"],
                          trace.get("error_code")), (1, 1, 0, "completed", "error", 499))
        self.assertIsNone(self.store.get(identifier))
        self.auth_failure.assert_not_called()

    async def test_native_http_and_grpc_keep_typed_terminal_and_only_committed_parts(self):
        for physical, late in ((True, False), (False, False), (False, True)):
            for action in ACTIONS:
                with self.subTest(physical=physical, late=late, action=action):
                    # Zero preserves a genuine advisory, without masking an accidental retry/switch.
                    headers = {"Retry-After": "0", "content-type": "application/json"}
                    self.calls = 0
                    before = counts()
                    self.reply = (partial(httpx.Response, 499, content=HTTP, headers=headers) if physical else
                                  partial(httpx.Response, 200, json=envelope(grpc(1, MESSAGE), late=late), headers=headers))
                    result = await self.client.post(f"/v1beta/models/{MODEL}:{action}", json={"contents": PROMPT})
                    whole = action == "generateContent"
                    self.assertEqual((result.status_code, result.headers.get("retry-after")),
                                     (499, "0") if whole else (200, None))
                    data = [result.json()] if whole else frames(result) if "sse" in action else result.json()
                    self.assertEqual(data[:-1], [HEAD] if late and not whole else [])
                    err = data[-1]["error"]
                    self.assertEqual((err["code"], err["status"], err["message"]),
                                     (499, "CANCELLED", HTTP.decode() if physical else MESSAGE))
                    if not whole:
                        self.assertEqual(err["details"][0]["metadata"], {"retryAfter": "0"})
                    self.assert_terminal(result)
                    self.assertEqual(tuple(x - y for x, y in zip(counts(), before, strict=True)), (1, 0, 1, 0))

    async def test_sdk_raises_canonical_cancellation_after_signed_text(self):
        self.reply = partial(httpx.Response, 200, json=envelope(grpc(1), late=True))
        sdk, chunks = self.api(lambda _: None), []
        with self.assertRaises(errors.ClientError) as failed:
            async for chunk in await sdk.aio.models.generate_content_stream(model=MODEL, contents=PROMPT):
                chunks.append(chunk)
        self.assertEqual((self.calls, failed.exception.code, failed.exception.status, failed.exception.message),
                         (1, 499, "CANCELLED", PLAIN))
        chunk, = chunks
        self.assertEqual((chunk.text, chunk.candidates[0].content.parts[0].thought_signature), (TEXT, b"\xfb\xff"))

    async def test_translated_cancel_is_visible_also_after_a_signed_part(self):
        # JSON/image/buffered renderings withhold the prefix; genuine chat and
        # Messages streams have already delivered it. Neither case may finish cleanly.
        self.enterContext(patch.object(responses_api, "SETUP_FAST_WINDOW_SECONDS", 5))
        for protocol, mode in (("openai", "json"), ("openai", "sse"), ("openai", "buffered"),
                               ("openai", "image"), ("claude", "json"), ("claude", "sse"),
                               ("responses", "json"), ("responses", "sse")):
            for late in (False, True):
                with self.subTest(protocol=protocol, mode=mode, late=late):
                    self.calls = 0
                    self.settings["fake_streaming"] = mode == "buffered"
                    if protocol == "responses":
                        path, body = "/v1/responses", {"model": MODEL, "input": "offline", "stream": mode == "sse"}
                    else:
                        path, body = _request(protocol, "auto", stream=mode != "json", tools=mode != "image")
                        if mode == "image":
                            body["model"] = "gemini-3-pro-image-preview"
                    self.reply = partial(httpx.Response, 200, json=envelope(grpc(1, MESSAGE), late=late))
                    result = await self.client.post(path, json=body)
                    committed = mode != "json" and protocol != "responses"
                    self.assertEqual(result.status_code, 200 if committed else 499, result.text)
                    data = frames(result) if committed else [result.json()]
                    err, = [frame["error"] for frame in data if "error" in frame]
                    self.assertEqual(err["message"], MESSAGE)
                    self.assertEqual(err["type"], "api_error" if protocol == "claude" else "upstream_error")
                    if protocol != "claude":
                        self.assertEqual(err["code"], 499)
                    self.assertEqual(TEXT in result.text, late and mode == "sse" and protocol != "responses")
                    self.assert_terminal(result)

    async def test_committed_responses_sse_keeps_the_failure_in_its_own_event_schema(self):
        release = asyncio.Event()
        body = json.dumps(envelope(grpc(1), late=True)).encode()
        self.reply = partial(httpx.Response, 200, stream=GatedBody(release, body))
        async with httpx.AsyncClient(base_url="http://local", headers=self.client.headers,
                                     transport=self.transport(lambda _: None, on_start=lambda _: release.set())) as client:
            async with asyncio.timeout(3):
                result = await client.post("/v1/responses", json={"model": MODEL, "input": "offline", "stream": True})
        data = frames(result)
        self.assertEqual((result.status_code, [frame["type"] for frame in data]),
                         (200, ["response.created", "response.in_progress", "response.failed"]))
        self.assertEqual(data[-1]["response"]["error"], {"code": "server_error", "message": PLAIN})
        self.assertNotIn(TEXT, result.text)
        self.assert_terminal(result)

    async def test_express_leaves_real_wire_alone_and_uses_canonical_fallback_only_if_needed(self):
        self.channel = "api_key"
        original = HTTP.replace(b'"CANCELLED"', b'"UNKNOWN"')  # An upstream enum is not our generated fallback.
        for action in ACTIONS:
            async with self.provider(lambda *_: httpx.Response(499, content=original, headers={"content-type": "application/json"})) as calls:
                result = await self.client.post(f"/v1/models/{MODEL}:{action}", json={"contents": PROMPT})
            self.assertEqual((len(calls), result.status_code, result.content), (1, 499, original))

        # Late setup already sent HTTP 200. There is no provider status to preserve in this plain-text diagnostic.
        release = asyncio.Event()
        async with self.provider(lambda *_: httpx.Response(499, headers={"content-type": "text/plain"},
                                                           stream=GatedBody(release, b"unstructured diagnostic"))) as calls:
            with self.assertRaises(errors.ClientError) as raised:
                await self.receive(self.api(lambda _: None, on_start=lambda _: release.set()))
        self.assertEqual((len(calls), raised.exception.code, raised.exception.details["error"]["status"]),
                         (1, 499, "CANCELLED"))

    def test_only_exact_typed_evidence_wins_and_explicit_http_validation_keeps_its_precedence(self):
        self.assertEqual(api_error_details(grpc(1, MESSAGE)), (499, MESSAGE))
        for invalid in (True, 1.0, "1", None, [], {}):
            self.assertEqual(api_error_details(grpc(invalid)), (502, PLAIN))
        self.assertEqual(api_error_details({"status": "CANCELLED", "message": PLAIN}), (502, PLAIN))
        for explicit in (400, 403, 422, 429, 503):
            self.assertEqual(api_error_details(grpc(1) | {"code": explicit})[0], explicit)
        for invalid in (True, 400.0, "400", 399, 600):
            self.assertEqual(api_error_details(grpc(1) | {"code": invalid})[0], 499)
        self.assertFalse(is_native_tool_rejection(grpc(1, MESSAGE)))
        for status in (400, 422):
            self.assertTrue(is_native_tool_rejection(grpc(1, MESSAGE) | {"code": status}))
            self.assertTrue(is_native_tool_error_response(status, json.dumps(envelope(grpc(1, MESSAGE)))))
