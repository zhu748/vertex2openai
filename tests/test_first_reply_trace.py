"""The first-reply timeout describes what happened, not a promised retry."""
import asyncio
import json
from contextlib import asynccontextmanager
from unittest.mock import patch

import httpx
from google import genai
from google.genai import types

import middleware
from request_tracking import RequestRegistry
from test_replay_http_delivery import Peer
from test_schema_contract_fidelity import SchemaRouteHarness
from upstreams import cookie_delivery, express_sdk


_PATH = "/v1/chat/completions"
_REQUEST = {"model": "gemini-3.6-flash", "stream": True,
            "messages": [{"role": "user", "content": "Offline test fixture"}]}


class QuietBody(httpx.AsyncByteStream):
    async def __aiter__(self):
        await asyncio.Event().wait()
        yield b""


class FirstReplyTraceTests(SchemaRouteHarness):
    async def test_mounted_timeout_and_retries_report_distinct_events(self):
        # The first body never yields. Give the ready retry scheduling headroom
        # when the full suite runs without changing which reply must time out.
        self.settings.update(first_reply_timeout_seconds=.18, request_timeout_seconds=2,
                             retry_backoff_seconds=.01, retry_jitter_seconds=0)
        trace_store = RequestRegistry()
        self.enterContext(patch.object(middleware, "request_registry", trace_store))

        for channel in ("api_key", "web_proxy"):
            self.channel = channel
            cookie = channel == "web_proxy"
            for retries in (0, 1):
                with self.subTest(channel=channel, retries=retries):
                    self.settings["retry_max"] = retries
                    attempts = []

                    async def wire(request):
                        attempts.append(request)
                        headers = {"content-type": "application/json" if cookie else "text/event-stream"}
                        if len(attempts) == 1:
                            return httpx.Response(200, headers=headers, stream=QuietBody())
                        response = {"candidates": [{"content": {"parts": [{"text": "reply after retry"}]},
                                                   "finishReason": "STOP"}]}
                        content = (json.dumps({"results": [{"data": response}]}).encode() if cookie else
                                   b"data: " + json.dumps(response).encode() + b"\n\n")
                        return httpx.Response(200, headers=headers, content=content)

                    transport = httpx.MockTransport(wire)
                    sdk = genai.Client(vertexai=True, api_key="offline-fixture", http_options=types.HttpOptions(
                        retry_options=types.HttpRetryOptions(attempts=1),
                        async_client_args={"transport": transport}))
                    self.addCleanup(sdk.close)
                    self.addAsyncCleanup(sdk.aio.aclose)
                    async with httpx.AsyncClient(transport=transport) as studio:
                        @asynccontextmanager
                        async def open_studio(*_args, **_kwargs):
                            yield studio

                        peer = Peer(_PATH, payload=_REQUEST, headers=[(b"x-resumable", b"false")])
                        while_sending_error = []

                        async def inspect(message):
                            if b'"error":' in message.get("body", b""):
                                identifier = dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()
                                while_sending_error.append(trace_store.get(identifier).snapshot())

                        with (patch.object(express_sdk, "get_pooled_express_client", return_value=sdk),
                              patch.object(cookie_delivery, "open_upstream_client", open_studio)):
                            await asyncio.wait_for(peer.run(inspect), 2)

                    identifier = dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()
                    trace = trace_store.get(identifier).snapshot(detail=True)
                    wire_body = b"".join(msg.get("body", b"") for msg in peer.messages)
                    self.assertEqual((len(attempts), trace["attempts"], trace["retries"]), (1 + retries, 1 + retries, retries))
                    timeout, = [event for event in trace["events"] if event["kind"] == "first_reply_timeout"]
                    self.assertNotIn("重试", timeout["message"])
                    self.assertEqual(sum(e["kind"] == "retry_wait" for e in trace["events"]), retries)
                    self.assertEqual(wire_body.count(b"data: [DONE]"), 1)
                    self.assertIsNone(trace["first_reply_deadline"])
                    if retries:
                        self.assertIn(b"reply after retry", wire_body)
                        self.assertEqual(trace["outcome"], "succeeded")
                        self.assertFalse(while_sending_error)
                    else:
                        self.assertIn(b'"code": 504', wire_body)
                        self.assertEqual(trace["outcome"], "error")
                        during, = while_sending_error
                        self.assertTrue(during["generation_active"])
                        self.assertIsNone(during["first_reply_deadline"])
