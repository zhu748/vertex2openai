"""Native Cookie terminal status is known even without inspecting the delivered SSE."""
import asyncio
import json
from unittest.mock import patch

import httpx
from google.genai import errors

from request_tracking import RequestTrace, request_registry
from test_native_sdk_sse_keepalive import HEAD, MODEL, PADDING, PATH, PROMPT, TAIL, NativeSDKHarness, encoded, mime
from test_replay_http_delivery import Peer
from upstreams import cookie_native


QUOTA = b'{"error":{"code":429,"message":"ordinary offline quota","status":"RESOURCE_EXHAUSTED"}}'
ADVISORY = {"content-type": "application/json", "retry-after": "17"}
PROJECTED = {"error": {"code": 429, "message": QUOTA.decode(), "status": "RESOURCE_EXHAUSTED",
                       "details": [{"@type": "type.googleapis.com/google.rpc.ErrorInfo",
                                    "reason": "UPSTREAM_HTTP_ERROR", "domain": "upstream",
                                    "metadata": {"retryAfter": "17"}}]}}
TERMINAL = b"data: " + json.dumps(PROJECTED).encode() + b"\n\n"
WHOLE = f"/v1beta/models/{MODEL}:generateContent"


def quota(*_):
    return httpx.Response(429, content=QUOTA, headers=ADVISORY)


class NativeCookieSSEErrorTraceTests(NativeSDKHarness):
    def assert_error_trace(self, identifier, diagnostics):
        trace = request_registry.get(identifier).snapshot(detail=True)
        self.assertEqual((trace["http_status"], trace["outcome"], trace["error_code"], trace["attempts"], trace["retries"]),
                         (200, "error", 429, 1, 0))
        self.assertEqual(trace["last_error"], QUOTA.decode() if diagnostics else "上游原生流式请求失败。")
        self.assertEqual(sum(event["kind"] == "error" for event in trace["events"]), 2 if diagnostics else 0)

    async def test_typed_cookie_sse_error_keeps_wire_sdk_and_status_in_both_diagnostic_modes(self):
        self.channel = "web_proxy"
        for diagnostics in (False, True):
            with self.subTest(diagnostics=diagnostics):
                self.settings["request_diagnostics"] = diagnostics
                with patch.object(cookie_native.stats, "add_error", wraps=cookie_native.stats.add_error) as counted:
                    async with self.provider(quota) as requests:
                        raw = await self.client.post(PATH + "?alt=sse", json={"contents": PROMPT})
                        sent, starts = [], []
                        with self.assertRaises(errors.ClientError) as failure:
                            await self.receive(self.api(sent.append, on_start=starts.append))
                self.assertEqual((len(requests), counted.call_count), (2, 2))
                self.assertEqual((raw.status_code, raw.headers.get("retry-after"), raw.content),
                                 (200, None, PADDING + TERMINAL))
                self.assertEqual((failure.exception.code, failure.exception.details), (429, PROJECTED))
                self.assertEqual(sent, [PADDING, TERMINAL])
                self.assert_error_trace(raw.headers["x-trace-id"], diagnostics)
                start, = starts
                self.assertEqual(start["status"], 200)
                self.assert_error_trace(dict(start["headers"])[b"x-trace-id"].decode(), diagnostics)

    async def test_array_whole_and_express_errors_keep_their_existing_transport(self):
        self.settings["request_diagnostics"] = False
        self.channel = "web_proxy"
        with patch.object(RequestTrace, "note_error", autospec=True) as note:
            async with self.provider(quota) as requests:
                arr = await self.client.post(PATH + "?alt=json", json={"contents": PROMPT})
            self.assertEqual((arr.status_code, arr.headers.get("retry-after"), arr.json(), len(requests)),
                             (200, None, [PROJECTED], 1))
            note.assert_not_called()  # The array path is not part of SSE status ownership.

        for channel, path in (("web_proxy", WHOLE), ("api_key", WHOLE), ("api_key", PATH + "?alt=sse")):
            with self.subTest(channel=channel, path=path):
                self.channel = channel
                async with self.provider(quota) as requests:
                    raw = await self.client.post(path, json={"contents": PROMPT})
                self.assertEqual((raw.status_code, raw.headers.get("retry-after"), len(requests)), (429, "17", 1))
                if channel == "api_key":
                    self.assertEqual(raw.content, QUOTA)
                else:
                    self.assertEqual(raw.json()["error"], {"code": 429, "message": QUOTA.decode(),
                                                          "status": "RESOURCE_EXHAUSTED"})
                trace = request_registry.get(raw.headers["x-trace-id"]).snapshot()
                self.assertEqual((trace["outcome"], trace["error_code"]), ("error", 429))

    async def test_losing_cookie_attempt_does_not_become_a_sse_error_note(self):
        self.channel = "web_proxy"
        self.settings["request_diagnostics"] = False

        def wire(_request, attempt):
            if attempt == 1:
                return httpx.Response(503, json={"error": {"code": 503, "message": "initial unavailable"}})
            return httpx.Response(200, content=encoded(HEAD, studio=True) + encoded(TAIL, studio=True), headers=mime(True))

        async with self.provider(wire, retries=(1, 0.01, 0)) as requests:
            sent, starts = [], []
            self.assert_success(await self.receive(self.api(sent.append, on_start=starts.append)))
        self.assertEqual(len(requests), 2)
        trace = request_registry.get(dict(starts[0]["headers"])[b"x-trace-id"].decode()).snapshot(detail=True)
        self.assertEqual((trace["outcome"], trace["attempts"], trace["retries"]), ("succeeded", 2, 1))
        self.assertNotIn("error_code", trace)
        self.assertEqual(sum(event["kind"] == "retry_wait" for event in trace["events"]), 1)

    async def test_peer_drops_before_the_typed_terminal_and_gets_no_error_code(self):
        self.channel = "web_proxy"
        self.settings["request_diagnostics"] = False
        reading, release = asyncio.Event(), asyncio.Event()
        closes = []

        class PendingQuota(httpx.AsyncByteStream):
            async def __aiter__(self):
                reading.set()
                await release.wait()
                yield QUOTA

            async def aclose(self):
                closes.append("closed")

        peer = Peer(PATH, query=b"alt=sse", payload={"contents": PROMPT}, headers=[(b"x-resumable", b"false")])
        async with self.provider(lambda *_: httpx.Response(429, stream=PendingQuota(), headers=ADVISORY)) as requests:
            task = asyncio.create_task(peer.run())
            try:
                await asyncio.wait_for(reading.wait(), 2)
                await peer.drop()
                await asyncio.wait_for(asyncio.shield(task), 2)
            finally:
                release.set()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.assertEqual((len(requests), closes, peer.reads), (1, ["closed"], 2))
        self.assertEqual(b"".join(message.get("body", b"") for message in peer.messages), PADDING)
        trace_id = dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()
        trace = request_registry.get(trace_id).snapshot()
        self.assertEqual((trace["connection"], trace["outcome"]), ("disconnected", "cancelled"))
        self.assertNotIn("error_code", trace)
