"""Typed native Cookie terminals do not depend on inspecting the SSE or JSON array."""
import asyncio
import json
from unittest.mock import patch

import httpx
from asgi_peer import Peer
from failed_request_bodies import FailedRequestBodies
from google.genai import errors
from request_tracking import MAX_INSPECTION_BYTES, request_registry
from runtime_state import app_state
from test_native_cookie_provider_499 import counts
from test_native_sdk_sse_keepalive import (
    HEAD,
    MODEL,
    PADDING,
    PATH,
    PROMPT,
    TAIL,
    NativeSDKHarness,
    encoded,
    mime,
)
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
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.channel = "web_proxy"
        self.store = FailedRequestBodies()
        self.enterContext(patch.object(app_state, "failed_request_bodies", self.store))

    def assert_error_trace(self, identifier, diagnostics):
        trace = request_registry.get(identifier).snapshot(detail=True)
        self.assertEqual((trace["http_status"], trace["outcome"], trace["error_code"], trace["attempts"], trace["retries"]),
                         (200, "error", 429, 1, 0))
        self.assertEqual(trace["last_error"], QUOTA.decode() if diagnostics else "上游原生流式请求失败。")
        self.assertEqual(sum(event["kind"] == "error" for event in trace["events"]), 2 if diagnostics else 0)

    async def test_typed_cookie_sse_error_keeps_wire_sdk_and_status_in_both_diagnostic_modes(self):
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

    async def test_typed_array_error_preserves_wire_and_failed_capture_beyond_inspection(self):
        original = b'{ "contents": [{ "parts": [{"text":"offline array request"}] }] }'
        # This is ordinary signed model output; neither observer can inspect the
        # whole array, but the bridge already knows exactly how the stream ended.
        prefix = {"candidates": [{"content": {"role": "model", "parts": [
            {"text": "x" * (MAX_INSPECTION_BYTES + 1), "thoughtSignature": "+/8="}]}, "index": 0}]}
        large_upstream = encoded(prefix, studio=True) + QUOTA
        late_error = {"error": {**PROJECTED["error"], "message": "ordinary offline quota"}}
        small = b"[" + json.dumps(PROJECTED).encode() + b"]"
        large = b"[" + json.dumps(prefix).encode() + b"," + json.dumps(late_error).encode() + b"]"

        def late_quota(*_):
            return httpx.Response(200, content=large_upstream, headers=ADVISORY)

        for after_part in (False, True):
            for version, query, diagnostics, capture in (
                ("v1", "?alt=json", False, False), ("v1beta", "", False, True),
                ("v1", "", True, False), ("v1beta", "?alt=json", True, True),
            ):
                with self.subTest(after_part=after_part, version=version, query=query,
                                  diagnostics=diagnostics, capture=capture):
                    self.settings["request_diagnostics"] = diagnostics
                    self.store.set_enabled(capture)
                    before = counts()
                    # A delivered Part rules out retry even with a remaining attempt.
                    async with (self.provider(late_quota if after_part else quota,
                                              retries=(int(after_part), 0, 0)) as requests,
                                asyncio.timeout(5)):
                        raw = await self.client.post(PATH.replace("v1beta", version) + query, content=original,
                                                     headers={"content-type": "application/json"})
                    self.assertEqual((raw.status_code, raw.headers["content-type"], raw.headers.get("retry-after"),
                                      raw.headers["cache-control"], raw.headers["x-accel-buffering"], len(requests)),
                                     (200, "application/json", None, "no-store, no-transform", "no", 1))
                    self.assertTrue(raw.content == (large if after_part else small), "array wire changed")
                    self.assertEqual(tuple(a - b for a, b in zip(counts(), before, strict=True)), (1, 0, 1, 0))
                    trace_id = raw.headers["x-trace-id"]
                    trace = request_registry.get(trace_id).snapshot()
                    self.assertEqual((trace["connection"], trace["outcome"], trace.get("error_code"),
                                      trace["attempts"], trace["retries"], trace["active"]),
                                     ("completed", "error", 429, 1, 0, False))
                    self.assertEqual(self.store.get(trace_id), original if capture else None)
                    if after_part or not (capture or diagnostics):
                        self.assertEqual(trace["last_error"], "上游原生流式请求失败。")
                    if after_part and (capture or diagnostics):
                        self.assertGreater(trace["inspection_skipped_bytes"], MAX_INSPECTION_BYTES)

    async def test_whole_and_express_errors_keep_their_existing_transport(self):
        self.settings["request_diagnostics"] = False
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

    async def test_losing_cookie_attempt_does_not_become_a_terminal_error_note(self):
        self.settings["request_diagnostics"] = False
        self.store.set_enabled(True)

        def wire(_request, attempt):
            if attempt == 1:
                return httpx.Response(503, json={"error": {"code": 503, "message": "initial unavailable"}})
            return httpx.Response(200, content=encoded(HEAD, studio=True) + encoded(TAIL, studio=True), headers=mime(True))

        for query in ("?alt=sse", "?alt=json", ""):
            with self.subTest(query=query):
                before = counts()
                async with self.provider(wire, retries=(1, 0.01, 0)) as requests:
                    if query == "?alt=sse":
                        sent, starts = [], []
                        self.assert_success(await self.receive(self.api(sent.append, on_start=starts.append)))
                        trace_id = dict(starts[0]["headers"])[b"x-trace-id"].decode()
                    else:
                        raw = await self.client.post(PATH + query, json={"contents": PROMPT})
                        head, tail = raw.json()
                        self.assertEqual(head, HEAD)
                        self.assertEqual(tail["candidates"], TAIL["candidates"])
                        trace_id = raw.headers["x-trace-id"]
                self.assertEqual(len(requests), 2)
                trace = request_registry.get(trace_id).snapshot(detail=True)
                self.assertEqual((trace["outcome"], trace["attempts"], trace["retries"]), ("succeeded", 2, 1))
                self.assertNotIn("error_code", trace)
                self.assertEqual(sum(event["kind"] == "retry_wait" for event in trace["events"]), 1)
                self.assertIsNone(self.store.get(trace_id))
                self.assertEqual(tuple(a - b for a, b in zip(counts(), before, strict=True)), (1, 1, 0, 1))

    async def test_peer_drops_before_the_typed_terminal_and_gets_no_error_code(self):
        self.settings["request_diagnostics"] = False
        self.store.set_enabled(True)
        for query, prefix in ((b"alt=sse", PADDING), (b"alt=json", b"["), (b"", b"[")):
            with self.subTest(query=query):
                await self.check_pending_disconnect(query, prefix)

    async def check_pending_disconnect(self, query, prefix):
        reading, release = asyncio.Event(), asyncio.Event()
        closes = []

        class PendingQuota(httpx.AsyncByteStream):
            async def __aiter__(self):
                reading.set()
                await release.wait()
                yield QUOTA

            async def aclose(self):
                closes.append("closed")

        peer = Peer(PATH, query=query, payload={"contents": PROMPT}, headers=[(b"x-resumable", b"false")])
        before = counts()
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
        self.assertEqual(peer.delivered_body, prefix)
        trace_id = dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()
        trace = request_registry.get(trace_id).snapshot()
        self.assertEqual((trace["connection"], trace["outcome"]), ("disconnected", "cancelled"))
        self.assertNotIn("error_code", trace)
        self.assertIsNone(self.store.get(trace_id))
        self.assertEqual(tuple(a - b for a, b in zip(counts(), before, strict=True)), (1, 0, 0, 0))
