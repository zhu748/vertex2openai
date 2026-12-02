"""A connected Cookie bridge's own 502 is not a provider status or a client disconnect."""
import asyncio
import json
from unittest.mock import patch

import anyio
import httpx
from admission import generation_limiter
from asgi_peer import Peer
from failed_request_bodies import FailedRequestBodies
from google.genai import errors
from request_tracking import MAX_INSPECTION_BYTES, request_registry
from runtime_state import app_state
from starlette.requests import ClientDisconnect
from test_native_cookie_provider_499 import counts
from test_native_sdk_sse_keepalive import (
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

ORIGINAL = b'{ "contents": [{ "parts": [{"text":"private request fixture"}] }] }'
TEXT = "private signed text fixture"
BAD = {"candidates": [{"finishReason": "STOP", "groundingMetadata": {
    "groundingChunks": [{"web": {"title": "Library", "uri": "https://example.invalid/library"}}],
    "groundingSupports": [{"groundingChunkIndices": [1]}]}}]}
DETAIL = "上游引用索引没有对应的 groundingChunks 来源。"
NOTE = "Cookie 原生流式桥接失败。"


def prefix(*, large=False):
    text = TEXT + ("x" * MAX_INSPECTION_BYTES if large else "")
    return {"candidates": [{"content": {"role": "model", "parts": [
        {"text": text, "thoughtSignature": "+/8="}]}, "index": 0}]}


def public(obj):
    return json.dumps(obj, ensure_ascii=False).encode()


def terminal(detail=DETAIL):
    return {"error": {"code": 502, "message": detail, "status": "UNAVAILABLE"}}


def wire(head, end=BAD):
    return httpx.Response(200, content=encoded(head, studio=True) + encoded(end, studio=True), headers=mime(True))


class NativeCookieBridgeReceipts(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.channel = "web_proxy"
        self.settings["request_diagnostics"] = False
        self.store = FailedRequestBodies()
        self.enterContext(patch.object(app_state, "failed_request_bodies", self.store))

    async def test_sse_and_arrays_keep_the_exact_signed_prefix_and_fail_independently_of_observer(self):
        for version, query, large, diagnostics, capture in (
            ("v1", "?alt=sse", False, False, False), ("v1beta", "?alt=json", False, False, False),
            ("v1beta", "?alt=sse", False, True, True), ("v1", "", False, False, True),
            ("v1", "?alt=sse", False, False, True), ("v1beta", "?alt=sse", True, True, False),
            ("v1beta", "?alt=json", True, False, True), ("v1", "", True, True, True),
            ("v1", "?alt=json", True, True, False),
        ):
            with self.subTest(version=version, query=query, large=large, diagnostics=diagnostics, capture=capture):
                self.settings["request_diagnostics"] = diagnostics
                self.store.set_enabled(capture)
                head = prefix(large=large)
                sse = query == "?alt=sse"
                expected = (PADDING + b"data: " + public(head) + b"\n\ndata: " + public(terminal()) + b"\n\n"
                            if sse else b"[" + public(head) + b"," + public(terminal()) + b"]")
                slots, before = generation_limiter.active, counts()
                async with self.provider(lambda *_, head=head: wire(head), retries=(1, 0, 0)) as calls:
                    raw = await self.client.post(PATH.replace("v1beta", version) + query, content=ORIGINAL,
                                                 headers={"content-type": "application/json"})
                self.assertTrue(raw.content == expected, "the delivered SSE/array changed")
                self.assertEqual((raw.status_code, raw.headers["content-type"].split(";")[0],
                                  raw.headers.get("retry-after"), raw.headers["cache-control"],
                                  raw.headers["x-accel-buffering"], len(calls), generation_limiter.active),
                                 (200, "text/event-stream" if sse else "application/json",
                                  None, "no-store, no-transform", "no", 1, slots))
                self.assertEqual(tuple(a - b for a, b in zip(counts(), before, strict=True)), (1, 0, 1, 0))
                trace_id = raw.headers["x-trace-id"]
                trace = request_registry.get(trace_id).snapshot(detail=True)
                self.assertEqual((trace["outcome"], trace.get("error_code"), trace["connection"], trace["active"],
                                  trace["attempts"], trace["retries"]), ("error", 502, "completed", False, 1, 0))
                observed = (not large or sse) and (diagnostics or capture)
                self.assertEqual(trace["last_error"], (DETAIL if diagnostics else "流式响应包含错误事件。")
                                 if observed else NOTE)
                self.assertEqual(sum(e["kind"] == "error" for e in trace["events"]),
                                 (2 if diagnostics else 1) if observed else 0)
                self.assertEqual(self.store.get(trace_id), ORIGINAL if capture else None)
                if large:
                    self.assertGreater(trace["inspection_skipped_bytes"], MAX_INSPECTION_BYTES)
                for private in (TEXT, "private request fixture", "+/8="):
                    self.assertNotIn(private, str(trace))

    async def test_sdk_raises_502_after_one_visible_signed_chunk(self):
        sent, starts, parts = [], [], []
        async with self.provider(lambda *_: wire(prefix()), retries=(1, 0, 0)) as calls:
            sdk = self.api(sent.append, on_start=starts.append)
            with self.assertRaises(errors.ServerError) as caught:
                async for chunk in await sdk.aio.models.generate_content_stream(model=MODEL, contents=PROMPT):
                    parts.extend(chunk.candidates[0].content.parts)
        self.assertEqual(len(calls), 1)
        part, = parts
        self.assertEqual((part.text, part.thought_signature, caught.exception.details), (TEXT, b"\xfb\xff", terminal()))
        self.assertEqual(sent, [PADDING, b"data: " + public(prefix()) + b"\n\n", b"data: " + public(terminal()) + b"\n\n"])
        trace = request_registry.get(dict(starts[0]["headers"])[b"x-trace-id"].decode()).snapshot()
        self.assertEqual((trace["outcome"], trace.get("error_code"), trace["last_error"]), ("error", 502, NOTE))

    async def test_unexpected_bridge_fault_does_not_become_a_provider_error_or_extra_log_entry(self):
        canary = "private implementation detail fixture"
        with patch.object(cookie_native.NativeAssembler, "terminal", side_effect=RuntimeError(canary)):
            async with self.provider(lambda *_: wire(prefix(), TAIL)) as calls:
                raw = await self.client.post(PATH + "?alt=json", json={"contents": PROMPT})
        self.assertEqual((len(calls), raw.status_code, raw.json()),
                         (1, 200, [prefix(), terminal(f"Cookie 通道桥接异常：RuntimeError: {canary}")]))
        trace = request_registry.get(raw.headers["x-trace-id"]).snapshot(detail=True)
        self.assertEqual((trace["outcome"], trace.get("error_code"), trace["last_error"]), ("error", 502, NOTE))
        self.assertNotIn(canary, str(trace))

        # The provider's own 502 already has a classified terminal. Preserve that distinction.
        async with self.provider(lambda *_: httpx.Response(502, text=canary)) as calls:
            raw = await self.client.post(PATH + "?alt=json", json={"contents": PROMPT})
        err, = raw.json()
        trace = request_registry.get(raw.headers["x-trace-id"]).snapshot()
        self.assertEqual((len(calls), raw.status_code, err["error"]["code"], trace["outcome"], trace.get("error_code"),
                          trace["last_error"]), (1, 200, 502, "error", 502, "上游原生流式请求失败。"))

    async def test_discarded_or_failed_terminal_send_does_not_create_a_bridge_receipt(self):
        self.store.set_enabled(True)
        for spec, end in (("2.3", "drop"), ("2.4", "drop"), ("2.4", "error")):
            for sse in (False, True):
                with self.subTest(spec=spec, end=end, sse=sse):
                    await self.check_lost_terminal(spec, end, sse)

    async def check_lost_terminal(self, spec, end, sse):
        peer = Peer(PATH, spec=spec, query=b"alt=sse" if sse else b"", payload={"contents": PROMPT})
        error_frame = b"data: " + public(terminal()) + b"\n\n" if sse else b"," + public(terminal())
        offered = []
        slots = generation_limiter.active

        async def send(message):
            if message.get("body") != error_frame:
                return
            offered.append(1)
            trace = request_registry.get(dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()).snapshot()
            self.assertNotIn("error_code", trace)
            self.assertEqual(generation_limiter.active, slots + 1)
            if end == "error":
                raise OSError("test peer rejected the terminal")
            with anyio.CancelScope(shield=True):
                await peer.drop()
                await peer.scope["state"]["client_connection"].event.wait()

        before = counts()
        async with self.provider(lambda *_: wire(prefix()), retries=(1, 0, 0)) as calls:
            async with asyncio.timeout(3):
                if end == "error":
                    with self.assertRaises(ClientDisconnect):
                        await peer.run(send)
                else:
                    await peer.run(send)
        self.assertEqual((offered, len(calls), generation_limiter.active), ([1], 1, slots))
        self.assertEqual(peer.delivered_body, (PADDING + b"data: " + public(prefix()) + b"\n\n"
                                              if sse else b"[" + public(prefix())))
        trace_id = dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()
        trace = request_registry.get(trace_id).snapshot()
        self.assertEqual((trace["connection"], trace["outcome"], trace.get("error_code"), self.store.get(trace_id)),
                         ("disconnected", "cancelled", None, None))
        # The bridge really did generate an error; it didn't deliver the terminal.
        self.assertEqual(tuple(a - b for a, b in zip(counts(), before, strict=True)), (1, 0, 1, 0))

    async def test_disconnect_before_local_validation_releases_the_transport_without_reporting_an_error(self):
        self.store.set_enabled(True)
        reading, allow, closes = asyncio.Event(), asyncio.Event(), []

        class Pending(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield encoded(prefix(), studio=True)
                reading.set()
                await allow.wait()
                yield encoded(BAD, studio=True)

            async def aclose(self):
                closes.append(1)

        peer = Peer(PATH, query=b"alt=sse", payload={"contents": PROMPT})
        sent = asyncio.Event()

        async def observe(message):
            if message.get("body") == b"data: " + public(prefix()) + b"\n\n":
                sent.set()

        slots, before = generation_limiter.active, counts()
        async with self.provider(lambda *_: httpx.Response(200, stream=Pending(), headers=mime(True))) as calls:
            task = asyncio.create_task(peer.run(observe))
            try:
                async with asyncio.timeout(3):
                    await sent.wait()
                    await reading.wait()
                    self.assertEqual(generation_limiter.active, slots + 1)
                    await peer.drop()
                    await task
            finally:
                allow.set()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.assertEqual((len(calls), closes, generation_limiter.active), (1, [1], slots))
        self.assertEqual(peer.delivered_body, PADDING + b"data: " + public(prefix()) + b"\n\n")
        trace_id = dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()
        trace = request_registry.get(trace_id).snapshot()
        self.assertEqual((trace["connection"], trace["outcome"], trace.get("error_code"), self.store.get(trace_id)),
                         ("disconnected", "cancelled", None, None))
        self.assertEqual(tuple(a - b for a, b in zip(counts(), before, strict=True)), (1, 0, 0, 0))
