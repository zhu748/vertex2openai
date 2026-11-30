"""Only the final native SSE sender can acknowledge its active local 504."""
import asyncio
import json
import time
from contextlib import nullcontext
from unittest.mock import patch

import anyio
import httpx
from google.genai import errors
from starlette.requests import ClientDisconnect

from admission import generation_limiter
from request_tracking import request_registry
from routes import gemini_native
import streaming
from test_native_sdk_sse_keepalive import HEAD, PADDING, PATH, PROMPT, TAIL, NativeSDKHarness, encoded, mime
from test_replay_http_delivery import Peer
from upstreams import native_passthrough


TEXT = encoded(HEAD, studio=False)
DETAIL = "本轮请求超过总执行期限。"
ERROR = {"error": {"code": 504, "message": DETAIL, "status": "DEADLINE_EXCEEDED"}}
TERMINAL = b"data: " + json.dumps(ERROR, ensure_ascii=False, separators=(",", ":")).encode() + b"\n\n"
PROVIDER_TERMINAL = b"data: " + json.dumps(ERROR, ensure_ascii=False).encode() + b"\n\n"


class ActiveStream(httpx.AsyncByteStream):
    def __init__(self, *, slow=False, gated=True, end=None):
        self.end = end
        self.head, self.tail, self.closing, self.release, self.closed = (asyncio.Event() for _ in range(5))
        self.close_count = 0
        if not slow:
            self.head.set()
        if not gated:
            self.release.set()

    async def __aiter__(self):
        await self.head.wait()
        yield TEXT
        if self.end == "provider":
            yield PROVIDER_TERMINAL
        elif self.end == "network":
            raise httpx.ReadError("ordinary offline connection interruption")
        elif self.end == "success":
            yield encoded(TAIL, studio=False)
        else:
            await self.tail.wait()

    async def aclose(self):
        self.close_count += 1
        self.closing.set()
        await self.release.wait()
        self.closed.set()


async def observed(event):
    await asyncio.wait_for(event.wait(), 2)


def trace_for(start):
    identifier = dict(start["headers"])[b"x-trace-id"].decode()
    return request_registry.get(identifier).snapshot(detail=True)


def wire_for(peer):
    return b"".join(message.get("body", b"") for message in peer.messages)


class NativeActiveDeadlineReceiptTests(NativeSDKHarness):
    async def check_active(self, spec, slow, diagnostics, mode):
        self.settings.update(request_diagnostics=diagnostics, first_reply_timeout_seconds=2)
        upstream = ActiveStream(slow=slow)
        peer = Peer(PATH, query=b"alt=sse", payload={"contents": PROMPT}, spec=spec)
        text_offered, predecessor_parked, release_predecessor, terminal_offered, release_terminal = (
            asyncio.Event() for _ in range(5))
        offers = []

        async def send(message):
            if message["type"] == "http.response.start":
                upstream.head.set()
            body = message.get("body")
            if body == TEXT:
                text_offered.set()
                if mode == "blocked_text":
                    predecessor_parked.set()
                    await release_predecessor.wait()
            elif body == PADDING and text_offered.is_set() and mode == "staged_drop" and not predecessor_parked.is_set():
                predecessor_parked.set()
                await release_predecessor.wait()
            elif body == TERMINAL:
                self.assertTrue(upstream.closed.is_set())
                offers.append(message)
                terminal_offered.set()
                if not diagnostics:
                    self.assertNotIn("error_code", trace_for(peer.messages[0]))
                if mode == "parked_terminal":
                    await release_terminal.wait()
                if mode == "raised":
                    raise OSError("ordinary offline terminal write failure")
                if mode == "silent_loss":
                    with anyio.CancelScope(shield=True):
                        await peer.drop()
            elif mode == "failed_eof" and message["type"] == "http.response.body" and not message["more_body"]:
                raise OSError("ordinary offline final body write failure")

        base = generation_limiter.active
        inner = native_passthrough.with_heartbeats
        only_outer_pings = (patch.object(native_passthrough, "with_heartbeats", side_effect=lambda s: inner(s, interval=10))
                            if mode == "staged_drop" else nullcontext())
        with (only_outer_pings, patch.object(gemini_native, "request_timeout_seconds", return_value=.55),
              patch.object(streaming, "HEARTBEAT_INTERVAL", .06 if mode == "staged_drop" else 10),
              patch.object(native_passthrough.stats, "add_error", wraps=native_passthrough.stats.add_error) as count):
            async with self.provider(lambda *_: httpx.Response(200, headers=mime(False), stream=upstream),
                                     retries=(1, 0, 0)) as requests:
                task = asyncio.create_task(peer.run(send))
                try:
                    await observed(text_offered)
                    if mode in ("blocked_text", "staged_drop"):
                        await observed(predecessor_parked)
                    if mode == "blocked_text":
                        cutoff = peer.scope["state"]["upstream_retry_deadline"]
                        await asyncio.sleep(max(0, cutoff - time.monotonic() + .01))
                        self.assertFalse(upstream.closing.is_set())
                        self.assertFalse(offers)
                        release_predecessor.set()
                    await observed(upstream.closing)
                    self.assertEqual(generation_limiter.active, base + 1)
                    self.assertFalse(offers)
                    self.assertNotIn("error_code", trace_for(peer.messages[0]))
                    if mode == "close_drop":
                        await peer.drop()
                    upstream.release.set()
                    if mode == "staged_drop":
                        async with asyncio.timeout(2):
                            while trace_for(peer.messages[0])["generated_frames"] < 2:
                                await asyncio.sleep(.001)
                        # The inner generated observer may already know the failure;
                        # with it off the pending outer heartbeat is not evidence.
                        self.assertFalse(offers)
                        self.assertEqual(trace_for(peer.messages[0]).get("error_code"), 504 if diagnostics else None)
                        await peer.drop()
                    if mode == "parked_terminal":
                        await observed(terminal_offered)
                        self.assertEqual(generation_limiter.active, base + 1)
                        self.assertIsNone(trace_for(peer.messages[0]).get("error_code"))
                        release_terminal.set()
                    if mode in ("raised", "failed_eof"):
                        with self.assertRaises(ClientDisconnect):
                            await asyncio.wait_for(task, 2)
                    else:
                        await asyncio.wait_for(task, 2)
                finally:
                    upstream.head.set()
                    upstream.tail.set()
                    upstream.release.set()
                    release_predecessor.set()
                    release_terminal.set()
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            self.assertEqual((len(requests), upstream.close_count, count.call_count, generation_limiter.active), (1, 1, 1, base))

        accepted = mode in ("complete", "blocked_text", "parked_terminal", "failed_eof")
        connected = accepted and mode != "failed_eof"
        self.assertEqual(wire_for(peer), PADDING * (2 if slow else 1) + TEXT + (TERMINAL if accepted else b""))
        trace = trace_for(peer.messages[0])
        self.assertEqual((trace["http_status"], trace["connection"], trace["attempts"], trace["retries"]),
                         (200, "completed" if connected else "disconnected", 1, 0))
        if accepted:
            self.assertEqual((trace["outcome"], trace.get("error_code"), trace["last_error"]), ("error", 504, DETAIL))
        elif not diagnostics:
            self.assertEqual(trace["outcome"], "cancelled")
            self.assertNotIn("error_code", trace)
        else:
            # Existing optional inner payload observation, not a sent receipt.
            generated = mode != "close_drop" or not slow
            self.assertEqual(trace.get("error_code"), 504 if generated else None)
        expected_errors = 0 if not diagnostics else 2 if accepted else int(trace.get("error_code") == 504)
        self.assertEqual(sum(event["kind"] == "error" for event in trace["events"]), expected_errors)

    async def test_live_or_dropped_local_terminal_through_fast_and_slow_senders(self):
        for spec in ("2.3", "2.4"):
            for slow in (False, True):
                for diagnostics in (False, True):
                    modes = ("complete", "close_drop") + (("staged_drop",) if slow else ())
                    if spec == "2.4":
                        modes += ("raised", "silent_loss")
                        if not diagnostics:
                            modes += ("parked_terminal", "blocked_text", "failed_eof")
                    for mode in modes:
                        with self.subTest(spec=spec, slow=slow, diagnostics=diagnostics, mode=mode):
                            await self.check_active(spec, slow, diagnostics, mode)

    async def test_native_sdk_keeps_the_typed_error_and_original_wire(self):
        for slow in (False, True):
            for diagnostics in (False, True):
                with self.subTest(slow=slow, diagnostics=diagnostics):
                    self.settings.update(request_diagnostics=diagnostics, first_reply_timeout_seconds=2)
                    upstream = ActiveStream(slow=slow, gated=False)
                    sent, starts = [], []

                    def start(message):
                        starts.append(message)
                        upstream.head.set()

                    with patch.object(gemini_native, "request_timeout_seconds", return_value=.55):
                        async with self.provider(lambda *_: httpx.Response(200, headers=mime(False), stream=upstream)) as calls:
                            with self.assertRaises(errors.ServerError) as raised:
                                await self.receive(self.api(sent.append, on_start=start))
                    trace = trace_for(starts[0])
                    self.assertEqual((raised.exception.code, raised.exception.message, len(calls), upstream.close_count),
                                     (504, DETAIL, 1, 1))
                    self.assertEqual(sent, [PADDING] * (2 if slow else 1) + [TEXT, TERMINAL])
                    self.assertEqual((trace["outcome"], trace.get("error_code")), ("error", 504))

    async def test_provider_504_still_records_at_offer_but_network_failure_is_not_known_deadline(self):
        self.settings["request_diagnostics"] = False
        for end in ("provider", "network", "success"):
            with self.subTest(end=end):
                upstream = ActiveStream(gated=False, end=end)
                peer = Peer(PATH, query=b"alt=sse", payload={"contents": PROMPT})

                async def send(message):
                    if message.get("body") == PROVIDER_TERMINAL:
                        trace = trace_for(peer.messages[0])
                        self.assertEqual((trace.get("error_code"), trace["last_error"]), (504, "上游原生流式请求失败。"))
                        raise OSError("ordinary offline loss after accepting upstream status")

                async with self.provider(lambda *_: httpx.Response(200, headers=mime(False), stream=upstream)) as calls:
                    if end == "provider":
                        with self.assertRaises(ClientDisconnect):
                            await asyncio.wait_for(peer.run(send), 2)
                    else:
                        await asyncio.wait_for(peer.run(send), 2)
                trace = trace_for(peer.messages[0])
                self.assertEqual((len(calls), upstream.close_count, trace["attempts"], trace["retries"]), (1, 1, 1, 0))
                if end == "provider":
                    self.assertEqual((wire_for(peer), trace["outcome"], trace.get("error_code")),
                                     (PADDING + TEXT, "error", 504))
                elif end == "network":
                    self.assertIn(b'"code":502', wire_for(peer))
                    self.assertNotIn("error_code", trace)
                else:
                    self.assertEqual(wire_for(peer), PADDING + TEXT + encoded(TAIL, studio=False))
                    self.assertEqual(trace["outcome"], "succeeded")

    async def test_slow_sender_observes_only_the_selected_proxy_relay(self):
        self.settings.update(request_diagnostics=False, first_reply_timeout_seconds=2)
        chosen = ActiveStream(slow=True, gated=False)
        peer = Peer(PATH, query=b"alt=sse", payload={"contents": PROMPT})
        record = {"key": "offline-fixture", "project_id": "",
                  "proxies": ["http://proxy-one.invalid:8080", "http://proxy-two.invalid:8080"]}

        def provider(_request, attempt):
            if attempt == 1:
                return httpx.Response(503, json={"error": {"code": 503, "message": "ordinary offline losing proxy"}})
            return httpx.Response(200, headers=mime(False), stream=chosen)

        async def send(message):
            if message["type"] == "http.response.start":
                chosen.head.set()

        with (patch.object(self.key_manager, "get_express_record", return_value=record),
              patch.object(gemini_native, "request_timeout_seconds", return_value=.55)):
            async with self.provider(provider, retries=(0, 0, 0)) as requests:
                await asyncio.wait_for(peer.run(send), 2)
        trace = trace_for(peer.messages[0])
        self.assertEqual((len(requests), chosen.close_count, trace["attempts"], trace["retries"]), (2, 1, 2, 1))
        self.assertEqual(wire_for(peer), PADDING * 2 + TEXT + TERMINAL)
        self.assertEqual((trace["outcome"], trace.get("error_code"), trace["last_error"]), ("error", 504, DETAIL))
