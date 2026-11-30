"""The native Express relay already knows the status of a typed SSE error."""
import asyncio
import json
from unittest.mock import patch

import httpx
from google.genai import errors
from starlette.requests import ClientDisconnect

from admission import generation_limiter
from replay_event import ReplayEvent
from request_tracking import request_registry
import resumable
from test_native_sdk_sse_keepalive import HEAD, PADDING, PATH, PROMPT, TAIL, NativeSDKHarness, encoded, mime
from test_replay_http_delivery import Peer
from upstreams import native_passthrough


TEXT = encoded(HEAD, studio=False)
DETAIL = "ordinary offline quota"
QUOTA = {"error": {"code": 429, "message": DETAIL, "status": "RESOURCE_EXHAUSTED",
                   "details": [{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "RATE_LIMIT",
                                "metadata": {"retryAfter": "17"}}]}}


def event(payload):
    return b"data: " + json.dumps(payload, ensure_ascii=False).encode() + b"\n\n"


TERMINAL = event(QUOTA)


class GatedQuota(httpx.AsyncByteStream):
    def __init__(self, *, slow):
        self.head, self.tail, self.closing, self.release, self.closed = (asyncio.Event() for _ in range(5))
        self.close_calls = 0
        if not slow:
            self.head.set()

    async def __aiter__(self):
        await self.head.wait()
        yield TEXT
        await self.tail.wait()
        yield TERMINAL

    async def aclose(self):
        self.close_calls += 1
        self.closing.set()
        await self.release.wait()
        self.closed.set()


class NativeExpressSSEErrorTraceTests(NativeSDKHarness):
    @staticmethod
    def peer_trace(peer):
        trace_id = dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()
        return request_registry.get(trace_id).snapshot(detail=True)

    def assert_error_trace(self, trace, diagnostics, *, connection="completed"):
        self.assertEqual((trace["http_status"], trace["outcome"], trace.get("error_code"), trace["connection"],
                          trace["attempts"], trace["retries"]), (200, "error", 429, connection, 1, 0))
        self.assertFalse(trace["active"])
        self.assertEqual(trace["last_error"], DETAIL if diagnostics else "上游原生流式请求失败。")
        self.assertEqual(sum(event["kind"] == "error" for event in trace["events"]), 2 if diagnostics else 0)

    async def test_raw_and_pinned_sdk_receive_same_typed_error_with_or_without_inspection(self):
        idle = b": provider heartbeat\r\n\r\n"
        for diagnostics in (False, True):
            with self.subTest(diagnostics=diagnostics):
                self.settings["request_diagnostics"] = diagnostics

                def quota(*_):
                    return httpx.Response(200, content=TEXT + idle + TERMINAL, headers=mime(False))

                with patch.object(native_passthrough.stats, "add_error", wraps=native_passthrough.stats.add_error) as count:
                    async with self.provider(quota, retries=(1, 0, 0)) as requests:
                        raw = await self.client.post(PATH + "?alt=sse", json={"contents": PROMPT})
                        sent, starts = [], []
                        with self.assertRaises(errors.ClientError) as failure:
                            await self.receive(self.api(sent.append, on_start=starts.append))
                    self.assertEqual((len(requests), count.call_count), (2, 2))
                self.assertEqual((raw.status_code, raw.content), (200, PADDING + TEXT + idle + TERMINAL))
                self.assertEqual((failure.exception.code, failure.exception.details), (429, QUOTA))
                self.assertEqual(sent, [PADDING, TEXT, b"\r\n", TERMINAL])
                self.assert_error_trace(request_registry.get(raw.headers["x-trace-id"]).snapshot(detail=True), diagnostics)
                start, = starts
                identifier = dict(start["headers"])[b"x-trace-id"].decode()
                self.assert_error_trace(request_registry.get(identifier).snapshot(detail=True), diagnostics)

    async def check_cleanup(self, spec, slow, end):
        stream = GatedQuota(slow=slow)
        peer = Peer(PATH, query=b"alt=sse", payload={"contents": PROMPT}, spec=spec)
        text_sent = asyncio.Event()
        attempted = []

        async def send(message):
            if message["type"] == "http.response.start":
                stream.head.set()
            elif message.get("body") == TEXT:
                text_sent.set()
            elif message.get("body") == TERMINAL:
                attempted.append(message)
                if end == "failed_send":
                    raise OSError("offline peer closed during send")

        base = generation_limiter.active
        with patch.object(native_passthrough.stats, "add_error", wraps=native_passthrough.stats.add_error) as count:
            async with self.provider(lambda *_: httpx.Response(200, headers=mime(False), stream=stream),
                                     retries=(1, 0, 0)) as requests:
                task = asyncio.create_task(peer.run(send))
                try:
                    await asyncio.wait_for(text_sent.wait(), 2)
                    stream.tail.set()
                    await asyncio.wait_for(stream.closing.wait(), 2)
                    self.assertEqual(generation_limiter.active, base + 1)
                    self.assertTrue(self.peer_trace(peer)["generation_active"])
                    self.assertNotIn("error_code", self.peer_trace(peer))
                    self.assertFalse(attempted)
                    if end == "drop":
                        await peer.drop()
                        connection = peer.scope["state"]["client_connection"]
                        await asyncio.wait_for(connection.event.wait(), 2)
                        self.assertEqual(generation_limiter.active, base + 1)
                    self.assertFalse(task.done())
                    stream.release.set()
                    if end == "failed_send":
                        with self.assertRaises(ClientDisconnect):
                            await asyncio.wait_for(task, 2)
                    else:
                        await asyncio.wait_for(task, 2)
                finally:
                    stream.head.set()
                    stream.tail.set()
                    stream.release.set()
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            self.assertEqual((len(requests), count.call_count, stream.close_calls, generation_limiter.active),
                             (1, 1, 1, base))
        self.assertTrue(stream.closed.is_set())
        trace = self.peer_trace(peer)
        sent = b"".join(message.get("body", b"") for message in peer.messages)
        self.assertEqual(sent, PADDING * (2 if slow else 1) + TEXT + (TERMINAL if end == "complete" else b""))
        if end == "drop":
            # A fast relay may still resume and attempt one already-discarded
            # write. It is not a delivered frame or an authority to set status.
            self.assertLessEqual(len(attempted), 1)
            self.assertTrue(all(message in peer.discarded for message in attempted))
            self.assertEqual((trace["connection"], trace["outcome"]), ("disconnected", "cancelled"))
            self.assertNotIn("error_code", trace)
        else:
            self.assertEqual(len(attempted), 1)
            self.assertTrue(attempted[0]["more_body"])
            self.assert_error_trace(trace, False, connection="completed" if end == "complete" else "disconnected")
        self.assertEqual(peer.scope["state"]["client_connection"].final_body_sent, end == "complete")

    async def test_fast_and_slow_final_senders_keep_the_lease_through_close_and_respect_disconnect(self):
        self.settings.update(request_diagnostics=False, first_reply_timeout_seconds=2)
        for spec in ("2.3", "2.4"):
            ends = ("complete", "drop") if spec == "2.3" else ("complete", "drop", "failed_send")
            for slow in (False, True):
                for end in ends:
                    with self.subTest(spec=spec, slow=slow, end=end):
                        await self.check_cleanup(spec, slow, end)

    async def test_missing_or_non_http_provider_codes_are_not_inferred_from_the_wire_fallback(self):
        self.settings["request_diagnostics"] = False
        for fields in ({}, {"code": "429"}, {"code": 12}):
            with self.subTest(fields=fields):
                payload = {"error": {"message": "ordinary provider failure", **fields}}
                async with self.provider(lambda *_: httpx.Response(200, content=TEXT + event(payload),
                                                                     headers=mime(False))) as requests:
                    raw = await self.client.post(PATH + "?alt=sse", json={"contents": PROMPT})
                self.assertEqual((raw.status_code, raw.content, len(requests)), (200, PADDING + TEXT + event(payload), 1))
                self.assertNotIn("error_code", request_registry.get(raw.headers["x-trace-id"]).snapshot())
                exc = native_passthrough.NativeStreamError(payload)
                self.assertEqual(exc.code, 502)

    async def test_losing_typed_setup_error_does_not_label_a_successful_replacement(self):
        self.settings["request_diagnostics"] = False
        final = encoded(TAIL, studio=False)

        def wire(_request, attempt):
            return httpx.Response(200, content=TERMINAL if attempt == 1 else TEXT + final, headers=mime(False))

        async with self.provider(wire, retries=(1, 0, 0)) as requests:
            raw = await self.client.post(PATH + "?alt=sse", json={"contents": PROMPT})
        self.assertEqual((raw.status_code, raw.content, len(requests)), (200, PADDING + TEXT + final, 2))
        trace = request_registry.get(raw.headers["x-trace-id"]).snapshot()
        self.assertEqual((trace["outcome"], trace["attempts"], trace["retries"]), ("succeeded", 2, 1))
        self.assertNotIn("error_code", trace)

    async def test_retained_terminal_keeps_its_buffered_outcome_without_a_direct_note(self):
        self.settings.update(request_diagnostics=False, resumable_enabled=True)
        store = resumable.ResumableStore()
        self.addAsyncCleanup(store.aclose)
        with patch.object(native_passthrough, "resumable_store", store):
            async with self.provider(lambda *_: httpx.Response(200, headers=mime(False),
                                                                 content=TEXT + TERMINAL)) as requests:
                raw = await self.client.post(PATH + "?alt=sse", json={"contents": PROMPT},
                                             headers={"X-Resumable": "true"})
        buf = await store.get_exact(raw.headers["x-resume-id"])
        self.assertEqual((raw.status_code, buf.status, buf.status_code, buf.next_seq, len(requests)),
                         (200, "error", 429, 2, 1))
        self.assertEqual(json.loads(ReplayEvent(buf.events[-1]).data()), QUOTA)
        trace = request_registry.get(raw.headers["x-trace-id"]).snapshot()
        self.assertNotIn("error_code", trace)
