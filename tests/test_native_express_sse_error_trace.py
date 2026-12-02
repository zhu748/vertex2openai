"""The native Express relay already knows the status of a typed SSE error."""
import asyncio
import json
import time
from types import SimpleNamespace
from unittest.mock import patch

import httpx
from google.genai import errors
from starlette.requests import ClientDisconnect

from admission import generation_limiter
from failed_request_bodies import FailedRequestBodies
from replay_event import ReplayEvent
from request_tracking import RequestTrace, request_registry
import resumable
from runtime_state import app_state
from test_native_sdk_sse_keepalive import HEAD, PADDING, PATH, PROMPT, TAIL, NativeSDKHarness, encoded, mime
from asgi_peer import Peer
from upstreams import native_passthrough


TEXT = encoded(HEAD, studio=False)
DETAIL = "ordinary offline quota"
TRACE_ERROR = "上游原生流式请求失败。"
QUOTA = {"error": {"code": 429, "message": DETAIL, "status": "RESOURCE_EXHAUSTED",
                   "details": [{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "RATE_LIMIT",
                                "metadata": {"retryAfter": "17"}}]}}
CANCELLED = {"error": {"code": 499, "message": "ordinary provider cancellation", "status": "CANCELLED"}}


def event(payload):
    return b"data: " + json.dumps(payload, ensure_ascii=False).encode() + b"\n\n"


TERMINAL = event(QUOTA)


class GatedQuota(httpx.AsyncByteStream):
    def __init__(self, *, slow, terminal=TERMINAL):
        self.head, self.tail, self.closing, self.release, self.closed = (asyncio.Event() for _ in range(5))
        self.close_calls = 0
        self.terminal = terminal
        if not slow:
            self.head.set()

    async def __aiter__(self):
        await self.head.wait()
        yield TEXT
        await self.tail.wait()
        if self.terminal is not None:
            yield self.terminal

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
        self.assertEqual(trace["last_error"], DETAIL if diagnostics else TRACE_ERROR)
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
        sent = peer.delivered_body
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

    async def test_retained_typed_terminal_notes_only_the_accepted_owner(self):
        original_note = RequestTrace.note_error
        for diagnostics in (False, True):
            with self.subTest(diagnostics=diagnostics):
                self.settings.update(request_diagnostics=diagnostics, resumable_enabled=True)
                store = resumable.ResumableStore()
                self.addAsyncCleanup(store.aclose)
                fixed_notes = []

                def note(trace, message, code=None):
                    if message == TRACE_ERROR:
                        fixed_notes.append((trace.id, code))
                    original_note(trace, message, code)

                with (patch.object(native_passthrough, "resumable_store", store),
                      patch.object(RequestTrace, "note_error", note)):
                    async with self.provider(lambda *_: httpx.Response(200, headers=mime(False),
                                                                         content=TEXT + TERMINAL)) as requests:
                        raw = await self.client.post(PATH + "?alt=sse", json={"contents": PROMPT},
                                                     headers={"X-Resumable": "true"})
                        receipt = raw.headers["x-resume-id"]
                        buf = await store.get_exact(receipt)
                        replay = await self.client.post(PATH + "?alt=sse", json={"contents": PROMPT}, headers={
                            "X-Resumable": "true", "X-Resume-Id": receipt, "Last-Event-ID": f"{receipt}:0"})
                        if buf._response_cleanup is not None:
                            await asyncio.wait_for(asyncio.shield(buf._response_cleanup), 2)
                self.assertEqual((raw.status_code, buf.status, buf.status_code, buf.next_seq, len(requests)),
                                 (200, "error", 429, 2, 1))
                self.assertEqual(json.loads(ReplayEvent(buf.events[-1]).data()), QUOTA)
                self.assertIn("".join(buf.events).encode(), raw.content)
                self.assertIn(buf.events[-1].encode(), replay.content)
                self.assertNotIn(buf.events[0].encode(), replay.content)
                self.assertEqual(replay.headers["x-resumable-replay"], "1")
                self.assertIs(request_registry.get(raw.headers["x-trace-id"]), buf.owner_trace)
                self.assert_error_trace(buf.owner_trace.snapshot(detail=True), diagnostics)
                self.assertEqual(fixed_notes, [] if diagnostics else [(buf.owner_trace.id, 429)])
                reader = request_registry.get(replay.headers["x-trace-id"]).snapshot()
                self.assertEqual((reader["parent_id"], reader["attempts"], reader.get("error_code")),
                                 (buf.owner_trace.id, 0, 429 if diagnostics else None))

    async def check_retained_terminal(self, spec, case):
        store = resumable.ResumableStore()
        self.addAsyncCleanup(store.aclose)
        terminal = CANCELLED if case == "cancelled" else QUOTA
        winner = {"error": {"code": 429, "message": "prior settled result", "status": "RESOURCE_EXHAUSTED"}}
        stream = GatedQuota(slow=False, terminal=None if case == "eof" else event(terminal))
        peer = Peer(PATH, query=b"alt=sse", payload={"contents": PROMPT}, spec=spec,
                    headers=[(b"x-resumable", b"true")])
        text_sent, finish_pending, finish_allowed = (asyncio.Event() for _ in range(3))
        finish = resumable.ResumableBuffer.finish
        text_data = ReplayEvent(TEXT.decode()).data().encode()

        async def send(message):
            if text_data in message.get("body", b""):
                text_sent.set()

        async def gate_finish(buf, *args, **kwargs):
            if case == "competing":
                finish_pending.set()
                await finish_allowed.wait()
            return await finish(buf, *args, **kwargs)

        base = generation_limiter.active
        with (patch.object(native_passthrough, "resumable_store", store),
              patch.object(resumable.ResumableBuffer, "finish", gate_finish)):
            async with self.provider(lambda *_: httpx.Response(200, headers=mime(False), stream=stream)) as requests:
                task = asyncio.create_task(peer.run(send))
                try:
                    await asyncio.wait_for(text_sent.wait(), 2)
                    buf = await store.get_exact(peer.receipt)
                    if case == "capacity":
                        self.assertEqual(buf.max_buffer_bytes, 1024 * 1024)
                        buf.max_buffer_bytes = buf.bytes_stored + len(TERMINAL) - 1
                    stream.tail.set()
                    await asyncio.wait_for(stream.closing.wait(), 2)
                    self.assertEqual((buf.status, buf.next_seq, generation_limiter.active), ("running", 1, base + 1))
                    self.assertNotIn("error_code", self.peer_trace(peer))
                    stream.release.set()
                    if case == "competing":
                        await asyncio.wait_for(finish_pending.wait(), 2)
                        self.assertEqual(buf.next_seq, 1)
                        # Equal status is not proof that the typed relay won.
                        # Its pending bytes must not leak alongside the winner.
                        self.assertTrue(await finish(buf, "error", error=winner["error"], status_code=429,
                                                     terminal_frame=ReplayEvent(event(winner).decode("utf-8"))))
                        finish_allowed.set()
                    await asyncio.wait_for(task, 2)
                    if buf._response_cleanup is not None:
                        await asyncio.wait_for(asyncio.shield(buf._response_cleanup), 2)
                finally:
                    stream.tail.set()
                    stream.release.set()
                    finish_allowed.set()
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            self.assertEqual((len(requests), stream.close_calls, generation_limiter.active), (1, 1, base))
        self.assertTrue(stream.closed.is_set())
        expected_code = {"eof": 502, "capacity": 503}.get(case, terminal["error"]["code"])
        self.assertEqual((buf.status, buf.status_code, buf.next_seq), ("error", expected_code, 2))
        error = json.loads(ReplayEvent(buf.events[-1]).data())
        trace = self.peer_trace(peer)
        if case in ("eof", "capacity"):
            self.assertEqual(error["error"]["code"], expected_code)
        else:
            self.assertEqual(error, winner if case == "competing" else terminal)
        self.assertEqual(trace.get("error_code"), {"accepted": 429, "capacity": 503}.get(case))
        self.assertEqual(trace["outcome"], "cancelled" if case == "cancelled" else "error")

    async def test_retained_owner_waits_for_physical_close_and_requires_its_own_typed_settlement(self):
        self.settings.update(request_diagnostics=False, resumable_enabled=True, first_reply_timeout_seconds=2,
                             resumable_max_buffer_mb=1)
        for spec in ("2.3", "2.4"):
            for case in ("accepted", "competing", "eof", "cancelled", "capacity"):
                with self.subTest(spec=spec, case=case):
                    await self.check_retained_terminal(spec, case)

    async def test_retained_typed_terminal_does_not_publish_if_deadline_wins_during_validation(self):
        self.settings.update(request_diagnostics=False, resumable_enabled=True, first_reply_timeout_seconds=2,
                             request_timeout_seconds=5)
        for spec in ("2.3", "2.4"):
            with self.subTest(spec=spec):
                await self.check_retained_validation_deadline(spec)

    async def test_retained_499_has_one_winner_for_the_creator_and_cursor_reader(self):
        self.settings.update(request_diagnostics=False, resumable_enabled=True, first_reply_timeout_seconds=2,
                             request_timeout_seconds=5)
        for spec in ("2.3", "2.4"):
            for expire in (False, True):
                for capture in (False, True):
                    with self.subTest(spec=spec, expire=expire, capture=capture):
                        await self.check_retained_validation_deadline(spec, CANCELLED, expire=expire, capture=capture)

    async def check_retained_validation_deadline(self, spec, terminal=QUOTA, *, expire=True, capture=False):
        store = resumable.ResumableStore()
        self.addAsyncCleanup(store.aclose)
        bodies = FailedRequestBodies()
        bodies.set_enabled(capture)
        stream = GatedQuota(slow=False, terminal=event(terminal))
        peer = Peer(PATH, query=b"alt=sse", payload={"contents": PROMPT}, spec=spec,
                    headers=[(b"x-resumable", b"true")])
        text_sent = asyncio.Event()
        expire_at = None
        validated = []
        buf = None
        original_error = ReplayEvent.error
        text_data = ReplayEvent(TEXT.decode()).data().encode()

        def parse_error(item):
            nonlocal expire_at
            error = original_error(item)
            if error == terminal["error"]:
                validated.append(stream.closed.is_set())
                if expire:
                    expire_at = buf.deadline_monotonic
            return error

        async def send(message):
            if text_data in message.get("body", b""):
                text_sent.set()

        # Model crossing the actual stored cutoff during a real error decode,
        # without changing the standard-library clock or the transport wait.
        clock = SimpleNamespace(monotonic=lambda: time.monotonic() if expire_at is None else expire_at,
                                time=time.time)
        base = generation_limiter.active
        with (patch.object(native_passthrough, "resumable_store", store),
              patch.object(app_state, "failed_request_bodies", bodies),
              patch.object(resumable, "time", clock),
              patch.object(ReplayEvent, "error", parse_error),
              patch.object(native_passthrough.stats, "add_error", wraps=native_passthrough.stats.add_error) as count):
            async with self.provider(lambda *_: httpx.Response(200, headers=mime(False), stream=stream),
                                     retries=(1, 0, 0)) as requests:
                task = asyncio.create_task(peer.run(send))
                try:
                    await asyncio.wait_for(text_sent.wait(), 2)
                    buf = await store.get_exact(peer.receipt)
                    stream.tail.set()
                    await asyncio.wait_for(stream.closing.wait(), 2)
                    self.assertEqual((buf.next_seq, generation_limiter.active), (1, base + 1))
                    self.assertEqual(validated, [])
                    stream.release.set()
                    await asyncio.wait_for(asyncio.shield(task), 2)
                    if buf._response_cleanup is not None:
                        await asyncio.wait_for(asyncio.shield(buf._response_cleanup), 2)
                    self.assertEqual(validated, [True])
                    code = 504 if expire else terminal["error"]["code"]
                    self.assertEqual((buf.status, buf.status_code, buf.next_seq, buf.fully_delivered),
                                     ("error", code, 2, True))
                    owner = self.peer_trace(peer)
                    observed = expire or capture
                    self.assertEqual((owner["outcome"], owner.get("error_code")),
                                     ("error", code) if observed else ("cancelled", None))
                    self.assertEqual((owner["attempts"], owner["retries"]), (1, 0))
                    replay = Peer(PATH, query=b"alt=sse", payload={"contents": PROMPT}, spec=spec, headers=[
                        (b"x-resumable", b"true"), (b"x-resume-id", buf.id.encode()),
                        (b"last-event-id", f"{buf.id}:0".encode())])
                    await asyncio.wait_for(replay.run(), 2)
                    self.assertEqual((replay.messages[0]["status"], replay.receipt), (200, buf.id))
                    prefix, final = (item.encode() for item in buf.events)
                    self.assertIn(TEXT, prefix)  # includes the original thought signature
                    self.assertIn(prefix, peer.delivered_body)
                    self.assertNotIn(prefix, replay.delivered_body)
                    for wire in (peer.delivered_body, replay.delivered_body):
                        self.assertEqual(wire.count(final), 1)
                        self.assertEqual(wire.count(event(terminal)), int(not expire))
                        self.assertEqual(wire.count(b'"code": 504'), int(expire))
                    for trace in (owner, self.peer_trace(replay)):
                        # Capture-only observers may report a delivered 499; it is never an exportable failure.
                        self.assertEqual(bodies.get(trace["id"]) is not None, expire and capture)
                    self.assertEqual((len(requests), stream.close_calls, count.call_count, generation_limiter.active),
                                     (1, 1, 1, base))
                finally:
                    stream.tail.set()
                    stream.release.set()
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
