"""Chat cancellation joins the actual HTTP stream, not only its generator."""

import asyncio
from contextlib import asynccontextmanager
import json
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import anyio
from google import genai
import httpx
from starlette.requests import ClientDisconnect

import middleware
import streaming
from admission import generation_limiter
from http_io import BoundedAsyncClient
from http_options import get_http_options
from logger import stats
from request_tracking import RequestRegistry, request_registry
from resumable import ResumableStore
from routes import chat_api
from streaming import reads_before_deadline
from test_parallel_tool_controls import _request
from test_replay_http_delivery import Peer
from test_schema_contract_fidelity import SchemaRouteHarness
from upstreams import cookie_delivery, express_sdk


PARTIAL = "unfinished fixture text"
COMPLETE = "complete fixture text"
PATH, REQUEST = _request("openai", None, tools=False, stream=True)
DIRECT = [(b"x-resumable", b"false")]


def payload(channel, text, *, complete):
    candidate = ({"content": {"role": "model", "parts": [{"text": text}]}} if text is not None else {"index": 0})
    if complete:
        candidate["finishReason"] = "STOP"
    body = {"candidates": [candidate]}
    if text is None:
        body["usageMetadata"] = {"promptTokenCount": 1}
    if channel == "express":
        return b"data: " + json.dumps(body).encode() + b"\n\n"
    return json.dumps({"results": [{"data": body}]}).encode() + b"\n"


class SlowPhysicalStream(httpx.AsyncByteStream):
    def __init__(self, channel, *, content=True):
        self.tail = payload(channel, COMPLETE, complete=True)
        self.finish = asyncio.Event()
        self.waiting_for_tail = asyncio.Event()
        self.body = payload(channel, PARTIAL if content else None, complete=False)
        self.closing, self.release, self.closed = (asyncio.Event() for _ in range(3))
        self.reads = self.closes = 0

    async def __aiter__(self):
        self.reads += 1
        yield self.body
        self.reads += 1
        self.waiting_for_tail.set()
        await self.finish.wait()
        yield self.tail

    async def aclose(self):
        self.closes += 1
        self.closing.set()
        await self.release.wait()
        self.closed.set()


class PhysicalOwnershipTests(SchemaRouteHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.settings["upstream_max_concurrency"] = 1
        self.calls = []
        self.physical = []

        async def express(request):
            return self.upstream("express", request)

        async def cookie(request):
            return self.upstream("cookie", request)

        options = get_http_options(base_url="https://offline.invalid", proxy_url="")
        options.async_client_args = dict(options.async_client_args, transport=httpx.MockTransport(express))
        sdk = genai.Client(vertexai=True, api_key="offline-fixture", http_options=options)
        self.addCleanup(sdk.close)
        self.addAsyncCleanup(sdk.aio.aclose)
        studio = await self.enterAsyncContext(BoundedAsyncClient(transport=httpx.MockTransport(cookie)))

        @asynccontextmanager
        async def open_studio(*_args, **_kwargs):
            yield studio

        self.enterContext(patch.object(express_sdk, "get_pooled_express_client", return_value=sdk))
        self.enterContext(patch.object(cookie_delivery, "open_upstream_client", open_studio))

    def upstream(self, channel, _request):
        self.calls.append(channel)
        headers = {"content-type": "text/event-stream" if channel == "express" else "application/json"}
        if len(self.calls) <= len(self.physical):
            return httpx.Response(200, stream=self.physical[len(self.calls) - 1], headers=headers)
        return httpx.Response(200, content=payload(channel, COMPLETE, complete=True), headers=headers)

    async def check(self, channel, spec, *, fallback, external_cancel):
        self.channel = "api_key" if channel == "express" else "web_proxy"
        self.settings["cross_channel_fallback"] = fallback
        self.calls.clear()
        source = SlowPhysicalStream(channel)
        self.physical = [source]
        peer = Peer(PATH, spec=spec, payload=REQUEST, headers=DIRECT)
        send_returned = asyncio.Event()

        async def drop_during_send(message):
            if PARTIAL.encode() in message.get("body", b""):
                peer.gone.set()
                # Model a write that succeeds at the ASGI boundary but is
                # silently dropped by the transport before we pull again.
                with anyio.CancelScope(shield=True):
                    await peer.observed.wait()
                send_returned.set()

        sender = asyncio.create_task(peer.run(drop_during_send))
        try:
            await asyncio.wait_for(send_returned.wait(), 2)
            await asyncio.wait_for(source.closing.wait(), 2)
            self.assertFalse(sender.done())
            self.assertEqual((self.calls, source.reads, source.closes), ([channel], 1, 1))
            self.assertFalse(source.closed.is_set())
            self.assertEqual(generation_limiter.active, 1)
            follow = {**REQUEST, "messages": [{"role": "user", "content": "another request"}]}

            if external_cancel:
                sender.cancel("independent server cancellation")
                await asyncio.sleep(0)
                sender.cancel("repeated independent server cancellation")
                await asyncio.sleep(0)
            rejected = await asyncio.wait_for(self.client.post(PATH, json=follow), 2)
            self.assertEqual(rejected.status_code, 503)
            self.assertEqual(self.calls, [channel])
            self.assertFalse(sender.done())
            self.assertFalse(source.closed.is_set())

            source.release.set()
            if external_cancel:
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(asyncio.shield(sender), 2)
            else:
                await asyncio.wait_for(asyncio.shield(sender), 2)
            self.assertTrue(source.closed.is_set())
            self.assertEqual((source.closes, generation_limiter.active), (1, 0))
            self.assertEqual(peer.reads, 2)
            self.assertNotIn(b"[DONE]", b"".join(m.get("body", b"") for m in peer.messages))
            trace_id = dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()
            trace = request_registry.get(trace_id).snapshot()
            self.assertEqual((trace["connection"], trace["outcome"], trace["generation_active"]),
                             ("disconnected", "cancelled", False))
            self.assertEqual(trace["sent_content_chars"], 0)

            ready = await asyncio.wait_for(self.client.post(PATH, json=follow), 2)
            self.assertEqual((ready.status_code, self.calls), (200, [channel, channel]))
            self.assertIn(COMPLETE, ready.text)
            self.assertEqual(ready.text.count("[DONE]"), 1)
            self.assertEqual(request_registry.get(ready.headers["x-trace-id"]).snapshot()["outcome"], "succeeded")
        finally:
            source.release.set()
            if not sender.done():
                sender.cancel()
            await asyncio.gather(sender, return_exceptions=True)

    async def test_silent_peer_drop_holds_admission_until_physical_close(self):
        for channel in ("express", "cookie"):
            for spec in ("2.3", "2.4"):
                for fallback in (False, True):
                    with self.subTest(channel=channel, spec=spec, fallback=fallback):
                        await self.check(channel, spec, fallback=fallback, external_cancel=False)

    async def test_external_server_cancel_still_propagates_after_peer_drop(self):
        for channel in ("express", "cookie"):
            for spec in ("2.3", "2.4"):
                with self.subTest(channel=channel, spec=spec):
                    await self.check(channel, spec, fallback=True, external_cancel=True)

    async def check_direct_total_timeout(self, channel, spec, *, content, failure=None, first_reply_seconds=5,
                                         before_next_pull=False):
        self.channel = "api_key" if channel == "express" else "web_proxy"
        self.settings.update(request_timeout_seconds=.25, first_reply_timeout_seconds=first_reply_seconds,
                             retry_max=2, retry_backoff_seconds=0, retry_jitter_seconds=0, cross_channel_fallback=True)
        self.calls.clear()
        source = SlowPhysicalStream(channel, content=content)
        self.physical = [source]
        peer = Peer(PATH, spec=spec, payload=REQUEST, headers=DIRECT)
        attempted = []
        wire_ready = asyncio.Event()
        writing_content, release_content = asyncio.Event(), asyncio.Event()
        relay_now = time.monotonic()
        initial_stats = stats.get_json_stats()

        async def observe(message):
            if message["type"] != "http.response.body":
                return
            body = message["body"]
            if before_next_pull and PARTIAL.encode() in body:
                writing_content.set()
                await release_content.wait()
            elif b'"code": 504' in body:
                attempted.append(("504", message["more_body"]))
                if failure == "send_error":
                    wire_ready.set()
                    raise OSError("fixture peer rejected deadline error")
            elif b"[DONE]" in body:
                attempted.append(("DONE", message["more_body"]))
                if failure == "peer_then_server":
                    peer.gone.set()
                    with anyio.CancelScope(shield=True):
                        await peer.observed.wait()
                wire_ready.set()
            elif not message["more_body"]:
                self.assertTrue(source.closed.is_set())
                self.assertEqual(generation_limiter.active, 0)
                attempted.append(("EOF", False))

        async def run_sender():
            # Advance only the relay's clock after the tested ordering is
            # established. The dispatch budget and first-reply timer stay real.
            with patch.object(streaming, "time", SimpleNamespace(monotonic=lambda: relay_now)):
                await peer.run(observe)

        sender = asyncio.create_task(run_sender())
        try:
            if first_reply_seconds < .25:
                await asyncio.wait_for(source.closing.wait(), 2)
                # The private timer already cancelled the read and is joining
                # the physical close. The later absolute timeout owns the wire.
                self.assertFalse(wire_ready.is_set())
                self.assertTrue(source.waiting_for_tail.is_set())
            elif before_next_pull:
                await asyncio.wait_for(writing_content.wait(), 2)
                self.assertEqual(source.reads, 1)
            else:
                await asyncio.wait_for(source.waiting_for_tail.wait(), 2)
                self.assertFalse(source.closing.is_set())
            relay_now = peer.scope["state"]["upstream_retry_deadline"]
            if before_next_pull:
                self.assertFalse(source.waiting_for_tail.is_set() or source.closing.is_set() or wire_ready.is_set())
                release_content.set()
            await asyncio.wait_for(source.closing.wait(), 2)
            await asyncio.wait_for(wire_ready.wait(), 1)
            expected = [("504", True)] if failure == "send_error" else [("504", True), ("DONE", True)]
            self.assertEqual(attempted, expected)
            connection = peer.scope["state"]["client_connection"]
            self.assertFalse(connection.final_body_sent)
            self.assertFalse(source.closed.is_set() or sender.done())
            self.assertEqual((self.calls, source.reads, source.closes, generation_limiter.active),
                             ([channel], 1 if before_next_pull else 2, 1, 1))
            self.assertEqual(source.waiting_for_tail.is_set(), not before_next_pull)
            body = b"".join(message.get("body", b"") for message in peer.messages)
            self.assertEqual(PARTIAL.encode() in body, content)
            self.assertNotIn(COMPLETE.encode(), body)
            if before_next_pull:
                self.assertEqual(body.count(PARTIAL.encode()), 1)
                self.assertLess(body.index(PARTIAL.encode()), body.index(b'"code": 504'))
            trace_id = dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()
            trace = request_registry.get(trace_id)
            snapshot = trace.snapshot()
            self.assertEqual((snapshot["attempts"], snapshot["retries"], snapshot["generation_active"]), (1, 0, True))
            if not content:
                self.assertEqual(snapshot["first_reply_timeout_seconds"], first_reply_seconds)
                self.assertIsNone(snapshot["first_reply_deadline"])
                self.assertNotIn("first_reply", snapshot["timings"])
            self.assertEqual(stats.get_json_stats()["error"], initial_stats["error"] + 1)
            if failure in ("server", "peer_then_server"):
                self.assertEqual(connection.disconnected, failure == "peer_then_server")
                sender.cancel("first server cancellation during adopted close")
                await asyncio.sleep(0)
                sender.cancel("second server cancellation during adopted close")
                await asyncio.sleep(0)
            follow = {**REQUEST, "messages": [{"role": "user", "content": "second ordinary request"}]}
            rejected = await asyncio.wait_for(self.client.post(PATH, json=follow), 2)
            self.assertEqual((rejected.status_code, self.calls), (503, [channel]))
            self.assertFalse(source.closed.is_set() or sender.done() or connection.final_body_sent)

            source.release.set()
            if failure:
                with self.assertRaises(ClientDisconnect if failure == "send_error" else asyncio.CancelledError):
                    await asyncio.wait_for(asyncio.shield(sender), 2)
                if failure == "server" and spec == "2.3":
                    # The separate TaskGroup sender may finish the already
                    # started error response after the true close, while the
                    # outer ASGI call still propagates server cancellation.
                    self.assertIn(attempted, (expected, [*expected, ("EOF", False)]))
                    self.assertEqual(connection.final_body_sent, ("EOF", False) in attempted)
                else:
                    self.assertEqual(attempted, expected)
                    self.assertFalse(connection.final_body_sent)
                self.assertNotEqual(trace.snapshot()["outcome"], "succeeded")
            else:
                await asyncio.wait_for(asyncio.shield(sender), 2)
                self.assertEqual(attempted, [*expected, ("EOF", False)])
                self.assertTrue(connection.final_body_sent)
                self.assertEqual((trace.snapshot()["outcome"], trace.snapshot()["connection"]), ("error", "completed"))
            self.assertTrue(source.closed.is_set())
            self.assertEqual((self.calls, source.closes, generation_limiter.active), ([channel], 1, 0))
            final_stats = stats.get_json_stats()
            self.assertEqual((final_stats["error"], final_stats["success"], final_stats["retries"]),
                             (initial_stats["error"] + 2, initial_stats["success"], initial_stats["retries"]))
        finally:
            release_content.set()
            source.release.set()
            if not sender.done():
                sender.cancel()
            await asyncio.gather(sender, return_exceptions=True)

    async def test_direct_total_timeout_sends_only_sse_terminal_before_physical_close(self):
        for channel in ("express", "cookie"):
            for spec in ("2.3", "2.4"):
                for content in (False, True):
                    with self.subTest(channel=channel, spec=spec, content=content):
                        await self.check_direct_total_timeout(channel, spec, content=content)

    async def test_direct_total_timeout_before_next_pull_does_not_read_the_tail(self):
        for channel in ("express", "cookie"):
            for spec in ("2.3", "2.4"):
                with self.subTest(channel=channel, spec=spec):
                    await self.check_direct_total_timeout(channel, spec, content=True, before_next_pull=True)

    async def check_deadline_trace(self, channel, diagnostics):
        self.channel = "api_key" if channel == "express" else "web_proxy"
        self.settings.update(request_timeout_seconds=.23, retry_max=0, request_diagnostics=diagnostics)
        self.calls.clear()
        initial_stats = stats.get_json_stats()
        source = SlowPhysicalStream(channel)
        self.physical = [source]
        peer = Peer(PATH, payload=REQUEST, headers=DIRECT)
        terminal = asyncio.Event()
        traces = RequestRegistry()

        async def observe(message):
            if b"[DONE]" in message.get("body", b""):
                terminal.set()

        with patch.object(middleware, "request_registry", traces):
            sender = asyncio.create_task(peer.run(observe))
            try:
                await asyncio.wait_for(source.closing.wait(), 2)
                await asyncio.wait_for(terminal.wait(), 1)
                trace_id = dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()
                trace = traces.get(trace_id)
                now = trace.snapshot(detail=True)
                self.assertEqual((now["outcome"], now.get("error_code"), now["http_status"]), ("error", 504, 200))
                self.assertEqual(now["last_error"], "本轮请求超过总执行期限。")
                # Do not add any parse-dependent error events or re-enable
                # payload observation in bytes/frames-only mode.
                self.assertEqual(sum(e["kind"] == "error" for e in now["events"]), 2 if diagnostics else 0)
                self.assertEqual(now["content_chars"], len(PARTIAL) if diagnostics else 0)
                self.assertTrue(now["http_active"] and now["generation_active"])
                self.assertFalse(sender.done() or source.closed.is_set())
                self.assertFalse(peer.scope["state"]["client_connection"].final_body_sent)
                self.assertEqual((self.calls, source.closes, generation_limiter.active), ([channel], 1, 1))
            finally:
                source.release.set()
                await asyncio.wait_for(asyncio.shield(sender), 2)
        payloads = [m["body"] for m in peer.messages if b'"error":' in m.get("body", b"")]
        body = b"".join(m.get("body", b"") for m in peer.messages)
        self.assertIn(PARTIAL.encode(), body)
        self.assertEqual(len(payloads), 1)
        self.assertEqual(body.count(b"[DONE]"), 1)
        self.assertFalse(peer.messages[-1]["more_body"])
        after = trace.snapshot()
        self.assertEqual((after["outcome"], after.get("error_code"), after["connection"]), ("error", 504, "completed"))
        recent = traces.recent_metrics()
        self.assertEqual((recent["sample_count"], recent["error"], recent["success"]), (1, 1, 0))
        end_stats = stats.get_json_stats()
        self.assertEqual((end_stats["error"], end_stats["success"], end_stats["retries"]),
                         (initial_stats["error"] + 1, initial_stats["success"], initial_stats["retries"]))
        self.assertTrue(source.closed.is_set())
        self.assertEqual((self.calls, source.closes, generation_limiter.active), ([channel], 1, 0))
        return payloads[0]

    async def test_direct_trace_does_not_depend_on_payload_inspection_for_total_timeout(self):
        for channel in ("express", "cookie"):
            with self.subTest(channel=channel):
                on = await self.check_deadline_trace(channel, diagnostics=True)
                off = await self.check_deadline_trace(channel, diagnostics=False)
                self.assertEqual(on, off)

    async def test_peer_cancellation_before_deadline_is_not_reported_as_timeout(self):
        self.settings.update(request_timeout_seconds=.23, retry_max=0, request_diagnostics=False)
        for channel in ("express", "cookie"):
            with self.subTest(channel=channel):
                self.channel = "api_key" if channel == "express" else "web_proxy"
                self.calls.clear()
                source = SlowPhysicalStream(channel)
                self.physical = [source]
                peer = Peer(PATH, payload=REQUEST, headers=DIRECT)
                previous_errors = stats.get_json_stats()["error"]
                sender = asyncio.create_task(peer.run())
                try:
                    await asyncio.wait_for(source.waiting_for_tail.wait(), 1)
                    await peer.drop()
                    await asyncio.wait_for(source.closing.wait(), 1)
                    # The budget passes during close, but peer cancellation
                    # had already won and no 504 can be yielded.
                    await asyncio.sleep(.25)
                    trace_id = dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()
                    trace = request_registry.get(trace_id)
                    now = trace.snapshot()
                    self.assertIsNone(now.get("error_code"))
                    self.assertTrue(now["generation_active"])
                    self.assertFalse(sender.done() or source.closed.is_set())
                finally:
                    source.release.set()
                    await asyncio.wait_for(asyncio.shield(sender), 2)
                after = trace.snapshot()
                self.assertEqual((after["outcome"], after.get("error_code")), ("cancelled", None))
                self.assertNotIn(b'"code": 504', b"".join(m.get("body", b"") for m in (*peer.messages, *peer.discarded)))
                self.assertEqual(stats.get_json_stats()["error"], previous_errors)
                self.assertEqual((self.calls, source.closes, generation_limiter.active), ([channel], 1, 0))

    async def test_failed_deadline_delivery_joins_same_physical_close(self):
        for channel in ("express", "cookie"):
            for spec, failure in (("2.3", "server"), ("2.4", "server"), ("2.3", "peer_then_server"),
                                  ("2.4", "peer_then_server"), ("2.4", "send_error")):
                with self.subTest(channel=channel, spec=spec, failure=failure):
                    await self.check_direct_total_timeout(channel, spec, content=True, failure=failure)

    async def test_earlier_first_reply_timeout_cannot_retry_after_total_timeout(self):
        for channel in ("express", "cookie"):
            for spec in ("2.3", "2.4"):
                with self.subTest(channel=channel, spec=spec):
                    await self.check_direct_total_timeout(channel, spec, content=False, first_reply_seconds=.055)

    async def test_provider_failure_before_deadline_can_still_fall_back(self):
        self.settings.update(request_timeout_seconds=3, retry_max=0, cross_channel_fallback=True)
        original = self.upstream

        def fail_first(channel, request):
            if not self.calls:
                self.calls.append(channel)
                return httpx.Response(503, json={"error": {"code": 503, "message": "offline service unavailable"}})
            return original(channel, request)

        with patch.object(self, "upstream", side_effect=fail_first):
            for primary, standby in (("express", "cookie"), ("cookie", "express")):
                with self.subTest(primary=primary):
                    self.channel = "api_key" if primary == "express" else "web_proxy"
                    self.calls.clear()
                    peer = Peer(PATH, payload=REQUEST, headers=DIRECT)
                    await asyncio.wait_for(peer.run(), 2)
                    body = b"".join(message.get("body", b"") for message in peer.messages)
                    self.assertIn(COMPLETE.encode(), body)
                    self.assertEqual(body.count(b"[DONE]"), 1)
                    self.assertNotIn(b'"error":', body)
                    self.assertFalse(peer.messages[-1]["more_body"])
                    self.assertEqual((self.calls, generation_limiter.active), ([primary, standby], 0))

    async def test_blocked_downstream_heartbeat_keeps_the_same_sender(self):
        self.settings["request_timeout_seconds"] = .25
        source = SlowPhysicalStream("express")
        self.physical = [source]
        peer = Peer(PATH, payload=REQUEST, headers=DIRECT)
        writing, release_send, terminal = (asyncio.Event() for _ in range(3))

        async def hold_send(message):
            body = message.get("body", b"")
            if body == streaming.HEARTBEAT_FRAME.encode() and source.reads == 2 and not writing.is_set():
                writing.set()
                await release_send.wait()
            elif b"[DONE]" in body:
                terminal.set()

        with patch.object(streaming, "HEARTBEAT_INTERVAL", .02):
            sender = asyncio.create_task(peer.run(hold_send))
            try:
                await asyncio.wait_for(writing.wait(), 1)
                await asyncio.sleep(.27)  # The clock expires while ASGI send, not an iterator pull, is in progress.
                self.assertFalse(sender.done() or terminal.is_set() or source.closing.is_set())
                release_send.set()
                await asyncio.wait_for(source.closing.wait(), 1)
                await asyncio.wait_for(terminal.wait(), 1)
                self.assertFalse(peer.scope["state"]["client_connection"].final_body_sent)
            finally:
                release_send.set()
                source.release.set()
                await asyncio.wait_for(asyncio.shield(sender), 2)
        raw = b"".join(message.get("body", b"") for message in peer.messages)
        self.assertEqual((raw.count(b'"code": 504'), raw.count(b"[DONE]")), (1, 1))
        self.assertFalse(peer.messages[-1]["more_body"])
        self.assertEqual((self.calls, source.closes, generation_limiter.active), (["express"], 1, 0))

    async def check_peer_countdown(self, channel, store, *, detached):
        self.channel = "api_key" if channel == "express" else "web_proxy"
        self.calls.clear()
        source = SlowPhysicalStream(channel, content=False)
        self.physical = [source]
        headers = [(b"x-resumable", b"true"), (b"idempotency-key", channel.encode())] if detached else DIRECT
        peer = Peer(PATH, payload=REQUEST, headers=headers)
        started = asyncio.Event()

        async def note_start(message):
            if message["type"] == "http.response.start":
                started.set()

        def trace_for(reader):
            identifier = dict(reader.messages[0]["headers"])[b"x-trace-id"].decode()
            return request_registry.get(identifier)

        sender = asyncio.create_task(peer.run(note_start))
        follower_task = None
        try:
            await asyncio.wait_for(started.wait(), 2)
            await asyncio.wait_for(source.waiting_for_tail.wait(), 2)
            trace = trace_for(peer)
            before = trace.snapshot()
            self.assertEqual((before["detached"], before["first_reply_timeout_seconds"]), (detached, 5))
            self.assertGreater(before["first_reply_deadline"], time.time())
            self.assertNotIn("first_reply", before["timings"])

            await peer.drop()
            if detached:
                await asyncio.wait_for(asyncio.shield(sender), 2)
                self.assertFalse(source.closing.is_set())
            else:
                await asyncio.wait_for(source.closing.wait(), 2)
                self.assertFalse(sender.done())
            waiting = trace.snapshot(detail=True)
            self.assertEqual((waiting["connection"], waiting["generation_active"]), ("disconnected", True))
            self.assertEqual(waiting["first_reply_deadline"], before["first_reply_deadline"] if detached else None)
            self.assertEqual(waiting["first_reply_timeout_seconds"], 5)
            self.assertNotIn("first_reply", waiting["timings"])
            self.assertNotIn("first_reply_timeout", [event["kind"] for event in waiting["events"]])
            self.assertEqual((self.calls, source.reads, source.closes, generation_limiter.active),
                             ([channel], 2, 0 if detached else 1, 1))
            self.assertFalse(source.closed.is_set())

            if detached:
                buf = await store.get_exact(peer.receipt)
                self.assertFalse(buf.done)
                self.assertFalse(buf.fully_delivered)
                follower = Peer(PATH, payload=REQUEST, headers=[(b"x-resume-id", peer.receipt.encode())])
                started.clear()
                follower_task = asyncio.create_task(follower.run(note_start))
                await asyncio.wait_for(started.wait(), 2)
                source.finish.set()
                source.release.set()
                await asyncio.wait_for(asyncio.shield(follower_task), 2)
                self.assertEqual((buf.status, buf.fully_delivered), ("done", True))
                self.assertEqual(follower.receipt, peer.receipt)
                full = b"".join(message.get("body", b"") for message in follower.messages)
                self.assertIn(COMPLETE.encode(), full)
                self.assertEqual(full.count(b"[DONE]"), 1)
                reader = trace_for(follower).snapshot()
                self.assertEqual((reader["parent_id"], reader["attempts"], reader["outcome"]),
                                 (trace.id, 0, "succeeded"))
            else:
                source.release.set()
                await asyncio.wait_for(asyncio.shield(sender), 2)

            after = trace.snapshot(detail=True)
            self.assertEqual((after["connection"], after["outcome"], after["generation_active"]),
                             ("disconnected", "succeeded" if detached else "cancelled", False))
            self.assertIsNone(after["first_reply_deadline"])
            self.assertEqual("first_reply" in after["timings"], detached)
            self.assertNotIn("first_sent_reply", after["timings"])
            self.assertEqual((after["attempts"], after["retries"], after["sent_content_chars"]), (1, 0, 0))
            self.assertEqual([event["kind"] for event in after["events"]].count("connection_end"), 1)
            self.assertNotIn(b"[DONE]", b"".join(message.get("body", b"") for message in peer.messages))
            self.assertTrue(source.closed.is_set())
            self.assertEqual((self.calls, source.closes, generation_limiter.active), ([channel], 1, 0))
        finally:
            source.finish.set()
            source.release.set()
            peers = (sender,) if follower_task is None else (sender, follower_task)
            for task in peers:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*peers, return_exceptions=True)

    async def test_peer_drop_stops_only_the_direct_first_reply_countdown(self):
        self.settings.update(resumable_enabled=True, request_timeout_seconds=10, first_reply_timeout_seconds=5)
        store = ResumableStore()
        self.addAsyncCleanup(store.aclose)
        self.enterContext(patch.object(chat_api, "resumable_store", store))
        for channel in ("express", "cookie"):
            for detached in (False, True):
                with self.subTest(channel=channel, detached=detached):
                    await self.check_peer_countdown(channel, store, detached=detached)

    async def test_detached_total_timeout_clears_first_reply_countdown_while_closing(self):
        self.settings.update(resumable_enabled=True, request_timeout_seconds=.35, first_reply_timeout_seconds=5)
        store = ResumableStore()
        self.addAsyncCleanup(store.aclose)
        self.enterContext(patch.object(chat_api, "resumable_store", store))
        for channel in ("express", "cookie"):
            with self.subTest(channel=channel):
                self.channel = "api_key" if channel == "express" else "web_proxy"
                self.calls.clear()
                source = SlowPhysicalStream(channel, content=False)
                self.physical = [source]
                headers = [(b"x-resumable", b"true"), (b"idempotency-key", channel.encode())]
                peer = Peer(PATH, payload=REQUEST, headers=headers)
                sender = asyncio.create_task(peer.run())
                try:
                    await asyncio.wait_for(source.closing.wait(), 2)
                    await asyncio.wait_for(asyncio.shield(sender), 2)
                    buf = await store.get_exact(peer.receipt)
                    self.assertEqual((buf.status, buf.status_code, buf.fully_delivered), ("error", 504, True))
                    body = b"".join(message.get("body", b"") for message in peer.messages)
                    self.assertEqual((body.count(b'"code": 504'), body.count(b"[DONE]")), (1, 1))
                    self.assertFalse(peer.messages[-1]["more_body"])
                    trace_id = dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()
                    trace = request_registry.get(trace_id).snapshot(detail=True)
                    self.assertEqual((trace["outcome"], trace["error_code"], trace["connection"]),
                                     ("error", 504, "completed"))
                    self.assertTrue(trace["generation_active"])
                    self.assertEqual(trace["first_reply_timeout_seconds"], 5)
                    self.assertNotIn("first_reply", trace["timings"])
                    self.assertNotIn("first_reply_timeout", {event["kind"] for event in trace["events"]})
                    self.assertIsNone(trace["first_reply_deadline"])
                    self.assertEqual((self.calls, source.reads, source.closes, generation_limiter.active),
                                     ([channel], 2, 1, 1))
                    self.assertFalse(source.closed.is_set())
                finally:
                    source.release.set()
                    await asyncio.wait_for(store.aclose(), 2)
                    await asyncio.gather(sender, return_exceptions=True)
                self.assertTrue(source.closed.is_set())
                self.assertEqual((source.closes, generation_limiter.active), (1, 0))

    async def test_disconnect_closes_no_other_stream_on_the_same_sdk_client(self):
        self.settings["upstream_max_concurrency"] = 2
        left, right = self.physical = [SlowPhysicalStream("express"), SlowPhysicalStream("express")]
        hold, keep = [Peer(PATH, payload=REQUEST, headers=DIRECT) for _ in range(2)]
        left_visible, right_visible = asyncio.Event(), asyncio.Event()

        def observe(visible):
            async def on_send(message):
                if PARTIAL.encode() in message.get("body", b""):
                    visible.set()
            return on_send

        first = asyncio.create_task(hold.run(observe(left_visible)))
        second = None
        try:
            await asyncio.wait_for(left_visible.wait(), 2)
            second = asyncio.create_task(keep.run(observe(right_visible)))
            await asyncio.wait_for(right_visible.wait(), 2)
            self.assertEqual(generation_limiter.active, 2)
            await hold.drop()
            await asyncio.wait_for(left.closing.wait(), 2)
            self.assertEqual(generation_limiter.active, 2)
            self.assertFalse(right.closing.is_set())

            right.release.set()
            right.finish.set()
            await asyncio.wait_for(asyncio.shield(second), 2)
            self.assertEqual(self.calls, ["express", "express"])
            self.assertEqual((right.closes, generation_limiter.active), (1, 1))
            self.assertFalse(first.done())
            self.assertFalse(left.closed.is_set())
            self.assertIn(b"[DONE]", b"".join(message.get("body", b"") for message in keep.messages))

            left.release.set()
            await asyncio.wait_for(asyncio.shield(first), 2)
            self.assertEqual((left.closes, generation_limiter.active), (1, 0))
        finally:
            for source in (left, right):
                source.release.set()
            tasks = [task for task in (first, second) if task is not None]
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


class ReadScopeTests(unittest.IsolatedAsyncioTestCase):
    async def test_child_first_scheduled_after_cutoff_never_pulls_upstream(self):
        async def source():
            self.fail("a read started after its cutoff")
            yield  # pragma: no cover

        # The waiting task has time to queue the child, but then advances
        # past the deadline before the child is actually scheduled.
        ticks = iter((0.0, 0.0, 2.0, 2.0))
        deadline = streaming.StreamReadDeadline(1.0)
        events = streaming.with_heartbeats(source(), read_deadline=deadline)
        with patch.object(streaming, "time", SimpleNamespace(monotonic=lambda: next(ticks))):
            try:
                self.assertIs(await anext(events), deadline)
                await deadline.stop_pending()
            finally:
                await deadline.close_paused(events)

    async def test_translated_peer_cancellation_keeps_its_anyio_scope(self):
        for outcome in ("eof", "error", "data"):
            with self.subTest(outcome=outcome):
                waiting, scopes = asyncio.Event(), []

                async def adapter():
                    waiting.set()
                    try:
                        await asyncio.Event().wait()
                    except asyncio.CancelledError:
                        if outcome == "eof":
                            return
                        if outcome == "error":
                            raise httpx.ReadError("transport translated cancellation") from None
                        yield b"abandoned result"

                async def consume():
                    iterator = adapter()
                    try:
                        with anyio.CancelScope() as scope:
                            scopes.append(scope)
                            self.fail(await anext(reads_before_deadline(iterator, time.monotonic() + 5), "EOF"))
                        self.assertTrue(scope.cancelled_caught)
                    finally:
                        await iterator.aclose()

                task = asyncio.create_task(consume())
                try:
                    await asyncio.wait_for(waiting.wait(), 1)
                    scopes[0].cancel()
                    await asyncio.wait_for(asyncio.shield(task), 1)
                finally:
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
