"""A locally generated native setup timeout is known only after its ASGI send."""
import asyncio
import json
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


REPLY = encoded(HEAD, studio=False) + encoded(TAIL, studio=False)
MESSAGE = "本轮请求超过总执行期限。"
BODY = json.dumps({"error": {"code": 504, "message": MESSAGE, "status": "DEADLINE_EXCEEDED"}},
                  ensure_ascii=False, separators=(",", ":")).encode()
RAW_ERROR = b": upstream-status 504\ndata: " + BODY + b"\n\n"
SDK_ERROR = b"data: " + BODY + b"\n\n: upstream-status 504\n\n"


class SetupBody(httpx.AsyncByteStream):
    def __init__(self, content=None, *, slow_close=False):
        self.content = content
        self.reading, self.body, self.closing, self.release, self.closed = (asyncio.Event() for _ in range(5))
        self.close_count = 0
        if not slow_close:
            self.release.set()

    async def __aiter__(self):
        self.reading.set()
        await self.body.wait()
        if self.content is not None:
            yield self.content

    async def aclose(self):
        self.close_count += 1
        self.closing.set()
        await self.release.wait()
        self.closed.set()


async def observed(event):
    await asyncio.wait_for(event.wait(), 2)


def visible_wire(peer):
    return b"".join(message.get("body", b"") for message in peer.messages)


def trace_for(start):
    identifier = dict(start["headers"])[b"x-trace-id"].decode()
    return request_registry.get(identifier).snapshot(detail=True)


def result(trace):
    return (trace["http_status"], trace["outcome"], trace.get("error_code"), trace["connection"],
            trace["attempts"], trace["retries"], sum(e["kind"] == "error" for e in trace["events"]))


class NativeSetupDeadlineReceiptTests(NativeSDKHarness):
    async def check_slow(self, spec, diagnostics, end):
        self.settings.update(request_diagnostics=diagnostics, first_reply_timeout_seconds=2)
        upstream = SetupBody(slow_close=True)
        peer = Peer(PATH, query=b"alt=sse", payload={"contents": PROMPT}, spec=spec)
        response_started, blocked, staged, release_heartbeat = (asyncio.Event() for _ in range(4))
        block_heartbeat = end in ("staged_drop", "staged_complete")
        format_sse = streaming._sse_json_error
        terminal_offers = heartbeats = 0

        def observe_formatting(body):
            if body == BODY:
                staged.set()
            return format_sse(body)

        async def send(message):
            nonlocal heartbeats, terminal_offers
            if message["type"] == "http.response.start":
                response_started.set()
            if message.get("body") == PADDING:
                heartbeats += 1
                if block_heartbeat and heartbeats == 2:
                    blocked.set()
                    await release_heartbeat.wait()
            if message.get("body") == RAW_ERROR:
                terminal_offers += 1
                self.assertNotIn("error_code", trace_for(peer.messages[0]))
                if end == "failed_send":
                    raise OSError("ordinary offline send lost the peer")
                if end == "discarded_send":
                    # A transport may return normally after already observing loss.
                    with anyio.CancelScope(shield=True):
                        await peer.drop()

        base = generation_limiter.active
        with (patch.object(gemini_native, "request_timeout_seconds", return_value=.55),
              patch.object(streaming, "HEARTBEAT_INTERVAL", .065 if block_heartbeat else 10),
              patch.object(streaming, "_sse_json_error", side_effect=observe_formatting),
              patch.object(native_passthrough.stats, "add_error", wraps=native_passthrough.stats.add_error) as count):
            async with self.provider(lambda *_: httpx.Response(200, headers=mime(False), stream=upstream),
                                     retries=(1, 0, 0)) as requests:
                task = asyncio.create_task(peer.run(send))
                try:
                    await observed(response_started)
                    await observed(upstream.reading)
                    if end == "early_drop":
                        await peer.drop()
                    if block_heartbeat:
                        await observed(blocked)
                    await observed(upstream.closing)
                    self.assertEqual(generation_limiter.active, base + 1)
                    self.assertTrue(trace_for(peer.messages[0])["generation_active"])
                    self.assertNotIn("error_code", trace_for(peer.messages[0]))
                    self.assertFalse(staged.is_set())
                    self.assertFalse(task.done())
                    upstream.release.set()
                    if block_heartbeat:
                        await observed(staged)
                        self.assertTrue(upstream.closed.is_set())
                        self.assertEqual(generation_limiter.active, base)
                        trace = trace_for(peer.messages[0])
                        self.assertEqual((trace["http_active"], trace["generation_active"]), (True, False))
                        self.assertEqual(terminal_offers, 0)
                        self.assertNotIn("error_code", trace)
                        if end == "staged_drop":
                            await peer.drop()
                        else:
                            release_heartbeat.set()
                    if end == "failed_send":
                        with self.assertRaises(ClientDisconnect):
                            await asyncio.wait_for(task, 2)
                    else:
                        await asyncio.wait_for(task, 2)
                finally:
                    release_heartbeat.set()
                    upstream.body.set()
                    upstream.release.set()
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            self.assertEqual((len(requests), upstream.close_count, generation_limiter.active, count.call_count),
                             (1, 1, base, 0 if end == "early_drop" else 1))
        completed = end in ("complete", "staged_complete")
        self.assertEqual(visible_wire(peer), PADDING * (2 if end == "staged_complete" else 1)
                         + (RAW_ERROR if completed else b""))
        self.assertEqual(terminal_offers, int(completed or end in ("failed_send", "discarded_send")))
        if end == "discarded_send":
            self.assertEqual([message["body"] for message in peer.discarded], [RAW_ERROR])
        trace = trace_for(peer.messages[0])
        self.assertFalse(trace["active"])
        self.assertIsNone(trace["first_reply_deadline"])
        self.assertEqual(result(trace), (200, "error" if completed else "cancelled", 504 if completed else None,
                                        "completed" if completed else "disconnected", 1, 0,
                                        int(completed and diagnostics)))
        if completed:
            self.assertEqual(trace["last_error"], MESSAGE)

    async def test_only_successful_slow_terminal_send_records_known_local_deadline(self):
        for spec in ("2.3", "2.4"):
            for diagnostics in (False, True):
                ends = ("complete", "early_drop", "staged_drop", "staged_complete", "discarded_send")
                if spec == "2.4":
                    ends += ("failed_send",)
                for end in ends:
                    with self.subTest(spec=spec, diagnostics=diagnostics, end=end):
                        await self.check_slow(spec, diagnostics, end)

    async def test_pinned_sdk_keeps_error_before_advisory_and_known_status(self):
        for diagnostics in (False, True):
            with self.subTest(diagnostics=diagnostics):
                self.settings.update(request_diagnostics=diagnostics, first_reply_timeout_seconds=2)
                upstream = SetupBody()
                sent, starts = [], []
                with patch.object(gemini_native, "request_timeout_seconds", return_value=.55):
                    async with self.provider(lambda *_: httpx.Response(200, headers=mime(False), stream=upstream),
                                             retries=(1, 0, 0)) as requests:
                        with self.assertRaises(errors.ServerError) as raised:
                            await self.receive(self.api(sent.append, on_start=starts.append))
                self.assertEqual((raised.exception.code, raised.exception.message, sent, len(requests),
                                  upstream.close_count), (504, MESSAGE, [PADDING, SDK_ERROR], 1, 1))
                self.assertEqual(result(trace_for(starts[0])), (200, "error", 504, "completed", 1, 0, int(diagnostics)))

    async def test_local_deadline_inside_fast_window_remains_an_http_error(self):
        self.settings["request_diagnostics"] = False
        upstream = SetupBody()
        with patch.object(gemini_native, "request_timeout_seconds", return_value=.12):
            async with self.provider(lambda *_: httpx.Response(200, headers=mime(False), stream=upstream),
                                     retries=(1, 0, 0)) as requests:
                raw = await self.client.post(PATH + "?alt=sse", json={"contents": PROMPT})
        trace = request_registry.get(raw.headers["x-trace-id"]).snapshot(detail=True)
        self.assertEqual((raw.status_code, raw.content, len(requests), upstream.close_count, result(trace)),
                         (504, BODY, 1, 1, (504, "error", 504, "completed", 1, 0, 1)))

    async def test_real_http_status_and_slow_retry_keep_their_own_receipts(self):
        self.settings.update(request_diagnostics=False, first_reply_timeout_seconds=2)
        for status, slow in ((429, False), (429, True), (504, False), (504, True), (503, True)):
            with self.subTest(status=status, slow=slow):
                # A true upstream 504 can even use identical details: it is not our synthetic deadline.
                body = BODY if status == 504 else json.dumps({"error": {
                    "code": status, "message": "ordinary provider response", "status": "UNAVAILABLE"}},
                    separators=(",", ":")).encode()
                upstream = SetupBody(body)
                if not slow:
                    upstream.body.set()
                headers = {"content-type": "application/json"}
                if status != 503:
                    headers["retry-after"] = "17"
                peer = Peer(PATH, query=b"alt=sse", payload={"contents": PROMPT})

                async def start(message):
                    if message["type"] == "http.response.start":
                        upstream.body.set()

                def provider(_request, attempt):
                    if attempt == 1:
                        return httpx.Response(status, headers=headers, stream=upstream)
                    return httpx.Response(200, headers=mime(False), content=REPLY)

                with patch.object(gemini_native, "request_timeout_seconds", return_value=2.1):
                    async with self.provider(provider, retries=(1, 0, 0)) as requests:
                        await asyncio.wait_for(peer.run(start), 2)
                first = peer.messages[0]
                self.assertEqual(upstream.close_count, 1)
                if status == 503:
                    self.assertEqual((visible_wire(peer), len(requests), result(trace_for(first))),
                                     (PADDING * 2 + REPLY, 2, (200, "succeeded", None, "completed", 2, 1, 0)))
                elif slow:
                    expected = PADDING + f": upstream-status {status}\n: retry-after 17\ndata: ".encode() + body + b"\n\n"
                    self.assertEqual((visible_wire(peer), len(requests), result(trace_for(first))),
                                     (expected, 1, (200, "error", status, "completed", 1, 0, 1)))
                    self.assertNotIn(b"retry-after", dict(first["headers"]))
                else:
                    self.assertEqual((visible_wire(peer), len(requests), result(trace_for(first))),
                                     (body, 1, (status, "error", status, "completed", 1, 0, 2)))
                    self.assertEqual(dict(first["headers"])[b"retry-after"], b"17")
