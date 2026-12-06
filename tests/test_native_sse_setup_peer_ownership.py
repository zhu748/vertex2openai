"""Direct native SSE still belongs to its peer before the actual ASGI handoff."""
import asyncio
from contextlib import nullcontext
from unittest.mock import patch

import httpx

from admission import ManagedStreamingResponse, generation_limiter
from request_tracking import current_trace
from routes import gemini_native
import resumable
import streaming
from test_native_sdk_sse_keepalive import HEAD, PADDING, PATH, PROMPT, TAIL, NativeSDKHarness, encoded, mime
from asgi_peer import Peer, joined_body
from upstreams import native_passthrough


WATERMARK = HEAD["candidates"][0]["content"]["parts"][0]["text"]
GOOD = (encoded(HEAD, studio=False), encoded(TAIL, studio=False))
UNAVAILABLE = b'{"error":{"code":503,"message":"ordinary offline gateway failure"}}'
RECORD = {"key": "offline-fixture", "project_id": "",
          "proxies": ["http://proxy-one.invalid:8080", "http://proxy-two.invalid:8080"]}


class PhysicalBody(httpx.AsyncByteStream):
    def __init__(self, data, *, gated=False):
        self.data = data
        self.closing, self.release, self.closed = (asyncio.Event() for _ in range(3))
        self.close_count = 0
        if not gated:
            self.release.set()

    async def __aiter__(self):
        for chunk in self.data:
            yield chunk

    async def aclose(self):
        self.close_count += 1
        self.closing.set()
        await self.release.wait()
        self.closed.set()


async def observed(event):
    # 事件通常在毫秒内到达；这里只是上限。共享 runner 上关闭可能排队数秒，
    # 固定 2s 会在负载下把「慢」误判成「没关」，断言本身是所有权而非时延。
    await asyncio.wait_for(event.wait(), 6)


def body(peer):
    return joined_body(peer.messages)


def bound(peer):
    return peer.scope["state"]["client_connection"]


class NativeSSESetupPeerOwnershipTests(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.settings.update(request_diagnostics=False, first_reply_timeout_seconds=2, resumable_enabled=False)
        self.enterContext(patch.object(self.key_manager, "get_express_record", return_value=RECORD))

    async def check_proxy_exit(self, spec, phase, *, drop, query=b"alt=sse"):
        first = PhysicalBody((UNAVAILABLE,), gated=True)
        next_exit = PhysicalBody(GOOD)
        peer = Peer(PATH, query=query, payload={"contents": PROMPT}, spec=spec)
        pre_asgi, allow_entry, started, heartbeat = (asyncio.Event() for _ in range(4))
        original = ManagedStreamingResponse.__call__
        attempts, cancellations, listeners_at_gate = [], [], []
        setup = trace = None

        async def pause_before_sender(response, scope, receive, send):
            # Only pause the handoff; the real ASGI sender and listener run unchanged.
            pre_asgi.set()
            await allow_entry.wait()
            await original(response, scope, receive, send)

        def provider(_request, attempt):
            nonlocal setup, trace
            attempts.append((attempt, bound(peer).disconnected, first.closed.is_set()))
            if attempt == 1:
                setup, trace = asyncio.current_task(), current_trace.get()
                return httpx.Response(503, headers={"content-type": "application/json"}, stream=first)
            return httpx.Response(200, headers=mime(False), stream=next_exit)

        async def send(message):
            if message["type"] == "http.response.start":
                started.set()
            if message.get("body") == PADDING:
                heartbeat.set()

        base = generation_limiter.active
        gate = patch.object(ManagedStreamingResponse, "__call__", pause_before_sender) if phase == "handoff" else nullcontext()
        with gate:
            async with self.provider(provider, retries=(0, 0, 0)) as requests:
                task = asyncio.create_task(peer.run(send))
                try:
                    await observed(first.closing)
                    if phase == "handoff":
                        await observed(pre_asgi)
                    if phase == "committed":
                        await observed(heartbeat)
                    else:
                        self.assertFalse(started.is_set())
                    listeners_at_gate.append(len(bound(peer).listeners))
                    self.assertEqual((generation_limiter.active, len(requests)), (base + 1, 1))
                    if drop:
                        await peer.drop()
                        await observed(bound(peer).event)
                        cancellations.append(setup.cancelling())
                        if phase == "committed":
                            # Its existing sender still owns late peer cancellation.
                            await asyncio.sleep(0)
                    allow_entry.set()
                    self.assertFalse(task.done())
                    self.assertEqual(generation_limiter.active, base + 1)
                    first.release.set()
                    await asyncio.wait_for(task, 2)
                finally:
                    first.release.set()
                    allow_entry.set()
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            self.assertEqual((len(requests), first.close_count, next_exit.close_count, generation_limiter.active),
                             (1, 1, 0, base) if drop else (2, 1, 1, base))
        self.assertEqual(bound(peer).listeners, [])
        info = trace.snapshot()
        self.assertEqual((info["attempts"], info["retries"], info["outcome"], info["connection"]),
                         (1, 0, "cancelled", "disconnected") if drop else (2, 1, "succeeded", "completed"))
        if drop:
            self.assertEqual(body(peer), PADDING if phase == "committed" else b"")
            self.assertNotIn("error_code", info)
            if phase != "committed":
                self.assertEqual(cancellations, [1])  # exactly one direct peer signal before handoff
                self.assertEqual(peer.messages, [])
        else:
            self.assertEqual(attempts, [(1, False, False), (2, False, True)])
            self.assertEqual(body(peer), PADDING * (1 if phase == "fast" else 2) + b"".join(GOOD))
        self.assertEqual(listeners_at_gate, [1])

    async def test_peer_loss_before_actual_sender_cancels_the_only_setup_without_retry(self):
        for spec in ("2.3", "2.4"):
            for phase in ("fast", "handoff", "committed"):
                for drop in (False, True):
                    with self.subTest(spec=spec, phase=phase, drop=drop):
                        await self.check_proxy_exit(spec, phase, drop=drop)

    async def test_repeated_alt_keeps_only_the_selected_express_sse_setup_owner(self):
        for query in (b"alt=sse&alt=json", b"alt=sse&alt="):
            for spec in ("2.3", "2.4"):
                with self.subTest(query=query, spec=spec), patch.dict(self.settings):
                    await self.check_proxy_exit(spec, "handoff", drop=True, query=query)
                    await self.check_timer(spec, "first", drop=True, query=query)

    async def check_timer(self, spec, cause, drop, *, query=b"alt=sse"):
        self.settings["first_reply_timeout_seconds"] = .065 if cause == "first" else 2
        total = .065 if cause == "total" else 2
        first, second = PhysicalBody((UNAVAILABLE,), gated=True), PhysicalBody(GOOD)
        peer = Peer(PATH, query=query, payload={"contents": PROMPT}, spec=spec)
        setup = trace = None

        def provider(_request, attempt):
            nonlocal setup, trace
            if attempt == 1:
                setup, trace = asyncio.current_task(), current_trace.get()
                return httpx.Response(503, headers={"content-type": "application/json"}, stream=first)
            return httpx.Response(200, headers=mime(False), stream=second)

        base = generation_limiter.active
        with patch.object(gemini_native, "request_timeout_seconds", return_value=total):
            async with self.provider(provider, retries=(1, 0, 0)) as requests:
                task = asyncio.create_task(peer.run())
                try:
                    await observed(first.closing)
                    if cause == "server":
                        task.cancel("independent server stop")
                    # 只等「总预算把任务标成取消」，不是等某个固定时延；
                    # 共享 runner 上计时器回调可能被排到几百毫秒之后。
                    async with asyncio.timeout(1):
                        while not setup.cancelling():
                            await asyncio.sleep(.001)
                    self.assertFalse(peer.messages)
                    self.assertEqual((setup.cancelling(), generation_limiter.active), (1, base + 1))
                    if drop:
                        await peer.drop()
                        await observed(bound(peer).event)
                        self.assertEqual(setup.cancelling(), 2)
                    if cause == "server":
                        self.assertFalse(bound(peer).listeners)
                    self.assertFalse(task.done())
                    self.assertEqual((len(requests), first.close_count, generation_limiter.active), (1, 1, base + 1))
                    first.release.set()
                    if cause == "server":
                        with self.assertRaisesRegex(asyncio.CancelledError, "independent server stop"):
                            await asyncio.wait_for(task, 2)
                    else:
                        await asyncio.wait_for(task, 2)
                finally:
                    first.release.set()
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            retry = cause == "first" and not drop
            self.assertEqual((len(requests), first.close_count, second.close_count, generation_limiter.active),
                             (2 if retry else 1, 1, int(retry), base))
        info = trace.snapshot(detail=True)
        if drop or cause == "server":
            self.assertEqual(peer.messages, [])
            self.assertEqual((info["outcome"], info["attempts"], info["retries"]), ("cancelled", 1, 0))
            self.assertNotIn("error_code", info)
            self.assertFalse(any(event["kind"] == "retry_wait" for event in info["events"]))
        elif cause == "total":
            self.assertEqual((peer.messages[0]["status"], info["outcome"], info["error_code"], info["retries"]),
                             (504, "error", 504, 0))
        else:
            self.assertEqual(body(peer), PADDING + b"".join(GOOD))
            self.assertEqual((info["outcome"], info["attempts"], info["retries"]), ("succeeded", 2, 1))
        self.assertEqual(bound(peer).listeners, [])

    async def test_peer_signal_is_independent_of_existing_timers_and_plain_server_cancel(self):
        for spec in ("2.3", "2.4"):
            for cause, drop in (("first", True), ("first", False), ("total", True), ("total", False), ("server", False)):
                with self.subTest(spec=spec, cause=cause, drop=drop):
                    await self.check_timer(spec, cause, drop)

    async def test_repeated_alt_keeps_cookie_bridge_last_value_contract(self):
        self.channel = "web_proxy"
        segments = (encoded(HEAD, studio=True), encoded(TAIL, studio=True))
        cases = ((b"alt=sse&alt=", 400, "application/json"),
                 (b"alt=sse&alt=json", 200, "application/json"),
                 (b"alt=json&alt=sse", 200, "text/event-stream"))
        for query, status, expected_type in cases:
            with self.subTest(query=query):
                peer = Peer(PATH, query=query, payload={"contents": PROMPT})
                source = PhysicalBody(segments)
                async with self.provider(lambda *_, src=source: httpx.Response(200, headers=mime(True), stream=src)) as calls:
                    await peer.run()
                head = peer.messages[0]
                self.assertEqual(head["status"], status)
                content_type = dict(head["headers"])[b"content-type"].split(b";", 1)[0].decode()
                self.assertEqual(content_type, expected_type)
                self.assertEqual((len(calls), source.close_count), (1, 1) if status == 200 else (0, 0))
                if status == 200:
                    self.assertIn(WATERMARK.encode(), peer.delivered_body)
                    self.assertIn(b"STOP", peer.delivered_body)

    async def test_raced_fast_completed_response_still_closes_once_without_starting_a_send(self):
        for spec in ("2.3", "2.4"):
            with self.subTest(spec=spec):
                ready, allow_transfer = asyncio.Event(), asyncio.Event()
                upstream = PhysicalBody(GOOD, gated=True)
                peer = Peer(PATH, query=b"alt=sse", payload={"contents": PROMPT}, spec=spec)
                real_wait = asyncio.wait

                async def pause_fast_wait(waiting, *, timeout=None, return_when=asyncio.ALL_COMPLETED):
                    result = await real_wait(waiting, timeout=timeout, return_when=return_when)
                    if timeout == .25 and result[0]:
                        ready.set()
                        await allow_transfer.wait()
                    return result

                base = generation_limiter.active
                with patch.object(streaming.asyncio, "wait", pause_fast_wait):
                    async with self.provider(lambda *_: httpx.Response(200, headers=mime(False), stream=upstream)) as calls:
                        task = asyncio.create_task(peer.run())
                        try:
                            await observed(ready)
                            self.assertEqual((generation_limiter.active, upstream.close_count), (base + 1, 0))
                            await peer.drop()
                            allow_transfer.set()
                            await observed(upstream.closing)
                            self.assertEqual(peer.messages, [])
                            self.assertFalse(task.done())
                            self.assertEqual(generation_limiter.active, base + 1)
                            upstream.release.set()
                            await asyncio.wait_for(task, 2)
                        finally:
                            allow_transfer.set()
                            upstream.release.set()
                            if not task.done():
                                task.cancel()
                            await asyncio.gather(task, return_exceptions=True)
                    self.assertEqual((len(calls), upstream.close_count, generation_limiter.active), (1, 1, base))

    async def test_array_keeps_peer_owner_and_detached_replay_keeps_background_owner(self):
        for spec in ("2.3", "2.4"):
            for retained in (False, True):
                with self.subTest(spec=spec, retained=retained):
                    self.settings["resumable_enabled"] = retained
                    store = resumable.ResumableStore()
                    self.addAsyncCleanup(store.aclose)
                    first, second = PhysicalBody((UNAVAILABLE,), gated=True), PhysicalBody(GOOD)
                    headers = [(b"x-resumable", b"true" if retained else b"false")]
                    peer = Peer(PATH, query=b"alt=sse" if retained else b"alt=json", payload={"contents": PROMPT},
                                headers=headers, spec=spec)
                    opening = asyncio.Event()

                    async def send(message):
                        if message["type"] == "http.response.start":
                            opening.set()

                    def provider(_request, attempt):
                        if attempt == 1:
                            return httpx.Response(503, headers={"content-type": "application/json"}, stream=first)
                        return httpx.Response(200, headers=mime(False), stream=second)

                    base = generation_limiter.active
                    with patch.object(native_passthrough, "resumable_store", store):
                        async with self.provider(provider, retries=(0, 0, 0)) as requests:
                            task = asyncio.create_task(peer.run(send))
                            try:
                                await observed(first.closing)
                                if retained:
                                    await observed(opening)
                                await peer.drop()
                                self.assertEqual(generation_limiter.active, base + 1)
                                first.release.set()
                                await asyncio.wait_for(task, 2)
                                if retained:
                                    replay = await self.client.post(PATH + "?alt=sse", content=peer.body, headers={
                                        "Content-Type": "application/json", "X-Resumable": "true", "X-Resume-Id": peer.receipt})
                                    self.assertEqual((replay.status_code, replay.headers["x-resume-id"]), (200, peer.receipt))
                                    self.assertIn(WATERMARK, replay.text)
                                    receipt = await store.get_exact(peer.receipt)
                                    self.assertEqual((receipt.status, receipt.next_seq, receipt.fully_delivered), ("done", 2, True))
                                else:
                                    self.assertEqual(peer.messages, [])
                            finally:
                                first.release.set()
                                if not task.done():
                                    task.cancel()
                                await asyncio.gather(task, return_exceptions=True)
                        self.assertEqual((len(requests), first.close_count, second.close_count, generation_limiter.active),
                                         (2, 1, 1, base) if retained else (1, 1, 0, base))
