"""Native cleanup honors both deadlines without reporting unstarted attempts."""
import asyncio
import json
import time
from unittest.mock import patch

import httpx

from admission import generation_limiter
from request_tracking import current_trace
from resumable import ResumableStore
from test_native_pin_retry_memory import MISSING, MODEL, RAW, REGION
from test_native_sdk_sse_keepalive import HEAD, TAIL, NativeSDKHarness, encoded, mime
from test_native_sse_setup_peer_ownership import GOOD, RECORD, UNAVAILABLE, PhysicalBody, body, bound, observed
from test_replay_http_delivery import Peer
from upstreams import native_passthrough


PATH = f"/v1beta/models/{MODEL}:streamGenerateContent"
USAGE_ONLY = encoded({"usageMetadata": {"promptTokenCount": 6, "totalTokenCount": 6}}, studio=False)


class NativeRetainedDeadlineRetryTests(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.channel = "api_key"
        self.settings.update(resumable_enabled=True, request_diagnostics=False,
                             first_reply_timeout_seconds=.15, request_timeout_seconds=.75)
        self.enterContext(patch.object(self.key_manager, "get_express_record",
                                       return_value={**RECORD, "project_id": "offline-project"}))

    @staticmethod
    def retained_peer(spec, receipt=None):
        headers = [(b"x-resumable", b"true")] if receipt is None else [(b"x-resume-id", receipt.encode())]
        peer = Peer(PATH, query=b"alt=sse", spec=spec, headers=headers)
        peer.body = RAW
        return peer

    async def check_overlap(self, spec, *, source, expires):
        self.settings["express_location"] = REGION if source == "after_pin" else ""
        peer = self.retained_peer(spec)
        prefix = int(source == "after_pin")
        pin = PhysicalBody((json.dumps(MISSING).encode(),))
        losing = PhysicalBody((USAGE_ONLY if source == "usage" else UNAVAILABLE,), gated=True)
        winning = PhysicalBody(GOOD)
        store = ResumableStore()
        initial = generation_limiter.active
        setup = trace = None
        opened, timeout = asyncio.Event(), asyncio.Event()

        async def sent(message):
            if message["type"] == "http.response.start":
                opened.set()
            if b'"code": 504' in message.get("body", b""):
                timeout.set()

        def provider(_request, attempt):
            nonlocal setup, trace
            if attempt == 1:
                setup, trace = asyncio.current_task(), current_trace.get()
            if prefix and attempt == 1:
                return httpx.Response(404, headers={"content-type": "application/json"}, stream=pin)
            if attempt == 1 + prefix:
                if source == "usage":
                    # A genuine metadata-only chunk keeps first reply pending;
                    # HTTPX then owns physical closure on implicit EOF.
                    return httpx.Response(200, headers=mime(False), stream=losing)
                # The first ordered egress candidate is physically closed by
                # the attempt under its shorter FirstReplyGuard timer.
                return httpx.Response(503, headers={"content-type": "application/json"}, stream=losing)
            self.assertTrue(losing.closed.is_set())
            return httpx.Response(200, headers=mime(False), stream=winning)

        with patch.object(native_passthrough, "resumable_store", store):
            async with self.provider(provider, retries=(1, 0, 0)) as calls:
                sender = asyncio.create_task(peer.run(sent))
                try:
                    await observed(losing.closing)
                    await observed(opened)
                    buf = await store.get_exact(peer.receipt)
                    self.assertIn(setup, store._all_pumps)
                    # Wait for the genuine nested cancellation rather than
                    # using a sleep as evidence that the first timer fired.
                    async with asyncio.timeout(2):
                        while not setup.cancelling():
                            await asyncio.sleep(.001)
                    self.assertFalse(buf.done or losing.closed.is_set())
                    if expires:
                        await observed(timeout)
                        await asyncio.wait_for(asyncio.shield(sender), 2)
                        self.assertEqual((buf.status, buf.status_code, buf.fully_delivered), ("error", 504, True))
                        self.assertEqual(setup.cancelling(), 1)  # no second cancel into the same close
                    self.assertEqual((len(calls), generation_limiter.active, losing.close_count),
                                     (1 + prefix, initial + 1, 1))
                    self.assertFalse(setup.done() or losing.closed.is_set())
                    losing.release.set()
                    await asyncio.wait_for(asyncio.shield(sender), 2)
                    await asyncio.wait_for(asyncio.gather(*tuple(store._all_pumps), return_exceptions=True), 2)
                    await asyncio.wait_for(asyncio.gather(*tuple(store._cleanup_tasks), return_exceptions=True), 2)

                    expected = 1 + prefix + int(not expires)
                    snapshot = trace.snapshot(detail=True)
                    self.assertEqual((len(calls), snapshot["attempts"], snapshot["retries"]),
                                     (expected, expected, int(not expires)))
                    self.assertEqual([f.path.startswith("/v1beta1/projects/") for f in (r.url for r in calls)],
                                     [True] * prefix + [False] * (expected - prefix))
                    self.assertEqual([r.content for r in calls], [RAW] * expected)
                    self.assertEqual((pin.close_count, losing.close_count, winning.close_count),
                                     (prefix, 1, int(not expires)))
                    self.assertTrue(losing.closed.is_set())
                    self.assertEqual(generation_limiter.active, initial)
                    if expires:
                        self.assertFalse(any(event["kind"] == "retry_wait" for event in snapshot["events"]))
                        self.assertEqual((buf.status_code, buf.next_seq, snapshot["error_code"]), (504, 1, 504))
                        follower = self.retained_peer(spec, receipt=buf.id)
                        await asyncio.wait_for(follower.run(), 2)
                        self.assertEqual((follower.receipt, body(follower), len(calls)), (buf.id, body(peer), expected))
                    else:
                        self.assertEqual((buf.status, buf.status_code, buf.next_seq), ("done", 200, 2))
                        self.assertNotIn(b'"code": 504', body(peer))
                finally:
                    losing.release.set()
                    if not sender.done():
                        sender.cancel()
                    await asyncio.gather(sender, return_exceptions=True)
                    await store.aclose()

    async def test_retained_total_deadline_prevents_nested_first_reply_retry_after_close(self):
        for spec in ("2.3", "2.4"):
            for source, expires in (("proxy", False), ("usage", False), ("proxy", True),
                                    ("usage", True), ("after_pin", True)):
                with self.subTest(spec=spec, source=source, expires=expires):
                    await self.check_overlap(spec, source=source, expires=expires)

    async def test_retired_disconnect_grace_prevents_retry_without_recancelling_close(self):
        self.settings.update(request_timeout_seconds=4, resumable_disconnect_grace_seconds=.55)
        for spec in ("2.3", "2.4"):
            for source in ("proxy", "usage"):
                for reader in ("expired", "reattached", "still_in_grace"):
                    with self.subTest(spec=spec, source=source, reader=reader):
                        await self.check_grace_overlap(spec, source=source, reader=reader)

    async def check_grace_overlap(self, spec, *, source, reader):
        peer = self.retained_peer(spec)
        store = ResumableStore()
        opened, joined = asyncio.Event(), asyncio.Event()
        losing = PhysicalBody((USAGE_ONLY if source == "usage" else UNAVAILABLE,), gated=True)
        winning = PhysicalBody(GOOD)
        baseline = generation_limiter.active
        producer = trace = None
        tasks = []

        async def sent(message):
            if message["type"] == "http.response.start":
                opened.set()

        async def followed(message):
            if message["type"] == "http.response.start":
                joined.set()

        def provider(_request, attempt):
            nonlocal producer, trace
            if attempt == 1:
                producer, trace = asyncio.current_task(), current_trace.get()
                if source == "usage":
                    return httpx.Response(200, headers=mime(False), stream=losing)
                return httpx.Response(503, headers={"content-type": "application/json"}, stream=losing)
            self.assertTrue(losing.closed.is_set())
            return httpx.Response(200, headers=mime(False), stream=winning)

        with patch.object(native_passthrough, "resumable_store", store):
            async with self.provider(provider, retries=(1, 0, 0)) as calls:
                sender = asyncio.create_task(peer.run(sent))
                tasks.append(sender)
                try:
                    await observed(losing.closing)
                    await observed(opened)
                    buf = await store.get_exact(peer.receipt)
                    self.assertIn(producer, store._all_pumps)
                    async with asyncio.timeout(2):
                        while not producer.cancelling():
                            await asyncio.sleep(.001)
                    await peer.drop()
                    await observed(bound(peer).event)
                    await asyncio.wait_for(asyncio.shield(sender), 2)
                    self.assertFalse(buf.done)
                    self.assertIsNotNone(buf.last_disconnect_monotonic)

                    follower = None
                    if reader == "reattached":
                        follower = self.retained_peer(spec, receipt=buf.id)
                        tasks.append(asyncio.create_task(follower.run(followed)))
                        await observed(joined)
                        self.assertFalse(buf.done or buf.resume_expired())
                    elif reader == "expired":
                        await buf.wait_for(0, 2)
                        self.assertEqual((buf.status, buf.status_code, buf._retired_by), ("error", 410, "grace"))
                        self.assertLess(time.monotonic(), buf.deadline_monotonic)
                        stale = self.retained_peer(spec, receipt=buf.id)
                        await asyncio.wait_for(stale.run(), 2)
                        self.assertEqual((stale.messages[0]["status"], json.loads(body(stale))["error"]["code"]),
                                         (410, 410))

                    self.assertEqual((len(calls), generation_limiter.active, losing.close_count),
                                     (1, baseline + 1, 1))
                    self.assertEqual(producer.cancelling(), 1)  # same shorter timer owns this physical close
                    self.assertFalse(losing.closed.is_set() or producer.done())
                    losing.release.set()
                    await asyncio.wait_for(asyncio.gather(*tasks), 2)
                    await asyncio.wait_for(asyncio.gather(*tuple(store._all_pumps), return_exceptions=True), 2)
                    await asyncio.wait_for(asyncio.gather(*tuple(store._cleanup_tasks), return_exceptions=True), 2)

                    expired = reader == "expired"
                    expected = 1 if expired else 2
                    info = trace.snapshot(detail=True)
                    self.assertEqual((len(calls), info["attempts"], info["retries"]),
                                     (expected, expected, int(not expired)))
                    self.assertEqual([call.content for call in calls], [RAW] * expected)
                    self.assertEqual((losing.close_count, winning.close_count, generation_limiter.active),
                                     (1, int(not expired), baseline))
                    self.assertTrue(losing.closed.is_set())
                    if expired:
                        self.assertEqual((buf.status_code, buf.next_seq, info["outcome"]), (410, 1, "cancelled"))
                        self.assertFalse(buf.fully_delivered)
                        self.assertFalse(any(event["kind"] == "retry_wait" for event in info["events"]))
                    else:
                        self.assertEqual((buf.status, buf.status_code, info["outcome"]), ("done", 200, "succeeded"))
                    if follower is not None:
                        self.assertEqual((follower.receipt, buf.fully_delivered), (buf.id, True))
                        self.assertIn(b'"finishReason": "STOP"', body(follower))
                finally:
                    losing.release.set()
                    for task in tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
                    await store.aclose()

    async def test_shutdown_settles_native_setup_without_another_physical_send(self):
        self.settings.update(request_timeout_seconds=4, resumable_disconnect_grace_seconds=10)
        for spec in ("2.3", "2.4"):
            for source in ("proxy", "usage"):
                for delivery in ("fast", "slow", "dropped"):
                    with self.subTest(spec=spec, source=source, delivery=delivery):
                        await self.check_shutdown_overlap(spec, source=source, delivery=delivery)

    async def check_shutdown_overlap(self, spec, *, source, delivery):
        peer = self.retained_peer(spec)
        store = ResumableStore()
        opened = asyncio.Event()
        losing = PhysicalBody((USAGE_ONLY if source == "usage" else UNAVAILABLE,), gated=True)
        winning = PhysicalBody(GOOD)
        baseline = generation_limiter.active
        producer = trace = closing = None

        async def sent(message):
            if message["type"] == "http.response.start":
                opened.set()

        def provider(_request, attempt):
            nonlocal producer, trace
            if attempt == 1:
                producer, trace = asyncio.current_task(), current_trace.get()
                if source == "usage":
                    return httpx.Response(200, headers=mime(False), stream=losing)
                return httpx.Response(503, headers={"content-type": "application/json"}, stream=losing)
            self.assertTrue(losing.closed.is_set())
            return httpx.Response(200, headers=mime(False), stream=winning)

        with (patch.object(native_passthrough, "resumable_store", store),
              patch.object(native_passthrough, "SETUP_FAST_WINDOW_SECONDS", 2 if delivery == "fast" else 0)):
            async with self.provider(provider, retries=(1, 0, 0)) as calls:
                sender = asyncio.create_task(peer.run(sent))
                try:
                    await observed(losing.closing)
                    (buf,) = store._buffers.values()
                    async with asyncio.timeout(2):
                        while not producer.cancelling():
                            await asyncio.sleep(.001)
                    if delivery != "fast":
                        await observed(opened)
                    if delivery == "dropped":
                        await peer.drop()
                        await observed(bound(peer).event)
                        await asyncio.wait_for(asyncio.shield(sender), 2)
                    self.assertFalse(buf.done)
                    closing = asyncio.create_task(store.aclose())
                    await buf.wait_for(0, 2)
                    self.assertEqual((buf.status_code, buf.next_seq, buf._retired_by), (503, 1, None))
                    self.assertIsNone(await store.get_exact(buf.id))
                    self.assertLess(time.monotonic(), buf.deadline_monotonic)
                    self.assertTrue(buf._shutdown_settled)
                    if delivery == "slow":
                        await asyncio.wait_for(asyncio.shield(sender), 2)
                    elif delivery == "fast":
                        self.assertFalse(opened.is_set())
                    self.assertEqual((len(calls), producer.cancelling(), losing.close_count, generation_limiter.active),
                                     (1, 1, 1, baseline + 1))
                    self.assertFalse(closing.done() or losing.closed.is_set())
                    losing.release.set()
                    await asyncio.wait_for(asyncio.gather(sender, closing), 2)
                    (physical,) = calls
                    self.assertEqual(physical.content, RAW)
                    self.assertEqual((losing.close_count, winning.close_count, generation_limiter.active), (1, 0, baseline))
                    self.assertTrue(losing.closed.is_set())
                    info = trace.snapshot(detail=True)
                    self.assertEqual((info["attempts"], info["retries"], info["outcome"], info["error_code"]),
                                     (1, 0, "error", 503))
                    self.assertFalse(any(event["kind"] == "retry_wait" for event in info["events"]))
                    self.assertEqual(peer.receipt, buf.id)
                    self.assertEqual(peer.messages[0]["status"], 503 if delivery == "fast" else 200)
                    if delivery == "fast":
                        self.assertEqual(json.loads(body(peer)), buf.payload)
                        self.assertTrue(buf.fully_delivered)
                    else:
                        events = [json.loads(line[5:]) for line in body(peer).splitlines() if line.startswith(b"data:")]
                        self.assertEqual(events, [buf.payload] if delivery == "slow" else [])
                        self.assertEqual(buf.fully_delivered, delivery == "slow")
                finally:
                    losing.release.set()
                    if not sender.done():
                        sender.cancel()
                    await asyncio.gather(sender, return_exceptions=True)
                    if closing is not None:
                        await asyncio.gather(closing, return_exceptions=True)
                    else:
                        await store.aclose()

    async def test_genuine_pin_advisory_is_not_a_retry_or_local_timeout(self):
        self.settings["express_location"] = REGION
        for spec in ("2.3", "2.4"):
            with self.subTest(spec=spec):
                pin = PhysicalBody((json.dumps(MISSING).encode(),))
                peer = self.retained_peer(spec)
                store = ResumableStore()
                try:
                    with patch.object(native_passthrough, "resumable_store", store):
                        async with self.provider(lambda *_: httpx.Response(
                                404, headers={"content-type": "application/json", "Retry-After": "31"},
                                stream=pin), retries=(1, 0, 0)) as calls:
                            await asyncio.wait_for(peer.run(), 2)
                            buf = await store.get_exact(peer.receipt)
                            self.assertEqual((buf.status_code, buf.payload, buf.native_setup_headers),
                                             (404, MISSING, {"retry-after": "31"}))
                            self.assertEqual((len(calls), pin.close_count), (1, 1))
                            self.assertIn("/locations/" + REGION + "/", calls[0].url.path)
                finally:
                    await store.aclose()

    async def test_native_pin_diagnostics_only_record_admitted_first_reply_operations(self):
        self.settings.update(express_location=REGION, request_timeout_seconds=3)
        for retained in (False, True):
            for spec in ("2.3", "2.4"):
                for case in ("timely", "expired", "advised"):
                    with self.subTest(retained=retained, spec=spec, case=case):
                        self.settings["first_reply_timeout_seconds"] = 2 if case == "timely" else .25
                        await self.check_pin_attempt_trace(spec, retained=retained, case=case)

    async def check_pin_attempt_trace(self, spec, *, retained, case):
        peer = (self.retained_peer(spec) if retained else
                Peer(PATH, query=b"alt=sse", spec=spec, headers=[(b"x-resumable", b"false")]))
        peer.body = RAW
        pin = PhysicalBody((json.dumps(MISSING).encode(),), gated=True)
        winner = PhysicalBody(GOOD)
        store = ResumableStore()
        trace = None
        opened, guards = asyncio.Event(), []
        guard_type = native_passthrough.FirstReplyGuard

        def observe_guard(*args, **kwargs):
            guard = guard_type(*args, **kwargs)
            guards.append(guard)
            return guard

        def provider(request, attempt):
            nonlocal trace
            trace = current_trace.get()
            if attempt == 1:
                self.assertIn(f"/locations/{REGION}/", request.url.path)
                headers = {"content-type": "application/json"}
                if case == "advised":
                    headers["Retry-After"] = "31"
                return httpx.Response(404, headers=headers, stream=pin)
            self.assertNotIn("/locations/", request.url.path)
            self.assertTrue(pin.closed.is_set())
            return httpx.Response(200, headers=mime(False), stream=winner)

        async def sent(message):
            if message["type"] == "http.response.start":
                opened.set()

        def events(target):
            return [json.loads(line[5:]) for line in body(target).splitlines()
                    if line.startswith(b"data:") and line[5:].strip()]

        with (patch.object(native_passthrough, "resumable_store", store),
              patch.object(native_passthrough, "FirstReplyGuard", observe_guard)):
            async with self.provider(provider, retries=(0, 0, 0)) as calls:
                sender = asyncio.create_task(peer.run(sent))
                try:
                    await observed(pin.closing)
                    guard, = guards
                    before = trace.snapshot()
                    pinned = before["upstream_model"]
                    self.assertIn(f"/locations/{REGION}/", pinned)
                    self.assertEqual((len(calls), before["attempts"]), (1, 1))
                    if case != "timely":
                        await observed(opened)
                        # Release only after the actual first-reply window,
                        # independently of the retained total deadline.
                        await asyncio.sleep(max(0, guard.deadline - time.monotonic()) + .01)
                        if retained:
                            buf = await store.get_exact(peer.receipt)
                            self.assertFalse(buf.done)
                            self.assertLess(time.monotonic(), buf.deadline_monotonic)
                    else:
                        self.assertLess(time.monotonic(), guard.deadline)
                    pin.release.set()
                    await asyncio.wait_for(asyncio.shield(sender), 2)
                    self.assertEqual(peer.messages[0]["status"], 200)
                    snapshot = trace.snapshot()
                    expected = 2 if case == "timely" else 1
                    self.assertEqual((len(calls), snapshot["attempts"], snapshot["retries"]), (expected, expected, 0))
                    self.assertEqual(snapshot["upstream_model"], MODEL if expected == 2 else pinned)
                    self.assertEqual([call.content for call in calls], [RAW] * expected)
                    self.assertEqual((pin.close_count, winner.close_count), (1, expected - 1))
                    payloads = events(peer)
                    if case == "timely":
                        self.assertEqual(payloads, [HEAD, TAIL])
                    else:
                        terminal, = payloads
                        self.assertEqual(terminal["error"]["code"], 504 if case == "expired" else 404)
                        self.assertNotIn("usageMetadata", terminal)
                        if case == "advised":
                            self.assertEqual(terminal["error"]["message"], MISSING["error"]["message"])
                        if retained:
                            if case == "advised":
                                self.assertEqual(buf.native_setup_headers, {"retry-after": "31"})
                            follower = self.retained_peer(spec, receipt=peer.receipt)
                            await asyncio.wait_for(follower.run(), 2)
                            self.assertEqual((follower.receipt, events(follower), len(calls)), (peer.receipt, payloads, 1))
                finally:
                    pin.release.set()
                    if not sender.done():
                        sender.cancel()
                    await asyncio.gather(sender, return_exceptions=True)
                    await store.aclose()
