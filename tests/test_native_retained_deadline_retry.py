"""A retained native setup must not dispatch a retry after its terminal 504."""
import asyncio
import json
from unittest.mock import patch

import httpx

from admission import generation_limiter
from request_tracking import current_trace
from resumable import ResumableStore
from test_native_pin_retry_memory import MISSING, MODEL, RAW, REGION
from test_native_sdk_sse_keepalive import NativeSDKHarness, encoded, mime
from test_native_sse_setup_peer_ownership import GOOD, RECORD, UNAVAILABLE, PhysicalBody, body, observed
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
