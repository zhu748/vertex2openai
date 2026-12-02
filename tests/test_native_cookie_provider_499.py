"""An upstream 499 is a provider terminal, not evidence that the downstream client left."""
import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
from admission import generation_limiter
from asgi_peer import Peer
from failed_request_bodies import FailedRequestBodies
from google.genai import errors
from http_io import BoundedAsyncClient
from request_tracking import request_registry
from runtime_state import app_state
from test_native_sdk_sse_keepalive import (
    HEAD,
    MODEL,
    PADDING,
    PATH,
    PROMPT,
    NativeSDKHarness,
    encoded,
)
from upstreams import cookie_native

DETAIL = "ordinary provider cancellation"
BODY = b'{"error":{"code":499,"message":"ordinary provider cancellation","status":"CANCELLED"}}'
HEADERS = {"content-type": "application/json", "retry-after": "17"}


def cancelled(*_):
    return httpx.Response(499, content=BODY, headers=HEADERS)


def counts():
    snapshot = cookie_native.stats.get_json_stats()
    return tuple(snapshot[k] for k in ("total", "success", "error", "retries"))


class NativeCookieProvider499(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.channel = "web_proxy"
        self.store = FailedRequestBodies()
        self.enterContext(patch.object(app_state, "failed_request_bodies", self.store))

    def check_error(self, frame, message):
        err = frame["error"]
        self.assertEqual((err["code"], err["message"]), (499, message))
        self.assertEqual(err["details"][0]["metadata"], {"retryAfter": "17"})

    async def test_connected_http_499_reaches_sse_and_closed_arrays_and_counts_once(self):
        for prefix in ("v1beta", "v1"):
            for query in ("?alt=sse", "?alt=json", ""):
                for diagnostics, capture in ((False, False), (True, False), (False, True), (True, True)):
                    with self.subTest(prefix=prefix, query=query, diagnostics=diagnostics, capture=capture):
                        self.settings["request_diagnostics"] = diagnostics
                        self.store.set_enabled(capture)
                        before = counts()
                        async with self.provider(cancelled, retries=(2, 0, 0)) as requests:
                            response = await self.client.post(PATH.replace("v1beta", prefix) + query,
                                                              json={"contents": PROMPT})
                        self.assertEqual((response.status_code, response.headers.get("retry-after"), len(requests)),
                                         (200, None, 1))
                        if query == "?alt=sse":
                            self.assertTrue(response.content.startswith(PADDING))
                            frames = [json.loads(line[6:]) for line in response.content.splitlines()
                                      if line.startswith(b"data: ")]
                        else:
                            frames = response.json()  # The old stream returned a literal '[' with a clean EOF.
                        frame, = frames
                        self.check_error(frame, BODY.decode())
                        self.assertEqual(tuple(a - b for a, b in zip(counts(), before, strict=True)), (1, 0, 1, 0))
                        trace_id = response.headers["x-trace-id"]
                        trace = request_registry.get(trace_id).snapshot()
                        self.assertEqual((trace["http_status"], trace["outcome"], trace["error_code"],
                                          trace["connection"], trace["attempts"], trace["retries"], trace["active"]),
                                         (200, "error", 499, "completed", 1, 0, False))
                        self.assertIsNone(self.store.get(trace_id))

    async def test_pinned_sdk_raises_instead_of_clean_eof_and_keeps_only_committed_parts(self):
        self.settings["request_diagnostics"] = False
        for case in ("http", "after_retry", "after_metadata", "after_part"):
            with self.subTest(case=case):
                def wire(_request, attempt, case=case):
                    if case == "after_retry" and attempt == 1:
                        return httpx.Response(503, json={"error": {"code": 503, "message": "temporarily unavailable"}})
                    if case in ("after_metadata", "after_part"):
                        prefix = HEAD if case == "after_part" else {"usageMetadata": {"totalTokenCount": 37}}
                        return httpx.Response(200, content=encoded(prefix, studio=True) + BODY, headers=HEADERS)
                    return cancelled()

                chunks = []
                async with self.provider(wire, retries=(2, 0, 0)) as requests:
                    with self.assertRaises(errors.ClientError) as failed:
                        sdk = self.api(lambda _: None)
                        async for chunk in await sdk.aio.models.generate_content_stream(model=MODEL, contents=PROMPT):
                            chunks.append(chunk)
                self.assertEqual(failed.exception.code, 499)
                self.check_error(failed.exception.details, DETAIL if case in ("after_metadata", "after_part")
                                 else BODY.decode())
                self.assertEqual(len(requests), 2 if case == "after_retry" else 1)
                self.assertEqual(len(chunks), int(case == "after_part"))
                if chunks:
                    self.assertEqual(chunks[0].text, HEAD["candidates"][0]["content"]["parts"][0]["text"])
                    self.assertEqual(chunks[0].candidates[0].content.parts[0].thought_signature, b"\xfb\xff")
                if case in ("after_metadata", "after_part"):
                    async with self.provider(wire, retries=(2, 0, 0)) as requests:
                        arr = await self.client.post(PATH + "?alt=json", json={"contents": PROMPT})
                    frames = arr.json()
                    self.assertEqual((len(requests), len(frames)), (1, len(chunks) + 1))
                    if chunks:
                        self.assertEqual(frames[0]["candidates"][0]["content"], HEAD["candidates"][0]["content"])
                    self.check_error(frames[-1], DETAIL)

    async def test_local_disconnect_at_either_poll_stops_before_the_next_attempt(self):
        record = {"cookie": "SAPISID=fixture", "id": "fixture", "project_id": "fixture"}
        for disconnected in ([True], [False, True]):
            with self.subTest(disconnected=disconnected):
                request = SimpleNamespace(is_disconnected=AsyncMock(side_effect=disconnected))
                async with self.provider(lambda *_: httpx.Response(503), retries=(2, 0, 0)) as requests:
                    with self.assertRaises(cookie_native._NativeClientDisconnected) as lost:
                        async for event in cookie_native._events_with_retry(request, record, {}, MODEL):
                            self.fail(f"unexpected local disconnect event: {event}")
                self.assertEqual((lost.exception.code, len(requests)), (499, len(disconnected) - 1))

    async def test_disconnect_before_physical_close_has_no_late_provider_terminal(self):
        self.settings["request_diagnostics"] = False
        self.store.set_enabled(True)
        for spec in ("2.3", "2.4"):
            for alt in ("sse", "json"):
                with self.subTest(spec=spec, alt=alt):
                    await self.check_disconnect_during_close(spec, alt)

    async def check_disconnect_during_close(self, spec, alt):
        closing, release, closed = asyncio.Event(), asyncio.Event(), asyncio.Event()
        requests, closes = [], []

        class HeldClose(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield BODY

            async def aclose(self):
                closes.append(1)
                closing.set()
                await release.wait()
                closed.set()

        def wire(request):
            requests.append(request)
            return httpx.Response(499, headers=HEADERS, stream=HeldClose())

        @asynccontextmanager
        async def opened(_):
            async with BoundedAsyncClient(transport=httpx.MockTransport(wire)) as upstream:
                yield upstream

        before, slots = counts(), generation_limiter.active
        peer = Peer(PATH, query=("alt=" + alt).encode(), payload={"contents": PROMPT}, spec=spec)
        with (patch.object(cookie_native, "open_upstream_client", opened),
              patch.object(cookie_native, "get_retry_settings", return_value=(2, 0, 0))):
            task = asyncio.create_task(peer.run())
            try:
                await asyncio.wait_for(closing.wait(), 2)
                await peer.drop()
                await asyncio.wait_for(peer.scope["state"]["client_connection"].event.wait(), 2)
                self.assertEqual(generation_limiter.active, slots + 1)
                self.assertFalse(closed.is_set())
                release.set()
                await asyncio.wait_for(task, 2)
            finally:
                release.set()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.assertEqual((len(requests), closes, generation_limiter.active), (1, [1], slots))
        self.assertTrue(closed.is_set())
        self.assertEqual(b"".join(m.get("body", b"") for m in peer.messages),
                         PADDING if alt == "sse" else b"[")
        trace_id = dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()
        trace = request_registry.get(trace_id).snapshot()
        self.assertEqual((trace["connection"], trace["outcome"], trace.get("error_code")),
                         ("disconnected", "cancelled", None))
        self.assertIsNone(self.store.get(trace_id))
        self.assertEqual(tuple(a - b for a, b in zip(counts(), before, strict=True)), (1, 0, 0, 0))
