"""An optional unusable Retry-After must not replace known native HTTP or SSE results."""
import asyncio
import json
from unittest.mock import AsyncMock, patch

import httpx
from google.genai import errors

from admission import generation_limiter
import resumable
from test_native_sdk_sse_keepalive import HEAD, MODEL, PADDING, PATH, PROMPT, TAIL, NativeSDKHarness, encoded
from test_native_sse_setup_peer_ownership import PhysicalBody
from upstreams import native_passthrough as native


_JSON = b"application/json"
_SSE = b"text/event-stream"
_WHOLE_PATH = f"/v1beta/models/{MODEL}:generateContent"
_BUSY = {"error": {"code": 429, "message": "fixture busy", "status": "RESOURCE_EXHAUSTED"}}
_ERROR = json.dumps(_BUSY).encode()
_HEAD, _TAIL = (encoded(obj, studio=False) for obj in (HEAD, TAIL))
_TYPED = b"data: " + _ERROR + b"\n\n"
_WHOLE = json.dumps({"candidates": [{**HEAD["candidates"][0], "finishReason": "STOP"}]}).encode()
_BAD = "後で".encode()
_DATE = b"Fri, 01 Jan 2100 00:00:00 GMT"
_LONG = b"9" * 160


def headers(media, raw):
    return [(b"content-type", media), (b"x-fixture", b"not-for-forwarding")] + (
        [(b"retry-after", raw)] if raw is not None else [])


class NativeAdvisoryProjection(NativeSDKHarness):
    async def test_whole_array_sse_and_setup_error_preserve_body_and_full_valid_advisories(self):
        self.settings["first_reply_timeout_seconds"] = 2
        array = b"[" + _WHOLE + b"]"
        for path, code, media, data, status, expected in (
            (_WHOLE_PATH, 200, _JSON, (_WHOLE,), 200, _WHOLE),
            (PATH, 200, _JSON, (array,), 200, array),
            (PATH + "?alt=sse", 200, _SSE, (_HEAD, _TAIL), 200, PADDING + _HEAD + _TAIL),
            (_WHOLE_PATH, 429, _JSON, (_ERROR,), 429, _ERROR),
            (PATH, 429, _JSON, (_ERROR,), 429, _ERROR),
            (PATH + "?alt=sse", 429, _JSON, (_ERROR,), 429, _ERROR),
            (PATH + "?alt=sse", 200, _SSE, (_TYPED,), 429, _ERROR),
        ):
            for raw, valid in ((None, False), (_BAD, False), (b"caf\xe9", False), (b"later", False),
                               (b"0", True), (b"0.25", True), (_DATE, True), (_LONG, True)):
                with self.subTest(path=path, status=status, raw=raw, upstream=code):
                    physical = PhysicalBody(data)
                    response = httpx.Response(code, stream=physical, headers=headers(media, raw))
                    try:
                        async with self.provider(lambda *_: response) as requests:
                            out = await self.client.post(path, json={"contents": PROMPT})
                        self.assertEqual((out.status_code, out.content, len(requests), physical.close_count),
                                         (status, expected, 1, 1))
                        self.assertEqual(out.headers.get("retry-after"), raw.decode() if valid else None)
                        self.assertNotIn("x-fixture", out.headers)
                    finally:
                        await response.aclose()

    async def test_sdk_signed_stream_lease_survives_until_physical_close_before_eof_or_late_quota(self):
        self.settings["first_reply_timeout_seconds"] = 2
        for quota in (False, True):
            with self.subTest(quota=quota):
                physical = PhysicalBody((_HEAD, _TYPED if quota else _TAIL), gated=True)
                response = httpx.Response(200, stream=physical, headers=headers(_SSE, _BAD))
                before, sent = generation_limiter.active, []
                async with self.provider(lambda *_: response, retries=(1, 0, 0)) as requests:
                    task = asyncio.create_task(self.receive(self.api(sent.append)))
                    gate = asyncio.create_task(physical.closing.wait())
                    try:
                        await asyncio.wait((task, gate), timeout=2, return_when=asyncio.FIRST_COMPLETED)
                        self.assertTrue(physical.closing.is_set())
                        self.assertFalse(task.done())
                        self.assertEqual((len(requests), generation_limiter.active, physical.close_count),
                                         (1, before + 1, 1))
                        physical.release.set()
                        if quota:
                            with self.assertRaises(errors.ClientError) as failed:
                                await task
                            self.assertEqual((failed.exception.code, failed.exception.details), (429, _BUSY))
                        else:
                            self.assert_success(await task)
                        self.assertEqual(b"".join(sent), PADDING + _HEAD + (_TYPED if quota else _TAIL))
                        self.assertEqual((len(requests), generation_limiter.active, physical.closed.is_set()),
                                         (1, before, True))
                    finally:
                        physical.release.set()
                        gate.cancel()
                        await asyncio.gather(task, gate, return_exceptions=True)
                        await response.aclose()

    async def test_retry_evaluation_still_sees_the_original_hint(self):
        for raw, delay in (("２".encode(), 2.0), (_BAD, 0.0), (b"0.25", 0.25)):
            with self.subTest(raw=raw):
                responses = (httpx.Response(429, headers=headers(_JSON, raw), content=_ERROR),
                             httpx.Response(200, headers=headers(_JSON, None), content=_WHOLE))
                with patch.object(native, "_wait_for_retry", AsyncMock(return_value=True)) as wait:
                    async with self.provider(lambda _req, index: responses[index - 1], retries=(1, 0, 0)) as requests:
                        out = await self.client.post(_WHOLE_PATH, json={"contents": PROMPT})
                self.assertEqual((out.status_code, out.content, len(requests)), (200, _WHOLE, 2))
                wait.assert_awaited_once()
                self.assertEqual(wait.await_args.args[1], delay)

    async def test_retained_http_receipt_and_numbered_cursor_preserve_distinct_advisory_limits(self):
        self.settings["resumable_enabled"] = True
        store = resumable.ResumableStore()
        self.addAsyncCleanup(store.aclose)
        self.enterContext(patch.object(native, "resumable_store", store))
        self.enterContext(patch.object(native, "SETUP_FAST_WINDOW_SECONDS", 5))
        for raw, http_hint, sse_hint in ((_BAD, None, None), (b"later", None, None), (b"0", "0", b"0"),
                                         (_DATE, _DATE.decode(), _DATE), (_LONG, _LONG.decode(), None)):
            with self.subTest(raw=raw):
                await store.aclose()
                physical = PhysicalBody((_ERROR,))
                response = httpx.Response(429, stream=physical, headers=headers(_JSON, raw))
                path = PATH + "?alt=sse"
                async def send(extra):
                    return await self.client.post(path, json={"contents": PROMPT},
                        headers={"X-Resumable": "true", **extra})
                key = {"Idempotency-Key": "one-fixture-generation"}
                async with self.provider(lambda *_: response) as requests:
                    first = await send(key)
                    self.assertEqual((first.status_code, first.content), (429, _ERROR))
                    rid = first.headers["x-resume-id"]
                    replay = await send(key)
                    cursor = await send({"X-Resume-Id": rid})
                self.assertEqual((replay.status_code, replay.json(), cursor.status_code), (429, _BUSY, 200))
                self.assertEqual([r.headers.get("retry-after") for r in (first, replay, cursor)], [http_hint] * 3)
                lines = cursor.content.splitlines()
                self.assertEqual([v for v in lines if v.startswith(b"id:")], [f"id: {rid}:0".encode()])
                self.assertIn(b": upstream-status 429", lines)
                self.assertEqual([v for v in lines if v.startswith(b": retry-after")],
                                 [b": retry-after " + sse_hint] if sse_hint else [])
                self.assertEqual([json.loads(v[6:]) for v in lines if v.startswith(b"data: ")], [_BUSY])
                self.assertEqual((len(requests), physical.close_count), (1, 1))
