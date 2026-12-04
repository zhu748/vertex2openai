"""Native Express must preserve a selected Content-Type across the ASGI text API."""
import asyncio

import httpx

from admission import generation_limiter
from test_native_sdk_sse_keepalive import HEAD, MODEL, PATH, PROMPT, TAIL, NativeSDKHarness, encoded
from test_native_sse_setup_peer_ownership import PhysicalBody, observed


_WHOLE = (b'{"candidates":[{"content":{"role":"model","parts":[{"text":"ok",'
          b'"thoughtSignature":"+/8="}]},"finishReason":"STOP"}]}')
_BUSY = b'{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"offline busy"}}'
_MODES = (
    ("whole", f"/v1beta/models/{MODEL}:generateContent", _WHOLE, b"application/json"),
    ("array", PATH, b"[" + _WHOLE + b"]", b"application/json"),
    ("sse", PATH + "?alt=sse", b"data: " + _WHOLE + b"\n\n", b"text/event-stream"),
)


def _raw_type(response):
    return next(v for k, v in response.headers.raw if k.lower() == b"content-type")


class NativeMediaTypeOctets(NativeSDKHarness):
    async def test_selected_field_preserves_octets_and_ordinary_charset_defaults(self):
        for name, path, success, media in _MODES:
            for code in (200, 429):
                for profile, extra in ((b"report", []), ("東京".encode(), []), ("café".encode(), []),
                                       (b"caf\xe9", []), ("東京".encode(), [(b"x-note", b"\xff")])):
                    with self.subTest(mode=name, code=code, profile=profile, extra=bool(extra)):
                        raw = (media if code == 200 else b"application/json") + b'; profile="' + profile + b'"'
                        headers = [(b"Content-Type", raw), (b"Retry-After", b"600"), *extra]
                        wire = success if code == 200 else _BUSY
                        physical = PhysicalBody((wire,))
                        upstream = httpx.Response(code, headers=headers, stream=physical)
                        async with self.provider(lambda *_, result=upstream: result, retries=(2, 0, 0)) as requests:
                            try:
                                result = await self.client.post(path, json={"contents": PROMPT})
                                self.assertEqual((result.status_code, len(requests), physical.close_count),
                                                 (code, 1, 1))
                                expected = raw + (b"; charset=utf-8" if name == "sse" and code == 200 else b"")
                                self.assertEqual((_raw_type(result), result.headers["retry-after"]), (expected, "600"))
                                self.assertNotIn("x-note", result.headers)
                                if name == "sse" and code == 200:
                                    self.assertEqual(result.content.lstrip(b"\n"), wire)
                                else:
                                    self.assertEqual(result.content, wire)
                            finally:
                                # Also close the failing baseline's prefetch before the next case.
                                await upstream.aclose()

    async def test_pinned_sdk_receives_signed_text_and_holds_lease_until_physical_close(self):
        raw = b'text/event-stream; profile="' + "rapport café".encode() + b'"; charset=UTF-8'
        wire = (encoded(HEAD, studio=False), encoded(TAIL, studio=False))
        physical = PhysicalBody(wire, gated=True)
        upstream = httpx.Response(200, headers=[(b"Content-Type", raw)], stream=physical)
        baseline = generation_limiter.active
        starts = []
        async with self.provider(lambda *_: upstream) as requests:
            task = asyncio.create_task(self.receive(self.api(lambda _: None, on_start=starts.append)))
            try:
                await observed(physical.closing)
                self.assertFalse(task.done())
                self.assertEqual((len(requests), physical.close_count, generation_limiter.active),
                                 (1, 1, baseline + 1))
                physical.release.set()
                self.assert_success(await task)
                self.assertEqual(dict(starts[0]["headers"])[b"content-type"], raw)
                self.assertEqual((physical.closed.is_set(), generation_limiter.active), (True, baseline))
            finally:
                physical.release.set()
                await asyncio.gather(task, return_exceptions=True)
                await upstream.aclose()
