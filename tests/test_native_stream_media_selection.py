"""The native reader, alt=sse guard and observers must agree on the media type."""
import asyncio
import json
from unittest.mock import patch

import httpx

from admission import generation_limiter
from request_tracking import request_registry
import resumable
from test_native_sdk_sse_keepalive import HEAD, MODEL, PADDING, PART, PATH, PROMPT, TAIL, NativeSDKHarness, encoded
from test_native_sse_setup_peer_ownership import PhysicalBody, observed
from upstreams import native_passthrough as native


_JSON = b"application/json"
_PROFILE = b'; profile="https://example.invalid/formats/text/event-stream"; charset=UTF-8'
_ADVERTISED = _JSON + _PROFILE
_MIXED = b'TeXt/EvEnT-StReAm\t; profile="application/json"; charset=UTF-8'
_NEAR = b"text/event-stream-profile; charset=UTF-8"
_WHOLE_PATH = f"/v1beta/models/{MODEL}:generateContent"
_WHOLE = json.dumps({"candidates": [{**HEAD["candidates"][0], "finishReason": "STOP"}],
                     "usageMetadata": TAIL["usageMetadata"]}).encode()
_ARRAY = (b"[\r\n" + json.dumps(HEAD, ensure_ascii=False).encode() + b", ", json.dumps(TAIL).encode() + b"\r\n]")
_SSE = tuple(encoded(item, studio=False) for item in (HEAD, TAIL))
_BUSY = b'{"error":{"code":429,"message":"fixture quota","status":"RESOURCE_EXHAUSTED"}}'


def _type_headers(media):
    return [] if media is None else [(b"content-type", media)]


class CountedBody(PhysicalBody):
    def __init__(self, data, *, gated=False):
        super().__init__(data, gated=gated)
        self.reads = 0

    async def __aiter__(self):
        async for chunk in super().__aiter__():
            self.reads += 1
            yield chunk


class NativeStreamMediaSelection(NativeSDKHarness):
    async def test_raw_signed_bytes_and_generation_and_send_observers_use_actual_framing(self):
        for window in (0, 2):
            self.settings["first_reply_timeout_seconds"] = window
            for path, media, chunks, frames in (
                (PATH, None, _ARRAY, 0), (PATH + "?alt=json", None, _ARRAY, 0),
                (PATH, b"", _ARRAY, 0), (PATH, _JSON, _ARRAY, 0), (PATH, _ADVERTISED, _ARRAY, 0),
                (PATH + "?alt=json", b"application/vnd.fixture+json" + _PROFILE, _ARRAY, 0),
                (PATH, b"text/event-stream; charset=UTF-8", _SSE, 2), (PATH, _MIXED, _SSE, 2),
                (PATH + "?alt=sse", _MIXED, _SSE, 2),
                (_WHOLE_PATH, None, (_WHOLE,), 0), (_WHOLE_PATH, _ADVERTISED, (_WHOLE,), 0),
            ):
                with self.subTest(path=path, media=media, window=window):
                    source = CountedBody(chunks)
                    provider = httpx.Response(200, headers=_type_headers(media), stream=source)
                    async with self.provider(lambda *_: provider) as calls:
                        out = await self.client.post(path, json={"contents": PROMPT})
                    trace = request_registry.get(out.headers["x-trace-id"]).snapshot()
                    wire = (PADDING if path.endswith("?alt=sse") else b"") + b"".join(chunks)
                    self.assertEqual((out.status_code, out.content, len(calls), source.reads, source.close_count),
                                     (200, wire, 1, len(chunks), 1))
                    self.assertIn((b"content-type", _JSON if media is None else media), out.headers.raw)
                    self.assertEqual((trace["generated_frames"], trace["sent_frames"]), (frames, frames))
                    self.assertEqual((trace["content_chars"], trace["sent_content_chars"], trace["usage"]),
                                     (len(PART["text"]), len(PART["text"]), TAIL["usageMetadata"]))

    async def test_explicit_sse_rejects_other_media_before_consuming_even_sse_looking_bytes(self):
        for window in (0, 2):
            self.settings["first_reply_timeout_seconds"] = window
            for media in (None, b"", _JSON, _ADVERTISED, _NEAR, b'Application/Json ; alternate="TEXT/EVENT-STREAM"'):
                with self.subTest(window=window, media=media):
                    source = CountedBody(_SSE)
                    provider = httpx.Response(200, headers=_type_headers(media), stream=source)
                    async with self.provider(lambda *_: provider, retries=(1, 0, 0)) as calls:
                        out = await self.client.post(PATH + "?alt=sse", json={"contents": PROMPT})
                    self.assertEqual((out.status_code, len(calls), source.reads, source.close_count), (502, 1, 0, 1))
                    self.assertEqual(out.json()["error"]["code"], 502)

    async def test_real_refusal_with_a_profile_is_not_reclassified_as_a_framing_failure(self):
        for path in (_WHOLE_PATH, PATH, PATH + "?alt=sse"):
            with self.subTest(path=path):
                source = CountedBody((_BUSY,))
                provider = httpx.Response(429, headers=[(b"content-type", _ADVERTISED),
                                                        (b"retry-after", b"600")], stream=source)
                async with self.provider(lambda *_: provider, retries=(2, 0, 0)) as calls:
                    out = await self.client.post(path, json={"contents": PROMPT})
                self.assertEqual((out.status_code, out.content, out.headers.get("retry-after")), (429, _BUSY, "600"))
                self.assertEqual((len(calls), source.reads, source.close_count), (1, 1, 1))

    async def test_retained_sse_refusal_is_durable_without_reading_the_mislabeled_provider_body(self):
        self.settings["resumable_enabled"] = True
        store = resumable.ResumableStore()
        self.addAsyncCleanup(store.aclose)
        self.enterContext(patch.object(native, "resumable_store", store))
        self.enterContext(patch.object(native, "SETUP_FAST_WINDOW_SECONDS", 5))
        source = CountedBody(_SSE)
        provider = httpx.Response(200, headers=[(b"content-type", _ADVERTISED)], stream=source)
        async def post(extra):
            return await self.client.post(PATH + "?alt=sse", json={"contents": PROMPT},
                                          headers={"X-Resumable": "true", **extra})

        async with self.provider(lambda *_: provider) as calls:
            first = await post({"Idempotency-Key": "fixture-media-selection"})
            self.assertEqual(first.status_code, 502)
            cursor = await post({"X-Resume-Id": first.headers["x-resume-id"]})
        self.assertEqual((cursor.status_code, len(calls), source.reads, source.close_count), (200, 1, 0, 1))
        lines = cursor.content.splitlines()
        self.assertIn(b": upstream-status 502", lines)
        self.assertEqual([json.loads(line[6:]) for line in lines if line.startswith(b"data: ")], [first.json()])

    async def test_sdk_mixed_case_signed_stream_holds_slot_through_transport_close(self):
        source = CountedBody(_SSE, gated=True)
        provider = httpx.Response(200, headers=[(b"content-type", _MIXED)], stream=source)
        before, sent = generation_limiter.active, []
        async with self.provider(lambda *_: provider) as calls:
            task = asyncio.create_task(self.receive(self.api(sent.append)))
            try:
                await observed(source.closing)
                self.assertEqual((task.done(), len(calls), source.close_count, generation_limiter.active),
                                 (False, 1, 1, before + 1))
                source.release.set()
                self.assert_success(await task)
                self.assertEqual((b"".join(sent), source.closed.is_set(), generation_limiter.active),
                                 (PADDING + b"".join(_SSE), True, before))
            finally:
                source.release.set()
                await asyncio.gather(task, return_exceptions=True)
                await provider.aclose()

    async def test_relay_without_prefetched_source_uses_same_type_rule(self):
        for media, chunks in ((_JSON, _ARRAY), (_ADVERTISED, _ARRAY), (_MIXED, _SSE)):
            with self.subTest(media=media):
                physical = CountedBody(chunks)
                provider = httpx.Response(200, headers=[(b"content-type", media)], stream=physical)
                result = await native._relay_stream(provider)
                try:
                    self.assertEqual(b"".join([part async for part in result.body_iterator]), b"".join(chunks))
                finally:
                    await result.aclose()
                self.assertEqual((physical.reads, physical.close_count), (len(chunks), 1))
