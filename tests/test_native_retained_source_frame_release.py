"""The native retained producer owns replay bytes, not the preceding source frame."""
import asyncio
from unittest.mock import patch
import weakref

import httpx

from asgi_peer import Peer
import resumable
import streaming
from test_native_sdk_sse_keepalive import HEAD, PATH, PROMPT, NativeSDKHarness, encoded, mime
from upstreams import native_passthrough


class _Witness:
    pass


class _TrackedFrame(bytes):
    pass


class _PausedBody(httpx.AsyncByteStream):
    def __init__(self):
        self.reading = asyncio.Event()
        self.release = asyncio.Event()
        self.closes = 0

    async def __aiter__(self):
        yield b"event: message\r\n"
        yield encoded(HEAD, studio=False)
        self.reading.set()
        await self.release.wait()
        yield b'data: {"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"local quota"}}\n\n'

    async def aclose(self):
        self.closes += 1


class NativeRetainedSourceFrameTests(NativeSDKHarness):
    async def test_first_numbered_event_does_not_keep_reconstructed_source(self):
        self.channel = "api_key"
        self.settings.update(resumable_enabled=True, first_reply_timeout_seconds=3)
        for keep_source in (False, True):
            with self.subTest(keep_source=keep_source):
                await self._check_first_event(keep_source)

    async def _check_first_event(self, keep_source):
        body, store = _PausedBody(), resumable.ResumableStore()
        self.addAsyncCleanup(store.aclose)
        refs, owned = [], []
        original = streaming._frame_bytes

        def observe(*args):
            # Observe the assembled frame, neither input fragment nor numbered copy.
            frame = _TrackedFrame(original(*args))
            frame.witness = _Witness()
            refs.append(weakref.ref(frame.witness))
            if keep_source:
                owned.append(frame)
            return frame

        def peer(extra=()):
            return Peer(PATH, payload={"contents": PROMPT}, query=b"alt=sse",
                        headers=[(b"x-resumable", b"true"), *extra])

        client, delivered = peer(), asyncio.Event()

        async def sent(message):
            if b"thoughtSignature" in message.get("body", b""):
                delivered.set()

        with (patch.object(streaming, "_frame_bytes", observe),
              patch.object(native_passthrough, "resumable_store", store)):
            async with self.provider(lambda *_: httpx.Response(200, headers=mime(False), stream=body)) as calls:
                async with asyncio.timeout(5):
                    task = asyncio.create_task(client.run(sent))
                    try:
                        await delivered.wait()
                        await body.reading.wait()
                        self.assertEqual(len(refs), 1)
                        self.assertEqual(refs[0]() is not None, keep_source)
                    finally:
                        body.release.set()
                        await task
                    rid = client.receipt
                    buf = await store.get_exact(rid)
                    self.assertEqual((buf.status, buf.status_code, buf.next_seq), ("error", 429, 2))
                    self.assertTrue(buf.events[0].startswith(f"id: {rid}:0\n"))
                    self.assertIn("thoughtSignature", buf.events[0])
                    replay = peer([(b"x-resume-id", rid.encode()), (b"last-event-id", f"{rid}:0".encode())])
                    await replay.run()
                    self.assertIn(buf.events[1].encode(), replay.delivered_body)
                    self.assertNotIn(b"thoughtSignature", replay.delivered_body)
                    self.assertIn(b"local quota", replay.delivered_body)
                    self.assertEqual(([request.method for request in calls], body.closes), (["POST"], 1))
