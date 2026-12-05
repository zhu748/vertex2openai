"""Retained Chat owns the numbered replay copy, not a previous producer frame."""
import asyncio
from contextlib import aclosing
import json
from unittest.mock import patch
import weakref

from google import genai
import httpx

from asgi_peer import Peer
from http_options import get_http_options
import resumable
from test_schema_contract_fidelity import MODEL, SchemaRouteHarness
from upstreams import express_pipeline, express_sdk
from routes import chat_api


class ObservedFrame(str):
    """Weakly observable stand-in for the already serialized source SSE frame."""


class PausedReply(httpx.AsyncByteStream):
    def __init__(self):
        self.reading = asyncio.Event()
        self.release = asyncio.Event()
        self.closes = 0

    async def __aiter__(self):
        for word in ("first", "second"):
            item = {"content": {"role": "model", "parts": [{"text": word}]}}
            yield b"data: " + json.dumps({"candidates": [item]}).encode() + b"\n\n"
        self.reading.set()
        await self.release.wait()
        yield b'data: {"error":{"code":429,"message":"fixture quota","status":"RESOURCE_EXHAUSTED"}}\n\n'

    async def aclose(self):
        self.closes += 1


class RetainedChatFrameTests(SchemaRouteHarness):
    async def test_numbered_second_frame_survives_without_borrowing_source(self):
        for keep_source in (False, True):
            with self.subTest(keep_source=keep_source):
                await self._check_second_frame(keep_source)

    async def _check_second_frame(self, keep_source):
        self.settings.update(resumable_enabled=True, retry_max=0)
        reply = PausedReply()
        calls, refs, owned = [], [], []

        def upstream(request):
            calls.append(request.method)
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=reply)

        opts = get_http_options(base_url="http://fixture.invalid", proxy_url="")
        opts.async_client_args = {**opts.async_client_args, "transport": httpx.MockTransport(upstream)}
        sdk = genai.Client(vertexai=True, api_key="offline", http_options=opts)
        self.addCleanup(sdk.close)
        self.addAsyncCleanup(sdk.aio.aclose)
        store = resumable.ResumableStore()
        self.addAsyncCleanup(store.aclose)
        emit = express_pipeline.SDKGeneration._emit_attempt_frames

        def observe(text):
            frame = ObservedFrame(text)
            refs.append(weakref.ref(frame))
            if keep_source:
                owned.append(frame)
            return frame

        async def emitting(generation, *args, **kwargs):
            # Mark the output of the real emitter, not its SDK input or the
            # numbered buffer copy. Do not retain this witness in the test relay.
            async with aclosing(emit(generation, *args, **kwargs)) as frames:
                async for frame in frames:
                    yield observe(frame) if '"second"' in frame else frame

        payload = {"model": MODEL, "stream": True, "messages": [{"role": "user", "content": "hello"}]}
        client = Peer("/v1/chat/completions", payload=payload, headers=[(b"x-resumable", b"true")])
        delivered = asyncio.Event()

        async def sent(message):
            if b'"second"' in message.get("body", b""):
                delivered.set()

        with (patch.object(express_sdk, "get_pooled_express_client", return_value=sdk),
              patch.object(chat_api, "resumable_store", store),
              patch.object(express_pipeline.SDKGeneration, "_emit_attempt_frames", emitting)):
            async with asyncio.timeout(5):
                task = asyncio.create_task(client.run(sent))
                try:
                    await delivered.wait()
                    await reply.reading.wait()
                    self.assertEqual(len(refs), 1)
                    self.assertEqual(refs[0]() is not None, keep_source)
                finally:
                    reply.release.set()
                    await task

        self.assertEqual((calls, reply.closes), (["POST"], 1))
        buf = await store.get_exact(client.receipt)
        self.assertEqual((buf.status, buf.status_code), ("error", 429))
        replay = [frame async for frame in resumable.sse_from_buffer(buf, start_seq=1)]
        self.assertEqual(replay.pop(0), resumable.HEARTBEAT_FRAME)
        self.assertEqual(replay, buf.events[1:])
        self.assertIn('"second"', replay[0])
        self.assertTrue(replay[0].startswith(f"id: {client.receipt}:1\n"))
        self.assertIn("fixture quota", "".join(replay))
        self.assertIn("[DONE]", replay[-1])
