"""A retained relay failure and the deadline must never occupy two cursor positions."""
import asyncio
import json
import time
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import patch

import httpx
import resumable
from admission import generation_limiter
from asgi_peer import Peer
from failed_request_bodies import FailedRequestBodies
from google.genai import errors
from main import app
from replay_event import ReplayEvent
from request_tracking import request_registry
from runtime_state import app_state
from test_native_sdk_active_error_order import (
    CONTROLS,
    HEAD,
    RAW_PING,
    UPSTREAM_HEAD,
    frame,
)
from test_native_sdk_sse_keepalive import (
    MODEL,
    PART,
    PATH,
    PROMPT,
    NativeSDKHarness,
    mime,
)
from upstreams import native_passthrough as native

UNTYPED = {
    "string-code": {"code": "429", "message": "ordinary provider failure", "details": [{"sample": "bounded"}]},
    "missing-code": {"message": "ordinary provider failure"},
    "scalar": "ordinary diagnostic",
    "list": ["ordinary diagnostic"],
}


class Failure(httpx.AsyncByteStream):
    def __init__(self, kind):
        self.kind = kind
        self.document = {"responseId": "ordinary-id", "error": UNTYPED[kind]} if kind in UNTYPED else None
        self.tail, self.closing, self.release, self.closed = (asyncio.Event() for _ in range(4))
        self.close_calls = 0

    async def __aiter__(self):
        yield UPSTREAM_HEAD
        await self.tail.wait()
        if self.document is not None:
            yield frame(self.document)
        elif self.kind == "read":
            raise httpx.ReadError("ordinary interrupted read")
        elif self.kind == "timeout":
            raise httpx.ReadTimeout("ordinary read timeout")
        # Otherwise an ordinary EOF before the signed candidate has finished.

    async def aclose(self):
        self.close_calls += 1
        self.closing.set()
        await self.release.wait()
        self.closed.set()

    def expected_frame(self):
        if self.document is not None:
            return frame(self.document)  # Keep original key order and non-integer code.
        code = 504 if self.kind == "timeout" else 502
        error = {"code": code, "message": "上游流未完整传输，请重新生成或检查网络。",
                 "status": "DEADLINE_EXCEEDED" if code == 504 else "UNAVAILABLE"}
        return b"data: " + json.dumps({"error": error}, separators=(",", ":"), ensure_ascii=False).encode() + b"\n\n"


@contextmanager
def during_decode(store, expire):
    """Cross the real saved cutoff in the synchronous terminal decode, not in a timer."""
    original, observed = ReplayEvent.error, []
    at = None

    def decode(event):
        nonlocal at
        error = original(event)
        if error:
            buf, = store._buffers.values()
            observed.append(buf.next_seq)
            if expire:
                at = buf.deadline_monotonic
        return error

    clock = SimpleNamespace(time=time.time, monotonic=lambda: time.monotonic() if at is None else at)
    with patch.object(resumable, "time", clock), patch.object(ReplayEvent, "error", decode):
        yield observed


def counters():
    stats = native.stats.get_json_stats()
    return tuple(stats[key] for key in ("total", "success", "error", "retries"))


def difference(after, before):
    return tuple(x - y for x, y in zip(after, before, strict=True))


def trace(peer):
    trace_id = dict(peer.messages[0]["headers"])[b"x-trace-id"].decode()
    return request_registry.get(trace_id).snapshot()


class NativeRetainedRelayTerminal(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.settings.update(request_diagnostics=False, resumable_enabled=True, first_reply_timeout_seconds=2,
                             request_timeout_seconds=5, resumable_max_buffer_mb=1)

    async def test_local_and_untyped_errors_compete_atomically_without_claiming_provider_provenance(self):
        for spec in ("2.3", "2.4"):
            for kind in ("eof", "read", "timeout", *UNTYPED):
                for outcome in ("timely", "deadline", "capacity"):
                    for capture in (False, True):
                        with self.subTest(spec=spec, kind=kind, outcome=outcome, capture=capture):
                            await self.check_raw(spec, kind, outcome, capture)

    async def check_raw(self, spec, kind, outcome, capture):
        store = resumable.ResumableStore()
        self.addAsyncCleanup(store.aclose)
        bodies = FailedRequestBodies()
        bodies.set_enabled(capture)
        source = Failure(kind)
        head = asyncio.Event()

        def peer(extra=()):
            return Peer(PATH, query=b"alt=sse", spec=spec, payload={"contents": PROMPT},
                        headers=[(b"x-resumable", b"true"), *extra])

        async def observed_send(message):
            if HEAD in message.get("body", b""):
                head.set()

        creator = peer()
        base, before = generation_limiter.active, counters()
        with (patch.object(native, "resumable_store", store), patch.object(app_state, "failed_request_bodies", bodies),
              patch.object(native, "_note_native_sse_provider_error") as provider_note,
              during_decode(store, outcome == "deadline") as decoded):
            async with self.provider(lambda *_: httpx.Response(200, headers=mime(False), stream=source),
                                     retries=(1, 0, 0)) as calls:
                task = asyncio.create_task(creator.run(observed_send))
                try:
                    await asyncio.wait_for(head.wait(), 2)
                    buf = await store.get_exact(creator.receipt)
                    source.tail.set()
                    await asyncio.wait_for(source.closing.wait(), 2)
                    self.assertEqual((buf.next_seq, buf.status, decoded, generation_limiter.active),
                                     (1, "running", [], base + 1))
                    if outcome == "capacity":
                        buf.max_buffer_bytes = buf.bytes_stored + 1
                    source.release.set()
                    await asyncio.wait_for(asyncio.shield(task), 2)
                    if buf._response_cleanup is not None:
                        await asyncio.wait_for(asyncio.shield(buf._response_cleanup), 2)
                    after_creator = counters()
                    cursor = peer([(b"x-resume-id", buf.id.encode()), (b"last-event-id", f"{buf.id}:0".encode())])
                    await asyncio.wait_for(cursor.run(), 2)
                finally:
                    source.tail.set()
                    source.release.set()
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                self.assertEqual((len(calls), source.close_calls, source.closed.is_set(), generation_limiter.active),
                                 (1, 1, True, base))
                self.assertEqual((difference(after_creator, before), difference(counters(), after_creator)),
                                 ((1, 0, 1, 0), (1, 0, 0, 0)))
            provider_note.assert_not_called()
        code = {"deadline": 504, "capacity": 503}.get(outcome, 504 if kind == "timeout" else 502)
        self.assertEqual((buf.status, buf.status_code, buf.next_seq, buf.fully_delivered), ("error", code, 2, True))
        self.assertEqual(decoded, [1])
        self.assertEqual(buf._retired_by, "deadline" if outcome == "deadline" else None)
        self.assertIsNone(buf.native_sdk_error_first_frame)
        wanted = source.expected_frame()
        if outcome == "timely":
            self.assertIsNone(buf.payload)
        else:
            self.assertEqual(buf.payload["error"]["code"], code)
            self.assertNotIn(wanted, creator.delivered_body)
            wanted = frame(buf.payload)
        prefix, tail = (item.encode() for item in buf.events)
        self.assertEqual((prefix, tail), (f"id: {buf.id}:0\n".encode() + CONTROLS + HEAD,
                                          f"id: {buf.id}:1\n".encode() + wanted))
        self.assertEqual((creator.delivered_body, cursor.delivered_body), (RAW_PING + prefix + tail, RAW_PING + tail))
        charge = len(prefix) + len(tail) + (len(json.dumps(buf.payload).encode()) if buf.payload is not None else 0)
        self.assertEqual((buf.bytes_stored, store._bytes_used), (charge, charge))
        owner, reader = trace(creator), trace(cursor)
        observed_code = code if capture and (outcome != "timely" or kind not in UNTYPED) else None
        self.assertEqual((owner["outcome"], owner.get("error_code"), owner["attempts"], owner["retries"]),
                         ("error", code if outcome != "timely" else observed_code, 1, 0))
        self.assertEqual((reader["outcome"], reader.get("error_code")), ("error" if capture else "succeeded", observed_code))
        self.assertEqual([bodies.get(item["id"]) is not None for item in (owner, reader)], [capture, capture])

    async def test_pinned_sdk_creator_and_suffix_see_only_the_saved_winner(self):
        for spec in ("2.3", "2.4"):
            for kind in ("eof", "string-code"):
                with self.subTest(spec=spec, kind=kind):
                    await self.check_sdk(spec, kind)

    async def check_sdk(self, spec, kind):
        store = resumable.ResumableStore()
        self.addAsyncCleanup(store.aclose)
        source = Failure(kind)
        source.tail.set()
        source.release.set()

        async def mounted(scope, receive, send):
            scope["asgi"] = {**scope.get("asgi", {}), "spec_version": spec}
            await app(scope, receive, send)

        async def consume(extra):
            sdk = self.api(None, headers={"X-Resumable": "true", **extra},
                           transport=httpx.ASGITransport(app=mounted))
            chunks = []
            with self.assertRaises(errors.ServerError) as failure:
                async with asyncio.timeout(3):
                    stream = await sdk.aio.models.generate_content_stream(model=MODEL, contents=PROMPT)
                    async for chunk in stream:
                        chunks.append(chunk)
            self.assertEqual((failure.exception.code, failure.exception.status), (504, "DEADLINE_EXCEEDED"))
            return chunks

        with patch.object(native, "resumable_store", store), during_decode(store, True):
            async with self.provider(lambda *_: httpx.Response(200, headers=mime(False), stream=source)) as calls:
                chunk, = await consume({})
                text, tool = chunk.candidates[0].content.parts
                self.assertEqual((text.text, text.thought_signature, tool.function_call.id, tool.thought_signature),
                                 (PART["text"], b"\xfb\xff", "offline-tool-id", b"\x01\x02\x03"))
                buf, = store._buffers.values()
                self.assertEqual(await consume({"Last-Event-ID": f"{buf.id}:0"}), [])
                self.assertEqual((len(calls), source.close_calls, buf.status_code, buf.next_seq), (1, 1, 504, 2))
