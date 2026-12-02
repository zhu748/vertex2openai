"""A post-commit direct Gemini array failure has one aggregate owner."""
import asyncio
from unittest.mock import patch

import httpx
import main
from admission import generation_limiter, image_limiter
from asgi_peer import Peer
from logger import ProxyStats
from request_tracking import RequestTrace, request_registry
from response_validation import IncompleteResponseError
from starlette.requests import ClientDisconnect
from test_native_sdk_sse_keepalive import PROMPT, NativeSDKHarness
from upstreams import native_passthrough as native

PATH = "/v1beta/models/gemini-3.1-flash-image-4k:streamGenerateContent"
PREFIX = b' [ {"candidates":[{"content":{"parts":[{"text":"committed"}]}}]}  '
TERMINAL = b', {"candidates":[{"finishReason":"STOP"}]} ]'
QUOTA = b', {"error":{"code":429,"message":"fixture quota"}} ]'


class GatedArray(httpx.AsyncByteStream):
    def __init__(self, tail, *, fail_close=False):
        self.tail = tail
        self.fail_close = fail_close
        self.reading, self.finish, self.closing, self.release = (asyncio.Event() for _ in range(4))
        self.closes = 0

    async def __aiter__(self):
        yield PREFIX
        self.reading.set()
        await self.finish.wait()
        if isinstance(self.tail, Exception):
            raise self.tail
        if self.tail:
            yield self.tail

    async def aclose(self):
        self.closes += 1
        self.closing.set()
        await self.release.wait()
        if self.fail_close:
            raise RuntimeError("fixture close failed")


class DirectNativeArrayErrors(NativeSDKHarness):
    async def check_array(self, spec, tail, *, end="read", raised=None, code=None, wire=PREFIX, success=False):
        self.settings.update(request_diagnostics=False, first_reply_timeout_seconds=2)
        stream = GatedArray(tail, fail_close=end == "failed-close")
        peer = Peer(PATH, spec=spec, payload={"contents": PROMPT}, query=b"alt=json", headers=[
            (b"x-resumable", b"0"), (b"x-native-array-error-counted", b"1"), (b"x-native-array-provider-code", b"599")])
        counter = ProxyStats()
        original_charge = counter.add_error
        writes = []

        def charge():
            writes.append(None)
            if end == "failed-counter" and len(writes) == 1:
                raise RuntimeError("fixture count failed")  # No positive receipt yet.
            original_charge()

        end_generation = RequestTrace.end_generation

        def release_lease(trace, outcome="succeeded", message=None):
            end_generation(trace, outcome, message)
            if end == "failed-observer" and outcome == "error":
                # After the original provider exception and physical close,
                # the admission owner propagates this different failure.
                raise RuntimeError("fixture generation observer failed")

        starts = []

        async def send(message):
            if message["type"] == "http.response.start":
                starts.append(message)
                if end == "failed-start":
                    raise OSError("start not sent")
            elif end == "failed-prefix" and message.get("body") == PREFIX:
                raise OSError("prefix not sent")

        baseline = generation_limiter.active, image_limiter.active
        with (patch.object(main, "stats", counter), patch.object(native, "stats", counter),
              patch.object(counter, "add_error", side_effect=charge),
              patch.object(RequestTrace, "end_generation", release_lease)):
            async with self.provider(lambda *_: httpx.Response(200, stream=stream, headers={
                "content-type": "application/json", "retry-after": "7"})) as attempts:
                task = asyncio.create_task(peer.run(send))
                try:
                    async with asyncio.timeout(3):
                        if end not in ("failed-start", "failed-prefix"):
                            await stream.reading.wait()
                            self.assertEqual(b"".join(m.get("body", b"") for m in peer.messages), PREFIX)
                            if end == "cancel":
                                task.cancel()
                            elif end == "drop":
                                await peer.drop()
                            else:
                                stream.finish.set()
                        await stream.closing.wait()
                        self.assertEqual((generation_limiter.active, image_limiter.active),
                                         (baseline[0] + 1, baseline[1] + 1))
                        start, = starts
                        headers = dict(start["headers"])
                        trace = request_registry.get(headers[b"x-trace-id"].decode())
                        self.assertNotIn("error_code", trace.snapshot())
                        if end == "drop-in-close":
                            await peer.drop()
                            await peer.scope["state"]["client_connection"].event.wait()
                        stream.release.set()
                        result, = await asyncio.gather(task, return_exceptions=True)
                finally:
                    stream.finish.set()
                    stream.release.set()
                    if not task.done():
                        task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
        self.assertIs(type(result), raised if raised else type(None))
        self.assertEqual((len(attempts), stream.closes, generation_limiter.active, image_limiter.active),
                         (1, 1, *baseline))
        self.assertEqual((counter.total_requests, counter.success_requests, counter.error_requests),
                         (1, int(success), int(not success)))
        self.assertEqual(len(writes), (2 if end == "failed-counter" else int(not success)))
        self.assertEqual((start["status"], headers[b"content-type"], headers[b"retry-after"]),
                         (200, b"application/json", b"7"))
        self.assertFalse(any(b"counted" in key or b"provider-code" in key for key in headers))
        self.assertEqual(b"".join(m.get("body", b"") for m in peer.messages), wire)
        self.assertEqual(any(m["type"] == "http.response.body" and not m.get("more_body") for m in peer.messages),
                         success)
        self.assertEqual((trace.snapshot().get("error_code"), trace.snapshot()["active"]), (code, False))

    async def test_after_commit_only_an_actual_typed_provider_error_sets_a_code(self):
        for spec in ("2.3", "2.4"):
            for val, code in ((b"429", 429), (b"499", 499), (b'"429"', None), (b"true", None), (b"799", None)):
                with self.subTest(spec=spec, val=val):
                    await self.check_array(spec, QUOTA.replace(b"429", val), raised=native.NativeStreamError, code=code)
            for tail in (b"", b"]"):
                await self.check_array(spec, tail, raised=IncompleteResponseError, wire=PREFIX + tail)
            for error in (OSError, TimeoutError, httpx.ReadError):
                raised = ClientDisconnect if spec == "2.4" and issubclass(error, OSError) else error
                await self.check_array(spec, error("offline provider read"), raised=raised)

    async def test_counter_fallback_close_and_real_peer_outcomes(self):
        for spec in ("2.3", "2.4"):
            await self.check_array(spec, TERMINAL, success=True, wire=PREFIX + TERMINAL)
            for end in ("failed-start", "failed-prefix"):
                await self.check_array(spec, TERMINAL, end=end, wire=b"", raised=ClientDisconnect if spec == "2.4" else OSError)
            await self.check_array(spec, QUOTA, end="drop")
            await self.check_array(spec, QUOTA, end="cancel", raised=asyncio.CancelledError)
            await self.check_array(spec, QUOTA, end="drop-in-close", raised=native.NativeStreamError)
            for end in ("failed-counter", "failed-close", "failed-observer"):
                await self.check_array(spec, QUOTA, end=end, raised=RuntimeError)
