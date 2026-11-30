"""A parked fake-stream heartbeat can outlive the whole SDK call it owns."""
import asyncio
import gc
import json
from unittest.mock import patch

import httpx
from google import genai

from admission import generation_limiter
from http_options import get_http_options
from request_tracking import current_trace
from streaming import HEARTBEAT_FRAME
from test_native_sdk_sse_keepalive import MODEL, NativeSDKHarness
from test_native_sse_setup_peer_ownership import PhysicalBody, body, observed
from test_replay_http_delivery import Peer
from upstreams import express_sdk


PATH = "/v1/chat/completions"
REQUEST = {"model": MODEL, "stream": True, "messages": [{"role": "user", "content": "Summarize the city report."}]}
TEXT = "The city report is ready."
GOOD = {"candidates": [{"finishReason": "STOP", "content": {"role": "model", "parts": [{"text": TEXT}]}}]}
BUSY = {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED", "message": "The provider is temporarily busy."}}


class FakeSDKTaskDrainTests(NativeSDKHarness):
    async def check_task(self, spec, *, disconnect, error, pending=False):
        self.settings.update(fake_streaming=True, fake_streaming_interval=1, retry_max=0, request_diagnostics=False)
        payload = BUSY if error else GOOD
        physical = PhysicalBody((json.dumps(payload).encode(),), gated=True)
        tasks, traces, unhandled = [], [], []
        send_parked, release_send = asyncio.Event(), asyncio.Event()
        heartbeats = 0

        def provider(request):
            self.assertTrue(request.url.path.endswith(":generateContent"))
            tasks.append(asyncio.current_task())
            traces.append(current_trace.get())
            return httpx.Response(429 if error else 200, headers={"content-type": "application/json"}, stream=physical)

        async def send(message):
            nonlocal heartbeats
            if message.get("body") == HEARTBEAT_FRAME.encode():
                heartbeats += 1
                if heartbeats == 2:
                    # The relay emits the first heartbeat; this second one is
                    # the fake generator's own yield with the SDK Task alive.
                    send_parked.set()
                    await release_send.wait()

        options = get_http_options(proxy_url="")
        options.async_client_args = dict(options.async_client_args, transport=httpx.MockTransport(provider))
        sdk = genai.Client(enterprise=True, api_key="offline-fixture", http_options=options)
        self.addCleanup(sdk.close)
        self.addAsyncCleanup(sdk.aio.aclose)
        peer = Peer(PATH, payload=REQUEST, spec=spec, headers=[(b"x-resumable", b"false")])
        loop = asyncio.get_running_loop()
        previous_handler = loop.get_exception_handler()
        loop.set_exception_handler(lambda _, info: unhandled.append((info["message"], type(info.get("exception")))))
        baseline = generation_limiter.active

        try:
            with patch.object(express_sdk, "get_pooled_express_client", return_value=sdk):
                sender = asyncio.create_task(peer.run(send))
                try:
                    await observed(send_parked)
                    await observed(physical.closing)
                    self.assertEqual((len(tasks), physical.close_count, generation_limiter.active), (1, 1, baseline + 1))
                    child = tasks[0]
                    if not pending:
                        physical.release.set()
                        # Observe completion, without retrieving the result or
                        # exception which the generator is responsible for.
                        done, _ = await asyncio.wait({child}, timeout=2)
                        self.assertTrue(done)
                        done.clear()
                        self.assertFalse(child.cancelled())
                        self.assertTrue(physical.closed.is_set())
                    if disconnect:
                        await peer.drop()
                        await observed(peer.scope["state"]["client_connection"].event)
                    if pending:
                        # Let the existing pending-task cleanup start before
                        # releasing the socket; this is not the raced done case.
                        async with asyncio.timeout(2):
                            while not child.cancelling():
                                await asyncio.sleep(0.001)
                        self.assertFalse(child.done())
                        self.assertFalse(sender.done())
                        self.assertEqual(generation_limiter.active, baseline + 1)
                        physical.release.set()
                    release_send.set()
                    await asyncio.wait_for(sender, 2)
                    self.assertEqual((len(tasks), physical.close_count, generation_limiter.active), (1, 1, baseline))
                    self.assertTrue(physical.closed.is_set())
                    trace = traces[0].snapshot()
                    self.assertEqual((trace["attempts"], trace["retries"]), (1, 0))
                    self.assertEqual(trace["outcome"], "cancelled" if disconnect else "error" if error else "succeeded")
                    wire = body(peer)
                    frames = [json.loads(line[6:]) for line in wire.splitlines()
                              if line.startswith(b"data: ") and line != b"data: [DONE]"]
                    codes = [frame["error"]["code"] for frame in frames if "error" in frame]
                    content = "".join(choice["delta"].get("content") or "" for frame in frames
                                      for choice in frame.get("choices", ()))
                    self.assertEqual(wire.count(b"data: [DONE]"), int(not disconnect))
                    self.assertEqual(codes, [429] if error and not disconnect else [])
                    self.assertEqual(content, TEXT if not error and not disconnect else "")
                    tasks.clear()
                    del child
                    gc.collect()
                    await asyncio.sleep(0)
                    self.assertEqual(unhandled, [])
                finally:
                    physical.release.set()
                    release_send.set()
                    if not sender.done():
                        sender.cancel()
                    await asyncio.gather(sender, return_exceptions=True)
        finally:
            loop.set_exception_handler(previous_handler)

    async def test_completed_call_and_peer_loss_do_not_leave_an_unobserved_error(self):
        for spec in ("2.3", "2.4"):
            for disconnect in (False, True):
                for error in (False, True):
                    with self.subTest(spec=spec, disconnect=disconnect, error=error):
                        await self.check_task(spec, disconnect=disconnect, error=error)

    async def test_peer_loss_while_sdk_transport_is_still_closing_joins_the_same_owner(self):
        for spec in ("2.3", "2.4"):
            with self.subTest(spec=spec):
                await self.check_task(spec, disconnect=True, error=True, pending=True)
