"""Native JSON generation follows its sole client; streamed bodies retain ownership."""
import asyncio
import json
import unittest
from unittest.mock import patch

from fastapi.responses import JSONResponse, StreamingResponse
from starlette.requests import ClientDisconnect, Request

from admission import generation_limiter
from asgi_peer import Peer
from credential_manager import credential_manager
from logger import ProxyStats
from main import app
from middleware import StatsMiddleware
from protocol_errors import native_error
from request_tracking import current_trace, request_registry
from routes import gemini_native
from upstreams import cookie_native, native_passthrough


class NativeDisconnectTests(unittest.IsolatedAsyncioTestCase):
    async def _request(self, *, channel, action, stream=False):
        disconnect = asyncio.Event()
        release, entered, closed = asyncio.Event(), asyncio.Event(), asyncio.Event()
        received = 0
        messages = []
        async def receive():
            nonlocal received
            received += 1
            if received == 1:
                return {"type": "http.request", "body": b'{"contents":[{"parts":[{"text":"hi"}]}]}',
                        "more_body": False}
            await disconnect.wait()
            return {"type": "http.disconnect"}

        async def send(message):
            messages.append(message)

        async def upstream(*args, **kwargs):
            if stream:
                async def body():
                    yield b'[{"candidates":[]}]'
                return StreamingResponse(body(), media_type="application/json")
            try:
                entered.set()
                await release.wait()
                return JSONResponse({"late": True})
            finally:
                closed.set()

        path = f"/v1beta/models/gemini-2.5-flash:{action}"
        scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"},
                 "http_version": "1.1", "method": "POST", "scheme": "http", "path": path,
                 "raw_path": path.encode(), "query_string": b"alt=json", "server": ("test", 80),
                 "client": ("test", 1), "root_path": "", "headers": [
                     (b"content-type", b"application/json"), (b"x-goog-api-key", b"test-key")]}
        cookie = channel == "cookie"
        initial = generation_limiter.active
        with (patch.object(app.state.express_key_manager, "get_total_keys", return_value=int(not cookie)),
              patch.object(credential_manager, "has_cookie_record", return_value=cookie),
              patch.object(gemini_native.app_state, "get_channel_mode", return_value="web_proxy" if cookie else "api_key"),
              patch.object(cookie_native if cookie else native_passthrough,
                           "_handle_native_request_impl" if cookie else "_passthrough_request_impl", upstream)):
            if stream:
                # A successful handoff retains the leased array body through
                # ASGI delivery. The cancellation helper must not consume it.
                await asyncio.wait_for(app(scope, receive, send), 1)
            else:
                task = asyncio.create_task(app(scope, receive, send))
                try:
                    await asyncio.wait_for(entered.wait(), 1)
                    self.assertEqual(generation_limiter.active, initial + 1)
                    disconnect.set()
                    await asyncio.wait_for(scope["state"]["client_connection"].event.wait(), 1)
                    await asyncio.wait_for(closed.wait(), .4)
                finally:
                    release.set()
                    await asyncio.wait_for(task, 1)
                self.assertEqual(received, 2, "only the middleware reads http.disconnect")
        self.assertEqual(generation_limiter.active, initial)
        self.assertEqual([m["status"] for m in messages if m["type"] == "http.response.start"],
                         [200 if stream else 499])
        result = json.loads(b"".join(m["body"] for m in messages if m["type"] == "http.response.body"))
        if stream:
            self.assertEqual(result, [{"candidates": []}])
        else:
            self.assertEqual((result["error"]["code"], result["error"]["status"]), (499, "CANCELLED"))
            trace_id = dict(messages[0]["headers"])[b"x-trace-id"].decode()
            trace = request_registry.get(trace_id).snapshot()
            # The ASGI sender may silently discard this local response. Its
            # status is not evidence that the cancelled upstream returned 499.
            self.assertEqual((trace["connection"], trace["outcome"], trace.get("error_code"),
                              trace["http_status"], trace["sent_bytes"]), ("disconnected", "cancelled", None, 499, 0))

    async def test_direct_native_disconnect_cancels_operation_and_releases_lease(self):
        for channel, action in (("express", "generateContent"), ("cookie", "generateContent"),
                                ("express", "countTokens"), ("express", "embedContent"),
                                ("express", "streamGenerateContent"), ("cookie", "streamGenerateContent")):
            with self.subTest(channel=channel, action=action):
                await self._request(channel=channel, action=action)

    async def test_json_array_stream_keeps_ownership_of_response(self):
        for channel in ("express", "cookie"):
            with self.subTest(channel=channel):
                await self._request(channel=channel, action="streamGenerateContent", stream=True)

    async def test_same_499_without_selected_local_receipt_keeps_failure_even_on_a_gone_peer(self):
        for source in ("upstream response", "setup exception"):
            with self.subTest(source=source):
                await self.check_late_loss(source)

    async def check_late_loss(self, source):
        path = "/v1beta/models/gemini-2.5-flash:generateContent"
        peer = Peer(path, payload={}, headers=[(b"x-local-disconnect-response", b"true")])
        selected, dispatch = asyncio.Event(), asyncio.Event()
        owner = None

        async def provider_response(scope, receive, send):
            nonlocal owner
            await receive()
            owner = current_trace.get()
            if source == "setup exception":
                async def operation():
                    self.assertFalse(scope["state"]["client_connection"].disconnected)
                    raise ClientDisconnect()  # adapter signal, not this downstream peer

                response = await gemini_native._run_direct(Request(scope, receive), operation)
            else:
                response = native_error(499, "客户端已断开连接，请求已取消。")
            selected.set()
            await dispatch.wait()
            await response(scope, receive, send)

        counter = ProxyStats()
        app = StatsMiddleware(provider_response, counter)
        sends = []

        async def send(message):
            sends.append(message)

        task = asyncio.create_task(app(peer.scope, peer.receive, send))
        try:
            await asyncio.wait_for(selected.wait(), 1)
            await peer.drop()
            await asyncio.wait_for(peer.scope["state"]["client_connection"].event.wait(), 1)
            self.assertEqual(owner.snapshot()["outcome"], "cancelled")
        finally:
            dispatch.set()
            await asyncio.wait_for(task, 1)
        result = owner.snapshot()
        self.assertEqual((result["connection"], result["http_status"], result["outcome"],
                          result["error_code"], result["sent_bytes"]), ("disconnected", 499, "error", 499, 0))
        self.assertEqual(counter.get_json_stats()["error"], 1)
        self.assertEqual(json.loads(sends[-1]["body"])["error"]["status"], "CANCELLED")
