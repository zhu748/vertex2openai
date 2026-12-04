"""Buffered OpenAI delivery ends at its first DONE, not transport EOF."""
import asyncio
import json
import time
import unittest
from unittest.mock import AsyncMock, patch

import httpx
from fastapi.responses import StreamingResponse

from admission import ManagedStreamingResponse, generation_limiter
import channel_dispatch
from main import app
import resumable
from routes import chat_api
from stream_cleanup import await_owned_close


PATH = "/v1/chat/completions"
REQUEST = {"model": "gemini-test", "stream": True, "messages": [{"role": "user", "content": "hello"}]}
FINISH = {"choices": [{"index": 0, "finish_reason": "stop", "delta": {"content": "ok"}}]}
FINISH_FRAME = f"data: {json.dumps(FINISH)}\n\n"


def wire_data(text):
    values = [line[6:] for line in text.splitlines() if line.startswith("data: ")]
    return [value if value == "[DONE]" else json.loads(value) for value in values]


class BufferTerminalTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.store = resumable.ResumableStore()
        self.addAsyncCleanup(self.store.aclose)
        self.enterContext(patch.object(chat_api, "resumable_store", self.store))
        self.enterContext(patch.object(chat_api, "resumable_enabled", return_value=True))
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://test",
                                        headers={"Authorization": "Bearer test-key"})
        self.addAsyncCleanup(self.client.aclose)

    async def check_terminal(self, code):
        closed = asyncio.Event()
        read_beyond_terminal = []
        async def source():
            try:
                if code:
                    yield f'data: {{"error":{{"code":{code},"message":"busy"}}}}\n\n'
                else:
                    yield 'data: {"choices":[{"index":0,"finish_reason":"stop","delta":{}}]}\n\n'
                yield "event: message\ndata: [DONE]\n\n"
                read_beyond_terminal.append(True)
                # A transport cleanup/trailer must not invalidate the result.
                await asyncio.Event().wait()
            finally:
                closed.set()

        path = "/v1/chat/completions"
        body = {"model": "gemini-test", "stream": True, "messages": [{"role": "user", "content": "hello"}]}
        baseline = generation_limiter.active
        with patch.object(channel_dispatch, "_dispatch_upstream", return_value=StreamingResponse(
                source(), media_type="text/event-stream")) as dispatch, \
             patch.object(resumable, "request_timeout_seconds", return_value=.1):
            first = await asyncio.wait_for(self.client.post(path, json=body), 2)
            rid = first.headers["x-resume-id"]
            record = (await self.client.get("/v1/resumable/" + rid)).json()
            replay = await self.client.post(path, json=body, headers={"Last-Event-ID": f"{rid}:0"})
            await asyncio.wait_for(closed.wait(), 1)
            self.assertEqual(first.text.count("[DONE]"), 1)
            self.assertEqual(replay.text.count("[DONE]"), 1)
            # IDs are random hex and can legitimately include "504". Compare
            # the actual event data, including the absence of a second error.
            def data_events(response):
                return [json.loads(line[6:]) for line in response.text.splitlines()
                        if line.startswith("data: ") and line != "data: [DONE]"]

            self.assertEqual(data_events(first), [
                {"error": {"code": code, "message": "busy"}} if code else
                {"choices": [{"index": 0, "finish_reason": "stop", "delta": {}}]}
            ])
            self.assertEqual(data_events(replay), [])
            self.assertEqual([e["seq"] for e in record["events"]], [0, 1])
            self.assertTrue(record["done"])
            self.assertEqual(record["status"], "error" if code else "done")
            buf = await self.store.get_exact(rid)
            self.assertEqual(buf.status_code, code or 200)
            self.assertEqual(buf.owner_trace.data["outcome"], "error" if code else "succeeded")
            self.assertEqual(generation_limiter.active, baseline)
            self.assertFalse(read_beyond_terminal)
            dispatch.assert_awaited_once()

    async def test_buffered_terminal_no_late_timeout_or_false_cancellation(self):
        await self.check_terminal(0)

    async def test_buffered_terminal_does_not_replace_existing_error(self):
        await self.check_terminal(429)

    async def test_poll_settled_while_close_is_pending_and_after_cleanup_timeout(self):
        closing = asyncio.Event()
        closed = asyncio.Event()
        async def source():
            try:
                yield "data: [DONE]\n\n"
            finally:
                closing.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    closed.set()

        body = {"model": "gemini-test", "stream": True, "messages": []}
        with patch.object(channel_dispatch, "_dispatch_upstream", return_value=StreamingResponse(
                source(), media_type="text/event-stream")), \
             patch.object(resumable, "SETUP_CLOSE_TIMEOUT_SECONDS", .08), \
             patch.object(resumable, "request_timeout_seconds", return_value=2):
            response = await asyncio.wait_for(self.client.post("/v1/chat/completions", json=body), .8)
            rid = response.headers["x-resume-id"]
            await asyncio.wait_for(closing.wait(), .5)
            async def poll():
                doc = (await self.client.get("/v1/resumable/" + rid)).json()
                self.assertTrue(doc["done"])
                self.assertEqual(doc["status"], "done")
                self.assertEqual(len(doc["events"]), 1)
                self.assertIn("[DONE]", doc["events"][0]["data"])
            await poll()
            await asyncio.wait_for(closed.wait(), .5)
            await poll()
            self.assertEqual((await self.store.get_exact(rid)).owner_trace.data["outcome"], "succeeded")

    async def _check_dispatched_terminal(self, code):
        """Exercise the real dispatcher, not a replacement in the replay route."""
        unwinding, release_body, closing, release_close = (asyncio.Event() for _ in range(4))
        closes = 0
        error = {"error": {"code": code, "message": "provider busy"}} if code else None

        async def frames():
            try:
                yield FINISH_FRAME
                if error is None:
                    channel_dispatch.stats.add_success()
                else:
                    channel_dispatch.stats.add_error()
                    yield f"data: {json.dumps(error)}\n\n"
                yield resumable.DONE_FRAME.encode()
            finally:
                unwinding.set()
                # Emulate a real physical close inside the probe's EOF pull.
                # Its owner remains alive even after the probe is cancelled.
                await await_owned_close(release_body.wait())

        async def close_transport():
            nonlocal closes
            closes += 1
            closing.set()
            await release_close.wait()

        adapter = AsyncMock(return_value=ManagedStreamingResponse(frames(), cleanup=close_transport))
        baseline = generation_limiter.active
        stats_before = channel_dispatch.stats.get_json_stats()
        with (patch.object(channel_dispatch.express_upstream, "chat_completions", adapter),
              patch.object(channel_dispatch.app_state, "get_channel_mode", return_value="api_key"),
              patch.object(channel_dispatch.app_state, "is_web_proxy_enabled", return_value=False),
              patch.object(resumable, "request_timeout_seconds", return_value=.12),
              patch.object(channel_dispatch, "request_timeout_seconds", return_value=.12),
              patch.object(channel_dispatch, "_TERMINAL_FINALIZE_TIMEOUT_SECONDS", .35)):
            initial = asyncio.create_task(self.client.post(PATH, json=REQUEST))
            try:
                await asyncio.wait_for(unwinding.wait(), 1)
                rid, = self.store._buffers
                buf = await self.store.get_exact(rid)
                # Let the actual deadline and a concurrent sweep pass while
                # natural EOF is still unproved. Neither may replace this DONE.
                await asyncio.sleep(max(0, buf.deadline_monotonic - time.monotonic()) + .01)
                self.assertEqual(await self.store.sweep(), 0)
                first = await asyncio.wait_for(asyncio.shield(initial), 1)
                self.assertEqual(first.status_code, 200)
                self.assertEqual(first.headers["x-resume-id"], rid)
                poll = await self.client.get("/v1/resumable/" + rid)
                resumed = await self.client.post(PATH, json=REQUEST, headers={"Last-Event-ID": f"{rid}:0"})
                expected = [FINISH, *([error] if error else []), "[DONE]"]
                self.assertEqual(wire_data(first.text), expected)
                self.assertEqual(wire_data("".join(item["data"] for item in poll.json()["events"])), expected)
                self.assertEqual(wire_data(resumed.text), expected[1:])
                self.assertEqual(resumed.headers["x-resume-id"], rid)
                self.assertTrue(poll.json()["done"])
                self.assertEqual(poll.json()["status"], "error" if error else "done")
                self.assertEqual(buf.status_code, code or 200)
                self.assertEqual([item["seq"] for item in poll.json()["events"]], list(range(len(expected))))
                stats_after = channel_dispatch.stats.get_json_stats()
                for key, delta in (("success", int(not error)), ("error", int(bool(error)))):
                    self.assertEqual(stats_after[key] - stats_before[key], delta)
                self.assertEqual(generation_limiter.active, baseline + 1)
                self.assertFalse(closing.is_set())

                release_body.set()
                await asyncio.wait_for(closing.wait(), 1)
                # A successful ordinary retry could start fresh after close;
                # before close it must not steal this generation's slot.
                with patch.object(resumable, "SETUP_CLOSE_TIMEOUT_SECONDS", .02):
                    duplicate = await self.client.post(PATH, json=REQUEST)
                self.assertEqual(duplicate.status_code, 503)
                adapter.assert_awaited_once()
                self.assertEqual(generation_limiter.active, baseline + 1)
            finally:
                release_body.set()
                release_close.set()
                await asyncio.gather(initial, return_exceptions=True)
                await asyncio.wait_for(self.store.aclose(), 1)
        self.assertEqual(generation_limiter.active, baseline)
        self.assertEqual(closes, 1)

    async def test_dispatched_done_beats_deadline_without_releasing_physical_owner(self):
        await self._check_dispatched_terminal(None)

    async def test_dispatched_done_does_not_replace_prior_provider_error(self):
        await self._check_dispatched_terminal(429)

    async def test_finish_reason_without_timely_done_still_times_out(self):
        for late_done in (False, True):
            for buffered in (False, True):
                with self.subTest(late_done=late_done, buffered=buffered):
                    entered, release, closed = (asyncio.Event() for _ in range(3))
                    offered_late = False

                    async def frames():
                        nonlocal offered_late
                        try:
                            yield FINISH_FRAME
                            entered.set()
                            try:
                                await release.wait()
                            except asyncio.CancelledError:
                                if late_done:
                                    offered_late = True
                                    yield resumable.DONE_FRAME
                                else:
                                    raise
                        finally:
                            closed.set()

                    adapter = AsyncMock(return_value=StreamingResponse(frames()))
                    with (patch.object(channel_dispatch.express_upstream, "chat_completions", adapter),
                          patch.object(channel_dispatch.app_state, "get_channel_mode", return_value="api_key"),
                          patch.object(channel_dispatch.app_state, "is_web_proxy_enabled", return_value=False),
                          patch.object(resumable, "request_timeout_seconds", return_value=.12),
                          patch.object(channel_dispatch, "request_timeout_seconds", return_value=.12)):
                        # Keep the two buffered requests in independent receipts.
                        body = {**REQUEST, "messages": [
                            {"role": "user", "content": f"late={late_done} buffered={buffered}"}]}
                        header = {"X-Resumable": "true" if buffered else "false"}
                        call = asyncio.create_task(self.client.post(PATH, json=body, headers=header))
                        try:
                            await asyncio.wait_for(entered.wait(), 1)
                            result = await asyncio.wait_for(asyncio.shield(call), 1)
                            partial, failure, done = wire_data(result.text)
                            self.assertEqual(partial, FINISH)
                            self.assertEqual(failure["error"]["code"], 504)
                            self.assertEqual(done, "[DONE]")
                            await asyncio.wait_for(closed.wait(), 1)
                            self.assertEqual(offered_late, late_done)
                            adapter.assert_awaited_once()
                        finally:
                            release.set()
                            await asyncio.gather(call, return_exceptions=True)
