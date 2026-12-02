"""Bounded response admission must not change renderer selection or HTTP delivery."""
import asyncio
import threading
import unittest
from unittest import mock

from fastapi.responses import JSONResponse
from starlette.background import BackgroundTask

from asgi_peer import Peer
import json_encoding as encoding
from main import app
from resumable import ResumableStore
from routes import chat_api


def completion(count=48):
    words = (' hello', '中文', '"', '🌱', ' again', 'done')
    chosen = []
    for i in range(count):
        token, alternate = words[i % len(words)], words[(i + 2) % len(words)]
        chosen.append({"token": token, "bytes": list(token.encode()), "logprob": -0.25,
                       "top_logprobs": [{"token": alternate, "bytes": list(alternate.encode()), "logprob": -0.5}]})
    return {"object": "chat.completion", "model": "gemini-test", "choices": [
        {"index": 0, "message": {"role": "assistant", "content": "".join(row["token"] for row in chosen)},
         "finish_reason": "stop", "logprobs": {"content": chosen}}]}


class DenseResponseRender(unittest.IsolatedAsyncioTestCase):
    async def test_bounded_probe_preserves_inclusive_threshold_and_renderer_class(self):
        background = BackgroundTask(mock.AsyncMock())
        options = {"status_code": 201, "headers": {"X-Test-Receipt": "local"}, "background": background}
        run_worker = asyncio.to_thread

        async def submit(render, *args, **kwargs):
            # Once the inline probe has run, the worker owns that call's threshold.
            with mock.patch.object(encoding, "LARGE_RESPONSE_CHARS", 0):
                return await run_worker(render, *args, **kwargs)

        for dense, payload in ((False, {"a": ['中文"\n', True, None], 7: (1.25, "ok")}),
                               (True, completion())):
            estimate = encoding.estimate_json_chars(payload)
            expected = JSONResponse(payload, **options)
            for large in (False, True):
                with self.subTest(dense=dense, large=large):
                    threshold = estimate - int(large)
                    self.assertIs(encoding._response_exceeds_threshold(payload, threshold), None if dense else large)
                    with mock.patch.object(encoding, "LARGE_RESPONSE_CHARS", threshold), \
                            mock.patch.object(encoding.asyncio, "to_thread", wraps=submit) as thread:
                        result = await encoding.json_response_offloop(payload, **options)
                    self.assertEqual(thread.await_count, int(dense or large))
                    self.assertIs(type(result), encoding.LargeJSONResponse if large else JSONResponse)
                    self.assertEqual((result.body, result.status_code, result.raw_headers),
                                     (expected.body, expected.status_code, expected.raw_headers))
                    self.assertIs(result.background, background)

    async def test_dense_direct_renderer_still_rejects_nonfinite_json(self):
        payload = completion()
        payload["choices"][0]["logprobs"]["content"][0]["logprob"] = float("nan")
        self.assertLess(encoding.estimate_json_chars(payload), encoding.LARGE_RESPONSE_CHARS)
        with self.assertRaises(ValueError):
            await encoding.json_response_offloop(payload)

    async def test_cancelled_worker_stops_walking_and_checks_before_direct_render(self):
        loop = asyncio.get_running_loop()
        decide, build = encoding._response_exceeds_threshold, encoding._render_json_response
        for during_estimate in (True, False):
            with self.subTest(during_estimate=during_estimate):
                entered, stopped = asyncio.Event(), asyncio.Event()
                release = threading.Event()
                visited = []

                def pause():
                    loop.call_soon_threadsafe(entered.set)
                    if not release.wait(3):
                        raise AssertionError("test did not release the worker")

                class Tokens(list):
                    def __iter__(self):
                        for token in super().__iter__():
                            visited.append(token)
                            if during_estimate and len(visited) == 1:
                                pause()
                            yield token

                def decision(*args, cancel_render=None, **kwargs):
                    result = decide(*args, cancel_render=cancel_render, **kwargs)
                    if cancel_render is not None and not during_estimate:
                        pause()
                    return result

                def worker(*args, **kwargs):
                    try:
                        return build(*args, **kwargs)
                    finally:
                        loop.call_soon_threadsafe(stopped.set)

                tokens = Tokens(["hello", "world"] * encoding._RESPONSE_ESTIMATE_BATCH)
                with mock.patch.object(encoding, "_response_exceeds_threshold", decision), \
                        mock.patch.object(encoding, "_render_json_response", worker), \
                        mock.patch.object(JSONResponse, "render", side_effect=AssertionError("abandoned render")) as render:
                    task = asyncio.create_task(encoding.json_response_offloop({"tokens": tokens}))
                    try:
                        await asyncio.wait_for(entered.wait(), 2)
                        task.cancel()
                        with self.assertRaises(asyncio.CancelledError):
                            await task
                    finally:
                        release.set()
                        await asyncio.gather(task, return_exceptions=True)
                    await asyncio.wait_for(stopped.wait(), 2)
                    render.assert_not_called()
                if during_estimate:
                    self.assertGreater(len(visited), 0)
                    self.assertLessEqual(len(visited), encoding._RESPONSE_ESTIMATE_BATCH)
                else:
                    self.assertEqual(len(visited), len(tokens))

    async def test_mounted_chat_original_replay_and_poll_keep_dense_wire_and_receipt(self):
        store = ResumableStore()
        self.addAsyncCleanup(store.aclose)
        payload = completion(1400)
        upstream = JSONResponse(payload, status_code=201)
        request = {"model": "gemini-test", "messages": [{"role": "user", "content": "Hello"}],
                   "logprobs": True, "top_logprobs": 1, "stream": False}
        loop_thread = threading.get_ident()
        renders = []
        render = JSONResponse.render

        def observe(response, content):
            renders.append((type(response), threading.get_ident()))
            return render(response, content)

        with mock.patch.object(app.state, "express_key_manager", None), \
                mock.patch.object(chat_api, "_call_upstream", return_value=upstream) as call, \
                mock.patch.object(chat_api, "resumable_enabled", return_value=True), \
                mock.patch.object(chat_api, "resumable_store", store), \
                mock.patch.object(JSONResponse, "render", observe):
            original = Peer("/v1/chat/completions", payload=request)

            async def before_original_send(message):
                if message["type"] == "http.response.body":
                    buf = await store.get_exact(original.receipt)
                    self.assertFalse(buf.fully_delivered)

            await original.run(before_original_send)
            buf = await store.get_exact(original.receipt)
            self.assertTrue(buf.fully_delivered)
            replay = Peer("/v1/chat/completions", payload=request,
                          headers=[(b"x-resume-id", original.receipt.encode())])
            await replay.run()
            poll = Peer(f"/v1/resumable/{original.receipt}", method="GET", query=b"from=0&wait=0")
            await poll.run()
            call.assert_awaited_once()

        self.assertEqual([peer.messages[0]["status"] for peer in (original, replay, poll)], [201, 201, 200])
        self.assertEqual(original.receipt, replay.receipt)
        self.assertEqual(original.receipt, poll.receipt)
        self.assertEqual(dict(replay.messages[0]["headers"])[b"x-resumable-replay"], b"1")
        self.assertEqual(original.delivered_body, upstream.body)
        self.assertEqual(replay.delivered_body, upstream.body)
        expected_poll = {"id": original.receipt, "model": payload["model"], "kind": "json", "status": "done",
                         "error": None, "events": [], "next": 0, "done": True, "payload": payload, "status_code": 201}
        self.assertEqual(poll.delivered_body, JSONResponse(expected_poll).body)
        self.assertEqual([kind for kind, _ in renders], [JSONResponse] * 3)
        self.assertNotIn(loop_thread, [thread for _, thread in renders])
