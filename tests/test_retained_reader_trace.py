"""A discarded local reader response is not a retained generation failure."""
import asyncio
from contextlib import asynccontextmanager
import gc
import json
import threading
from types import SimpleNamespace
from unittest.mock import patch
from weakref import ref

from google import genai
import httpx
from starlette.requests import HTTPConnection, Request

import json_encoding
from admission import generation_limiter
from http_io import BoundedAsyncClient
from http_options import get_http_options
from logger import stats
from request_tracking import current_trace
from resumable import ResumableStore
from routes import chat_api
from test_native_sse_setup_peer_ownership import PhysicalBody, body, observed
from test_replay_http_delivery import Peer
from test_schema_contract_fidelity import MODEL, SchemaRouteHarness
from upstreams import cookie_delivery, express_sdk


PATH = "/v1/chat/completions"
PROMPT = {"model": MODEL, "stream": False, "messages": [{"role": "user", "content": "Summarize the report."}]}
TEXT = "The report is ready."
PROVIDER_ERROR = "Ordinary provider response."


async def _wait_readers(buf, count):
    async with asyncio.timeout(2):
        while len(buf.clients) != count:
            await asyncio.sleep(.005)


def _counters():
    snapshot = stats.get_json_stats()
    return tuple(snapshot[key] for key in ("total", "success", "error", "retries"))


def test_chat_detachment_keeps_custom_request_and_standalone_metadata():
    class CustomRequest(Request):
        pass

    for request in (CustomRequest({"type": "http"}), SimpleNamespace(marker=object())):
        assert chat_api._detach_chat_request(request)._request is request


class RetainedJSONReaderTraceTests(SchemaRouteHarness):
    async def test_departed_reader_request_is_collectable_while_the_generation_owns_the_body(self):
        self.settings.update(resumable_enabled=True, resumable_disconnect_grace_seconds=5,
                             request_timeout_seconds=10, request_diagnostics=False)
        detach = chat_api._detach_chat_request
        original = []

        def observe(request):
            self.assertIs(type(request), Request)
            self.assertTrue({"_body", "_json"} <= vars(request).keys())
            owner = detach(request)
            self.assertIs(type(owner._request), HTTPConnection)
            self.assertIs(owner.scope, request.scope)
            self.assertEqual(owner.scope["route"].path, PATH)
            original.append(ref(request))
            return owner

        def reader_left():
            (request_ref,) = original
            gc.collect()
            self.assertIsNone(request_ref())

        with patch.object(chat_api, "_detach_chat_request", observe):
            await self.check_retained("express", "2.4", 200, "initial", reader_left=reader_left)

    async def test_producer_response_is_collectable_during_real_receipt_sizing(self):
        self.settings.update(resumable_enabled=True, request_diagnostics=False, request_timeout_seconds=30)
        report = "The local observatory recorded a mild afternoon. " * 1500
        self.reply = {"text": report}
        store = ResumableStore()
        self.addAsyncCleanup(store.aclose)
        loop = asyncio.get_running_loop()
        sizing, release = asyncio.Event(), threading.Event()
        producer = []
        call, worker = chat_api._call_upstream, json_encoding._size_worker

        async def observe(*args):
            response = await call(*args)
            producer.append(ref(response))  # Keep no response or bytes in the observer.
            return response

        def gated_worker(payload, reservation):
            loop.call_soon_threadsafe(sizing.set)
            if not release.wait(10):
                reservation.release()
                raise AssertionError("receipt sizing gate was not released")
            return worker(payload, reservation)

        headers = {"X-Resumable": "true", "Idempotency-Key": "retained-observatory-report"}
        with (patch.object(chat_api, "_call_upstream", observe), patch.object(chat_api, "resumable_store", store),
              patch.object(json_encoding, "_size_worker", gated_worker)):
            pending = asyncio.create_task(self.client.post(PATH, json=PROMPT, headers=headers))
            try:
                await observed(sizing)
                (response_ref,) = producer
                (buffer,) = store._buffers.values()
                self.assertFalse(buffer.done or pending.done())
                gc.collect()
                self.assertIsNone(response_ref())
            finally:
                release.set()
                first = await asyncio.wait_for(pending, 5)
            self.assertEqual(first.status_code, 200)
            replay = await self.client.post(PATH, json=PROMPT, headers={**headers, "X-Resume-Id": buffer.id})
            self.assertEqual((replay.status_code, replay.headers["x-resumable-replay"], replay.content),
                             (200, "1", first.content))
            payload = first.json()
            self.assertEqual(payload["choices"][0]["message"]["content"], report)
            self.assertEqual(buffer.bytes_stored, len(json.dumps(payload, ensure_ascii=False).encode("utf-8")))
            self.assertEqual(len(self.sent), 1)

    async def test_only_initial_local_reader_499_cannot_settle_the_generation(self):
        self.settings.update(resumable_enabled=True, resumable_disconnect_grace_seconds=5,
                             request_timeout_seconds=10, retry_max=1, retry_backoff_seconds=0, retry_jitter_seconds=0)
        cases = ((200, "initial"), (200, "follower"), (429, "initial"), (499, "initial"), (499, "connected"))
        for adapter in ("express", "cookie"):
            self.channel = "web_proxy" if adapter == "cookie" else "api_key"
            for spec in ("2.3", "2.4"):
                for diagnostics in (False, True):
                    self.settings["request_diagnostics"] = diagnostics
                    for status, lost in cases:
                        with self.subTest(adapter=adapter, spec=spec, diagnostics=diagnostics, status=status, lost=lost):
                            await self.check_retained(adapter, spec, status, lost)

    async def check_retained(self, adapter, spec, status, lost, *, reader_left=None):
        if status == 200:
            result = {"candidates": [{"content": {"role": "model", "parts": [{"text": TEXT}]}, "finishReason": "STOP"}]}
            if adapter == "cookie":
                result = {"results": [{"data": result}]}
        else:
            result = {"error": {"code": status, "message": PROVIDER_ERROR,
                                "status": "RESOURCE_EXHAUSTED" if status == 429 else "CANCELLED"}}
        source = PhysicalBody((json.dumps(result).encode(),), gated=True)
        owners, tasks = [], []
        store = ResumableStore()
        initial = Peer(PATH, spec=spec, payload=PROMPT, headers=[(b"x-resumable", b"true")])

        def provider(_request):
            owners.append(current_trace.get())
            headers = {"content-type": "application/json"}
            if status == 429:
                headers["retry-after"] = "42"
            return httpx.Response(status, stream=source, headers=headers)

        transport = httpx.MockTransport(provider)
        options = get_http_options(base_url="https://offline.invalid", proxy_url="")
        options.async_client_args = dict(options.async_client_args, transport=transport)
        sdk = genai.Client(vertexai=True, api_key="offline-fixture", http_options=options)
        baseline, active = _counters(), generation_limiter.active
        async with BoundedAsyncClient(transport=transport) as cookie:
            @asynccontextmanager
            async def open_studio(*_args, **_kwargs):
                yield cookie

            with (patch.object(cookie_delivery, "open_upstream_client", open_studio),
                  patch.object(express_sdk, "get_pooled_express_client", return_value=sdk),
                  patch.object(chat_api, "resumable_store", store)):
                try:
                    tasks.append(asyncio.create_task(initial.run()))
                    await observed(source.closing)
                    owner, = owners
                    buf = await store.get_exact(owner.snapshot()["generation_id"])
                    follower = None
                    if lost != "connected":
                        follower = Peer(PATH, spec=spec, payload=PROMPT,
                                        headers=[(b"x-resume-id", buf.id.encode())])
                        tasks.append(asyncio.create_task(follower.run()))
                        await _wait_readers(buf, 2)
                        abandoned = initial if lost == "initial" else follower
                        await abandoned.drop()
                        await asyncio.wait_for(asyncio.shield(tasks[0 if lost == "initial" else 1]), 2)
                        self.assertEqual(abandoned.messages, [])
                        self.assertEqual(abandoned.discarded[0]["status"], 499)
                        self.assertIn(b"client_closed_request", abandoned.discarded[1]["body"])
                        if reader_left is not None:
                            reader_left()
                    self.assertEqual((buf.done, generation_limiter.active, source.close_count),
                                     (False, active + 1, 1))
                    source.release.set()
                    await asyncio.wait_for(asyncio.gather(*tasks), 2)
                    self.assertTrue(source.closed.is_set())
                    self.assertEqual((len(owners), generation_limiter.active, source.close_count), (1, active, 1))
                    winner = follower if lost == "initial" else initial
                    self.assertEqual((winner.messages[0]["status"], buf.status, buf.fully_delivered),
                                     (status, "done" if status == 200 else "error", True))
                    self.assertIn((TEXT if status == 200 else PROVIDER_ERROR).encode(), body(winner))
                    if status == 429:
                        self.assertEqual(dict(winner.messages[0]["headers"])[b"retry-after"], b"42")
                    snap = owner.snapshot(detail=True)
                    expected_code = None if status == 200 or (lost == "initial" and adapter == "express") else status
                    outcome = "succeeded" if status == 200 else "error"
                    self.assertEqual((snap["attempts"], snap["retries"], snap["outcome"], snap.get("error_code")),
                                     (1, 0, outcome, expected_code))
                    self.assertEqual([e["message"] for e in snap["events"] if e["kind"] == "generation_end"],
                                     [f"上游生成结束：{outcome}。"])
                    self.assertEqual(snap["http_status"], 499 if lost == "initial" else status)
                    error_events = [e["message"] for e in snap["events"] if e["kind"] == "error"]
                    if lost == "initial":
                        self.assertNotIn("请求失败：HTTP 499", error_events)
                        if adapter == "express" and status != 200:
                            self.assertIn(PROVIDER_ERROR, snap["last_error"])
                    elif status == 499:
                        self.assertIn("请求失败：HTTP 499", error_events)
                    self.assertEqual(tuple(after - before for before, after in zip(baseline, _counters(), strict=True)),
                                     (1 if lost == "connected" else 2, int(status == 200),
                                      int(status != 200) + int(lost != "connected"), 0))
                finally:
                    source.release.set()
                    for task in tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
                    await store.aclose()
                    await sdk.aio.aclose()
                    sdk.close()
