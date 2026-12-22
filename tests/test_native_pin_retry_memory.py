"""Native Express remembers an actual rejected credential/path only for this call."""
import asyncio
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import httpx

import runtime_state
from admission import generation_limiter
from express_key_manager import ExpressKeyManager
from main import app
from request_tracking import current_trace, request_registry
from resumable import ResumableStore
from routes import gemini_native
from test_native_sdk_sse_keepalive import PADDING, NativeSDKHarness
from test_native_sse_setup_peer_ownership import PhysicalBody, body, observed
from asgi_peer import Peer
from upstreams import native_passthrough


MODEL = "gemini-2.5-flash"
PATH = f"/v1beta/models/{MODEL}"
REGION = "us-central1"
RAW = (b'{"contents":[{"role":"user","parts":[{"text":"Summarize the sales report."}]}], '
       b'"generationConfig":{"temperature":0.250000000000000000001}}')
GOOD = (b'{"candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"The report is ready.",'
        b'"thoughtSignature":"AQI="}]},"finishReason":"STOP"}]}')
SSE = b"data: " + GOOD + b"\n\n"
DIRECT_SSE = (PADDING + SSE, PADDING * 2 + SSE)
MISSING = {"error": {"code": 404, "status": "NOT_FOUND", "message": "Publisher Model was not found."}}
QUOTA = {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED", "message": "The project is at its request quota."}}


def respond(status, content, *, gated=False, media="application/json", headers=None):
    wire = json.dumps(content).encode() if isinstance(content, dict) else content
    physical = PhysicalBody((wire,), gated=gated)
    return httpx.Response(status, headers={"content-type": media, **(headers or {})}, stream=physical), physical


class NativePinRetryMemoryTests(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.settings.update(express_location=REGION, first_reply_timeout_seconds=0,
                             roundrobin=True, native_thinking_mode="request", resumable_enabled=True)
        self.store = ResumableStore()
        self.addAsyncCleanup(self.store.aclose)
        self.enterContext(patch.object(native_passthrough, "resumable_store", self.store))

    async def test_only_streams_negotiate_format_but_every_retry_forwards_the_query(self):
        original = "fields=a%2Fb&alt=sse&fields=p%20q&alt="
        for action, reply in (("countTokens", b'{"totalTokens":3}'),
                              ("embedContent", b'{"embedding":{"values":[0.5]}}'),
                              ("generateContent", GOOD), ("streamGenerateContent", SSE)):
            with self.subTest(action=action):
                stream = action == "streamGenerateContent"

                def provider(request, attempt):
                    if attempt == 1:
                        return respond(429, QUOTA, headers={"retry-after": "0"})[0]
                    return respond(200, reply, media="text/event-stream" if stream else "application/json")[0]

                with patch.object(native_passthrough, "parse_qs", wraps=native_passthrough.parse_qs) as parse:
                    async with self.provider(provider, retries=(1, 0, 0)) as requests:
                        result = await self.client.post(f"{PATH}:{action}?{original}", content=RAW,
                                                        headers={"content-type": "application/json", "x-resumable": "false"})
                self.assertEqual(result.status_code, 200)
                self.assertEqual([(r.url.query, r.content) for r in requests], [(original.encode(), RAW)] * 2)
                self.assertIn(result.content, DIRECT_SSE if stream else (reply,))
                self.assertEqual(parse.call_count, int(stream))

    async def test_rotations_skip_only_a_previously_rejected_credential_and_pin(self):
        modes = (("json", ":generateContent", GOOD, "application/json"),
                 ("array", ":streamGenerateContent", b"[" + GOOD + b"]", "application/json"),
                 ("direct", ":streamGenerateContent?alt=sse", SSE, "text/event-stream"),
                 ("retained", ":streamGenerateContent?alt=sse", SSE, "text/event-stream"))
        for mode, suffix, success, media in modes:
            for other_project in ("project-b", "project-a"):
                with self.subTest(mode=mode, other_project=other_project):
                    a, b = {"key": "offline-A", "project_id": "project-a"}, {"key": "offline-B", "project_id": other_project}
                    calls, closes = [], []
                    bare = 0

                    def provider(request, _attempt):
                        nonlocal bare
                        self.assertTrue(all(physical.close_count == 1 for physical in closes))
                        pinned = "/projects/" in request.url.path
                        calls.append((request.headers["x-goog-api-key"], pinned))
                        if pinned:
                            response, physical = respond(404, MISSING)
                        else:
                            bare += 1
                            response, physical = respond(429, QUOTA) if bare <= 3 else respond(200, success, media=media)
                        closes.append(physical)
                        return response

                    headers = {"content-type": "application/json", "x-resumable": "true" if mode == "retained" else "false"}
                    with (patch.object(app.state, "express_key_manager", ExpressKeyManager()),
                          patch.object(runtime_state.app_state, "get_express_keys", return_value=[a, b])):
                        async with self.provider(provider, retries=(3, 0, 0)) as requests:
                            result = await self.client.post(PATH + suffix, content=RAW, headers=headers)
                            fresh = await self.client.post(PATH + suffix, content=RAW,
                                                           headers={**headers, "x-resumable": "false"})
                    self.assertEqual((result.status_code, fresh.status_code), (200, 200))
                    self.assertEqual(calls, [("offline-A", True), ("offline-A", False), ("offline-B", True),
                                             ("offline-B", False), ("offline-A", False), ("offline-B", False),
                                             ("offline-A", True), ("offline-A", False)])
                    self.assertEqual([req.content for req in requests], [RAW] * 8)
                    self.assertEqual([physical.close_count for physical in closes], [1] * 8)
                    self.assertIn(f"/projects/{other_project}/locations/{REGION}/", requests[2].url.path)
                    trace = request_registry.get(result.headers["x-trace-id"]).snapshot()
                    repeat = request_registry.get(fresh.headers["x-trace-id"]).snapshot()
                    self.assertEqual((trace["attempts"], trace["retries"], trace["outcome"]), (6, 3, "succeeded"))
                    self.assertEqual((repeat["attempts"], repeat["retries"]), (2, 0))
                    if mode == "retained":
                        self.assertIn(b"id: " + result.headers["x-resume-id"].encode() + b":0\n" + SSE, result.content)
                    elif mode == "direct":
                        self.assertIn(result.content, DIRECT_SSE)
                    else:
                        self.assertEqual(result.content, success)

    async def check_project_update(self, spec, *, slow):
        with TemporaryDirectory() as directory, patch.object(runtime_state, "STATE_FILE", str(Path(directory) / "state.json")):
            state = runtime_state.AppState()
            state.set_express_keys([{"key": "offline-A", "project_id": "old-project"}])
            state.update_settings({"express_location": REGION})
            general_settings = runtime_state.app_state.get_committed_settings

            def committed(*keys):
                if keys == ("express_location", "express_location_fallback_enabled", "express_location_fallbacks"):
                    return state.get_committed_settings(*keys)
                return general_settings(*keys)

            first, first_owner = respond(404, MISSING)
            losing, losing_owner = respond(429, QUOTA, gated=True)
            updated, updated_owner = respond(200, SSE, media="text/event-stream")
            fresh, fresh_owner = respond(200, SSE, media="text/event-stream")
            start = asyncio.Event()
            peer = Peer(PATH + ":streamGenerateContent", query=b"alt=sse", spec=spec)
            peer.body = RAW
            traces = []

            def provider(request, attempt):
                if attempt == 1:
                    traces.append(current_trace.get())
                    return first
                if attempt == 2:
                    return losing
                if "/projects/new-project/" not in request.url.path:
                    return httpx.Response(429, json=QUOTA)
                return updated if attempt == 3 else fresh

            async def sent(message):
                if message["type"] == "http.response.start":
                    start.set()

            base = generation_limiter.active
            with (patch.object(app.state, "express_key_manager", ExpressKeyManager()),
                  patch.object(runtime_state.app_state, "get_express_keys", side_effect=state.get_express_keys),
                  patch.object(runtime_state.app_state, "get_committed_settings", side_effect=committed),
                  patch.object(gemini_native, "request_timeout_seconds", return_value=4)):
                async with self.provider(provider, retries=(1, 0, 0)) as requests:
                    task = asyncio.create_task(peer.run(sent))
                    try:
                        await observed(losing_owner.closing)
                        self.assertEqual((len(requests), first_owner.close_count, generation_limiter.active), (2, 1, base + 1))
                        self.assertTrue(await asyncio.to_thread(state.update_express_key_project, "offline-A", "new-project", "manual"))
                        await asyncio.to_thread(state.update_settings, {"express_location": "europe-west1"})
                        if slow:
                            await observed(start)
                        # An unforced setup can cross the fast window under load.
                        # Before the losing transport closes, only opening padding may be sent.
                        self.assertIn(body(peer), (b"", PADDING))
                        self.assertEqual((len(requests), traces[0].snapshot()["retries"], generation_limiter.active),
                                         (2, 0, base + 1))
                        losing_owner.release.set()
                        await asyncio.wait_for(task, 2)
                        self.assertEqual(peer.messages[0]["status"], 200)
                        if slow:
                            self.assertEqual(body(peer), PADDING * 2 + SSE)
                        else:
                            self.assertIn(body(peer), DIRECT_SSE)
                        trace = traces[0].snapshot()
                        self.assertEqual((trace["attempts"], trace["retries"], trace["outcome"]), (3, 1, "succeeded"))
                        again = await self.client.post(PATH + ":streamGenerateContent?alt=sse", content=RAW)
                        self.assertIn(again.content, DIRECT_SSE)
                    finally:
                        losing_owner.release.set()
                        if not task.done():
                            task.cancel()
                        await asyncio.gather(task, return_exceptions=True)
            self.assertEqual(len(requests), 4)
            for req, resource in zip(requests, (f"/projects/old-project/locations/{REGION}/", "/publishers/",
                                                 f"/projects/new-project/locations/{REGION}/",
                                                 "/projects/new-project/locations/europe-west1/"), strict=True):
                self.assertTrue(req.url.path.startswith("/v1beta1" + resource))
                self.assertEqual(req.content, RAW)
            self.assertEqual([r.close_count for r in (first_owner, losing_owner, updated_owner, fresh_owner)], [1] * 4)
            self.assertEqual(generation_limiter.active, base)

    async def test_same_key_uses_its_new_committed_project_without_resnapshotting_location(self):
        for spec in ("2.3", "2.4"):
            for slow in (False, True):
                with self.subTest(spec=spec, slow=slow):
                    await self.check_project_update(spec, slow=slow)

    async def test_advised_and_client_qualified_pins_do_not_fall_back(self):
        path = f"/v1beta/models/projects/other-project/locations/europe-west1/publishers/google/models/{MODEL}-search"
        self.key_manager.get_express_record = lambda **_: {"key": "offline-A", "project_id": "project-a"}
        for model_path, advisory in ((PATH, "42"), (PATH, "Fri, 01 Jan 2100 00:00:00 GMT"), (path, None)):
            with self.subTest(path=model_path, advisory=advisory):
                headers = {"retry-after": advisory} if advisory is not None else None
                failure, owner = respond(404, MISSING, headers=headers)
                async with self.provider(lambda _r, _n: failure, retries=(3, 0, 0)) as requests:
                    result = await self.client.post(model_path + ":streamGenerateContent?alt=sse", content=RAW)
                self.assertEqual((result.status_code, result.json(), result.headers.get("retry-after")), (404, MISSING, advisory))
                self.assertEqual((len(requests), owner.close_count), (1, 1))
                if model_path == PATH:
                    outbound = requests[0]
                    self.assertIn(f"/projects/project-a/locations/{REGION}/", outbound.url.path)
                    self.assertEqual(outbound.content, RAW)
                else:
                    outbound = requests[0]
                    self.assertIn("/projects/other-project/locations/europe-west1/", outbound.url.path)
                    self.assertTrue(outbound.url.path.endswith(f"/{MODEL}:streamGenerateContent"))
                    self.assertEqual(json.loads(outbound.content)["tools"], [{"google_search": {}}])
