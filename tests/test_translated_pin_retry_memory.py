"""Mounted Express translations remember only the selected key's rejected pin."""

import asyncio
import json
from contextlib import AsyncExitStack, asynccontextmanager, redirect_stdout
from functools import partial
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, patch

import httpx
import runtime_state
from admission import generation_limiter
from express_key_manager import ExpressKeyManager
from google import genai
from google.genai.errors import APIError
from http_options import get_http_options
from main import app
from request_tracking import current_trace, request_registry
from retry_policy import is_auth_or_billing_error, is_retryable_exception
from runtime_state import app_state
from test_native_sdk_sse_keepalive import MODEL, NativeSDKHarness, encoded
from upstream_errors import extract_upstream_error, sdk_error_message
from upstreams import express_pipeline, express_sdk

REGION = "us-central1"
PROJECT = "city-project"
A, B = "offline-A", "offline-B"
TEXT = "The city report is ready."
SIGNATURE = "AQI="
USAGE = {"promptTokenCount": 5, "candidatesTokenCount": 18, "totalTokenCount": 23}
GOOD = {
    "candidates": [{"index": 0, "finishReason": "STOP", "content": {"role": "model", "parts": [
        {"text": TEXT, "thoughtSignature": SIGNATURE},
    ]}}],
    "usageMetadata": USAGE,
}
NOT_FOUND = {"error": {"code": 404, "status": "NOT_FOUND",
                       "message": "Publisher Model was not found at this regional endpoint."}}
QUOTA = {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED",
                   "message": "The default route is temporarily busy."}}
PATHS = {"chat": "/v1/chat/completions", "claude": "/v1/messages", "responses": "/v1/responses"}
MODES = ("json", "true", "fake")


class Owned(httpx.AsyncByteStream):
    def __init__(self, data):
        self.data, self.closes = data, 0

    async def __aiter__(self):
        yield self.data

    async def aclose(self):
        self.closes += 1


def records(*keys):
    return [{"key": key, "project_id": PROJECT} for key in keys]


def frames(reply):
    return [json.loads(line[6:]) for line in reply.text.splitlines()
            if line.startswith("data: ") and line != "data: [DONE]"]


class TranslatedPinRetryMemoryTests(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.settings.update(express_location=REGION, first_reply_timeout_seconds=0, roundrobin=True,
                             retry_max=1, retry_backoff_seconds=0, retry_jitter_seconds=0,
                             request_diagnostics=True)

    def assert_model_trace(self, trace, attempt):
        _, pinned, request = attempt
        model = request.url.path.split("/", 2)[2].rsplit(":", 1)[0]
        self.assertEqual(trace["upstream_model"], model if pinned else model.rsplit("/", 1)[-1])

    @asynccontextmanager
    async def local_express(self, selected, respond):
        clients, owners, calls = {}, [], []
        baseline = generation_limiter.active

        def provider(key, request):
            self.assertEqual(generation_limiter.active, baseline + 1)
            self.assertTrue(all(owner.closes == 1 for owner in owners))
            pinned = "/projects/" in request.url.path
            calls.append((key, pinned, request))
            # Observe the live trace even for a losing bare attempt. A final
            # winning pin must not mask an incorrect intermediate label.
            self.assert_model_trace(current_trace.get().snapshot(), calls[-1])
            status, payload, headers = respond(key, pinned, request)
            is_sse = status == 200 and request.url.path.endswith(":streamGenerateContent")
            owner = Owned(encoded(payload, studio=False) if is_sse else json.dumps(payload).encode())
            owners.append(owner)
            media = "text/event-stream" if is_sse else "application/json"
            return httpx.Response(status, headers={"content-type": media, **headers}, stream=owner)

        async with AsyncExitStack() as stack:
            for key in {record["key"] for record in selected}:
                options = get_http_options(proxy_url="")
                options.async_client_args = dict(
                    options.async_client_args, transport=httpx.MockTransport(partial(provider, key)),
                )
                sdk = genai.Client(enterprise=True, api_key=key, http_options=options)
                stack.callback(sdk.close)
                stack.push_async_callback(sdk.aio.aclose)
                clients[key] = sdk
            stack.enter_context(patch.object(app.state, "express_key_manager", ExpressKeyManager()))
            stack.enter_context(patch.object(app_state, "get_express_keys", side_effect=lambda: list(selected)))
            stack.enter_context(patch.object(
                express_sdk, "get_pooled_express_client", side_effect=lambda key, *_: clients[key],
            ))
            yield calls
            self.assertEqual([owner.closes for owner in owners], [1] * len(calls))
            self.assertEqual(generation_limiter.active, baseline)

    async def generate(self, protocol, mode, *, model=MODEL):
        self.settings["fake_streaming"] = mode == "fake"
        body = {"model": model, "stream": mode != "json"}
        if protocol == "responses":
            body.update(input="Summarize the city report.", max_output_tokens=24, store=False)
        else:
            body["messages"] = [{"role": "user", "content": "Summarize the city report."}]
            body["max_tokens" if protocol == "claude" else "max_completion_tokens"] = 24
        async with asyncio.timeout(4):
            reply = await self.client.post(PATHS[protocol], json=body)
        return reply, request_registry.get(reply.headers["x-trace-id"]).snapshot()

    def assert_delivery(self, protocol, mode, reply, trace, attempts, retries, *, calls):
        self.assertEqual((reply.status_code, trace["outcome"], trace["attempts"], trace["retries"]),
                         (200, "succeeded", attempts, retries))
        self.assertEqual(trace["usage"], {"prompt_tokens": 5, "completion_tokens": 18, "total_tokens": 23})
        self.assert_model_trace(trace, calls[-1])
        if protocol == "responses":
            response = reply.json() if mode == "json" else frames(reply)[-1]["response"]
            self.assertEqual((response["status"], response["error"]), ("completed", None))
            item, = response["output"]
            self.assertEqual(item["content"][0]["text"], TEXT)
            self.assertEqual(item["extra_content"]["google"]["thought_signature"], SIGNATURE)
        elif protocol == "claude":
            self.assertNotIn(SIGNATURE, reply.text)  # No standard carrier on ordinary Claude text.
            if mode == "json":
                self.assertEqual((reply.json()["content"][0]["text"], reply.json()["stop_reason"]),
                                 (TEXT, "end_turn"))
            else:
                events = frames(reply)
                self.assertEqual(events[-1]["type"], "message_stop")
                self.assertEqual("".join(event["delta"]["text"] for event in events
                                         if event["type"] == "content_block_delta"), TEXT)
        elif mode == "json":
            choice, = reply.json()["choices"]
            self.assertEqual((choice["message"]["content"], choice["finish_reason"]), (TEXT, "stop"))
            self.assertEqual(choice["message"]["extra_content"]["google"]["thought_signature"], SIGNATURE)
        else:
            choices = [choice for event in frames(reply) for choice in event.get("choices", [])]
            self.assertEqual("".join(choice["delta"].get("content") or "" for choice in choices), TEXT)
            finish, = [choice for choice in choices if choice.get("finish_reason")]
            self.assertEqual(finish["finish_reason"], "stop")
            self.assertIn(SIGNATURE, reply.text)
            self.assertTrue(reply.text.endswith("data: [DONE]\n\n"))

    def assert_requests(self, calls, expected):
        self.assertEqual([(key, pinned) for key, pinned, _ in calls], expected)
        self.assertEqual(len({request.content for _, _, request in calls}), 1)
        self.assertEqual(json.loads(calls[-1][2].content)["generationConfig"]["maxOutputTokens"], 24)

    def test_structured_message_only_selects_a_google_error_status(self):
        status = {"code": 429, "details": [{"message": "Supplemental."}], "message": "Primary."}
        for payload in (status, {"error": status}, [{"error": status}], {"message": "Sibling.", "error": status}):
            self.assertEqual(extract_upstream_error(APIError(429, payload)), (429, "Primary."))
        # The SDK also constructs a flat {status, message} for raw non-JSON
        # bodies. Neither those nor malformed/lookalike errors gain new authority.
        for exc in (APIError(429, {"message": "raw", "status": "Too Many Requests"}),
                    APIError(429, {**status, "code": 400}), APIError(429, {**status, "code": 429.0}),
                    APIError(200, {"error": status}), APIError(307, {"error": status}),
                    APIError(429, {"error": {**status, "message": None}}),
                    APIError(429, {"error": {**status, "message": ""}})):
            self.assertIsNone(sdk_error_message(exc))
        adapter = RuntimeError("adapter wrapper: {'message': 'Existing summary.'}")
        adapter.code, adapter.details = 429, {"error": status}
        self.assertIsNone(sdk_error_message(adapter))
        self.assertEqual(extract_upstream_error(adapter), (429, "Existing summary."))

    async def test_public_sdk_error_uses_primary_message_across_deliveries(self):
        self.settings["retry_max"] = 0
        primary = """The city's "north" route is busy. Bearer fixture-marker"""
        expected = """The city's "north" route is busy. Bearer ***"""
        detail = {"message": "Supplemental routing note."}
        for protocol in PATHS:
            for mode in (("json", "buffered") if protocol == "responses" else MODES):
                with self.subTest(protocol=protocol, mode=mode):
                    err = {"error": {"code": 429, "details": [detail], "message": primary}}
                    async with self.local_express(records(A), lambda *_: (429, err, {"Retry-After": "600"})) as calls:
                        reply, trace = await self.generate(protocol, mode)
                    if reply.headers["content-type"].startswith("application/json"):
                        public = reply.json()["error"]
                        self.assertEqual((reply.status_code, reply.headers.get("retry-after")), (429, "600"))
                    else:
                        public, = [event["error"] for event in frames(reply) if "error" in event]
                        self.assertEqual(reply.status_code, 200)
                    self.assertEqual(public["message"], expected)
                    self.assertNotIn(detail["message"], reply.text)
                    self.assertNotIn("fixture-marker", reply.text)
                    self.assertEqual((trace["outcome"], trace["error_code"], trace["attempts"], trace["retries"]),
                                     ("error", 429, 1, 0))
                    self.assert_requests(calls, [(A, True)])

    async def test_capacity_diagnostics_never_exclude_the_only_healthy_key(self):
        for protocol in PATHS:
            for mode in (("json", "buffered") if protocol == "responses" else MODES):
                for code, status, hint in ((429, "RESOURCE_EXHAUSTED", None), (503, "UNAVAILABLE", "600")):
                    with self.subTest(protocol=protocol, mode=mode, code=code):
                        replies = iter((
                            (code, {"error": {"code": code, "status": status,
                                              "message": "Temporary capacity issue, not API_KEY_INVALID."}},
                             {"Retry-After": hint} if hint else {}),
                            (200, GOOD, {}),
                        ))
                        with redirect_stdout(StringIO()) as log:
                            async with self.local_express(records(A), lambda *_: next(replies)) as calls:
                                reply, trace = await self.generate(protocol, mode)
                        self.assertNotIn("密钥失效提醒", log.getvalue())
                        if hint is None:
                            self.assert_delivery(protocol, mode, reply, trace, 2, 1, calls=calls)
                            self.assert_requests(calls, [(A, True), (A, True)])
                        else:
                            self.assertEqual((trace["outcome"], trace["error_code"]), ("error", code))
                            self.assertIn(hint, reply.headers.get("retry-after", "") + reply.text)
                            self.assert_requests(calls, [(A, True)])

    async def test_typed_errors_only_use_the_unbudgeted_pin_fallback_for_403_or_404(self):
        for protocol in PATHS:
            for mode in (("json", "buffered") if protocol == "responses" else MODES):
                for code, status, budget in ((429, "RESOURCE_EXHAUSTED", 0), (503, "UNAVAILABLE", 1),
                                             (400, "INVALID_ARGUMENT", 0), (404, "NOT_FOUND", 0),
                                             (403, "PERMISSION_DENIED", 0)):
                    with self.subTest(protocol=protocol, mode=mode, code=code):
                        self.settings["retry_max"] = budget
                        replies = iter((
                            (code, {"error": {"code": code, "status": status,
                                              "message": "Publisher model was not found at this endpoint."}}, {}),
                            (200, GOOD, {}),
                        ))
                        async with self.local_express(records(A), lambda *_: next(replies)) as calls:
                            reply, trace = await self.generate(protocol, mode)
                        if budget or code in (403, 404):
                            self.assert_delivery(protocol, mode, reply, trace, 2, budget, calls=calls)
                            self.assert_requests(calls, [(A, True), (A, bool(budget))])
                        else:
                            self.assertEqual((trace["outcome"], trace["error_code"], trace["retries"]),
                                             ("error", code, 0))
                            self.assert_requests(calls, [(A, True)])

    async def test_sdk_rejected_http_receipt_does_not_retry_or_accuse_a_key_based_on_prose(self):
        for protocol in PATHS:
            for mode in (("json", "buffered") if protocol == "responses" else MODES):
                for code in (201, 307):
                    for message in ("The report includes quota history.", "The guide mentions API_KEY_INVALID."):
                        with self.subTest(protocol=protocol, mode=mode, code=code, message=message):
                            status = {"code": code, "status": httpx.codes.get_reason_phrase(code).upper().replace(" ", "_"),
                                      "message": message}
                            payload = {"chat": {"message": message}, "claude": {"error": status}, "responses": status}[protocol]
                            replies = iter(((code, payload, {}), (200, GOOD, {})))
                            with redirect_stdout(StringIO()) as log:
                                async with self.local_express(records(A, B), lambda *_: next(replies)) as calls:
                                    _, trace = await self.generate(protocol, mode)
                            self.assertEqual((trace["outcome"], trace["attempts"], trace["retries"]), ("error", 1, 0))
                            self.assertNotIn("密钥失效提醒", log.getvalue())
                            self.assert_requests(calls, [(A, True)])

    def test_retry_words_remain_a_fallback_without_an_agreeing_sdk_http_receipt(self):
        message = "The guide mentions quota and API_KEY_INVALID."
        body = {"message": message}
        for exc in (RuntimeError(message), APIError(307, body), APIError(307, body, httpx.Response(200)),
                    APIError(200, body, httpx.Response(200)), APIError(307.0, body, httpx.Response(307)),
                    APIError(307, {"error": {"code": 429, **body}}, httpx.Response(307)),
                    APIError(307, {"code": 403, **body}, httpx.Response(307)),
                    APIError(307, {"error": {"status": "UNAVAILABLE", **body}}, httpx.Response(307)),
                    APIError(307, {"error": {"details": [{"reason": "API_KEY_INVALID"}], **body}}, httpx.Response(307)),
                    APIError(307, {"error": body, "code": 429}, httpx.Response(307)),
                    APIError(307, [body, body], httpx.Response(307))):
            with self.subTest(error=exc):
                self.assertTrue(is_retryable_exception(exc))
                self.assertTrue(is_auth_or_billing_error(exc))

    async def test_sdk_redirect_or_unexpected_success_never_unpins_on_its_message(self):
        self.settings["retry_max"] = 0
        for mode in MODES:
            for code in (201, 307):
                with self.subTest(mode=mode, code=code):
                    replies = iter((
                        (code, {"message": "Publisher model was not found."}, {}),
                        (200, GOOD, {}),
                    ))
                    async with self.local_express(records(A), lambda *_: next(replies)) as calls:
                        _, trace = await self.generate("chat", mode)
                    self.assertEqual((trace["outcome"], trace["attempts"], trace["retries"]),
                                     ("error", 1, 0))
                    self.assert_requests(calls, [(A, True)])

    async def test_rotated_key_gets_its_own_attempt_at_an_identical_pin_in_every_translation(self):
        def respond(key, pinned, _request):
            if not pinned:
                return 429, QUOTA, {}
            return (404, NOT_FOUND, {}) if key == A else (200, GOOD, {})

        for protocol in PATHS:
            for mode in (("json", "buffered") if protocol == "responses" else MODES):
                with self.subTest(protocol=protocol, mode=mode):
                    async with self.local_express(records(B), respond) as control:
                        self.assert_delivery(protocol, mode, *await self.generate(protocol, mode), 1, 0, calls=control)
                        self.assert_requests(control, [(B, True)])
                    async with self.local_express(records(A, B), respond) as rotated:
                        self.assert_delivery(protocol, mode, *await self.generate(protocol, mode), 3, 1, calls=rotated)
                        self.assert_requests(rotated, [(A, True), (A, False), (B, True)])
                    known_working = control[0][2]
                    self.assertEqual(rotated[0][2].url.path, known_working.url.path)
                    self.assertEqual(rotated[-1][2].url.path, known_working.url.path)
                    self.assertEqual(rotated[-1][2].content, known_working.content)

    async def test_rotation_revisits_only_the_known_keys_bare_target_and_fresh_request_repins(self):
        self.settings["retry_max"] = 2
        for mode in MODES:
            with self.subTest(mode=mode):
                selected = records(A, B)
                bare_a = 0

                def respond(key, pinned, _request):
                    nonlocal bare_a
                    if key == B:
                        return 429, QUOTA, {}
                    if pinned:
                        return 404, NOT_FOUND, {}
                    bare_a += 1
                    return (429, QUOTA, {}) if bare_a == 1 else (200, GOOD, {})

                async with self.local_express(selected, respond) as calls:
                    self.assert_delivery("chat", mode, *await self.generate("chat", mode), 4, 2, calls=calls)
                    self.assert_requests(calls, [(A, True), (A, False), (B, True), (A, False)])
                    selected[:] = records(A)
                    self.assert_delivery("chat", mode, *await self.generate("chat", mode), 2, 0, calls=calls)
                    self.assert_requests(calls, [(A, True), (A, False), (B, True), (A, False), (A, True), (A, False)])

    async def test_same_key_can_try_a_newly_selected_project(self):
        for mode in MODES:
            with self.subTest(mode=mode):
                selected = records(A)
                new_project = "city-new-project"

                def respond(_key, pinned, request, selected=selected, new_project=new_project):
                    if not pinned:
                        selected[0] = {"key": A, "project_id": new_project}
                        return 429, QUOTA, {}
                    if f"/projects/{new_project}/" in request.url.path:
                        return 200, GOOD, {}
                    return 404, NOT_FOUND, {}

                async with self.local_express(selected, respond) as calls:
                    self.assert_delivery("chat", mode, *await self.generate("chat", mode), 3, 1, calls=calls)
                    self.assert_requests(calls, [(A, True), (A, False), (A, True)])
                    self.assertIn(f"/projects/{PROJECT}/locations/{REGION}/", calls[0][2].url.path)
                    self.assertIn(f"/projects/{new_project}/locations/{REGION}/", calls[-1][2].url.path)

    async def test_unchanged_key_and_wrapper_can_try_a_newly_committed_legacy_project(self):
        for mode in MODES:
            with (
                self.subTest(mode=mode),
                TemporaryDirectory() as directory,
                patch.object(runtime_state, "STATE_FILE", str(Path(directory) / "state.json")),
            ):
                state = runtime_state.AppState()
                state.set_project_id(PROJECT)
                new_project = "city-legacy-project"

                def respond(_key, pinned, request, state=state, new_project=new_project):
                    if not pinned:
                        state.set_project_id(new_project)
                        return 429, QUOTA, {}
                    if f"/projects/{new_project}/" in request.url.path:
                        return 200, GOOD, {}
                    return 404, NOT_FOUND, {}

                with patch.object(app_state, "get_project_id", side_effect=state.get_project_id):
                    async with self.local_express([{"key": A, "project_id": ""}], respond) as calls:
                        self.assert_delivery("chat", mode, *await self.generate("chat", mode), 3, 1, calls=calls)
                        self.assert_requests(calls, [(A, True), (A, False), (A, True)])
                        self.assertIn(f"/projects/{PROJECT}/locations/{REGION}/", calls[0][2].url.path)
                        self.assertIn(f"/projects/{new_project}/locations/{REGION}/", calls[-1][2].url.path)

    async def test_advised_failure_and_client_qualified_resource_keep_their_no_fallback_contract(self):
        qualified = f"projects/{PROJECT}/locations/europe-west1/publishers/google/models/{MODEL}"
        for mode in MODES:
            for model, advisory in ((MODEL, "42"), (qualified, None)):
                with self.subTest(mode=mode, advisory=advisory):
                    def respond(_key, _pinned, _request, advisory=advisory):
                        return 404, NOT_FOUND, {"Retry-After": advisory} if advisory else {}

                    async with self.local_express(records(A, B), respond) as calls:
                        reply, trace = await self.generate("chat", mode, model=model)
                        self.assertEqual((trace["outcome"], trace["error_code"], trace["attempts"], trace["retries"]),
                                         ("error", 404, 1, 0))
                        self.assert_requests(calls, [(A, True)])
                        self.assert_model_trace(trace, calls[-1])
                        if advisory:
                            self.assertIn(advisory, reply.headers.get("retry-after", "") + reply.text)
                        else:
                            self.assertIn(f"/{qualified}:", calls[0][2].url.path)

    async def test_legacy_retry_target_without_identity_still_uses_path_only(self):
        new_client = object()
        pinned = f"projects/{PROJECT}/locations/{REGION}/publishers/google/models/{MODEL}"
        target = (new_client, pinned, MODEL)
        self.assertEqual(await express_pipeline._select_sdk_retry_target(
            AsyncMock(return_value=target), None, object(), MODEL, MODEL, {pinned},
        ), (new_client, MODEL, MODEL))
        self.assertEqual(await express_pipeline._select_sdk_retry_target(
            AsyncMock(return_value=target), None, new_client, MODEL, MODEL, set(),
        ), (new_client, MODEL, MODEL))
