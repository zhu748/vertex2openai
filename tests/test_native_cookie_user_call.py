"""Only model-authored calls can cross Studio's native bridge as executable model Parts."""

import asyncio
import json
from unittest.mock import patch

import httpx
from google import genai
from google.genai import errors, types

from response_validation import ResponsesProjectionError

from test_native_sdk_sse_keepalive import MODEL, PROMPT, NativeSDKHarness
from upstreams import cookie_native, cookie_response


CALL = {"functionCall": {"name": "read_color", "id": "fixture-owner", "args": {"color": "blue"}},
        "thoughtSignature": "AQI="}
OTHER = {"functionCall": {"name": "second_color", "id": "second", "args": {}}}
TEXT = {"text": "ordinary prefix", "thoughtSignature": "Bwg="}
AFTER = {"text": "ordinary suffix"}
MODES = ("generateContent", "streamGenerateContent?alt=sse", "streamGenerateContent?alt=json")
OMITTED = object()


def result(role=OMITTED, parts=(), *, stop=False):
    content = {"parts": list(parts)}
    if role is not OMITTED:
        content["role"] = role
    candidate = {"content": content}
    if stop:
        candidate["finishReason"] = "STOP"
    return {"data": {"candidates": [candidate]}}


class PhysicalBody(httpx.AsyncByteStream):
    def __init__(self, rows):
        self.rows = rows
        self.closes = 0

    async def __aiter__(self):
        for row in self.rows:
            yield json.dumps({"results": row}).encode() + b"\n"

    async def aclose(self):
        self.closes += 1


class NativeCookieUserCall(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.channel = "web_proxy"

    async def raw(self, mode, rows, *, retry_after=None):
        body = PhysicalBody(rows)
        headers = {"content-type": "application/json"}
        if retry_after is not None:
            headers["retry-after"] = retry_after
        async with self.provider(lambda *_: httpx.Response(200, headers=headers, stream=body),
                                 retries=(2, 0, 0)) as requests:
            reply = await self.client.post(f"/v1beta/models/{MODEL}:{mode}", json={"contents": PROMPT})
        self.assertEqual((len(requests), body.closes), (1, 1))
        if mode.endswith("alt=sse"):
            frames = [json.loads(line[6:]) for line in reply.text.splitlines() if line.startswith("data: ")]
        else:
            value = reply.json()
            frames = value if isinstance(value, list) else [value]
        return reply, frames

    async def test_late_provider_errors_win_even_when_they_share_the_same_physical_object(self):
        for mode in MODES:
            for code in (400, 429, 499):
                for same in (False, True):
                    with self.subTest(mode=mode, code=code, same=same):
                        owner = result("user", [CALL], stop=True)
                        error = {"errors": [{"code": code, "message": "fixture provider refusal"}]}
                        rows = [[owner, error]] if same else [[owner], [error]]
                        reply, frames = await self.raw(mode, rows, retry_after="0")
                        self.assertEqual([f.get("error", {}).get("code") for f in frames], [code])
                        self.assertIn("fixture provider refusal", frames[0]["error"]["message"])
                        if mode == "generateContent":
                            self.assertEqual((reply.status_code, reply.headers["retry-after"]), (code, "0"))
                        else:
                            self.assertEqual(reply.status_code, 200)
                            self.assertEqual(frames[0]["error"]["details"][0]["metadata"]["retryAfter"], "0")

    async def test_only_explicit_user_owned_calls_are_rejected_and_never_published(self):
        for mode in MODES:
            for role in ("user", "model", OMITTED, None, "", "USER"):
                for calls in ([CALL], [CALL, OTHER]):
                    with self.subTest(mode=mode, role=role, calls=len(calls)):
                        complete = [TEXT, *calls, AFTER]
                        reply, frames = await self.raw(mode, [[result(role, complete, stop=True)]])
                        actual = [p for f in frames for c in f.get("candidates", ())
                                  for p in c.get("content", {}).get("parts", ())]
                        if role == "user":
                            self.assertEqual(frames[-1].get("error", {}).get("code"), 502)
                            self.assertEqual(actual, [] if mode == "generateContent" else [TEXT, AFTER])
                            self.assertNotIn("fixture-owner", reply.text)
                            self.assertNotIn("AQI=", reply.text)
                        else:
                            self.assertEqual(actual, complete)
                            self.assertEqual(frames[-1]["candidates"][0]["finishReason"], "STOP")

    async def test_disputed_calls_keep_the_original_per_part_or_group_budget(self):
        prior = {"text": "previous record"}
        group = [TEXT, CALL, OTHER, AFTER]
        for calls, visible in (([TEXT, CALL, AFTER], [prior, TEXT]), (group, [prior])):
            for mode in MODES:
                with self.subTest(mode=mode, calls=len(calls)):
                    charge = sum(len(json.dumps(p, ensure_ascii=False).encode()) for p in [prior, *calls])
                    with patch.object(cookie_native, "_bridge_response_budget", return_value=charge - 1):
                        _, frames = await self.raw(mode, [[result("model", [prior])],
                                                          [result("user", calls, stop=True)]])
                    self.assertEqual(frames[-1]["error"]["code"], 502)
                    self.assertIn("大小", frames[-1]["error"]["message"])
                    actual = [p for f in frames for c in f.get("candidates", ())
                              for p in c.get("content", {}).get("parts", ())]
                    self.assertEqual(actual, [] if mode == "generateContent" else visible)

    async def test_pinned_sdk_does_not_invoke_fixture_callback_or_send_a_tool_result(self):
        loop = asyncio.get_running_loop()

        def to_gateway(request):
            # The unmodified synchronous SDK runs in a worker; the mounted app
            # and mock Studio transport stay on the test's event loop.
            request_coro = self.client.request(request.method, str(request.url), headers=request.headers,
                                               content=request.content)
            reply = asyncio.run_coroutine_threadsafe(request_coro, loop).result(timeout=5)
            return httpx.Response(reply.status_code, headers=reply.headers, content=reply.content)

        for sync, stream in ((False, False), (False, True), (True, False), (True, True)):
            with self.subTest(sync=sync, stream=stream):
                invoked = []

                def read_color(color: str):
                    """Return the local fixture color."""
                    invoked.append(color)
                    return color

                def provider(_request, attempt):
                    # Return a harmless text terminal if a broken bridge issues an AFC follow-up.
                    parts = [CALL] if attempt == 1 else [AFTER]
                    return httpx.Response(200, json={"results": [result("user", parts, stop=True)]})

                config = types.GenerateContentConfig(tools=[read_color])

                def sync_run():
                    with genai.Client(api_key="test-key", http_options=types.HttpOptions(
                            base_url="http://local", api_version="v1beta",
                            retry_options=types.HttpRetryOptions(attempts=1),
                            client_args={"transport": httpx.MockTransport(to_gateway)})) as sdk:
                        chat = sdk.chats.create(model=MODEL, config=config)
                        if stream:
                            list(chat.send_message_stream("Read the fixture."))
                        else:
                            chat.send_message("Read the fixture.")

                chat = self.api(lambda _: None).aio.chats.create(model=MODEL, config=config) if not sync else None
                async with self.provider(provider) as requests:
                    caught = None
                    try:
                        if sync:
                            await asyncio.to_thread(sync_run)
                        elif stream:
                            _ = [p async for p in await chat.send_message_stream("Read the fixture.")]
                        else:
                            await chat.send_message("Read the fixture.")
                    except errors.APIError as exc:
                        caught = exc.code
                self.assertEqual((caught, invoked, len(requests)), (502, [], 1))

    async def test_no_inference_from_a_default_shell_or_a_previous_call_id(self):
        ordinary = {"text": "unchanged", "functionCall": {"name": "", "args": {}}}
        result_part = {"functionResponse": {"name": "read_color", "id": "fixture-owner", "response": {}}}
        for mode in MODES:
            with self.subTest(mode=mode):
                _, frames = await self.raw(mode, [[result("user", [ordinary, result_part])],
                                                  [result(OMITTED, [CALL], stop=True)]])
                self.assertEqual([p for f in frames for c in f["candidates"]
                                  for p in c.get("content", {}).get("parts", ())],
                                 [{"text": "unchanged"}, result_part, CALL])
                self.assertEqual(frames[-1]["candidates"][0]["finishReason"], "STOP")

    async def test_clean_local_502_does_not_replace_a_missing_finish_or_existing_malformed_part(self):
        bad = {"functionCall": {"id": "incomplete"}}
        for mode in MODES:
            for rows, diagnostic in (([[result("user", [CALL])]], "结束标记"),
                                     ([[result("user", [CALL, bad], stop=True)]], "名称")):
                with self.subTest(mode=mode, diagnostic=diagnostic):
                    reply, frames = await self.raw(mode, rows)
                    self.assertEqual(frames[-1]["error"]["code"], 502)
                    self.assertIn(diagnostic, frames[-1]["error"]["message"])
                    self.assertNotIn("fixture-owner", reply.text)

    def test_translated_extractors_still_handle_the_same_source_as_before(self):
        for fields in ({}, {"strip_thoughts": True}, {"responses_output": True}, {"stream_prompt_usage": True}):
            for part in (TEXT, CALL, {"functionResponse": {"name": "read_color", "response": {}}},
                         {"functionCall": {"name": "", "args": {}}, "text": "ordinary"}):
                with self.subTest(fields=fields, part=list(part)):
                    def events(role):
                        try:
                            return list(cookie_response.extract_events(
                                {"results": [result(role, [part], stop=True)]}, **fields))
                        except ResponsesProjectionError as exc:
                            return type(exc), str(exc)
                    self.assertEqual(events("user"), events("model"))
