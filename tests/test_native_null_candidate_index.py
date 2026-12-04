"""Explicit nullable index is a bounded native completion receipt, never a wire rewrite."""
import asyncio
import json
import unittest
from unittest.mock import patch

import httpx
from google.genai import errors, types

from replay_event import ReplayEvent
from response_validation import IncompleteResponseError
import resumable
from routes import chat_api
from test_native_cookie_candidate_groups import PARTS, RESULTS, USER, candidate, model
from test_native_null_usage_trailer import BUSY, CountedBody, REPORT, SIBLING, STOP
from test_native_sdk_sse_keepalive import MODEL, PATH, NativeSDKHarness, encoded, mime
from upstreams import native_passthrough as native

SIGNED = candidate(PARTS, index=None, finishReason="STOP")
NULL_STOP = {"candidates": [{"index": None, "finishReason": "STOP"}]}
ORIGINAL = candidate(PARTS, finishReason="STOP")


def response_code(response):
    if response.status_code != 200:
        return response.json()["error"]["code"]
    items = [json.loads(line[5:]) for line in response.content.splitlines() if line.startswith(b"data:")]
    return next((o["error"]["code"] for o in items if isinstance(o, dict) and "error" in o), None)


class NativeNullIndex(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.channel = "api_key"
        self.settings["resumable_enabled"] = True
        self.store = resumable.ResumableStore()
        self.addAsyncCleanup(self.store.aclose)
        for owner in (native, chat_api):
            self.enterContext(patch.object(owner, "resumable_store", self.store))

    async def test_actual_signed_parallel_tools_roundtrip_and_later_errors(self):
        for retained in (False, True):
            for form, frames, status in (
                ("joined", [SIGNED], None), ("split", [candidate(PARTS), NULL_STOP], None),
                ("typed", [SIGNED, BUSY], 429), ("wrapped-typed", [SIGNED, [BUSY]], 429),
                ("canonical-accounting", [SIGNED, {"usageMetadata": {"totalTokenCount": 0}}], None),
                ("no-double-exception", [SIGNED, REPORT], 502), ("omitted", [ORIGINAL, REPORT], None),
            ):
                with self.subTest(retained=retained, form=form):
                    calls, bodies, physical = [], [], []

                    def read_color_one():
                        """Read a local blue fixture."""
                        calls.append("one")
                        return "blue"

                    def read_color_two():
                        """Read a local red fixture."""
                        calls.append("two")
                        return "red"

                    def provider(req, n):
                        bodies.append(json.loads(req.content)["contents"])
                        data = frames if n == 1 else [candidate([{"text": "done"}], finishReason="STOP")]
                        src = CountedBody(b"".join(encoded(o, studio=False) for o in data))
                        physical.append(src)
                        return httpx.Response(200, headers=mime(False), stream=src)

                    sdk = self.api(lambda _: None, headers={"X-Resumable": str(retained).lower()})
                    chat = sdk.aio.chats.create(model=MODEL, config=types.GenerateContentConfig(
                        tools=[read_color_one, read_color_two]))
                    outcome = None
                    async with self.provider(provider), asyncio.timeout(4):
                        try:
                            async for _chunk in await chat.send_message_stream(USER["parts"][0]["text"]):
                                pass
                        except errors.APIError as exc:
                            outcome = exc.code
                            if status == 429:
                                self.assertEqual(exc.details, BUSY)
                    self.assertEqual((outcome, calls, [b.closes for b in physical]),
                                     (status, ["one", "two"], [1] if status else [1, 1]))
                    self.assertEqual(bodies, [[USER]] if status else [[USER], [USER, model(PARTS), RESULTS]])

    async def test_raw_native_array_direct_numbered_replay_and_poll_keep_null_and_signed_parts(self):
        raw_obj = json.dumps(SIGNED, ensure_ascii=False, separators=(", ", " : ")).encode()
        frame = b"data:  " + raw_obj + b"\r\n\r\n"
        for array, retained in ((True, False), (False, False), (False, True)):
            with self.subTest(array=array, retained=retained):
                raw = b"[\r\n" + raw_obj + b" ]\n" if array else frame
                source = CountedBody(raw)
                path = PATH + ("?alt=json" if array else "?alt=sse")
                body = {"contents": [USER]}
                async with self.provider(lambda *_: httpx.Response(200, stream=source, headers=mime(array))) as reqs:
                    result = await self.client.post(path, json=body, headers={"X-Resumable": str(retained).lower()})
                    if retained:
                        rid = result.headers["x-resume-id"]
                        numbered = f"id: {rid}:0\n".encode() + frame
                        expected = b": keep-alive\n\n" + numbered
                        replay = await self.client.post(path, json=body, headers={"X-Resume-Id": rid, "X-Resumable": "true"})
                        poll = await self.client.get("/v1/resumable/" + rid)
                        self.assertEqual((replay.headers["x-resumable-replay"], replay.content), ("1", expected))
                        self.assertEqual(poll.json()["events"], [{"seq": 0, "data": numbered.decode()}])
                        self.assertEqual(json.loads(ReplayEvent(numbered.decode()).data()), SIGNED)
                    else:
                        expected = raw if array else b"\n\n" + frame
                    self.assertEqual((result.status_code, result.content, len(reqs), source.closes), (200, expected, 1, 1))

    async def test_only_one_demonstrable_candidate_on_the_actual_wire_suffices(self):
        fields = [
            (b"", True), (b',"generationConfig":{}', True),
            (br',"generation_\u0063onfig":{"candidate_\u0063ount":1}', True),
            (b',"generationConfig":null', False),
            (b',"generationConfig":{"candidate_count":1,"candidateCount":1}', False),
            (b',"generationConfig":{"candidateCount":2,"candidateCount":1}', False),
            (br',"generationConfi\u0067":{"candidateCount":2},"generationConfig":{}', False),
            (br',"generationConfig":{"candidateCoun\u0074":2,"candidateCount":1}', False),
            (b',"generationConfig":{},"generation_config":{}', False),
            (b',"unrelated":{"generationConfig":{"candidateCount":2}},"generationConfig":{}', True),
        ]
        fields += [(b',"generationConfig":{"candidateCount":' + k + b"}", k == b"1") for k in
                   (b"1", b"1.0", b"1e0", b'"1"', b"1.000000000000000001", b"0.99999999999999999999",
                    b"2", b"-1", b"0", b"true", b"false", b"null")]
        raw_inputs = [(b'{"contents":[]' + k + b"}", yes) for k, yes in fields]
        for encoding in ("utf-16-le", "utf-32-be"):
            raw_inputs += [(raw.decode().encode(encoding), eligible) for raw, eligible in raw_inputs[:8]]
        for target in (65535, 65536, 65537):
            prefix = b'{"contents":[],"note":"'
            raw_inputs.append((prefix + b"z" * (target - len(prefix) - 2) + b'"}', target <= 65536))
        for retained in (False, True):
            for raw, eligible in raw_inputs:
                with self.subTest(retained=retained, raw_prefix=raw[:72], size=len(raw)):
                    source = CountedBody(encoded(SIGNED, studio=False))
                    async with self.provider(lambda *_: httpx.Response(200, stream=source, headers=mime(False))) as reqs:
                        result = await self.client.post(PATH + "?alt=sse", content=raw,
                            headers={"content-type": "application/json", "X-Resumable": str(retained).lower()})
                    self.assertEqual((response_code(result), len(reqs), reqs[0].content, source.closes),
                                     (None if eligible else 502, 1, raw, 1))

    async def test_prior_same_or_later_ambiguous_groups_cannot_complete_with_an_assumed_index(self):
        sibling = SIBLING["candidates"][0]
        together = {"candidates": [SIGNED["candidates"][0], sibling]}
        for retained in (False, True):
            for form, parts, code in (
                ("earlier", [SIBLING, SIGNED], 502), ("later", [SIGNED, SIBLING], 502),
                ("same", [together], 502), ("wrapped", [[SIGNED]], 502),
                ("after-wrapper", [[ORIGINAL], SIGNED], 502), ("before-wrapper", [SIGNED, []], 502),
                ("candidate-after-null-stop", [SIGNED, candidate([{"text": "late"}])], 502),
                ("nonzero-only", [SIBLING], None), ("ordinary-multi", [ORIGINAL, SIBLING], None),
                ("real-429", [SIGNED, BUSY], 429), ("wrapped-429", [SIGNED, [BUSY]], 429),
            ):
                with self.subTest(retained=retained, form=form):
                    src = CountedBody(b"".join(encoded(o, studio=False) for o in parts))
                    async with self.provider(lambda *_: httpx.Response(200, stream=src, headers=mime(False))) as reqs:
                        reply = await self.client.post(PATH + "?alt=sse", json={"contents": [USER]},
                                                       headers={"X-Resumable": str(retained).lower()})
                    self.assertEqual((response_code(reply), len(reqs), src.closes), (code, 1, 1))


class NullIndexEvidence(unittest.TestCase):
    def test_no_ordinary_scan_one_null_scan_no_unknown_or_unread_fallback(self):
        source = httpx.Response(200, request=httpx.Request("POST", "http://local", content=b'{"contents":[]}'))
        from native_thinking import wire_has_one_candidate
        with patch.object(native, "wire_has_one_candidate", wraps=wire_has_one_candidate) as proof:
            for rsp in (source, None):
                state = native._NativeStreamState(index_source=rsp)
                for _ in range(20):
                    state.inspect(candidate([{"text": "hi"}]))
                state.inspect(STOP)
                state.finish()
            proof.assert_not_called()
            state = native._NativeStreamState(index_source=source)
            state.inspect(candidate([{"text": "hi"}], index=None))
            state.inspect(NULL_STOP)
            state.finish()
            proof.assert_called_once_with(source.request.content)
        for rsp in (httpx.Response(200), httpx.Response(200, request=httpx.Request("POST", "http://local",
                        content=iter((b'{"contents":[]}',)))), None,
                    httpx.Response(200, request=httpx.Request("POST", "http://local",
                        content=b'{"contents":[],"generationConfig":{"candidateCount":2}}'))):
            with self.subTest(source=rsp):
                state = native._NativeStreamState(index_source=rsp)
                with self.assertRaises(IncompleteResponseError):
                    state.inspect(SIGNED)
