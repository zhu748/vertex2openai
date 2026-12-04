"""A single proved model group can carry a bare, post-STOP null accounting report."""
import json
import unittest
from unittest.mock import patch

import httpx
from google.genai import errors, types

from first_reply import FirstReplyGuard
from response_validation import IncompleteResponseError
import resumable
from test_native_cookie_candidate_groups import LEADER, PARTS, RESULTS, USER, candidate, model
from test_native_sdk_sse_keepalive import MODEL, PATH, NativeSDKHarness, encoded, mime
from upstreams import native_passthrough as native

COUNTS = {"promptTokenCount": 3, "candidatesTokenCount": 2, "totalTokenCount": 5}
REPORT = {"candidates": None, "usageMetadata": COUNTS}
ANSWER = candidate([{"text": "Blue and red."}], finishReason="STOP")
STOP = {"candidates": [{"index": 0, "finishReason": "STOP"}]}
WRONG_STOP = {"candidates": [{"index": 0, "content": {"role": "user", "parts": []}, "finishReason": "STOP"}]}
SIBLING = {"candidates": [{"index": 1, "content": model([{"text": "unrequested"}]), "finishReason": "STOP"}]}
BUSY = {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED", "message": "fixture busy"}}


class CountedBody(httpx.AsyncByteStream):
    def __init__(self, wire):
        self.wire = wire
        self.closes = 0

    async def __aiter__(self):
        yield self.wire

    async def aclose(self):
        self.closes += 1


class NativeAccountingTrailer(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.channel = "api_key"
        self.settings["resumable_enabled"] = True
        store = resumable.ResumableStore()
        self.addAsyncCleanup(store.aclose)
        self.enterContext(patch.object(native, "resumable_store", store))

    async def test_pinned_async_afc_replays_exact_group_only_after_a_clean_eof(self):
        head = candidate(PARTS)
        joined = candidate(PARTS, finishReason="STOP")
        for retained in (False, True):
            for prefix in ([joined], [head, STOP]):
                for suffix, status, saw_report in (
                    ([REPORT], None, True), ([REPORT, BUSY], 429, True),
                    ([REPORT, SIBLING], 502, True), ([REPORT, REPORT], 502, True), ([REPORT, []], 502, True),
                    ([{"usageMetadata": COUNTS}], None, True), ([{"candidates": [], "usageMetadata": COUNTS}], None, True),
                ):
                    with self.subTest(retained=retained, joined=len(prefix) == 1, suffix=suffix):
                        await self.sdk_turn(retained, prefix + suffix, status, saw_report)
            # A valid signed prefix is not license to adopt a user-owned empty STOP.
            with self.subTest(retained=retained, wrong_role=True):
                await self.sdk_turn(retained, [head, WRONG_STOP, REPORT], 502, False)

    async def test_wrong_container_after_signed_calls_gets_a_typed_error_not_a_local_sdk_parse_failure(self):
        head = candidate(PARTS)
        for retained in (False, True):
            for content in (False, 0, "", [], {"parts": False}, {"parts": 0}, {"parts": ""}, {"parts": {}}):
                with self.subTest(retained=retained, content=content):
                    stop = {"candidates": [{"index": 0, "content": content, "finishReason": "STOP"}]}
                    await self.sdk_turn(retained, [head, stop], 502, False)
            with self.subTest(retained=retained, real_provider_error=True):
                # A typed root error has precedence over malformed candidate siblings.
                await self.sdk_turn(retained, [head, {**BUSY, "candidates": [{"content": False}]}], 429, False)

    async def sdk_turn(self, retained, records, status, saw_report):
        calls, bodies, emitted, sources = [], [], [], []

        def read_color_one() -> str:
            """Read the first fixture color."""
            calls.append("one")
            return "blue"

        def read_color_two() -> str:
            """Read the second fixture color."""
            calls.append("two")
            return "red"

        def provider(req, attempt):
            bodies.append(json.loads(req.content)["contents"])
            objects = records if attempt == 1 else [ANSWER]
            body = CountedBody(b"".join(encoded(obj, studio=False) for obj in objects))
            sources.append(body)
            return httpx.Response(200, stream=body, headers=mime(False))

        sdk = self.api(lambda _: None, headers={"X-Resumable": str(retained).lower()})
        chat = sdk.aio.chats.create(model=MODEL, config=types.GenerateContentConfig(tools=[read_color_one, read_color_two]))
        error_code = None
        async with self.provider(provider):
            try:
                async for item in await chat.send_message_stream(USER["parts"][0]["text"]):
                    emitted.append(item)
            except errors.APIError as error:
                error_code = error.code
        observed = emitted[0].candidates[0].content.parts
        self.assertEqual([(part.function_call.id, part.thought_signature) for part in observed if part.function_call],
                         [("one", b"\x01\x02"), ("two", None)])
        self.assertEqual(calls, ["one", "two"])
        self.assertEqual([body.closes for body in sources], [1] * len(sources))
        self.assertEqual((error_code, bodies), (status, [[USER]] if status else [[USER], [USER, model(PARTS), RESULTS]]))
        self.assertEqual(any(item.usage_metadata and item.usage_metadata.total_token_count == 5 for item in emitted), saw_report)
        self.assertNotIn("unrequested", [p.text for item in emitted for c in item.candidates or ()
                                        if c.content for p in c.content.parts])

    async def test_raw_sse_replay_and_json_array_keep_exact_provider_spelling(self):
        head = b'{ "candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"hi"}]},"finishReason":"STOP"}] }'
        tail = b'{"usageMetadata" : { "totalTokenCount" : 0 }, "candidates" : null}'
        params = {"contents": [USER]}
        for array, retained in ((True, False), (False, False), (False, True)):
            with self.subTest(array=array, retained=retained):
                frames = [b"data:  " + obj + b"\r\n\r\n" for obj in (head, tail)]
                wire = b"[\n" + head + b",\r\n" + tail + b"\n]" if array else b"".join(frames)
                path = PATH + ("?alt=json" if array else "?alt=sse")
                body = CountedBody(wire)
                async with self.provider(lambda *_: httpx.Response(200, stream=body, headers=mime(array))) as requests:
                    result = await self.client.post(path, json=params, headers={"X-Resumable": str(retained).lower()})
                    if retained:
                        rid = result.headers["x-resume-id"]
                        expected = b": keep-alive\n\n" + b"".join(f"id: {rid}:{i}\n".encode() + f for i, f in enumerate(frames))
                        replay = await self.client.post(path, json=params, headers={"X-Resume-Id": rid, "X-Resumable": "true"})
                        self.assertEqual((replay.headers["x-resumable-replay"], replay.content), ("1", expected))
                    else:
                        expected = wire if array else b"\n\n" + wire
                    self.assertEqual((result.status_code, result.content), (200, expected))
                self.assertEqual((len(requests), body.closes), (1, 1))

    async def test_multi_candidate_request_does_not_report_before_unseen_sibling(self):
        for retained in (False, True):
            with self.subTest(retained=retained):
                body = CountedBody(b"".join(encoded(obj, studio=False) for obj in (ANSWER, REPORT, SIBLING)))
                async with self.provider(lambda *_: httpx.Response(200, stream=body, headers=mime(False))) as requests:
                    result = await self.client.post(PATH + "?alt=sse", headers={"X-Resumable": str(retained).lower()},
                                                    json={"contents": [USER], "generationConfig": {"candidateCount": 2}})
                data = [json.loads(line[5:]) for line in result.content.splitlines() if line.startswith(b"data:")]
                self.assertEqual((data[0], data[1]["error"]["code"], len(data), len(requests), body.closes),
                                 (ANSWER, 502, 2, 1, 1))


class AccountingScope(unittest.TestCase):
    def test_non_model_unmeasured_partial_or_conflicting_sources_do_not_qualify(self):
        src = candidate([LEADER])
        for prefix in ([], [STOP], [src], [src, WRONG_STOP], [src, src, STOP], [src, STOP, {}],
                       [SIBLING, ANSWER], [ANSWER, SIBLING], [ANSWER, {"promptFeedback": {"blockReason": "SAFETY"}}],
                       [candidate([{"text": " " * 130}], finishReason="STOP")],
                       [candidate([{"thought": True, "text": "thinking"}], finishReason="STOP")],
                       [candidate([{"functionResponse": {"name": "local", "response": {}}}], finishReason="STOP")],
                       [candidate([LEADER, {"functionCall": {"name": "partial", "willContinue": True}}], finishReason="STOP")],
                       *([candidate([LEADER], finishReason=reason)] for reason in ("SAFETY", "MAX_TOKENS", "UNKNOWN")),
                       *([{"candidates": [{"content": {"parts": [LEADER], "role": role}, "finishReason": "STOP"}]}]
                         for role in ("user", "system", None))):
            with self.subTest(prefix=prefix), self.assertRaises(IncompleteResponseError):
                state = native._NativeStreamState(allow_usage_tail=True)
                state.inspect_batch([*prefix, REPORT])
        for report in ({"candidates": None}, {**REPORT, "extra": 1}, {**REPORT, "candidates": False},
                       {"candidates": None, "usageMetadata": {}}, {"candidates": None, "usageMetadata": {"unknown": 0}},
                       *({"candidates": None, "usageMetadata": {"totalTokenCount": value}}
                         for value in (False, -1, 2**31, 1.5, "4", None))):
            with self.subTest(report=report), self.assertRaises(IncompleteResponseError):
                state = native._NativeStreamState(allow_usage_tail=True)
                state.inspect_batch([ANSWER, report])

    def test_does_not_release_first_reply_from_a_rejected_batch_or_a_nonmodel_shell(self):
        for prefix in ([STOP], [candidate([{"text": "only a thought", "thought": True}]), STOP],
                       [candidate([LEADER]), WRONG_STOP], [ANSWER, REPORT, SIBLING]):
            with self.subTest(prefix=prefix):
                guard = FirstReplyGuard("fixture", seconds=10)
                state = native._NativeStreamState(guard, allow_usage_tail=True)
                with self.assertRaises(IncompleteResponseError):
                    state.inspect_batch([*prefix, REPORT])
                self.assertFalse(guard.ready)
        state = native._NativeStreamState()
        with self.assertRaises(IncompleteResponseError):
            state.inspect_batch([ANSWER, REPORT])

    def test_non_gemini_marker_cannot_enable_this_exception_or_terminate_it(self):
        for before in (True, False):
            with self.subTest(before=before):
                state = native._NativeStreamState(allow_usage_tail=True)
                state.inspect(ANSWER)
                with self.assertRaises(IncompleteResponseError):
                    if before:
                        native._inspect_sse_frame(b"data: [DONE]\n\n", state)
                    state.inspect(REPORT)
                    if not before:
                        native._inspect_sse_frame(b"data: [DONE]\n\n", state)


class NativeAccountingFrameBoundaries(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.channel = "api_key"
        self.settings["resumable_enabled"] = True
        self.store = resumable.ResumableStore()
        self.addAsyncCleanup(self.store.aclose)
        self.enterContext(patch.object(native, "resumable_store", self.store))

    async def test_wrapped_sse_data_never_proves_one_completed_response(self):
        head = candidate(PARTS, finishReason="STOP")
        error = {**BUSY, "responseId": "fixture-busy"}
        empty = encoded([], studio=False)
        for retained in (False, True):
            for name, records, expected, n_received in (
                ("after", [head, REPORT, []], 502, 2),
                ("after-only-outer-array", [head, REPORT, [{}]], 502, 2),
                ("wrapped-before", [[], head, REPORT], 502, 2),
                ("wrapped-group", [[head], REPORT], 502, 1),
                ("wrapped-report", [head, [REPORT]], 502, 1),
                ("wrapped-all", [[head, REPORT]], 502, 0),
                ("between", [head, [], REPORT], 502, 2),
                ("later-typed", [head, REPORT, error], 429, 2),
                ("later-wrapped-typed", [head, REPORT, [error]], 429, 2),
                ("without-null", [head, []], None, 2),
                ("usual-accounting", [head, {"usageMetadata": COUNTS}, []], None, 3),
                ("data-less-control", [head, REPORT, b": idle\r\nretry: 2\r\n\r\n"], None, 2),
                ("empty-padding", [head, REPORT, b"data:\r\n\r\n"], None, 2),
            ):
                with self.subTest(retained=retained, case=name):
                    frames = [v if isinstance(v, bytes) else encoded(v, studio=False) for v in records]
                    src = CountedBody(b"".join(frames))
                    seen, writes, starts = [], [], []
                    sdk = self.api(writes.append, on_start=starts.append,
                                   headers={"X-Resumable": str(retained).lower()})
                    code = None
                    async with self.provider(lambda *_: httpx.Response(200, stream=src, headers=mime(False))) as upstream:
                        try:
                            async for chunk in await sdk.aio.models.generate_content_stream(model=MODEL, contents=[USER]):
                                seen.append(chunk)
                        except errors.APIError as exc:
                            code = exc.code
                            if code == 429:
                                self.assertEqual(exc.message, BUSY["error"]["message"])
                    self.assertEqual((code, len(seen), len(upstream), src.closes), (expected, n_received, 1, 1))
                    if name == "after":
                        self.assertNotIn(empty, writes)
                        self.assertEqual(seen[0].candidates[0].content.parts[1].thought_signature, b"\x01\x02")
                    elif name in ("without-null", "usual-accounting"):
                        self.assertIn(empty, writes)
                    if retained and name in ("after", "without-null"):
                        rid = dict(starts[0]["headers"])[b"x-resume-id"].decode()
                        buf = await self.store.get_exact(rid)
                        numbered = [event.encode() for event in buf.events]
                        self.assertEqual(numbered[0], f"id: {rid}:0\n".encode() + frames[0])
                        self.assertEqual(numbered[1], f"id: {rid}:1\n".encode() + frames[1])
                        if name == "after":
                            self.assertEqual(len(numbered), 3)
                            self.assertIn(b'"code": 502', numbered[-1].replace(b'":502', b'": 502'))
                            self.assertNotIn(empty, numbered[-1])

    async def test_one_byte_document_fragments_are_not_empty_sse_dispatches(self):
        # Native chunked JSON documents yield zero completed objects on almost
        # every physical read, including closing syntax and the final decode.
        head = json.dumps(candidate(PARTS, finishReason="STOP"), ensure_ascii=False).encode()
        tail = b'{"candidates": null, "usageMetadata": {"totalTokenCount": 0}}'
        raw = b"[\r\n" + head + b",\n" + tail + b" \r\n]\t\n"

        class BytesAtATime(CountedBody):
            async def __aiter__(self):
                for n in range(len(self.wire)):
                    yield self.wire[n:n + 1]

        for timeout in (0, 3):
            with self.subTest(first_reply=timeout):
                self.settings["first_reply_timeout_seconds"] = timeout
                src = BytesAtATime(raw)
                async with self.provider(lambda *_: httpx.Response(200, stream=src, headers=mime(True))) as upstream:
                    response = await self.client.post(PATH + "?alt=json", json={"contents": [USER]},
                                                      headers={"X-Resumable": "false"})
                self.assertEqual((response.status_code, response.content, len(upstream), src.closes), (200, raw, 1, 1))

    async def test_raw_candidate_count_must_be_omitted_or_an_exact_integer_one(self):
        wire = b"".join(encoded(obj, studio=False) for obj in (ANSWER, REPORT))
        options = [
            (b"", True), (b',"generationConfig":{}', True),
            (b',"generation_config":{"candidate_count":1}', True),
            (b',"generationConfig":null', False),
            (b',"generationConfig":{"candidateCount":1,"candidate_count":1}', False),
            (b',"generationConfig":{},"generation_config":{}', False),
        ]
        for field, eligible in (
            (b"1", True), (b"1.0", False), (b"1e0", False), (b'"1"', False), (b'"1.0"', False),
            (b"1.000000000000000001", False), (b"0.99999999999999999999", False),
            (b'"1.000000000000000001"', False), (b"2", False), (b"true", False), (b"null", False),
        ):
            options.append((b',"generationConfig":{"candidateCount":' + field + b'}', eligible))
        for retained in (False, True):
            for suffix, eligible in options:
                with self.subTest(retained=retained, options=suffix):
                    raw = b'{"contents":' + json.dumps([USER]).encode() + suffix + b"}"
                    source = CountedBody(wire)
                    async with self.provider(lambda *_: httpx.Response(200, stream=source, headers=mime(False))) as reqs:
                        response = await self.client.post(PATH + "?alt=sse", content=raw,
                            headers={"content-type": "application/json", "X-Resumable": str(retained).lower()})
                    events = [json.loads(line[5:]) for line in response.content.splitlines() if line.startswith(b"data:")]
                    self.assertEqual((response.status_code, len(reqs), source.closes, reqs[0].content), (200, 1, 1, raw))
                    self.assertEqual((len(events), events[0]), (2, ANSWER))
                    if eligible:
                        self.assertEqual(events[1], REPORT)
                    else:
                        self.assertEqual(events[1]["error"]["code"], 502)
