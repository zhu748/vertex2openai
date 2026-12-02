"""A known native SSE provider failure is an error for the pinned SDK too."""
import asyncio
import json
from unittest.mock import patch

import httpx
from google.genai import errors, types

from admission import generation_limiter
from express_fingerprint import sdk_label
import resumable
import streaming
from test_native_sdk_sse_keepalive import MODEL, PART, PATH, PADDING, PROMPT, TAIL, NativeSDKHarness, encoded, mime
from upstreams import native_passthrough


SIGNED_CALL = {
    "functionCall": {"id": "offline-tool-id", "name": "lookup",
                     "args": {"query": "原文", "context": {"error": "ordinary tool argument"}}},
    "thoughtSignature": "AQID",
}
SIGNED = {"candidates": [{"index": 0, "content": {"role": "model", "parts": [PART, SIGNED_CALL]}}]}
HEAD = encoded(SIGNED, studio=False)
CONTROLS = b"event: message\r\nretry: 8\r\n: ordinary note\r\n"
UPSTREAM_HEAD = b"id: upstream-position\r\n" + CONTROLS + HEAD
RAW_PING = b": keep-alive\n\n"
ERROR = {
    "code": 429, "status": "RESOURCE_EXHAUSTED", "message": "上游报告普通配额错误",
    "details": [{"@type": "type.googleapis.com/google.rpc.ErrorInfo", "reason": "RATE_LIMIT",
                 "metadata": {"retryAfter": "17", "error": "nested detail"}}],
}
DOCUMENT = {
    "responseId": "offline-response",
    'prefix"error"\\': {"error": {"code": 400}, "values": ["引号\":{},[]\\", False, None, -0.0, 1e+64]},
    "error": ERROR,
    "after": [0, {"name": "记录", "unknownDictionary": {}}],
}


def frame(document):
    return b"data: " + json.dumps(document, ensure_ascii=False).encode() + b"\n\n"


def error_first(document):
    return frame({"error": document["error"], **document})


class NativeSDKActiveErrorOrder(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.settings.update(resumable_enabled=True, first_reply_timeout_seconds=2, request_diagnostics=False)
        self.store = resumable.ResumableStore()
        self.addAsyncCleanup(self.store.aclose)
        self.enterContext(patch.object(native_passthrough, "resumable_store", self.store))
        self.enterContext(patch.object(streaming, "HEARTBEAT_INTERVAL", 10))
        self.local_calls = []

    async def consume(self, headers, *, kind="", observed=None):
        sent, starts, labels, chunks = [], [], [], []

        def lookup(query: str, context: dict[str, str]) -> str:
            """Return one ordinary offline fixture result."""
            self.local_calls.append((query, context))
            return "not reached"

        def inspect_request(scope):
            request_headers = dict(scope["headers"])
            labels.append(tuple(request_headers[key].split()[0].decode()
                                for key in (b"user-agent", b"x-goog-api-client")))

        def response_started(message):
            starts.append(message)
            if observed is not None:
                observed.set()

        sdk = self.api(sent.append, inspect_request, headers=headers, on_start=response_started)
        if "afc" in kind:
            # Select the stock AFC usage label, but leave the signed call for
            # the consumer. The SDK will not invoke tools on its last hop.
            config = types.GenerateContentConfig(tools=[lookup],
                automatic_function_calling=types.AutomaticFunctionCallingConfig(maximum_remote_calls=1))
        else:
            config = types.GenerateContentConfig(
                automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True))
        error = None
        try:
            async with asyncio.timeout(3):
                if kind.endswith("chat"):
                    chat = sdk.aio.chats.create(model=MODEL, config=config)
                    source = await chat.send_message_stream(PROMPT[0]["parts"][0]["text"])
                else:
                    source = await sdk.aio.models.generate_content_stream(model=MODEL, contents=PROMPT, config=config)
                async for chunk in source:
                    chunks.append(chunk)
        except errors.APIError as caught:
            error = caught
        self.assertEqual(labels, [(sdk_label() + kind, sdk_label() + kind)])
        self.assertEqual(self.local_calls, [])
        start, = starts
        self.assertEqual(start["status"], 200)
        return error, sent, chunks, dict(start["headers"])

    def assert_terminal(self, result, document, *, prefix=True, expected_wire=None):
        error, sent, chunks, headers = result
        report = document["error"]
        self.assertIsInstance(error, errors.ClientError if report["code"] < 500 else errors.ServerError)
        self.assertEqual((error.code, error.status, error.message, error.details),
                         (report["code"], report["status"], report["message"], document))
        self.assertEqual(sent, [PADDING] + ([HEAD] if prefix else []) +
                         [error_first(document) if expected_wire is None else expected_wire])
        if prefix:
            first, = chunks
            text, tool = first.candidates[0].content.parts
            self.assertEqual((text.text, text.thought_signature), (PART["text"], b"\xfb\xff"))
            self.assertEqual((tool.function_call.id, tool.function_call.args, tool.thought_signature),
                             ("offline-tool-id", SIGNED_CALL["functionCall"]["args"], b"\x01\x02\x03"))
        else:
            self.assertEqual(chunks, [])
        return headers

    async def raw(self, *, source=None, headers=None, query="alt=sse"):
        body = {"json": {"contents": PROMPT}} if source is None else {"content": source.content}
        return await self.client.post(PATH + "?" + query, headers={"content-type": "application/json",
                                                                  **(headers or {})}, **body)

    async def test_direct_stock_sdk_and_raw_nonmatching_profiles_receive_distinct_views(self):
        terminal = frame(DOCUMENT)
        with patch.object(native_passthrough, "_sdk_native_provider_error_frame",
                          wraps=native_passthrough._sdk_native_provider_error_frame) as render:
            async with self.provider(lambda *_: httpx.Response(200, content=UPSTREAM_HEAD + terminal,
                                                                 headers=mime(False)), retries=(2, 0, 0)) as calls:
                for kind in ("", "+chat", "+afc", "+afc+chat"):
                    with self.subTest(kind=kind):
                        headers = self.assert_terminal(await self.consume({"X-Resumable": "false"}, kind=kind), DOCUMENT)
                        self.assertNotIn(b"x-resume-id", headers)

                pin = sdk_label()
                for headers in ({}, {"User-Agent": pin}, {"User-Agent": f"{pin} gl-node/22.14.0"},
                                {"User-Agent": f"{pin}+other gl-python/3.12.1"},
                                {"User-Agent": "google-genai-sdk/2.311.0 gl-python/3.12.1"},
                                {"User-Agent": f"{pin}+afc+chat", "x-goog-api-client": "gl-python/3.12.1"}):
                    with self.subTest(headers=headers):
                        raw = await self.raw(headers=headers)
                        self.assertEqual((raw.status_code, raw.content), (200, PADDING + UPSTREAM_HEAD + terminal))
                self.assertEqual((len(calls), render.call_count), (10, 4))

    async def test_retained_sdk_creator_full_and_suffix_replay_share_unmodified_raw_receipt(self):
        for report in (ERROR, {**ERROR, "code": 499, "status": "CANCELLED"}, {**ERROR, "code": 503, "status": "UNAVAILABLE"}):
            with self.subTest(code=report["code"]):
                document = {**DOCUMENT, "error": report}
                if report["code"] == 503:  # A terminal at the last member, too.
                    document = {key: value for key, value in document.items() if key != "after"}
                terminal = frame(document)
                request_headers = {"X-Resumable": "true", "Idempotency-Key": f"offline-terminal-{report['code']}"}
                before = self.store._bytes_used
                self.channel = "api_key"
                async with self.provider(lambda *_: httpx.Response(200, content=UPSTREAM_HEAD + terminal,
                                                                     headers=mime(False)), retries=(2, 0, 0)) as calls:
                    headers = self.assert_terminal(await self.consume(request_headers), document)
                    self.assertNotIn(b"x-resumable-replay", headers)
                    rid = headers[b"x-resume-id"].decode()
                    buf = await self.store.get_exact(rid)
                    numbered = (f"id: {rid}:0\n".encode() + CONTROLS + HEAD, f"id: {rid}:1\n".encode() + terminal)
                    self.assertEqual((buf.status, buf.status_code, buf.next_seq), ("error", report["code"], 2))
                    self.assertIs(buf.native_sdk_error_first_frame, buf.events[-1])
                    self.assertEqual(tuple(event.encode() for event in buf.events), numbered)
                    self.assertEqual((buf.bytes_stored, self.store._bytes_used - before), (sum(map(len, numbered)),) * 2)
                    original = (tuple(buf.events), self.store._bytes_used, buf.fully_delivered)
                    self.channel = "web_proxy"  # Retained readers must not route a new upstream attempt.

                    for resume, start in (({"X-Resume-Id": rid}, 0), ({"Last-Event-ID": f"{rid}:0"}, 1),
                                          ({"Last-Event-ID": f"{rid}:1"}, 2)):
                        with self.subTest(start=start):
                            result = await self.consume(resume)
                            if start < 2:
                                replay_headers = self.assert_terminal(result, document, prefix=start == 0)
                            else:
                                failure, sent, chunks, replay_headers = result
                                self.assertEqual((failure, sent, chunks), (None, [PADDING], []))
                            self.assertEqual(replay_headers[b"x-resumable-replay"], b"1")
                            raw = await self.raw(source=calls[0], headers={"X-Resumable": "true", **resume})
                            self.assertEqual((raw.status_code, raw.headers.get("x-resumable-replay"), raw.content),
                                             (200, "1", RAW_PING + b"".join(numbered[start:])))
                    self.assertEqual((tuple(buf.events), self.store._bytes_used, buf.fully_delivered), original)
                    self.assertEqual(len(calls), 1)

    async def test_error_first_and_untyped_envelopes_keep_their_existing_wire_path(self):
        with patch.object(native_passthrough, "_sdk_native_provider_error_frame",
                          side_effect=AssertionError("unexpected provider terminal projection")):
            for document, typed in (({"error": ERROR, "responseId": "already first"}, True),
                                    ({"responseId": "untyped metadata", "error": {**ERROR, "code": "429"}}, False),
                                    ({"responseId": "untyped metadata", "error": {k: v for k, v in ERROR.items() if k != "code"}}, False)):
                with self.subTest(document=document):
                    terminal = frame(document)
                    async with self.provider(lambda *_: httpx.Response(200, content=UPSTREAM_HEAD + terminal,
                                                                         headers=mime(False))) as calls:
                        for retain in ("false", "true"):
                            result = await self.consume({"X-Resumable": retain})
                            if typed:
                                headers = self.assert_terminal(result, document, expected_wire=terminal)
                            else:
                                error, sent, chunks, headers = result
                                self.assertIsNone(error)
                                self.assertEqual((sent, chunks[-1].response_id), ([PADDING, HEAD, terminal], document["responseId"]))
                            if retain == "true":
                                buf = await self.store.get_exact(headers[b"x-resume-id"].decode())
                                self.assertIsNone(buf.native_sdk_error_first_frame)
                    self.assertEqual(len(calls), 2)

    async def test_deadline_wins_while_provider_terminal_is_awaiting_physical_close(self):
        closing, close_allowed, closed, started = (asyncio.Event() for _ in range(4))
        terminal = frame(DOCUMENT)

        class UpstreamBody(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield UPSTREAM_HEAD
                yield terminal

            async def aclose(self):
                closing.set()
                await close_allowed.wait()
                closed.set()

        base = generation_limiter.active
        with (patch.object(resumable, "request_timeout_seconds", return_value=.55),
              patch.object(native_passthrough, "_sdk_native_provider_error_frame",
                           side_effect=AssertionError("losing provider terminal projected"))):
            async with self.provider(lambda *_: httpx.Response(200, stream=UpstreamBody(),
                                                                 headers=mime(False))) as calls:
                reader = asyncio.create_task(self.consume({"X-Resumable": "true"}, observed=started))
                try:
                    await asyncio.wait_for(asyncio.gather(started.wait(), closing.wait()), 2)
                    buf, = self.store._buffers.values()
                    self.assertEqual((buf.next_seq, buf.status, generation_limiter.active), (1, "running", base + 1))
                    self.assertIsNone(buf.native_sdk_error_first_frame)
                    result = await asyncio.wait_for(asyncio.shield(reader), 2)
                    self.assertEqual((buf.next_seq, buf.status_code, buf._retired_by), (2, 504, "deadline"))
                    rid = buf.id
                    local_terminal = frame(buf.payload)
                    self.assert_terminal(result, buf.payload, expected_wire=local_terminal)
                    self.assertFalse(closed.is_set())
                finally:
                    close_allowed.set()
                    if not reader.done():
                        reader.cancel()
                    await asyncio.gather(reader, return_exceptions=True)

                await asyncio.wait_for(closed.wait(), 2)
                await asyncio.wait_for(asyncio.gather(*tuple(self.store._all_pumps), return_exceptions=True), 2)
                if buf._response_cleanup is not None:
                    await asyncio.wait_for(asyncio.shield(buf._response_cleanup), 2)
                self.assert_terminal(await self.consume({"Last-Event-ID": f"{rid}:0"}),
                                     buf.payload, prefix=False, expected_wire=local_terminal)
                raw = await self.raw(source=calls[0], headers={"X-Resumable": "true", "Last-Event-ID": f"{rid}:0"})
                self.assertEqual(raw.content, RAW_PING + f"id: {rid}:1\n".encode() + local_terminal)
                self.assertEqual((len(calls), buf.next_seq, generation_limiter.active), (1, 2, base))
                self.assertIsNone(buf.native_sdk_error_first_frame)

    async def test_matched_json_array_is_not_a_reader_projected_sse_transport(self):
        document = {**SIGNED, "responseId": "ordinary candidate", "error": {}}
        wire = b"[\n" + json.dumps(document, ensure_ascii=False).encode() + b",\n" + json.dumps(TAIL).encode() + b"\n]"
        with patch.object(native_passthrough, "_sdk_native_provider_error_frame",
                          side_effect=AssertionError("unexpected JSON array projection")):
            async with self.provider(lambda *_: httpx.Response(200, content=wire, headers=mime(True))) as calls:
                raw = await self.raw(query="alt=json", headers={"User-Agent": f"{sdk_label()} gl-python/3.12.1"})
            self.assertEqual((raw.status_code, raw.content, len(calls)), (200, wire, 1))
