"""The pinned Python reader must not split legal JSON inside a model Part or error."""
import asyncio
import json
import unittest
from unittest.mock import patch

import httpx
from google.genai import errors, types

from express_fingerprint import sdk_label
from replay_event import ReplayEvent
import resumable
from routes import chat_api
from test_native_cookie_candidate_groups import USER, candidate, model
from test_native_sdk_sse_keepalive import MODEL, PATH, PADDING, PROMPT, GatedBody, NativeSDKHarness, encoded, mime
from upstreams import native_passthrough as native


BREAKS = ("\u0085", "\u2028", "\u2029")
MATCH = {"x-goog-api-client": f"{sdk_label()}+chat gl-python/3.12.3"}
RAW_PROFILES = ({}, {"user-agent": f"{sdk_label()} gl-node/22.14.0"},
                {"x-goog-api-client": "google-genai-sdk/2.31.1 gl-python/3.12.3"},
                {"user-agent": f"{sdk_label()}+chat", "x-goog-api-client": "gl-python/3.12.3"})
ARG = "汉\\🌱" + "".join(BREAKS) + r"\u2028"
SIGNED = {"text": ARG, "thoughtSignature": "AQI="}
ROOT = candidate([SIGNED], finishReason="STOP")


def expected_view(data):
    # Use the JSON encoder as oracle, not the implementation's replacement table.
    for char in BREAKS:
        data = data.replace(char.encode(), json.dumps(char)[1:-1].encode())
    return data


class Body(GatedBody):
    def __init__(self, *steps):
        super().__init__(*steps)
        self.closes = 0

    async def aclose(self):
        self.closes += 1


class SDKLineSeparators(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.settings["resumable_enabled"] = True
        self.store = resumable.ResumableStore()
        self.addAsyncCleanup(self.store.aclose)
        for owner in (native, chat_api):
            self.enterContext(patch.object(owner, "resumable_store", self.store))

    async def test_async_sdk_calls_once_and_echoes_the_original_signed_native_part(self):
        for channel, retained in (("api_key", False), ("api_key", True), ("web_proxy", False)):
            self.channel = channel
            studio = channel == "web_proxy"
            for sep in (*BREAKS, "\n", "🌱"):
                with self.subTest(channel=channel, retained=retained, sep=ascii(sep)):
                    note = "a" + sep + r"b\u2028"
                    tool = {"functionCall": {"id": "source", "name": "read_note", "args": {"note": note}},
                            "thoughtSignature": "AQI="}
                    bodies, sources, invoked, writes = [], [], [], []

                    def read_note(note: str):
                        """Return the local fixture note."""
                        invoked.append(note)
                        return "read"

                    def provider(req, attempt):
                        payload = json.loads(req.content)
                        bodies.append(payload.get("variables", payload)["contents"])
                        item = candidate([tool if attempt == 1 else {"text": "done"}], finishReason="STOP")
                        body = Body(encoded(item, studio=studio))
                        sources.append(body)
                        return httpx.Response(200, stream=body, headers=mime(studio))

                    sdk = self.api(writes.append, headers={"X-Resumable": str(retained).lower()})
                    chat = sdk.aio.chats.create(model=MODEL, config=types.GenerateContentConfig(tools=[read_note]))
                    async with self.provider(provider), asyncio.timeout(4):
                        chunks = [item async for item in await chat.send_message_stream(USER["parts"][0]["text"])]
                    result = {"role": "user", "parts": [{"functionResponse": {"name": "read_note",
                                                                              "response": {"result": "read"}}}]}
                    self.assertEqual((bodies, invoked, [b.closes for b in sources]),
                                     ([[USER], [USER, model([tool]), result]], [note], [1, 1]))
                    observed = next(p for c in chunks for v in c.candidates or () if v.content
                                    for p in v.content.parts if p.function_call)
                    self.assertEqual((observed.function_call.id, observed.function_call.args, observed.thought_signature),
                                     ("source", {"note": note}, b"\x01\x02"))
                    self.assertTrue(all(char.encode() not in b"".join(writes) for char in BREAKS))

    async def test_replay_projection_does_not_rewrite_numbered_storage_poll_or_other_readers(self):
        self.channel = "api_key"
        frame = encoded(ROOT, studio=False)
        replay_key = {"X-Resumable": "true", "Idempotency-Key": "offline-reader-view"}
        upstream = Body(frame)
        raw_ping = b": keep-alive\n\n"
        async with self.provider(lambda *_: httpx.Response(200, stream=upstream, headers=mime(False))) as posts:
            for index in range(2):
                sent, starts = [], []
                sdk = self.api(sent.append, headers=replay_key, on_start=starts.append)
                chunk, = await self.receive(sdk)
                part = chunk.candidates[0].content.parts[0]
                self.assertEqual((part.text, part.thought_signature), (ARG, b"\x01\x02"))
                self.assertEqual((sent, dict(starts[0]["headers"]).get(b"x-resumable-replay")),
                                 ([PADDING, expected_view(frame)], b"1" if index else None))
            rid = dict(starts[0]["headers"])[b"x-resume-id"].decode()
            numbered = f"id: {rid}:0\n".encode() + frame
            buf = await self.store.get_exact(rid)
            before = (tuple(buf.events), self.store._bytes_used)
            self.assertEqual((tuple(e.encode() for e in buf.events), self.store._bytes_used), ((numbered,), len(numbered)))
            poll = await self.client.get("/v1/resumable/" + rid, headers=MATCH)
            self.assertEqual(poll.json()["events"], [{"seq": 0, "data": numbered.decode()}])
            for profile in RAW_PROFILES:
                with self.subTest(profile=profile):
                    raw = await self.client.post(PATH + "?alt=sse", content=posts[0].content,
                        headers={**profile, "X-Resumable": "true", "X-Resume-Id": rid, "content-type": "application/json"})
                    self.assertEqual((raw.status_code, raw.content), (200, raw_ping + numbered))
            self.assertEqual((len(posts), upstream.closes, before), (1, 1, (tuple(buf.events), self.store._bytes_used)))

    async def test_signed_prefix_before_late_error_and_cursor_replay_keep_typed_429(self):
        self.channel = "api_key"
        head = candidate([{"text": "ok", "thoughtSignature": "AQI="}])
        error = {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED", "message": ARG}}
        for other_first in (False, True):
            doc = {"responseId": "fixture", **error} if other_first else error
            for retained in (False, True):
                with self.subTest(other_first=other_first, retained=retained):
                    body = Body(encoded(head, studio=False), encoded(doc, studio=False))
                    rid = None
                    async with self.provider(lambda *_: httpx.Response(200, stream=body, headers=mime(False))) as posts:
                        for read in range(1 + int(retained)):
                            sent, starts = [], []
                            headers = ({"Last-Event-ID": f"{rid}:0"} if read else
                                       {"X-Resumable": str(retained).lower(), "Idempotency-Key": "late-" + str(other_first)})
                            sdk = self.api(sent.append, headers=headers, on_start=starts.append)
                            chunks = await sdk.aio.models.generate_content_stream(model=MODEL, contents=PROMPT)
                            if not read:
                                first = await anext(chunks)
                                self.assertEqual(first.candidates[0].content.parts[0].thought_signature, b"\x01\x02")
                            with self.assertRaises(errors.ClientError) as caught:
                                await anext(chunks)
                            self.assertEqual((caught.exception.code, caught.exception.details), (429, doc))
                            self.assertEqual(starts[0]["status"], 200)
                            self.assertIn(expected_view(json.dumps(ARG, ensure_ascii=False).encode()), b"".join(sent))
                            if retained:
                                rid = dict(starts[0]["headers"])[b"x-resume-id"].decode()
                        if retained:
                            buf = await self.store.get_exact(rid)
                            self.assertIn("".join(BREAKS), buf.events[-1])
                            self.assertEqual(json.loads(ReplayEvent(buf.events[-1]).data()), doc)
                    self.assertEqual((len(posts), body.closes), (1, 1))

    async def test_fast_http_stays_raw_and_slow_setup_error_is_readable_after_200(self):
        self.channel = "api_key"
        doc = {"error": {"code": 429, "message": ARG, "status": "RESOURCE_EXHAUSTED"}}
        payload = json.dumps(doc, ensure_ascii=False).encode()
        for retained in (False, True):
            for slow in (False, True):
                with self.subTest(retained=retained, slow=slow):
                    release = asyncio.Event()
                    if not slow:
                        release.set()
                    sent, starts = [], []

                    def start(msg):
                        starts.append(msg)
                        release.set()

                    body = Body(release, payload)
                    headers = {"X-Resumable": str(retained).lower(), "Idempotency-Key": "setup-" + str(slow)}
                    sdk = self.api(sent.append, headers=headers, on_start=start)
                    async with self.provider(lambda *_: httpx.Response(429, headers={
                        "content-type": "application/json", "retry-after": "2"}, stream=body)) as posts:
                        with (patch.object(native, "SETUP_FAST_WINDOW_SECONDS", .02 if slow else 2),
                              self.assertRaises(errors.ClientError) as caught):
                            await self.receive(sdk)
                    self.assertEqual((caught.exception.code, caught.exception.message, starts[0]["status"]),
                                     (429, ARG, 200 if slow else 429))
                    wire = b"".join(sent)
                    if slow:
                        self.assertTrue(all(sep.encode() not in wire for sep in BREAKS))
                        self.assertIn(br"\u2029", wire)
                    else:
                        self.assertEqual(wire, payload)
                    self.assertEqual((len(posts), body.closes), (1, 1))

    async def test_nonmatching_direct_sse_and_even_matching_json_never_get_the_sdk_view(self):
        frame = encoded(ROOT, studio=False)
        for channel in ("web_proxy", "api_key"):
            self.channel = channel
            studio = channel == "web_proxy"
            for alt, profile in (("sse", RAW_PROFILES[0]), ("sse", RAW_PROFILES[1]), ("json", MATCH)):
                with self.subTest(channel=channel, alt=alt, profile=profile):
                    wire = (encoded(ROOT, studio=True) if studio else
                            frame if alt == "sse" else json.dumps([ROOT], ensure_ascii=False).encode())
                    body = Body(wire)
                    async with self.provider(lambda *_: httpx.Response(200, stream=body,
                            headers=mime(studio or alt == "json"))) as posts:
                        raw = await self.client.post(PATH + "?alt=" + alt, headers=profile, json={"contents": PROMPT})
                    self.assertEqual((raw.status_code, len(posts), body.closes), (200, 1, 1))
                    if not studio:
                        self.assertEqual(raw.content, (PADDING if alt == "sse" else b"") + wire)
                    self.assertIn("".join(BREAKS).encode(), raw.content)

    async def test_fragmented_cookie_group_and_late_cookie_failure_are_readable(self):
        self.channel = "web_proxy"
        # The byte iterator encodes slices of *characters*; put separators on
        # both sides of a slice boundary. It must remain one signed model Part.
        text = ("a" * (64 * 1024 - 1) + BREAKS[0] + BREAKS[1] + "汉" * 64 * 1024 + BREAKS[2]) * 5
        head = candidate([{"text": text, "thoughtSignature": "AQI="}])
        error = {"error": {"code": 429, "message": ARG, "status": "RESOURCE_EXHAUSTED"}}
        source = Body(encoded(head, studio=True), json.dumps(error, ensure_ascii=False).encode() + b"\n")
        sent = []
        async with self.provider(lambda *_: httpx.Response(200, stream=source, headers=mime(True))) as posts:
            sdk = self.api(sent.append)
            chunks = await sdk.aio.models.generate_content_stream(model=MODEL, contents=PROMPT)
            first = await anext(chunks)
            part, = first.candidates[0].content.parts
            self.assertEqual((part.text, part.thought_signature), (text, b"\x01\x02"))
            self.assertGreater(len(sent), 10)
            with self.assertRaises(errors.ClientError) as caught:
                await anext(chunks)
            self.assertEqual((caught.exception.code, caught.exception.message, len(posts), source.closes),
                             (429, ARG, 1, 1))


class ReaderEscapeDomain(unittest.TestCase):
    def test_preserves_healthy_identity_and_does_not_match_shared_utf8_octets(self):
        from native_sdk_view import escape_sdk_json

        for plain in ("a" * 65536, "汉" * 32000, "🌱" * 16000, ("“”“·©€䀅漢" * 8192),
                      "䀅" * 9000 + "“" + "漢" * 9000, r"\\u0085/\u2028/\u2029"):
            for value in (plain, plain.encode()):
                self.assertIs(escape_sdk_json(value), value)
        # Leading and trailing nonmatching lookalikes on both sides of a real
        # separator, literal backslashes, separators in keys, and all orders.
        for break1 in BREAKS:
            for break2 in BREAKS:
                with self.subTest(pair=(ascii(break1), ascii(break2))):
                    doc = {"“" + break1 + "漢": "·" + break2 + r"\u2028" + break1 + "”"}
                    raw = json.dumps(doc, ensure_ascii=False)
                    for value in (raw, raw.encode()):
                        view = escape_sdk_json(value)
                        self.assertEqual(json.loads(view), doc)
                        self.assertEqual(view.encode() if isinstance(view, str) else view, expected_view(raw.encode()))
