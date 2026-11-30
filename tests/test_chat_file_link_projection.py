"""A displayed file link is plain Chat history, not a signed Gemini fileData Part."""
import base64
from contextlib import ExitStack

import test_bounded_signature_origins as proof
from test_chat_native_tool_signatures import exact_message
from test_claude_omitted_signature_projection import new_cache
from test_empty_signed_cookie_parts import INPUT, MODEL
from test_parallel_tool_controls import _request
from test_req_round15_contracts import chunks
from test_schema_contract_fidelity import SchemaRouteHarness


PDF = {"fileData": {"mimeType": "application/pdf", "fileUri": "gs://bucket/report.pdf", "displayName": "report"},
       "thoughtSignature": base64.b64encode(b"pdf-owner").decode()}
LINK = "[File](gs://bucket/report.pdf)"
BEFORE = {"text": "Report: ", "thoughtSignature": "AQI="}
AFTER = {"text": " Ready.", "thoughtSignature": "+/8="}


class ChatFileProjection(SchemaRouteHarness):
    async def generate(self, body, parts):
        self.reply = parts
        self.sent.clear()
        result = await self.client.post("/v1/chat/completions", json=body)
        self.assertEqual(result.status_code, 200, result.text[:400])
        self.assertEqual(len(self.sent), 1)
        return result

    def model_parts(self):
        wire = self.sent[0].get("variables", self.sent[0])
        return [part for content in wire["contents"] if content["role"] == "model" for part in content["parts"]]

    async def test_exact_echo_keeps_visible_file_link_unsigned_and_preserves_signed_text_siblings(self):
        for self.channel in ("api_key", "web_proxy"):
            for mode in ("json", "fake", "stream"):
                for thought in (False, True):
                    with self.subTest(channel=self.channel, mode=mode, thought=thought):
                        stream = mode != "json"
                        self.settings["fake_streaming"] = mode == "fake"
                        body = {"model": MODEL, "stream": stream, "messages": [INPUT]}
                        reply = await self.generate(body, [BEFORE, {**PDF, "thought": thought}, AFTER])
                        self.assertNotIn(PDF["thoughtSignature"], reply.text)
                        message = exact_message(reply, stream)
                        # No tool calls were emitted; don't echo an invented empty tool batch.
                        message.pop("tool_calls", None)
                        visible = BEFORE["text"] + ("" if thought else LINK) + AFTER["text"]
                        self.assertEqual(message["content"], visible)
                        self.assertEqual(message.get("reasoning_content") or "", LINK if thought else "")
                        extra = message["extra_content"]
                        self.assertEqual(extra["vertex2openai"], {"partial_part_projection": True})
                        self.assertEqual(extra["google"]["ordinary_parts"], [
                            {"kind": "text", "text": BEFORE["text"], "thought_signature": BEFORE["thoughtSignature"]},
                            {"kind": "thought" if thought else "text", "text": LINK},
                            {"kind": "text", "text": AFTER["text"], "thought_signature": AFTER["thoughtSignature"]},
                        ])
                        await self.generate({**body, "stream": False, "messages": [
                            INPUT, message, {"role": "user", "content": "Continue."}]}, [{"text": "done"}])
                        first, link, last = self.model_parts()
                        self.assertEqual([p["text"] for p in (first, link, last)], [BEFORE["text"], LINK, AFTER["text"]])
                        self.assertEqual((link.get("thought") is True, link.get("thoughtSignature")), (thought, None))
                        self.assertFalse(any("fileData" in p or "inlineData" in p for p in (first, link, last)))
                        self.assertEqual([proof.original(p) for p in (first, last)], [b"\x01\x02", b"\xfb\xff"])

    async def test_file_only_has_a_plain_descriptor_without_other_signatures(self):
        for self.channel in ("api_key", "web_proxy"):
            with self.subTest(channel=self.channel):
                body = {"model": MODEL, "stream": True, "messages": [INPUT]}
                reply = await self.generate(body, [PDF])
                message = exact_message(reply, True)
                self.assertEqual(message["content"], LINK)
                self.assertEqual(message["extra_content"], {
                    "vertex2openai": {"partial_part_projection": True},
                    "google": {"ordinary_parts": [{"kind": "text", "text": LINK}],
                               "part_order": [{"type": "ordinary", "index": 0}]},
                })

    async def test_file_projection_does_not_certify_the_same_literal_text_tool_turn(self):
        for self.channel in ("api_key", "web_proxy"):
            for mode in ("json", "fake", "stream"):
                with self.subTest(channel=self.channel, mode=mode), ExitStack() as stack:
                    new_cache(stack)
                    self.settings["fake_streaming"] = mode == "fake"
                    _, body = _request("openai", "auto", stream=mode != "json")
                    body["model"] = MODEL
                    call_id = "issued-report-call"
                    call_bytes = b"original client call"
                    call = proof.provider_call(call_id, call_bytes)
                    literal = await self.generate(body, [{"text": LINK}, call])
                    echo = proof.BoundedOriginRoutes.assistant_echo(self, literal, "openai", mode)
                    next_body = {**body, "stream": False,
                                 "messages": [*body["messages"], echo, *proof.results("openai", [call_id], "OK")]}
                    await self.generate(next_body, [{"text": "done"}])
                    before, = proof.wire_calls(self.sent[0])
                    self.assertEqual(proof.original(before), call_bytes)
                    file_reply = await self.generate(body, [PDF, call])
                    self.assertEqual(proof.BoundedOriginRoutes.assistant_echo(self, file_reply, "openai", mode), echo)
                    exact = exact_message(file_reply, mode != "json")
                    self.assertEqual(exact["tool_calls"][0]["extra_content"]["google"]["thought_signature"],
                                     call["thoughtSignature"])
                    exact_reply = {**next_body, "messages": [
                        *body["messages"], exact, *proof.results("openai", [call_id], "OK")]}
                    await self.generate(exact_reply, [{"text": "done"}])
                    visible, exact_call = self.model_parts()
                    self.assertEqual(visible, {"text": LINK})
                    self.assertEqual(proof.original(exact_call), call_bytes)
                    await self.generate(next_body, [{"text": "done"}])
                    after, = proof.wire_calls(self.sent[0])
                    self.assertIsNone(proof.original(after))

    async def test_image_and_no_mime_keep_image_presentation_without_the_file_fence(self):
        uri = "gs://bucket/figure.png"
        for self.channel in ("api_key", "web_proxy"):
            for mime in ({"mimeType": "image/png"}, {}):
                with self.subTest(channel=self.channel, mime=mime):
                    reply = await self.generate({"model": MODEL, "messages": [INPUT]}, [
                        {"fileData": {"fileUri": uri, **mime}, "thoughtSignature": "AQI="}])
                    message = exact_message(reply, False)
                    self.assertEqual(message["content"], f"![Image]({uri})")
                    self.assertEqual(message["extra_content"].keys(), {"google"})
                    self.assertEqual(message["extra_content"]["google"]["ordinary_parts"],
                                     [{"kind": "image", "text": "", "thought_signature": "AQI="}])

    async def test_native_studio_keeps_the_original_file_and_its_signature(self):
        self.channel = "web_proxy"
        self.reply = [BEFORE, PDF]
        for action in ("generateContent", "streamGenerateContent?alt=sse"):
            with self.subTest(action=action):
                result = await self.client.post(f"/v1beta/models/{MODEL}:{action}",
                    json={"contents": [{"role": "user", "parts": [{"text": "Report"}]}]})
                self.assertEqual(result.status_code, 200, result.text)
                frames = chunks(result.text) if "?" in action else [result.json()]
                parts = [p for frame in frames for cand in frame["candidates"]
                         for p in cand.get("content", {}).get("parts", ())]
                self.assertEqual(parts, [BEFORE, PDF])

    async def test_hidden_studio_file_thought_stays_hidden(self):
        self.channel = "web_proxy"
        self.settings["native_thinking_mode"] = "off"
        reply = await self.generate({"model": MODEL, "messages": [INPUT]}, [BEFORE, {**PDF, "thought": True}])
        message = exact_message(reply, False)
        self.assertEqual(message["content"], BEFORE["text"])
        self.assertNotIn("reasoning_content", message)
        self.assertNotIn("vertex2openai", message["extra_content"])
        self.assertEqual(message["extra_content"]["google"]["ordinary_parts"][-1],
                         {"kind": "signature_only", "text": "", "thought_signature": PDF["thoughtSignature"]})
