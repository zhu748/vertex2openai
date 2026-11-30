"""OpenAI Chat can project custom calls and text, not Gemini-hosted Part owners."""
import base64
from contextlib import ExitStack
from unittest.mock import patch

import anti_truncation
from signature_store import SKIP_VALIDATOR_SENTINEL

import test_bounded_signature_origins as proof
from test_bounded_signature_origins import MODEL, provider_call, results
from test_claude_buffered_tool_order import read_events, reconstruct
from test_claude_omitted_signature_projection import new_cache
from test_empty_signed_cookie_parts import assistant
from test_literal_tool_call_id_carrier import _assistant as tool_assistant
from test_parallel_tool_controls import _request
from test_schema_contract_fidelity import SchemaRouteHarness


def b64(data):
    return base64.b64encode(data).decode()


HOSTED = {"toolCall": {"toolType": "GOOGLE_SEARCH_WEB", "id": "provider-only-id"},
          "thoughtSignature": b64(b"\xfbhosted-owner")}
UNPROJECTABLE = [
    HOSTED,
    {"executableCode": {"language": "PYTHON", "code": "# provider-only"},
     "thought": True, "thoughtSignature": b64(b"\xfccode-owner")},
    {"codeExecutionResult": {"outcome": "OUTCOME_OK"}, "text": None,
     "thought": True, "thoughtSignature": b64(b"\xfdresult-owner")},
    {"toolResponse": {"toolType": "GOOGLE_SEARCH_WEB"}, "thoughtSignature": b64(b"hosted-result")},
    {"functionResponse": {"parts": [{"inlineData": {"data": "AQI="}}]}, "thoughtSignature": b64(b"nested-media")},
]
SHELL = {"toolCall": {"toolType": "TOOL_TYPE_UNSPECIFIED", "args": {}},
         "codeExecutionResult": {"outcome": "OUTCOME_UNSPECIFIED", "output": ""},
         "executableCode": {}, "functionResponse": {"parts": [{"fileData": {"fileUri": ""}}]}}
CALL_BYTES = b"\xff\x80custom-call"
TEXT = {"text": "Checked.", "thoughtSignature": b64(b"text-owner")}
EMPTY = {"thoughtSignature": b64(b"standalone")}
EMPTY_SHELL = {**SHELL, "thoughtSignature": b64(b"empty-defaults")}


def exact_message(reply, stream):
    message = assistant(reply, stream)
    if stream:
        message["tool_calls"] = tool_assistant(reply, True)["tool_calls"]
    return message


class ChatNativeToolSignatures(SchemaRouteHarness):
    async def post(self, path, body, reply):
        self.reply = reply
        self.sent.clear()
        response = await self.client.post(path, json=body)
        self.assertEqual(response.status_code, 200, response.text[:400])
        self.assertEqual(len(self.sent), 1)
        if body.get("stream"):
            self.assertNotIn('"error":', response.text)
        return response

    async def echo_wire(self, path, body, protocol, message, ident):
        await self.post(path, {**body, "stream": False, "messages": [
            *body["messages"], message, *results(protocol, [ident], "OK")]}, [{"text": "done"}])
        sent = self.sent[0].get("variables", self.sent[0])
        return [part for turn in sent["contents"] if turn["role"] == "model" for part in turn["parts"]]

    async def test_exact_chat_echo_never_moves_native_bytes_and_preserves_real_siblings(self):
        for self.channel in ("api_key", "web_proxy"):
            for mode in ("json", "fake", "stream"):
                with self.subTest(channel=self.channel, mode=mode):
                    self.settings["fake_streaming"] = mode == "fake"
                    path, body = _request("openai", "auto", stream=mode != "json")
                    body["model"] = MODEL
                    call = provider_call("issued-client-call", CALL_BYTES)
                    reply = await self.post(path, body, [TEXT, EMPTY, *UNPROJECTABLE, EMPTY_SHELL, call])
                    for marker in ["provider-only", *(p["thoughtSignature"] for p in UNPROJECTABLE)]:
                        self.assertNotIn(marker, reply.text)
                    msg = exact_message(reply, body["stream"])
                    self.assertEqual(msg["content"], TEXT["text"])
                    self.assertEqual(msg["tool_calls"][0]["extra_content"]["google"]["thought_signature"], b64(CALL_BYTES))
                    extra = msg["extra_content"]
                    self.assertEqual(extra["vertex2openai"], {"partial_part_projection": True})
                    self.assertEqual(extra["google"]["ordinary_parts"], [
                        {"kind": kind, "text": part.get("text", ""), "thought_signature": part["thoughtSignature"]}
                        for kind, part in (("text", TEXT), ("signature_only", EMPTY), ("signature_only", EMPTY_SHELL))])
                    self.assertEqual(extra["google"]["thought_signature"], EMPTY_SHELL["thoughtSignature"])
                    parts = await self.echo_wire(path, body, "openai", msg, call["functionCall"]["id"])
                    self.assertEqual([base64.urlsafe_b64decode(p["thoughtSignature"]) for p in parts],
                                     [b"text-owner", b"standalone", b"empty-defaults", CALL_BYTES])
                    self.assertEqual([p.get("text") for p in parts], [TEXT["text"], "", "", None])
                    self.assertEqual(parts[-1]["functionCall"], call["functionCall"])

    async def test_ambiguous_mixed_part_preserves_visible_fields_but_never_assigns_its_signature(self):
        for self.channel in ("api_key", "web_proxy"):
            for mode in ("json", "fake", "stream"):
                with self.subTest(channel=self.channel, mode=mode):
                    self.settings["fake_streaming"] = mode == "fake"
                    path, body = _request("openai", "auto", stream=mode != "json")
                    body["model"] = MODEL
                    call_id = f"mixed-{self.channel}-{mode}"
                    call = provider_call(call_id)
                    reply = await self.post(path, body, [{**HOSTED, "text": "visible"}, {**call, **HOSTED}])
                    self.assertNotIn(HOSTED["thoughtSignature"], reply.text)
                    msg = exact_message(reply, body["stream"])
                    self.assertEqual(msg["content"], "visible")
                    self.assertEqual(msg["extra_content"]["google"]["ordinary_parts"], [{"kind": "text", "text": "visible"}])
                    c, = msg["tool_calls"]
                    self.assertEqual((c["id"], c["function"]["name"]), (call_id, "weather"))
                    self.assertNotIn("extra_content", c)
                    parts = await self.echo_wire(path, body, "openai", msg, call_id)
                    self.assertEqual([p.get("text") for p in parts], ["visible", None])
                    self.assertTrue(all("thoughtSignature" not in p for p in parts), parts)

    async def test_missing_extensions_cannot_recover_a_same_visible_fenced_batch(self):
        for self.channel in ("api_key", "web_proxy"):
            for mode in ("json", "fake", "stream"):
                for protocol in ("openai", "claude"):
                    with self.subTest(channel=self.channel, mode=mode, protocol=protocol), ExitStack() as stack:
                        new_cache(stack)
                        self.settings["fake_streaming"] = mode == "fake"
                        path, body = _request(protocol, "auto", stream=mode != "json")
                        body["model"] = MODEL
                        if protocol == "claude":
                            body["thinking"] = {"type": "enabled", "display": "omitted", "budget_tokens": 1024}
                        ident = "same-visible-call"
                        call = provider_call(ident, CALL_BYTES)
                        # No ordinary Parts: even the tool-only terminal snapshot must carry the fence.
                        original = await self.post(path, body, [call])
                        thin = proof.BoundedOriginRoutes.assistant_echo(self, original, protocol, mode)
                        orig_call, = await self.echo_wire(path, body, protocol, thin, ident)
                        self.assertEqual(base64.urlsafe_b64decode(orig_call["thoughtSignature"]), CALL_BYTES)
                        # Deliberately reuse even the genuine call signature: a different
                        # signature would accidentally fence via a cache collision alone.
                        incomplete = await self.post(path, body, [HOSTED, call])
                        self.assertEqual(thin, proof.BoundedOriginRoutes.assistant_echo(self, incomplete, protocol, mode))
                        self.assertNotIn(HOSTED["thoughtSignature"], incomplete.text)
                        fenced, = await self.echo_wire(path, body, protocol, thin, ident)
                        self.assertNotIn("thoughtSignature", fenced)

    async def test_synthetic_transport_cannot_erase_the_fence_when_it_discards_private_text(self):
        private_name = "v2o_emit_fixture"
        private = {"functionCall": {"id": "private", "name": private_name, "args": {"content": "decoded"}}}
        self.settings["anti_truncation_mode"] = "both"
        with patch.object(anti_truncation.secrets, "token_hex", return_value="fixture"):
            for self.channel in ("api_key", "web_proxy"):
                for alias, stream in (("nonstream", False), ("stream", True)):
                    for parts in ([private, {**HOSTED, "text": "suppressed"}], [private, HOSTED], [{**HOSTED, **private}]):
                        with self.subTest(channel=self.channel, alias=alias, parts=parts):
                            path, body = _request("openai", "auto", stream=stream)
                            body["model"] = MODEL + "-antitruncation-" + alias
                            reply = await self.post(path, body, [*parts, provider_call("real", CALL_BYTES)])
                            msg = exact_message(reply, stream)
                            self.assertEqual(msg["content"], "decoded")
                            self.assertNotIn("suppressed", reply.text)
                            self.assertNotIn(HOSTED["thoughtSignature"], reply.text)
                            self.assertEqual(msg["extra_content"]["vertex2openai"], {"partial_part_projection": True})
                            call, = msg["tool_calls"]
                            self.assertEqual(call["extra_content"]["google"]["thought_signature"], b64(CALL_BYTES))

    async def test_private_text_keeps_a_separate_explicit_signed_empty_thought_on_exact_echo(self):
        self.settings["anti_truncation_mode"] = "both"
        name, ident = "v2o_emit_fixture", "city-tool-with-empty-thought"
        private = {"functionCall": {"id": "private", "name": name, "args": {"content": "decoded"}},
                   "thoughtSignature": b64(b"private text call")}
        bare = {"thoughtSignature": b64(b"private late signature")}
        thought = {"text": "Reviewing parks.", "thought": True, "thoughtSignature": b64(b"ordinary thought")}
        empty = {"text": "", "thought": True, "thoughtSignature": b64(b"empty ordinary thought")}
        real = provider_call(ident, CALL_BYTES)
        with patch.object(anti_truncation.secrets, "token_hex", return_value="fixture"):
            for self.channel in ("api_key", "web_proxy"):
                for alias, stream in (("stream", False), ("stream", True), ("nonstream", True)):
                    with self.subTest(channel=self.channel, alias=alias, stream=stream):
                        path, body = _request("openai", "auto", stream=stream)
                        body["model"] = MODEL + "-antitruncation-" + alias
                        reply = await self.post(path, body, [private, bare, thought, empty, real])
                        for hidden in (name, private["thoughtSignature"], bare["thoughtSignature"]):
                            self.assertNotIn(hidden, reply.text)
                        msg = exact_message(reply, stream)
                        self.assertEqual((msg["content"], msg["reasoning_content"]), ("decoded", thought["text"]))
                        call, = msg["tool_calls"]
                        self.assertEqual((call["id"], call["extra_content"]["google"]["thought_signature"]),
                                         (ident, real["thoughtSignature"]))
                        google = msg["extra_content"]["google"]
                        self.assertEqual(google["ordinary_parts"], [
                            {"kind": "text", "text": "decoded"},
                            *({"kind": "thought", "text": part["text"], "thought_signature": part["thoughtSignature"]}
                              for part in (thought, empty)),
                        ])
                        self.assertEqual(google["part_order"], [
                            *({"type": "ordinary", "index": index} for index in range(3)),
                            {"type": "tool_call", "index": 0},
                        ])
                        parts = await self.echo_wire(path, body, "openai", msg, ident)
                        # The SDK serializes bytes with the Base64URL alphabet.
                        replayed = [{**part, "thoughtSignature": b64(base64.urlsafe_b64decode(part["thoughtSignature"]))}
                                    if "thoughtSignature" in part else part for part in parts]
                        self.assertEqual(replayed, [{"text": "decoded"}, thought, empty, real])
                        sent = self.sent[0].get("variables", self.sent[0])
                        result, = (part for turn in sent["contents"] for part in turn["parts"] if "functionResponse" in part)
                        self.assertEqual(result, {"functionResponse": {
                            "id": ident, "name": real["functionCall"]["name"], "response": {"result": "OK"},
                        }})

    async def test_chat_empty_thought_extension_does_not_change_buffered_claude_order(self):
        self.settings["anti_truncation_mode"] = "both"
        self.channel = "api_key"
        name = "v2o_emit_fixture"
        private = {"functionCall": {"id": "private", "name": name, "args": {"content": "Checking both cities."}}}
        empty = {"text": "", "thought": True, "thoughtSignature": b64(b"separate empty thought")}
        first, second = (provider_call(f"city-{n}", bytes([n])) for n in (1, 2))

        def tool(part):
            call = part["functionCall"]
            return {"type": "tool_use", "id": call["id"], "name": call["name"], "input": call["args"]}

        with patch.object(anti_truncation.secrets, "token_hex", return_value="fixture"):
            for alias, fake in (("stream", True), ("nonstream", False)):
                self.settings["fake_streaming"] = fake
                for omitted in (False, True):
                    with self.subTest(alias=alias, omitted=omitted):
                        path, body = _request("claude", "auto", stream=True)
                        body["model"] = MODEL + "-antitruncation-" + alias
                        if omitted:
                            body["thinking"] = {"type": "enabled", "budget_tokens": 1024, "display": "omitted"}
                        reply = await self.post(path, body, [first, private, empty, second])
                        events = read_events(reply.text)
                        self.assertEqual(reconstruct(self, events), [
                            tool(first), {"type": "text", "text": "Checking both cities."}, tool(second),
                        ])
                        self.assertEqual((events[-2]["delta"]["stop_reason"], events[-1]["type"]),
                                         ("tool_use", "message_stop"))
                        for hidden in (name, first["thoughtSignature"], empty["thoughtSignature"], second["thoughtSignature"]):
                            self.assertNotIn(hidden, reply.text)

    async def test_unmarked_missing_chat_and_untouched_native_input_keep_their_existing_policies(self):
        call = provider_call("no-hosted-part")
        for self.channel in ("api_key", "web_proxy"):
            path, body = _request("openai", "auto")
            body["model"] = MODEL
            # No mark or original whatsoever: don't change the caller's pre-existing
            # missing-signature policy outside the new, explicitly lossy projection.
            old = {"role": "assistant", "content": None, "tool_calls": [{
                "id": call["functionCall"]["id"], "type": "function",
                "function": {"name": "weather", "arguments": "{}"}}]}
            parts = await self.echo_wire(path, body, "openai", old, old["tool_calls"][0]["id"])
            encoded = parts[0]["thoughtSignature"]
            self.assertEqual(encoded, SKIP_VALIDATOR_SENTINEL.decode() if self.channel == "api_key"
                             else b64(SKIP_VALIDATOR_SENTINEL))

        # Native Studio sends the client's actual typed history, not flattened Chat metadata.
        turns = [{"role": "user", "parts": [{"text": "fixture"}]}, {"role": "model", "parts": [HOSTED, call]},
                 {"role": "user", "parts": [{"functionResponse": {"name": "weather", "id": "no-hosted-part",
                                                                  "response": {"value": "OK"}}}]}]
        reply = await self.post(f"/v1beta/models/{MODEL}:generateContent", {"contents": turns}, [HOSTED, call])
        self.assertEqual(self.sent[0]["variables"]["contents"], turns)
        self.assertEqual(reply.json()["candidates"][0]["content"]["parts"], [HOSTED, call])

    async def test_interleaved_public_siblings_keep_claude_block_order_in_buffered_sse(self):
        self.settings["fake_streaming"] = True
        for self.channel in ("api_key", "web_proxy"):
            for hosted in ({"toolCall": HOSTED["toolCall"]}, HOSTED):
                with self.subTest(channel=self.channel, signed="thoughtSignature" in hosted):
                    path, body = _request("claude", "auto", stream=True)
                    reply = await self.post(path, body, [{"text": "a"}, hosted,
                        provider_call("client-call", CALL_BYTES), {"text": "b"}])
                    self.assertNotIn("partial_part_projection", reply.text)
                    self.assertNotIn("provider-only", reply.text)
                    before, call, after = reconstruct(self, read_events(reply.text))
                    self.assertEqual([before, after], [{"type": "text", "text": t} for t in ("a", "b")])
                    self.assertEqual((call["type"], call["id"]), ("tool_use", "client-call"))
