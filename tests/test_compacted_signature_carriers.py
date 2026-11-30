"""Real outgoing Google SDK and Studio requests keep signatures on their own Parts."""
import base64
import copy
import os
from unittest.mock import patch

from test_generated_image_history import BLUE, RED
from test_responses_api import MODEL, assistant, continuation, request, signature
from test_schema_contract_fidelity import SchemaRouteHarness


class CompactedSignatureCarriers(SchemaRouteHarness):
    async def chat(self, messages, *, with_tool=False):
        body = {"model": MODEL, "messages": messages}
        if with_tool:
            body["tools"] = [{"type": "function", "function": {
                "name": "count_colors", "parameters": {"type": "object"}}}]
        response = await self.client.post("/v1/chat/completions", json=body)
        self.assertEqual(response.status_code, 200, response.text[:240])
        return response.json()["choices"][0]["message"]

    def model_parts(self):
        wire = self.sent[-1].get("variables", self.sent[-1])
        return [p for turn in wire["contents"] if turn["role"] == "model" for p in turn["parts"]]

    def assert_tool(self, ident, expected_signature):
        call, = (p for p in self.model_parts() if "functionCall" in p)
        self.assertEqual(call["functionCall"]["id"], ident)
        self.assertEqual(signature(call), expected_signature)
        wire = self.sent[-1].get("variables", self.sent[-1])
        result, = (p for turn in wire["contents"] for p in turn["parts"] if "functionResponse" in p)
        self.assertEqual(result["functionResponse"]["id"], ident)
        self.assertEqual(result["functionResponse"]["name"], call["functionCall"]["name"])
        self.assertNotIn("thoughtSignature", result)

    async def test_compacted_chat_typed_carriers_do_not_move_to_another_part(self):
        text = "provider's actual ordinary text"
        reasoning = "provider's actual thought"
        for self.channel in ("api_key", "web_proxy"):
            for with_tool in (False, True):
                for kind in ("text", "thought", "signature_only", None):
                    with self.subTest(channel=self.channel, with_tool=with_tool, kind=kind):
                        prompt = [{"role": "user", "content": f"offline {self.channel}/{with_tool}/{kind}"}]
                        badge = f"original carrier {kind}".encode()
                        encoded = base64.b64encode(badge).decode()
                        source = [{"text": reasoning, "thought": True}, {"text": text}]
                        if kind == "signature_only":
                            source.append({"thoughtSignature": encoded})
                        else:
                            source[0 if kind == "thought" else 1]["thoughtSignature"] = encoded
                        ident = f"op-{self.channel}-{kind}"
                        if with_tool:
                            source.append(assistant(ident, b"explicit function carrier"))
                        self.reply = source
                        emitted = await self.chat(prompt, with_tool=with_tool)
                        metadata = copy.deepcopy(emitted["extra_content"]["google"])
                        self.assertEqual(metadata["thought_signature"], encoded)
                        for case in ("exact", "compact", "missing", "empty"):
                            if kind in (None, "signature_only") and case not in ("exact", "compact"):
                                continue
                            with self.subTest(case=case):
                                m = copy.deepcopy(emitted)
                                google = m["extra_content"]["google"]
                                if case != "exact":
                                    google.pop("ordinary_parts")
                                    google.pop("part_order", None)
                                if kind is None:
                                    google.pop("thought_signature_part", None)  # Old untyped metadata.
                                if case in ("missing", "empty"):
                                    if case == "empty" or kind == "thought":
                                        m.pop("reasoning_content", None)
                                    if case == "empty" or kind == "text":
                                        m["content"] = None
                                history = [*prompt, m]
                                if with_tool:
                                    history.append({"role": "tool", "tool_call_id": ident, "content": "output"})
                                history.append({"role": "user", "content": "Continue this fixture."})
                                self.reply = {"text": "done"}
                                self.sent.clear()
                                await self.chat(history, with_tool=with_tool)
                                self.assertEqual(len(self.sent), 1)
                                expectation = {
                                    "text": (text, False), None: (text, False),
                                    "thought": (reasoning, True), "signature_only": ("", False),
                                }[kind]
                                observed = [(p.get("text"), bool(p.get("thought"))) for p in self.model_parts()
                                            if signature(p) == badge]
                                self.assertEqual(observed, [] if case in ("missing", "empty") else [expectation])
                                if with_tool:
                                    self.assert_tool(ident, b"explicit function carrier")

    async def test_unsigned_cookie_no_tool_history_retains_legacy_visibility(self):
        self.channel = "web_proxy"
        self.reply = [{"text": "provider's plain thought", "thought": True}, {"text": "visible text"}]
        prompt = [{"role": "user", "content": "Local question."}]
        emitted = await self.chat(prompt)
        emitted.pop("extra_content", None)
        self.reply = {"text": "done"}
        await self.chat([*prompt, emitted, {"role": "user", "content": "Next question."}])
        self.assertEqual(self.model_parts(), [{"text": "visible text"}])

    async def test_compacted_chat_image_signature_requires_exact_carrier(self):
        caption = "Caption from the model."
        image_sig = b"opaque image signature"
        tool_sig = b"independent function signature"
        encoded = base64.b64encode(image_sig).decode()
        for self.channel in ("api_key", "web_proxy"):
            for with_tool in (False, True):
                ident = f"image-tool-{self.channel}"
                prompt = [{"role": "user", "content": f"Offline image fixture: {self.channel}/{with_tool}."}]
                self.reply = [{"inlineData": {"mimeType": "image/png", "data": RED},
                               "thoughtSignature": encoded}, {"text": caption}]
                if with_tool:
                    self.reply.append(assistant(ident, tool_sig))
                with patch.dict(os.environ, {"IMAGE_OUTPUT_MODE": "inline"}):
                    emitted = await self.chat(prompt, with_tool=with_tool)
                self.assertIn(RED, emitted["content"])
                google = emitted["extra_content"]["google"]
                self.assertEqual(google["thought_signature_part"], "image")
                self.assertEqual(google["thought_signature"], encoded)

                for case in ("exact", "compacted", "replacement", "caption", "empty"):
                    with self.subTest(channel=self.channel, with_tool=with_tool, case=case):
                        message = copy.deepcopy(emitted)
                        if case != "exact":
                            hints = message["extra_content"]["google"]
                            hints.pop("ordinary_parts")
                            hints.pop("part_order", None)
                        if case == "replacement":
                            message["content"] = message["content"].replace(RED, BLUE)
                        elif case == "caption":
                            message["content"] = caption
                        elif case == "empty":
                            message["content"] = None
                        history = [*prompt, message]
                        if with_tool:
                            history.append({"role": "tool", "tool_call_id": ident, "content": "output"})
                        history.append({"role": "user", "content": "Continue this fixture."})
                        self.reply = {"text": "done"}
                        self.sent.clear()
                        await self.chat(history, with_tool=with_tool)
                        self.assertEqual(len(self.sent), 1)
                        parts = [part for part in self.model_parts() if "functionCall" not in part]
                        media = [part["inlineData"] for part in parts if "inlineData" in part]
                        texts = [part["text"] for part in parts if "text" in part]
                        signed = [part for part in parts if "thoughtSignature" in part]
                        if case in ("exact", "compacted", "replacement"):
                            blob, = media
                            expected = BLUE if case == "replacement" else RED
                            self.assertEqual(base64.urlsafe_b64decode(blob["data"]), base64.b64decode(expected))
                        else:
                            self.assertEqual(media, [])
                        if case == "exact":
                            self.assertEqual(signed, [parts[0]])
                            self.assertEqual(signed[0]["inlineData"], media[0])
                            self.assertEqual(signature(signed[0]), image_sig)
                        else:
                            self.assertEqual(signed, [])
                        self.assertEqual(texts, [] if case == "empty" else [caption])
                        if with_tool:
                            self.assert_tool(ident, tool_sig)

    async def test_compacted_responses_text_signature_does_not_move_to_reasoning_or_blank(self):
        for self.channel in ("api_key", "web_proxy"):
            for keep_reasoning in (False, True):
                with self.subTest(channel=self.channel, keep_reasoning=keep_reasoning):
                    prompt = f"offline Responses {self.channel}/{keep_reasoning}"
                    ident = "response-call-" + self.channel
                    raw = b"actual signed ordinary text"
                    self.reply = [{"text": "distinct thought", "thought": True},
                                  {"text": "the removed original", "thoughtSignature": base64.b64encode(raw).decode()},
                                  assistant(ident, b"actual function signature")]
                    resp = await self.client.post("/v1/responses", json=request(input=prompt))
                    self.assertEqual(resp.status_code, 200, resp.text[:240])
                    reasoning, text, call = resp.json()["output"]
                    text["content"][0]["text"] = ""
                    google = text["extra_content"]["google"]
                    self.assertEqual(google["thought_signature_part"], "text")
                    google.pop("ordinary_parts")
                    google.pop("part_order")
                    items = [reasoning, text, call] if keep_reasoning else [text, call]
                    self.reply = {"text": "done"}
                    self.sent.clear()
                    resp = await self.client.post("/v1/responses", json=request(input=continuation(prompt, items)))
                    self.assertEqual(resp.status_code, 200, resp.text[:240])
                    self.assertEqual(len(self.sent), 1)
                    self.assertFalse(any(signature(p) == raw for p in self.model_parts()))
                    self.assert_tool(ident, b"actual function signature")
