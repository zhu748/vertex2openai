"""A private Express reply fragment cannot claim a conflicting call ID or typed value."""
from hashlib import blake2s
import json
from unittest.mock import patch

from google.genai import types
import pytest

import anti_truncation
from test_anti_truncation import function, response
from test_parallel_tool_controls import _request
from test_schema_contract_fidelity import SchemaRouteHarness


class ExpressPrivateFragmentOwners(SchemaRouteHarness):
    async def test_conflicting_ids_and_oneof_values_never_complete_ordinary_translated_reply(self):
        private = "v2o_emit_fixture"
        self.settings.update(anti_truncation_mode="both", retry_max=0, cross_channel_fallback=False)
        with patch.object(anti_truncation.secrets, "token_hex", return_value="fixture"):
            for protocol in ("openai", "claude"):
                for mode in ("json", "fake", "stream"):
                    self.settings["fake_streaming"] = mode == "fake"
                    path, body = _request(protocol, None, tools=False, stream=mode != "json")
                    body["model"] = "gemini-3-flash-preview-antitruncation-stream"
                    for ident, name, another_arm, close_only, succeeds in (
                            ("owned", None, {}, False, True), (None, None, {}, False, True),
                            ("owned", private, {"numberValue": None, "boolValue": None}, False, True),
                            ("owned", None, {}, True, True), ("other", None, {}, True, False),
                            ("other", None, {}, False, False), ("other", private, {}, False, False),
                            ("owned", None, {"numberValue": 0}, False, False),
                            ("owned", None, {"boolValue": False}, False, False),
                            ("owned", None, {"nullValue": None}, False, False)):
                        with self.subTest(protocol=protocol, mode=mode, ident=ident, name=name,
                                          arm=another_arm, close_only=close_only):
                            start = {"name": private, "id": "owned", "willContinue": True}
                            end = {k: v for k, v in (("name", name), ("id", ident)) if v is not None}
                            if close_only:
                                # The SDK can carry a complete string before the outer call closes.
                                start["args"] = {"content": "Validated reply."}
                            else:
                                start["partialArgs"] = [{"jsonPath": "$.content", "stringValue": "Validated ",
                                                         "willContinue": True}]
                                end["partialArgs"] = [{"jsonPath": "$.content", "stringValue": "reply.", **another_arm}]
                            self.reply = [{"functionCall": start, "thoughtSignature": "aGlkZGVu"},
                                          {"functionCall": end}]
                            self.sent.clear()
                            out = await self.client.post(path, json=body)
                            self.assertEqual(len(self.sent), 1)
                            self.assertNotIn("aGlkZGVu", out.text)
                            self.assertNotIn(private, out.text)
                            if mode == "json":
                                self.assertEqual(out.status_code, 200 if succeeds else 502)
                            else:
                                events = [json.loads(line[6:]) for line in out.text.splitlines()
                                          if line.startswith("data: {")]
                                self.assertEqual(any("error" in event for event in events), not succeeds)
                            if succeeds:
                                if mode == "json":
                                    data = out.json()
                                    words = (data["choices"][0]["message"]["content"] if protocol == "openai"
                                             else "".join(block["text"] for block in data["content"]))
                                elif protocol == "openai":
                                    words = "".join(c["delta"].get("content") or "" for e in events for c in e["choices"])
                                else:
                                    words = "".join(e["delta"]["text"] for e in events
                                                    if e.get("delta", {}).get("type") == "text_delta")
                                self.assertEqual(words, "Validated reply.")


def test_long_private_id_keeps_a_bounded_key_for_identical_and_foreign_closures():
    ident = "样" * 8192
    for tail in (ident, ident + "本"):
        decoder = anti_truncation.TextDecoder("private")
        decoder.restore_sdk(response(function("private", id=ident, will_continue=True), finish=None))
        assert isinstance(decoder._sdk_private_id, bytes) and len(decoder._sdk_private_id) == 32
        closing = function(None, id=tail, partial_args=[types.PartialArg(json_path="$.content", string_value="done")])
        if tail == ident:
            part, = decoder.restore_sdk(response(closing)).candidates[0].content.parts
            assert part.text == "done" and part.thought_signature is None
        else:
            with pytest.raises(anti_truncation.AntiTruncationError):
                decoder.restore_sdk(response(closing))


def test_only_an_active_private_id_contradicts_a_named_signed_public_sibling():
    for sibling_id in ("private-id", "real-id"):
        decoder = anti_truncation.TextDecoder("private", {"weather"})
        decoder.restore_sdk(response(function("private", id="private-id", args={"content": "text"}, will_continue=True),
                                     finish=None))
        real = types.Part(function_call=types.FunctionCall(id=sibling_id, name="weather", args={"city": "Lima"}),
                          thought_signature=b"original-sibling")
        if sibling_id == "private-id":
            with pytest.raises(anti_truncation.AntiTruncationError):
                decoder.restore_sdk(response(real, finish=None))
        else:
            part, = decoder.restore_sdk(response(real, finish=None)).candidates[0].content.parts
            assert part == real
            decoder.restore_sdk(response(function(None, id="private-id")))
            decoder.validate_end()


def test_only_known_long_private_ids_need_a_digest():
    # Exercise chunk boundaries, multibyte characters and a lone surrogate.
    for ident in ("s" * 256, "同" * 257, "😀" * 4095 + "\ud801\udc32" + "a" * 8192):
        assert anti_truncation._sdk_call_id_key(ident) == (
            ident if len(ident) <= 256 else blake2s(ident.encode("utf-8", "surrogatepass")).digest())
    for private_id in (None, "short"):
        decoder = anti_truncation.TextDecoder("private", {"weather"})
        decoder.restore_sdk(response(function("private", id=private_id, will_continue=True), finish=None))
        with patch.object(anti_truncation, "blake2s", side_effect=AssertionError("unrelated public ID was hashed")):
            real = function("weather", id="p" * 8192, args={"city": "Lima"})
            part, = decoder.restore_sdk(response(real, finish=None)).candidates[0].content.parts
            assert part == real
