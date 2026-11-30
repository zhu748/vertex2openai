"""An explicit Claude visibility opt-out is independent of the Gemini thinking level."""
import base64
from contextlib import ExitStack

from test_claude_buffered_tool_order import read_events, reconstruct
from test_claude_omitted_signature_projection import CALLS, new_cache, provider_calls, signature_from_wire
from test_schema_contract_fidelity import SchemaRouteHarness


MODEL = "gemini-3.8-flash"
MESSAGES = [{"role": "user", "content": "Check the temperatures."}]
DISABLED = {"type": "disabled"}
OMITTED = {"type": "adaptive", "display": "omitted"}
SHOWN = {"type": "adaptive", "display": "summarized"}
THOUGHT = "unexpected upstream thinking"
USAGE = {"promptTokenCount": 14, "candidatesTokenCount": 6, "thoughtsTokenCount": 7, "totalTokenCount": 27}
EXPECTED_USAGE = {
    "input_tokens": 14, "output_tokens": 13,
    "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0,
    "output_tokens_details": {"thinking_tokens": 7},
}
SIGNED_THOUGHT = "c2lnbmVkIHRob3VnaHQ="


class ClaudeDisabledThinking(SchemaRouteHarness):
    async def messages(self, *, model=MODEL, thinking=DISABLED, delivery="json", **body):
        self.settings["fake_streaming"] = delivery == "fake"
        self.sent.clear()
        response = await self.client.post("/v1/messages", json={
            "model": model, "messages": MESSAGES, "max_tokens": 64, "thinking": thinking,
            "stream": delivery != "json", **body,
        })
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(len(self.sent), 1)
        return response

    def outbound(self):
        return self.sent[0].get("variables", self.sent[0])

    def thinking_config(self):
        config = self.outbound()["generationConfig"]
        return config.get("thinkingConfig", config.get("thinking_config"))

    def assert_expected_thinking_config(self, level, include):
        config = self.thinking_config()
        if self.channel == "web_proxy":
            self.assertEqual(config, {"thinkingLevel": level, "includeThoughts": include})
        else:
            self.assertEqual(config, {"thinking_level": level, "include_thoughts": include})

    def result(self, response, delivery):
        if delivery == "json":
            msg = response.json()
            return msg["content"], msg["usage"], msg["stop_reason"]
        events = read_events(response.text)
        self.assertEqual((events[0]["type"], events[-2]["type"], events[-1]["type"]),
                         ("message_start", "message_delta", "message_stop"))
        self.assertFalse(any(event["type"] == "error" for event in events))
        return reconstruct(self, events), events[-2]["usage"], events[-2]["delta"]["stop_reason"]

    async def test_json_live_and_buffered_sse_honor_disabled_even_if_provider_returns_thought(self):
        self.settings["thinking_g3_level"] = "high"
        self.reply = [{"text": THOUGHT, "thought": True}, {"text": "All set."}]
        self.usage_metadata = USAGE
        for self.channel in ("api_key", "web_proxy"):
            for mode, client_level in (("request", "LOW"), ("console", "HIGH")):
                self.settings["native_thinking_mode"] = mode
                for delivery in ("json", "stream", "fake"):
                    for thinking, level, include, shown in (
                        (DISABLED, client_level, False, False),
                        (OMITTED, "HIGH", True, False),
                        (SHOWN, "HIGH", True, True),
                    ):
                        with self.subTest(channel=self.channel, mode=mode, delivery=delivery, thinking=thinking):
                            response = await self.messages(thinking=thinking, delivery=delivery)
                            self.assert_expected_thinking_config(level, include)
                            blocks, usage, reason = self.result(response, delivery)
                            self.assertEqual(usage, EXPECTED_USAGE)
                            self.assertEqual(reason, "end_turn")
                            self.assertEqual(blocks[-1], {"type": "text", "text": "All set."})
                            self.assertEqual([block["type"] for block in blocks],
                                             ["thinking", "text"] if shown else ["text"])
                            if shown:
                                self.assertEqual(blocks[0]["thinking"], THOUGHT)
                                self.assertTrue(blocks[0]["signature"])
                            else:
                                self.assertNotIn(THOUGHT, response.text)
                                self.assertNotIn("thinking_delta", response.text)
                                self.assertNotIn("signature_delta", response.text)

    async def test_no_capability_sends_no_thinking_config_but_still_hides_output(self):
        self.reply = [{"text": THOUGHT, "thought": True}, {"text": "All set."}]
        for self.channel in ("api_key", "web_proxy"):
            for delivery in ("json", "stream"):
                with self.subTest(channel=self.channel, delivery=delivery):
                    response = await self.messages(model="gemini-2.5-flash", delivery=delivery)
                    self.assertIsNone(self.thinking_config())
                    self.assertEqual(self.result(response, delivery)[0], [{"type": "text", "text": "All set."}])

    async def test_generic_chat_effort_off_keeps_its_existing_visibility(self):
        self.settings["native_thinking_mode"] = "request"
        self.reply = [{"text": THOUGHT, "thought": True}, {"text": "All set."}]
        for self.channel in ("api_key", "web_proxy"):
            with self.subTest(channel=self.channel):
                self.sent.clear()
                response = await self.client.post("/v1/chat/completions", json={
                    "model": MODEL, "messages": MESSAGES, "reasoning_effort": "off",
                })
                self.assertEqual(response.status_code, 200, response.text)
                self.assertEqual(len(self.sent), 1)
                self.assert_expected_thinking_config("LOW", True)
                self.assertEqual(response.json()["choices"][0]["message"]["reasoning_content"], THOUGHT)

    def tool_history(self, blocks):
        result = [{"type": "tool_result", "tool_use_id": b["id"], "content": "Done."}
                  for b in blocks if b["type"] == "tool_use"]
        return [*MESSAGES, {"role": "assistant", "content": blocks}, {"role": "user", "content": result}]

    def wire_calls(self):
        return [(part["functionCall"]["id"], signature_from_wire(part))
                for turn in self.outbound()["contents"] for part in turn["parts"] if "functionCall" in part]

    async def test_original_tool_signatures_replay_across_channels_for_hidden_turns(self):
        self.settings.update(express_location="global", native_thinking_mode="console", thinking_g3_level="high")
        self.key_manager.get_express_record = lambda **_: {"key": "test-key", "project_id": "fixture"}
        common = {"tools": [{"name": "weather", "input_schema": {"type": "object"}}],
                  "metadata": {"user_id": "offline-claude-session"}}
        for producer in ("api_key", "web_proxy"):
            for delivery in ("json", "stream", "fake"):
                with self.subTest(channel=producer, delivery=delivery), ExitStack() as stack:
                    new_cache(stack)
                    self.channel = producer
                    # Cookie may ignore includeThoughts=false. An ordinary
                    # thought Part with its own signature must not obscure the
                    # distinct genuine Part signatures on the following calls.
                    self.reply = [
                        {"text": THOUGHT, "thought": True, "thoughtSignature": SIGNED_THOUGHT},
                        {"text": "Checking."}, *provider_calls(),
                    ]
                    response = await self.messages(delivery=delivery, **common)
                    blocks, _, reason = self.result(response, delivery)
                    self.assertEqual([b["type"] for b in blocks], ["text", *["tool_use"] * len(CALLS)])
                    self.assertEqual([b["id"] for b in blocks[1:]], [i for i, _ in CALLS])
                    self.assertEqual(reason, "tool_use")
                    self.assertNotIn(THOUGHT, response.text)
                    self.assertNotIn(SIGNED_THOUGHT, response.text)
                    for _, sig in CALLS:
                        if sig:
                            self.assertNotIn(base64.b64encode(sig).decode(), response.text)

                    self.channel = "api_key" if producer == "web_proxy" else "web_proxy"
                    self.reply = {"text": "Final answer."}
                    await self.messages(messages=self.tool_history(blocks), **common)
                    self.assertEqual(self.wire_calls(), list(CALLS))

    async def test_exact_visible_tool_history_still_replays_when_next_turn_disables_thinking(self):
        common = {"tools": [{"name": "weather", "input_schema": {"type": "object"}}]}
        for self.channel in ("api_key", "web_proxy"):
            with self.subTest(channel=self.channel), ExitStack() as stack:
                new_cache(stack)
                self.reply = [{"text": THOUGHT, "thought": True}, *provider_calls()]
                first = await self.messages(thinking=SHOWN, **common)
                public = first.json()["content"]
                self.assertEqual(public[0]["type"], "thinking")
                self.reply = {"text": "Final answer."}
                await self.messages(messages=self.tool_history(public), **common)
                self.assertEqual(self.wire_calls(), list(CALLS))

    async def test_disabled_and_existing_omitted_origins_cannot_substitute_for_each_other(self):
        common = {"tools": [{"name": "weather", "input_schema": {"type": "object"}}]}
        for source, other in ((DISABLED, OMITTED), (OMITTED, DISABLED)):
            with self.subTest(source=source), ExitStack() as stack:
                new_cache(stack)
                self.channel = "api_key"
                self.reply = [{"text": THOUGHT, "thought": True}, *provider_calls()]
                first = await self.messages(thinking=source, **common)
                history = self.tool_history(first.json()["content"])
                self.reply = {"text": "Final answer."}
                await self.messages(thinking=other, messages=history, **common)
                self.assertEqual(self.wire_calls(), [(i, None) for i, _ in CALLS])
                await self.messages(thinking=source, messages=history, **common)
                self.assertEqual(self.wire_calls(), list(CALLS))
