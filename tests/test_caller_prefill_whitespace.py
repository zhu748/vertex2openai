"""A caller's continuation prefix is data, including indentation and line breaks."""
from models import OpenAIMessage
from prefill import apply_prefill_compat
from test_parallel_tool_controls import MODES
from test_req_round15_contracts import content
from test_schema_contract_fidelity import SchemaRouteHarness


PREFIX = "\n    def convert():\n        "
CONTINUATION = "return 1"
QUESTION = "Continue the indented Python method."
MODEL = "gemini-3.6-flash"


class CallerPrefillWhitespace(SchemaRouteHarness):
    async def test_caller_prefix_survives_both_wires_and_all_public_deliveries(self):
        for self.channel in ("api_key", "web_proxy"):
            for mode, model in (("smart", MODEL), ("keep_turn", MODEL), ("smart", "gemini-2.5-flash")):
                self.settings["prefill_mode"] = mode
                for stream, fake in MODES:
                    self.settings["fake_streaming"] = fake
                    for echo in (False, True):
                        with self.subTest(channel=self.channel, mode=mode, model=model, stream=stream, fake=fake, echo=echo):
                            self.reply = {"text": (PREFIX if echo else "") + CONTINUATION}
                            self.sent.clear()
                            reply = await self.client.post("/v1/chat/completions", json={
                                "model": model, "stream": stream, "messages": [
                                    {"role": "user", "content": QUESTION}, {"role": "assistant", "content": PREFIX}]})
                            self.assertEqual(reply.status_code, 200, reply.text[:256])
                            self.assertEqual(len(self.sent), 1)
                            wire = self.sent[0].get("variables", self.sent[0])["contents"]
                            if mode == "smart" and model == MODEL:
                                self.assertEqual(wire[-1]["role"], "user")
                                self.assertTrue(wire[-1]["parts"][-1]["text"].endswith(PREFIX), wire)
                            else:
                                self.assertEqual(wire[-2 if mode == "keep_turn" else -1], {
                                    "role": "model", "parts": [{"text": PREFIX}]})
                            if stream:
                                self.assertTrue(reply.text.endswith("data: [DONE]\n\n"))
                            visible = content(reply.text) if stream else reply.json()["choices"][0]["message"]["content"]
                            self.assertEqual(visible, PREFIX + CONTINUATION)


def test_blank_off_and_minimal_still_do_not_echo_a_prefix():
    question = OpenAIMessage(role="user", content=QUESTION)
    blank = [question, OpenAIMessage(role="assistant", content="\t\n ")]
    assert apply_prefill_compat(blank, mode="smart") == (blank, "", False)
    authored = [question, OpenAIMessage(role="assistant", content=PREFIX)]
    assert apply_prefill_compat(authored, mode="off") == (authored, "", False)
    messages, prefix, active = apply_prefill_compat(authored, mode="minimal")
    assert active and prefix == "" and messages[:-1] == authored and messages[-1].role == "user"
