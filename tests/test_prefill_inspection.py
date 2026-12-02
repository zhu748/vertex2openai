"""Prefill inspection must preserve the caller's text and historical tag semantics."""
import tracemalloc
from itertools import product

from models import OpenAIMessage
from prefill import apply_prefill_compat, build_cot_guard, detect_unclosed_tag
from test_parallel_tool_controls import MODES
from test_req_round15_contracts import content
from test_schema_contract_fidelity import SchemaRouteHarness


def test_latest_open_without_any_later_same_name_close():
    tokens = ("<a>", "<b>", "</a>", "</b>")
    for sequence in product(tokens, repeat=5):
        # A single closer satisfies *all* earlier openings of its name. Reopening
        # a still-pending name makes it more recent than other pending names.
        expected = None
        for i, token in enumerate(sequence):
            if token in ("<a>", "<b>") and f"</{token[1]}>" not in sequence[i + 1:]:
                expected = token[1]
        assert detect_unclosed_tag("".join(sequence)) == expected

    for text, expected in (
        ("ordinary text 📝", None),
        ("<Tag_0-~.:\u3000> <Tag></\u00a0Tag \n>", "Tag_0-~.:"),
        ("<Tag><tag></\tTag\u2003>", "tag"),
        ("<X><有>< X><a x='1'><a/><a /><0a><_a></ X x>", "X"),
        ("</root><root>", "root"),
    ):
        assert detect_unclosed_tag(text) == expected


def test_unicode_blank_versus_authored_prefix_in_scalar_and_text_parts():
    for value in ("", "\u00a0\u2003\u3000\n", "\t\u200b\u3000", "\n    精确🙂  "):
        for field in (value, [{"type": "text", "text": value}]):
            messages = [OpenAIMessage(role="user", content="continue"),
                        OpenAIMessage(role="assistant", content=field)]
            actual, prefix, active = apply_prefill_compat(messages, allow_model_last=True)
            assert actual is messages
            assert active == bool(value.strip())
            assert prefix == (value if active else "")


def _measure(call, *args, **kwargs):
    tracemalloc.start()
    try:
        result = call(*args, **kwargs)
        return result, tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


def test_long_prefix_inspection_does_not_allocate_trimmed_or_suffix_copies():
    prefix = "  " + "x" * (1 << 20) + "\n    "
    for field in (prefix, [{"type": "text", "text": prefix}]):
        messages = [OpenAIMessage(role="assistant", content=field)]
        (actual, echo, active), peak = _measure(apply_prefill_compat, messages, allow_model_last=True)
        assert actual is messages and active and echo == prefix
        assert peak < len(prefix) // 2

    tagged = "<record>" + prefix + "</record><draft>"
    result, peak = _measure(detect_unclosed_tag, tagged)
    assert result == "draft" and peak < len(prefix) // 2


class PrefillGuardDelivery(SchemaRouteHarness):
    async def test_duplicate_and_crossed_names_on_both_wires_and_public_deliveries(self):
        prefix = "\u3000<a><B><a></\u2003a>\n    "
        guard = build_cot_guard("B")
        self.settings["prefill_cot_guard"] = True
        self.reply = {"text": "continued"}
        for self.channel, mode, (stream, fake) in product(("api_key", "web_proxy"), ("smart", "keep_turn"), MODES):
            with self.subTest(channel=self.channel, mode=mode, stream=stream, fake=fake):
                self.settings.update(prefill_mode=mode, fake_streaming=fake)
                self.sent.clear()
                response = await self.client.post("/v1/chat/completions", json={
                    "model": "gemini-3.6-flash", "stream": stream, "messages": [
                        {"role": "user", "content": "Continue."}, {"role": "assistant", "content": prefix}]})
                self.assertEqual(response.status_code, 200)
                self.assertEqual(len(self.sent), 1)
                wire = self.sent[0].get("variables", self.sent[0])["contents"]
                self.assertEqual(wire[-1]["role"], "user")
                self.assertTrue(wire[-1]["parts"][-1]["text"].endswith((prefix if mode == "smart" else "") + guard))
                if mode == "keep_turn":
                    self.assertEqual(wire[-2], {"role": "model", "parts": [{"text": prefix}]})
                visible = content(response.text) if stream else response.json()["choices"][0]["message"]["content"]
                self.assertEqual(visible, prefix + "continued")
