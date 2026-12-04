"""The prefill notice describes this request's wire policy, not a later console value."""
from contextlib import redirect_stdout
from io import StringIO
from unittest.mock import patch

from test_schema_contract_fidelity import MESSAGES, SchemaRouteHarness
from upstreams import cookie_proxy, express_sdk, request_preparation


class PrefillPolicyDiagnostics(SchemaRouteHarness):
    async def test_notice_uses_the_admitted_policy_and_a_level_capable_model(self):
        for self.channel, adapter in (("api_key", express_sdk), ("web_proxy", cookie_proxy)):
            for model, before, after, level in (
                ("gemini-2.5-flash", True, True, None),
                ("gemini-4-hydrogen", True, False, "LOW"),
                ("gemini-4-hydrogen", False, True, "HIGH"),
                ("gemini-3.6-flash", True, True, "MINIMAL"),
            ):
                with self.subTest(channel=self.channel, model=model, before=before, after=after):
                    self.settings.update(prefill_mode="smart", native_thinking_mode="console",
                                         thinking_g3_level="high", prefill_suppress_thinking=before)

                    def edit_after_snapshot(*args, **kwargs):
                        self.settings["prefill_suppress_thinking"] = after
                        return request_preparation.prepare_messages(*args, **kwargs)

                    with patch.object(adapter, "prepare_messages", edit_after_snapshot), redirect_stdout(StringIO()) as log:
                        response = await self.client.post("/v1/chat/completions", json={
                            "model": model, "messages": [*MESSAGES, {"role": "assistant", "content": "prefix:"}]})
                    self.assertEqual(response.status_code, 200)
                    self.assertEqual(response.json()["choices"][0]["message"]["content"], "prefix:ok")
                    sent, = self.sent
                    self.sent.clear()
                    config = sent.get("variables", sent)["generationConfig"].get("thinkingConfig")
                    if level is None:
                        self.assertIsNone(config)
                    else:
                        expected = ({"thinkingLevel": level, "includeThoughts": not before}
                                    if self.channel == "web_proxy"
                                    else {"thinking_level": level, "include_thoughts": not before})
                        self.assertEqual(config, expected)
                    self.assertEqual("🧠 [预填充兼容]" in log.getvalue(), before and level is not None)

    async def test_terminal_assistant_refusal_is_not_reported_as_a_non_assistant_role(self):
        self.settings.update(prefill_mode="smart", inject_prefill="")
        for self.channel in ("api_key", "web_proxy"):
            with self.subTest(channel=self.channel), redirect_stdout(StringIO()) as log:
                response = await self.client.post("/v1/chat/completions", json={
                    "model": "gemini-2.5-flash", "messages": [*MESSAGES, {
                        "role": "assistant", "refusal": "offline refusal", "content": None}]})
                self.assertEqual(response.status_code, 200)
                sent, = self.sent
                self.sent.clear()
                self.assertEqual(sent.get("variables", sent)["contents"][-1],
                                 {"role": "model", "parts": [{"text": "offline refusal"}]})
                self.assertNotIn("最后一条不是 assistant", log.getvalue())
                self.assertNotIn("🧠 [预填充兼容]", log.getvalue())
