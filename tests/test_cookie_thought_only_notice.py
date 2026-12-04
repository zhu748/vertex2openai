"""A Studio thought-only reply does not establish why no answer was delivered."""
from test_req_round15_contracts import content
from test_schema_contract_fidelity import MESSAGES, SchemaRouteHarness


class CookieThoughtOnlyNotice(SchemaRouteHarness):
    async def test_notice_agrees_with_thinking_policy_on_the_sent_request(self):
        self.channel = "web_proxy"
        self.reply = {"thought": True, "text": "fixture"}
        for policy, level, include in (("console", "LOW", True), ("request", "XHIGH", True), ("off", "LOW", False)):
            for mode in ("json", "true", "fake"):
                with self.subTest(policy=policy, mode=mode):
                    self.settings.update(native_thinking_mode=policy, thinking_g3_level="low",
                                         fake_streaming=mode == "fake")
                    response = await self.client.post("/v1/chat/completions", json={
                        "model": "gemini-4-hydrogen", "messages": MESSAGES,
                        "reasoning_effort": "xhigh", "stream": mode != "json"})
                    self.assertEqual(response.status_code, 200, response.text)
                    wire, = self.sent
                    self.sent.clear()
                    self.assertEqual(wire["variables"]["generationConfig"]["thinkingConfig"],
                                     {"thinkingLevel": level, "includeThoughts": include})
                    notice = (response.json()["choices"][0]["message"]["content"] if mode == "json"
                              else content(response.text))
                    self.assertIn("finishReason=STOP", notice)
                    self.assertNotIn("会覆盖控制台档位", notice)
                    self.assertEqual("“强制用上方档位”会忽略" in notice, include)
                    self.assertEqual("“跟随请求”时才可能采用" in notice, include)
