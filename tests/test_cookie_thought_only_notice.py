"""A Studio thought-only reply does not establish why no answer was delivered."""
from unittest.mock import patch

from test_req_round15_contracts import content
from test_schema_contract_fidelity import MESSAGES, SchemaRouteHarness
from upstreams import cookie_delivery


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

    async def test_no_body_diagnostic_matches_retained_samples(self):
        self.channel = "web_proxy"
        for model in ("gemini-4-hydrogen", "gemini-3.1-flash-image"):
            for mode in ("json", "true", "fake"):
                for hidden in (True, False):
                    with self.subTest(model=model, mode=mode, hidden=hidden):
                        self.reply = [{"thought": True, "text": "private-fixture"}] if hidden else []
                        self.settings.update(native_thinking_mode="off", fake_streaming=mode == "fake")
                        with patch.object(cookie_delivery, "print", create=True) as log:
                            response = await self.client.post("/v1/chat/completions", json={
                                "model": model, "messages": MESSAGES, "stream": mode != "json"})
                        self.assertEqual(len(self.sent), 1)
                        self.sent.clear()
                        line, = (call.args[0] for call in log.call_args_list if "[Studio 诊断]" in call.args[0])
                        self.assertIn("共 1 个对象", line)
                        self.assertEqual("未保留样本" in line, hidden)
                        self.assertEqual("首尾样本：" in line, not hidden)
                        self.assertEqual("  ▸ " in line, not hidden)
                        self.assertNotIn("private-fixture", line + response.text)
                        self.assertIn("运行日志", response.text)
                        self.assertNotIn("原始响应样本已写入", response.text)
                        self.assertNotIn("已在日志记录原始响应样本", response.text)
