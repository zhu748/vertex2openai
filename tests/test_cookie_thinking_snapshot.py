"""The thinking decision belongs to one translated Studio generation, not its body-build time."""
from unittest.mock import patch

from models import OpenAIRequest
from request_tracking import request_registry
from test_schema_contract_fidelity import MESSAGES, SchemaRouteHarness
from upstreams import cookie_delivery, cookie_proxy


class CookieThinkingSnapshot(SchemaRouteHarness):
    async def test_edit_before_body_keeps_wire_trace_and_returned_thoughts_together(self):
        self.channel = "web_proxy"
        self.reply = [{"thought": True, "text": "fixture-summary"}, {"text": "ordinary reply"}]
        build = cookie_delivery.build_request_body_async
        for model, low in (("gemini-4-hydrogen", "LOW"), ("gemini-3.1-flash-image", "MINIMAL")):
            for mode in ("json", "true", "fake"):
                for before, after, level, include in (("off", "console", low, False),
                                                      ("console", "off", "HIGH", True)):
                    with self.subTest(model=model, mode=mode, before=before):
                        self.settings.update(native_thinking_mode=before, thinking_g3_level="high",
                                             fake_streaming=mode == "fake")

                        async def edit_then_build(*args, next_policy=after, **kwargs):
                            self.settings["native_thinking_mode"] = next_policy
                            return await build(*args, **kwargs)

                        with patch.object(cookie_delivery, "build_request_body_async", edit_then_build):
                            response = await self.client.post("/v1/chat/completions", json={
                                "model": model, "messages": MESSAGES, "stream": mode != "json"})
                        self.assertEqual(response.status_code, 200)
                        self.assertIn("ordinary reply", response.text)
                        self.assertEqual("fixture-summary" in response.text, include)
                        wire, = self.sent
                        self.sent.clear()
                        self.assertEqual(wire["variables"]["generationConfig"]["thinkingConfig"],
                                         {"thinkingLevel": level, "includeThoughts": include})
                        trace = request_registry.get(response.headers["x-trace-id"]).snapshot()
                        self.assertEqual(trace["thinking_level"], level.lower())

    async def test_lazy_degraded_body_keeps_first_policy_but_next_generation_sees_edit(self):
        model = "gemini-4-hydrogen"
        request = OpenAIRequest(model=model, messages=MESSAGES, reasoning_effort="xhigh")
        record = {"id": "fixture", "cookie": "SAPISID=offline", "project_id": "fixture"}
        self.settings.update(native_thinking_mode="request", thinking_g3_level="low")

        def new_cache():
            gen = cookie_proxy._prepare_cookie_generation(request, self.http_request, record)
            return cookie_delivery._body_cache_for(gen)

        cache = new_cache()
        native = await cache.get(True)
        self.settings["native_thinking_mode"] = "console"
        degraded = await cache.degraded()
        fresh = await new_cache().get(True)
        for body, level in ((native, "XHIGH"), (degraded, "XHIGH"), (fresh, "LOW")):
            self.assertEqual(body["variables"]["generationConfig"]["thinkingConfig"],
                             {"thinkingLevel": level, "includeThoughts": True})
