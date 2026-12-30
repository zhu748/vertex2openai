"""think_nya 必须落到 reasoning_content，绝不能混进正文（Chatbox 等 OpenAI 客户端）。"""

import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest import mock

import httpx
from google.genai import types

from response_harness import DualChannelHarness, MODEL, request
from sse_payloads import chunks
from upstreams import cookie_delivery

THINK = "猫神思考：先想想"
REPLY = "正式正文"


def _soliumbra_call(name="soliumbra_reply"):
    return types.Part(function_call=types.FunctionCall(
        name=name, args={"think_nya": THINK, "game_content": REPLY}))


class MeowReasoningDeliveryTests(DualChannelHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.settings.update(meow_wrap_enabled=True, fake_streaming=False)

    @staticmethod
    def _stream_body(body: str):
        reasoning = "".join(
            c.get("delta", {}).get("reasoning_content") or ""
            for chunk in chunks(body) for c in chunk.get("choices", []))
        content = "".join(
            c.get("delta", {}).get("content") or ""
            for chunk in chunks(body) for c in chunk.get("choices", []))
        return reasoning, content

    async def test_cookie_stream_think_nya_is_reasoning_not_content(self):
        req = request(stream=True)

        async def events(*args, **kwargs):
            yield "function_call", {"name": "soliumbra_reply", "args": {
                "think_nya": THINK, "game_content": REPLY}}
            yield "finish", "STOP"

        _, body = await self.cookie(req, events)
        reasoning, content = self._stream_body(body)
        self.assertEqual(reasoning, THINK)
        self.assertEqual(content, REPLY)
        self.assertNotIn(THINK, content)

    async def test_cookie_whole_think_nya_is_reasoning_not_content(self):
        wire = {"results": [{"data": {"candidates": [{
            "content": {"parts": [{"functionCall": {
                "name": "soliumbra_reply",
                "args": {"think_nya": THINK, "game_content": REPLY}}}]},
            "finishReason": "STOP"}]}}]}

        @asynccontextmanager
        async def opened(*args, **kwargs):
            yield SimpleNamespace(post=mock.AsyncMock(return_value=httpx.Response(200, json=wire)))

        from upstreams import cookie_proxy
        req = request(stream=False)
        with mock.patch.object(cookie_delivery, "open_upstream_client", opened), \
             mock.patch.object(cookie_delivery.credential_manager, "record_cookie_success"):
            reply = await cookie_proxy.CookieProxyUpstream().chat_completions(
                req, self.http_request,
                credential_record={"id": "offline", "cookie": "SAPISID=offline", "project_id": "offline"})
        self.assertEqual(reply.status_code, 200)
        message = json.loads(reply.body)["choices"][0]["message"]
        self.assertEqual(message["reasoning_content"], THINK)
        self.assertEqual(message["content"], REPLY)
        self.assertNotIn(THINK, message["content"])

    async def test_express_stream_think_nya_is_reasoning_not_content(self):
        async def stream(**kwargs):
            async def iterate():
                yield types.GenerateContentResponse(candidates=[types.Candidate(
                    content=types.Content(role="model", parts=[_soliumbra_call()]),
                    finish_reason=types.FinishReason.STOP,
                )])
            return iterate()

        req = request(stream=True)
        result = await self.express(req, stream=stream)
        body = await self.body(result)
        reasoning, content = self._stream_body(body)
        self.assertEqual(reasoning, THINK)
        self.assertEqual(content, REPLY)
        self.assertNotIn(THINK, content)
