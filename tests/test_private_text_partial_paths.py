"""Private reply text uses the same singular JSONPath syntax as tool arguments."""
import json
import unittest
from unittest.mock import patch

import httpx
from google import genai
from google.genai import types

from anti_truncation import AntiTruncationError, TextDecoder
from sse_payloads import chunks
from test_anti_truncation import MODEL
from test_schema_contract_fidelity import SchemaRouteHarness
from upstreams import express_sdk


_EQUIVALENT_PATHS = ("$.content", "$['content']", '$[ "content" ]', r"$['cont\u0065nt']")
_CHAT = "/v1/chat/completions"
_CLAUDE = "/v1/messages"


class PrivateTextPathBounds(unittest.TestCase):
    def test_only_the_single_content_key_and_existing_path_bounds_are_accepted(self):
        boundary = "$[" + " " * 8180 + "'content']"
        self.assertEqual(len(boundary), 8192)
        with self.subTest(path="8192 characters"):
            self.assertEqual(TextDecoder("private").call("private", None, [types.PartialArg(
                json_path=boundary, string_value="kept")]), "kept")
        over_bound = "$[ " + boundary[2:]
        for path in ("$.contents", "$.Content", "$['content'][0]", "$[0]",
                     "$['content','other']", "$['cont\u0065nt'", over_bound, None):
            with self.subTest(path=repr(path)[:30]):
                with self.assertRaisesRegex(AntiTruncationError, "路径或类型不正确"):
                    TextDecoder("private").call("private", None, [
                        types.PartialArg(json_path=path, string_value="withheld")])


class PrivateTextPathRoutes(SchemaRouteHarness):
    async def post_stream(self, route, json_path, *, quota=False, private=True):
        self.settings.update(anti_truncation_mode="both", retry_max=0,
                             fake_streaming=False, cross_channel_fallback=False)
        posts = []

        def provider(req):
            self.assertTrue(req.url.path.endswith(":streamGenerateContent"))
            name, = [fn["name"] for group in json.loads(req.content)["tools"]
                     for fn in group["functionDeclarations"]]
            posts.append(name)

            def frame(value, path, *, opening):
                call = {"id": "fixture-call", "willContinue": opening,
                        "partialArgs": [{"jsonPath": path, "stringValue": value, "willContinue": opening}]}
                if opening:
                    call["name"] = name
                part = {"functionCall": call}
                if opening:
                    part["thoughtSignature"] = "c2lnbmF0dXJl"
                candidate = {"content": {"role": "model", "parts": [part]}}
                if not opening:
                    candidate["finishReason"] = "STOP"
                return {"candidates": [candidate]}

            tail = ({"error": {"code": 429, "message": "fixture quota", "status": "RESOURCE_EXHAUSTED"}}
                    if quota else frame("tail", "$.content", opening=False))
            rows = (frame("head ", json_path, opening=True), tail)
            return httpx.Response(200, text="".join(f"data: {json.dumps(row)}\n\n" for row in rows),
                                  headers={"content-type": "text/event-stream"})

        sdk = genai.Client(vertexai=True, api_key="offline-fixture", http_options=types.HttpOptions(
            async_client_args={"transport": httpx.MockTransport(provider), "trust_env": False}))
        body = {"model": MODEL + ("-antitruncation-stream" if private else ""), "stream": True,
                "messages": [{"role": "user", "content": "Read the local fixture."}]}
        if route == _CLAUDE:
            body["max_tokens"] = 40
        if not private:
            schema = {"type": "object", "properties": {"content": {"type": "string"}}}
            tool = {"name": "read_fixture"}
            body["tools"] = ([{**tool, "input_schema": schema}] if route == _CLAUDE else
                             [{"type": "function", "function": {**tool, "parameters": schema}}])
        try:
            with patch.object(express_sdk, "get_pooled_express_client", return_value=sdk):
                response = await self.client.post(route, json=body)
        finally:
            await sdk.aio.aclose()
            sdk.close()
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(len(posts), 1)
        self.assertNotIn("router_emit", response.text)
        return chunks(response.text)

    async def test_equivalent_private_fragments_deliver_text_and_preserve_late_quota(self):
        for route in (_CHAT, _CLAUDE):
            for json_path in _EQUIVALENT_PATHS:
                for quota in (False, True):
                    with self.subTest(route=route, json_path=json_path, quota=quota):
                        events = await self.post_stream(route, json_path, quota=quota)
                        errors = [event["error"] for event in events if "error" in event]
                        self.assertEqual(len(errors), int(quota))
                        if route == _CLAUDE:
                            text = "".join(event["delta"]["text"] for event in events
                                           if event.get("delta", {}).get("type") == "text_delta")
                            self.assertEqual(sum(event["type"] == "message_stop" for event in events), int(not quota))
                            if quota:
                                self.assertEqual(errors[0]["type"], "rate_limit_error")
                        else:
                            choices = [choice for event in events for choice in event.get("choices", ())]
                            text = "".join(choice["delta"].get("content") or "" for choice in choices)
                            self.assertEqual([c["finish_reason"] for c in choices if c["finish_reason"]],
                                             [] if quota else ["stop"])
                            if quota:
                                self.assertEqual(errors[0]["code"], 429)
                        self.assertEqual(text, "head " if quota else "head tail")
                        if quota:
                            self.assertEqual(errors[0]["message"], "fixture quota")
                            self.assertIn("error", events[-1])
                        self.assertNotIn("c2lnbmF0dXJl", json.dumps(events))

    async def test_same_path_on_a_public_tool_is_not_restored_as_text(self):
        events = await self.post_stream(_CHAT, "$['content']", private=False)
        choices = [choice for event in events for choice in event["choices"]]
        deltas = [choice["delta"] for choice in choices]
        call, = [value for delta in deltas for value in delta.get("tool_calls", ())]
        self.assertTrue(all(not delta.get("content") for delta in deltas))
        self.assertEqual(call["function"]["name"], "read_fixture")
        self.assertEqual(json.loads(call["function"]["arguments"]), {"content": "head tail"})
        self.assertEqual(call["extra_content"]["google"]["thought_signature"], "c2lnbmF0dXJl")
        self.assertEqual(choices[-1]["finish_reason"], "tool_calls")
