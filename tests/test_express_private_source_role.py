"""Translated Express checks the actual producer before decoding a private text call."""
import json
from unittest.mock import patch

import httpx
from google import genai

import anti_truncation
from http_options import get_http_options
from test_anti_truncation import _PrivateReplyBody
from test_chat_signature_delivery import MODEL
from test_parallel_tool_controls import _request
from test_schema_contract_fidelity import SchemaRouteHarness
from upstreams import express_sdk


PRIVATE = "v2o_emit_fixture"
HEAD = {"name": PRIVATE, "willContinue": True, "partialArgs": [
    {"jsonPath": "$.content", "stringValue": "First ", "willContinue": True}]}
TAIL = {"partialArgs": [{"jsonPath": "$.content", "stringValue": "second."}]}
FULL = {"name": PRIVATE, "args": {"content": "Full reply."}}
CLOSE = {}
PUBLIC = {"name": "weather", "id": "forecast", "args": {"city": "Lima"}}


def frame(role, call, finish=None):
    part = {"functionCall": call, "thoughtSignature": "AQIDBA=="}
    content = {"parts": [part]}
    if role is not None:
        content["role"] = role
    candidate = {"content": content, "index": 0}
    if finish:
        candidate["finishReason"] = finish
    return {"candidates": [candidate]}


class PrivateCallRoleRoutes(SchemaRouteHarness):
    async def test_only_explicit_foreign_private_sources_are_rejected_before_rewriting(self):
        self.settings.update(anti_truncation_mode="both", retry_max=0, cross_channel_fallback=False)
        sources = []

        def provider(request):
            if request.url.path.endswith(":streamGenerateContent"):
                src = _PrivateReplyBody(frames)
                sources.append(src)
                return httpx.Response(200, stream=src, headers={"content-type": "text/event-stream"})
            self.assertEqual(len(frames), 1)
            sources.append(None)
            return httpx.Response(200, json=frames[0])

        # A mounted route, the pinned SDK and HTTPX run in process.
        options = get_http_options(proxy_url="")
        options.async_client_args.update(transport=httpx.MockTransport(provider), trust_env=False)
        sdk = genai.Client(enterprise=True, api_key="offline-fixture", http_options=options)
        self.addCleanup(sdk.close)
        self.addAsyncCleanup(sdk.aio.aclose)
        with (patch.object(express_sdk, "get_pooled_express_client", return_value=sdk),
              patch.object(anti_truncation.secrets, "token_hex", return_value="fixture")):
            for protocol in ("openai", "claude"):
                for mode in ("whole", "fake", "live"):
                    self.settings["fake_streaming"] = mode == "fake"
                    path, body = _request(protocol, "auto", stream=mode != "whole")
                    body["model"] = MODEL + "-antitruncation-stream"
                    cases = [
                        ([frame("model", FULL, "STOP")], "Full reply.", None),
                        ([frame(None, FULL, "STOP")], "Full reply.", None),
                        ([frame("user", FULL, "STOP")], None, "Full reply."),
                        ([frame("model", PUBLIC, "STOP")], "forecast", None),
                    ]
                    if mode == "live":
                        start = {**FULL, "willContinue": True}
                        cases.extend((
                            ([frame("model", HEAD), frame(None, TAIL, "STOP")], "second.", None),
                            ([frame(None, HEAD), frame("model", TAIL, "STOP")], "second.", None),
                            ([frame("user", HEAD), frame("model", TAIL, "STOP")], None, "First "),
                            ([frame("model", HEAD), frame("user", TAIL, "STOP")], None, "second."),
                            ([frame("model", HEAD), frame("user", {**TAIL, "name": PRIVATE}, "STOP")],
                             None, "second."),
                            ([frame("model", start), frame("user", CLOSE, "STOP")], None, None),
                        ))
                    for frames, visible, hidden in cases:
                        with self.subTest(protocol=protocol, mode=mode, visible=visible, hidden=hidden,
                                          roles=[f["candidates"][0]["content"].get("role") for f in frames]):
                            sources.clear()
                            out = await self.client.post(path, json=body)
                            self.assertEqual(len(sources), 1)
                            if sources[0] is not None:
                                self.assertEqual(sources[0].closes, 1)
                            text = out.text
                            if mode == "whole":
                                self.assertEqual(out.status_code, 200 if visible else 502)
                            else:
                                events = [json.loads(line[6:]) for line in text.splitlines()
                                          if line.startswith("data: {")]
                                self.assertEqual(any("error" in e for e in events), visible is None)
                                if visible != "forecast":
                                    text = ("".join(c["delta"].get("content") or "" for e in events
                                                    for c in e.get("choices", ())) if protocol == "openai"
                                            else "".join(e["delta"]["text"] for e in events
                                                         if e.get("delta", {}).get("type") == "text_delta"))
                            if visible:
                                self.assertIn(visible, text)
                            if hidden:
                                self.assertNotIn(hidden, text)
                            self.assertNotIn(PRIVATE, out.text)
                            if visible != "forecast":
                                self.assertNotIn("AQIDBA==", out.text)
