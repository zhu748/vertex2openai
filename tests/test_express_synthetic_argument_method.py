"""The Express wire method, not an earlier Console read, owns private argument streaming."""

import json
from unittest.mock import patch

import httpx
from google import genai
from google.genai import types

from test_schema_contract_fidelity import SchemaRouteHarness
from upstreams import express_sdk


MODEL = "gemini-3.6-flash"
MESSAGES = [{"role": "user", "content": "Read the fixture."}]
SCHEMA = {"type": "object", "properties": {"value": {"type": "string"}}}
TOOL = {"type": "function", "function": {"name": "fixture", "parameters": SCHEMA}}
HISTORY = [*MESSAGES,
           {"role": "assistant", "tool_calls": [
               {"id": "fixture-id", "type": "function", "function": {"name": "fixture", "arguments": "{}"}}]},
           {"role": "tool", "tool_call_id": "fixture-id", "content": "ok"}, *MESSAGES]


class SyntheticArgumentMethodTests(SchemaRouteHarness):
    async def test_private_argument_stream_uses_the_method_actually_sent(self):
        self.settings["anti_truncation_mode"] = "both"
        seen = []

        def provider(request):
            body = json.loads(request.content)
            method = request.url.path.rsplit(":", 1)[-1]
            cfg = body.get("toolConfig", {}).get("functionCallingConfig", {})
            names = [d["name"] for t in body.get("tools", []) for d in t.get("functionDeclarations", [])]
            seen.append((method, cfg.get("streamFunctionCallArguments", cfg.get("stream_function_call_arguments")), names))
            item = {"candidates": [{"content": {"role": "model", "parts": [{"text": "fixture reply"}]},
                                    "finishReason": "STOP"}]}
            if method == "streamGenerateContent":
                return httpx.Response(200, text=f"data: {json.dumps(item)}\n\n",
                                      headers={"content-type": "text/event-stream"})
            return httpx.Response(200, json=item)

        sdk = genai.Client(vertexai=True, api_key="offline-fixture", http_options=types.HttpOptions(
            async_client_args={"transport": httpx.MockTransport(provider)}))
        self.addCleanup(sdk.close)
        self.addAsyncCleanup(sdk.aio.aclose)
        original_call = express_sdk.execute_gemini_call
        for path in ("/v1/chat/completions", "/v1/messages", "/v1/responses"):
            for stream, suffix, base, tools, history in (
                    (True, "-antitruncation-stream", MODEL, False, False),
                    (False, "-antitruncation-stream", MODEL, False, False),
                    (True, "-antitruncation-nonstream", MODEL, False, False),
                    (True, "-antitruncation-stream", MODEL, True, False),
                    (True, "-antitruncation-stream", "gemini-2.5-flash", False, False),
                    (True, "", MODEL, True, False),
                    # OpenAI history here uses the Chat Completions wire vocabulary.
                    *([(True, "-antitruncation-stream", MODEL, False, True)]
                      if path == "/v1/chat/completions" else [])):
                options = {"model": base + suffix, "stream": stream}
                messages = HISTORY if history else MESSAGES
                if path == "/v1/responses":
                    options.update(input=messages, store=False)
                    if tools:
                        options["tools"] = [{"type": "function", **TOOL["function"]}]
                else:
                    options["messages"] = messages
                    if path == "/v1/messages":
                        options["max_tokens"] = 64
                    if tools:
                        options["tools"] = ([{"name": "fixture", "input_schema": SCHEMA}]
                                            if path == "/v1/messages" else [TOOL])

                for before, after in ((False, True), (True, False), (False, False), (True, True)):
                    seen.clear()
                    self.settings["fake_streaming"] = before
                    async def after_prompt(*args, **kwargs):
                        self.settings["fake_streaming"] = after
                        return await original_call(*args, **kwargs)

                    with self.subTest(path=path, stream=stream, suffix=suffix, model=base, tools=tools,
                                      history=history, before=before, after=after), patch.object(
                            express_sdk, "execute_gemini_call", after_prompt), patch.object(
                            express_sdk, "get_pooled_express_client", return_value=sdk):
                        reply = await self.client.post(path, json=options)
                        self.assertEqual(reply.status_code, 200, reply.text)
                        if path == "/v1/messages" and stream:
                            deltas = [json.loads(line[6:]).get("delta", {}).get("text", "")
                                      for line in reply.text.splitlines() if line.startswith("data: ")]
                            self.assertEqual("".join(deltas), "fixture reply")
                        else:
                            self.assertIn("fixture reply", reply.text)
                        self.assertEqual(len(seen), 1)
                        method, flag, names = seen[0]
                        real = (path != "/v1/responses" and stream and not after
                                and suffix != "-antitruncation-nonstream")
                        self.assertEqual(method, "streamGenerateContent" if real else "generateContent")
                        self.assertEqual(any(n.startswith("v2o_emit_") for n in names), bool(suffix))
                        self.assertEqual("fixture" in names, tools)
                        eligible = (not suffix and tools) or (
                            suffix == "-antitruncation-stream" and not tools and not history and base == MODEL)
                        self.assertIs(flag, True if real and eligible else None)
