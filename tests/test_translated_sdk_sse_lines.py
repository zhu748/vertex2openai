"""Legal Unicode in Gemini text/tool arguments is not an HTTPX universal newline."""
import asyncio
import base64
import gzip
import json
import unittest
from unittest.mock import patch

import httpx
from google import genai

from admission import generation_limiter
from http_options import get_http_options
from request_tracking import request_registry
from sse_payloads import chunks
from test_bounded_signature_origins import MODEL, results
from test_claude_buffered_tool_order import reconstruct
from test_parallel_tool_controls import _request
from test_schema_contract_fidelity import SchemaRouteHarness
from upstreams import express_sdk


MARKS = "\u0085\u2028\u2029"
OPAQUE = b"\xfb\xff\x00read"
MIME = "Text/Event-Stream; charset=utf-8"


class Body(httpx.AsyncByteStream):
    def __init__(self, wire, step=1):
        self.wire, self.step, self.closes = wire, step, 0

    async def __aiter__(self):
        for i in range(0, len(self.wire), self.step):
            yield self.wire[i:i + self.step]

    async def aclose(self):
        self.closes += 1


def frame(doc, ending, *, escaped=False):
    return b"data: " + json.dumps(doc, ensure_ascii=escaped).encode() + ending * 2


class TranslatedSDKLines(SchemaRouteHarness):
    async def test_two_turns_preserve_text_tool_arguments_id_and_original_signature(self):
        self.settings.update(retry_max=0, cross_channel_fallback=False, fake_streaming=False)
        for protocol in ("openai", "claude"):
            for ending, packed in ((b"\r", False), (b"\r\n", True), (b"\n", False)):
                with self.subTest(protocol=protocol, ending=ending):
                    ident = f"weather-{protocol}-{ending.hex()}"
                    text = "Report " + MARKS + r" no change\u2028."
                    args = {"city": "城" + MARKS, "unit": r"\u0085",
                            "error": {"code": 429, "message": "ordinary tool input"}}
                    call = {"id": ident, "name": "weather", "args": args}
                    head = {"candidates": [{"content": {"role": "model", "parts": [
                        {"text": text, "thoughtSignature": "AQI="}, {"functionCall": call,
                         "thoughtSignature": base64.b64encode(OPAQUE).decode()}]}}]}
                    stop = {"candidates": [{"finishReason": "STOP"}], "usageMetadata": {
                        "promptTokenCount": 3, "candidatesTokenCount": 2, "totalTokenCount": 5}}
                    posts, bodies = [], []

                    def provider(request):
                        posts.append(json.loads(request.content)["contents"])
                        if len(posts) > 1:
                            self.assertTrue(request.url.path.endswith(":generateContent"))
                            data = {"candidates": [{"finishReason": "STOP", "content": {
                                "role": "model", "parts": [{"text": "Received."}]}}]}
                            body = Body(json.dumps(data).encode(), 80)
                            headers = {"content-type": "application/json"}
                        else:
                            self.assertTrue(request.url.path.endswith(":streamGenerateContent"))
                            wire = frame(head, ending) + frame(stop, ending)
                            headers = {"content-type": MIME}
                            if packed:
                                wire = gzip.compress(wire)
                                headers["content-encoding"] = "gzip"
                            body = Body(wire, 3 if packed else 1)
                        bodies.append(body)
                        return httpx.Response(200, stream=body, headers=headers)

                    options = get_http_options(proxy_url="direct")  # Preserve production ownership hooks.
                    options.async_client_args["transport"] = httpx.MockTransport(provider)
                    sdk = genai.Client(enterprise=True, api_key="offline-fixture", http_options=options)
                    before = generation_limiter.active
                    try:
                        with patch.object(express_sdk, "get_pooled_express_client", return_value=sdk):
                            path, req = _request(protocol, "auto", stream=True)
                            req["model"] = MODEL
                            response = await self.client.post(path, json=req)
                            self.assertEqual(response.status_code, 200)
                            events = chunks(response.text)
                            self.assertFalse([event["error"] for event in events if "error" in event])
                            if protocol == "claude":
                                msg = {"role": "assistant", "content": reconstruct(self, events)}
                                self.assertEqual([part["text"] for part in msg["content"] if part["type"] == "text"], [text])
                            else:
                                deltas = [c["delta"] for event in events for c in event.get("choices", ())]
                                self.assertEqual("".join(d.get("content") or "" for d in deltas), text)
                                tool, = [c for delta in deltas for c in delta.get("tool_calls", ())]
                                self.assertEqual(base64.urlsafe_b64decode(tool["extra_content"]["google"]["thought_signature"]), OPAQUE)
                                msg = {"role": "assistant", "content": text,
                                       "tool_calls": [{k: v for k, v in tool.items() if k != "index"}]}
                            answer = await self.client.post(path, json={**req, "stream": False,
                                "messages": [*req["messages"], msg, *results(protocol, [ident], "done")]})
                            self.assertEqual(answer.status_code, 200)
                    finally:
                        await sdk.aio.aclose()
                        sdk.close()
                    self.assertEqual((len(posts), [b.closes for b in bodies], generation_limiter.active), (2, [1, 1], before))
                    replay = [p for turn in posts[1] if turn["role"] == "model" for p in turn["parts"]]
                    actual, = [p for p in replay if "functionCall" in p]
                    self.assertEqual((actual["functionCall"], base64.urlsafe_b64decode(actual["thoughtSignature"])), (call, OPAQUE))
                    self.assertIn(text, [p.get("text") for p in replay])
                    self.assertEqual([p["functionResponse"]["id"] for turn in posts[1] for p in turn["parts"]
                                      if "functionResponse" in p], [ident])
                    for r in (response, answer):
                        trace = request_registry.get(r.headers["x-trace-id"]).snapshot()
                        self.assertEqual((trace["attempts"], trace["retries"], trace["outcome"]), (1, 0, "succeeded"))


class ReaderScope(unittest.IsolatedAsyncioTestCase):
    async def test_only_selected_response_overrides_lines_not_decoded_bytes(self):
        from sdk_sse import install_sse_line_reader

        args = ("POST", "/examples:streamGenerateContent", 200, MIME)
        for method, path, status, media in [args, ("GET", *args[1:]), (args[0], "/examples:generateContent", *args[2:]),
                                            (*args[:2], 429, MIME), (*args[:2], 200, "application/json")]:
            for operation in ("lines", "bytes"):
                with self.subTest(method=method, path=path, status=status, media=media, operation=operation):
                    wire = ("a" + MARKS + "b\r\n\n").encode()
                    body = Body(gzip.compress(wire), 2)
                    response = httpx.Response(status, stream=body, request=httpx.Request(method, "http://local" + path),
                                              headers={"content-type": media, "content-encoding": "gzip"})
                    install_sse_line_reader(response)
                    if operation == "bytes":
                        self.assertEqual(await response.aread(), wire)
                    else:
                        expected = ["a" + MARKS + "b", ""] if (method, path, status, media) == args else ["a", "", "", "b", ""]
                        self.assertEqual([line async for line in response.aiter_lines()], expected)
                    self.assertEqual(body.closes, 1)

    async def test_bare_cr_dispatches_before_next_transport_read_and_crlf_is_one_line(self):
        from sdk_sse import _sse_lines
        release = asyncio.Event()

        async def source():
            yield "data: example" + MARKS + "\r\r"
            await release.wait()
            yield ""
            yield "\nmore\r"
            yield "\nfinal part"

        lines = _sse_lines(source())
        try:
            self.assertEqual(await asyncio.wait_for(anext(lines), 1), "data: example" + MARKS)
            self.assertEqual(await asyncio.wait_for(anext(lines), 1), "")
            release.set()
            self.assertEqual([s async for s in lines], ["more", "final part"])
        finally:
            release.set()
            await lines.aclose()
