"""Observe real Express SDK frames before the gateway assembles tool calls."""

import asyncio
import json
from unittest.mock import patch

import httpx
from google import genai
from google.genai import types

import translated_catalog
from asgi_peer import Peer
from request_tracking import request_registry
from resumable import resumable_store
from sdk_stream import capture_sdk_response
from test_schema_contract_fidelity import SchemaRouteHarness
from upstreams import express_sdk
from upstreams.express_response import sdk_fragment_summary


MODEL = "gemini-4-argon"
TOOL = "soliumbra_reply"


def frame(*parts, **candidate_fields):
    candidate = dict(candidate_fields)
    if parts:
        candidate["content"] = {"role": "model", "parts": list(parts)}
    return {"candidates": [candidate]}


def argument(value, *, continuing):
    return {"functionCall": {"partialArgs": [{
        "jsonPath": "$.text", "stringValue": value, "willContinue": continuing,
    }], "willContinue": continuing}}


class ExpressFragmentDiagnostics(SchemaRouteHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.settings.update(resumable_enabled=True, resumable_disconnect_grace_seconds=.03)
        self.enterContext(patch.object(translated_catalog, "available_models", return_value=[MODEL]))
        self.waiting = asyncio.Event()
        self.release_tail = asyncio.Event()
        self.closed = asyncio.Event()

    async def start(self, tail):
        waiting, release_tail, closed = self.waiting, self.release_tail, self.closed

        class Source(httpx.AsyncByteStream):
            async def __aiter__(self):
                usage = {"usageMetadata": {"promptTokenCount": 5}}
                for item in (usage, frame({"functionCall": {"name": TOOL, "willContinue": True}}),
                             frame(argument("private text ", continuing=True)), usage):
                    yield f"data: {json.dumps(item)}\n\n".encode()
                waiting.set()
                await release_tail.wait()
                if tail is not None:
                    yield f"data: {json.dumps(tail)}\n\n".encode()

            async def aclose(self):
                closed.set()

        def respond(request):
            self.assertIn(":streamGenerateContent", request.url.path)
            config = json.loads(request.content)["toolConfig"]["functionCallingConfig"]
            self.assertTrue(config.get("streamFunctionCallArguments", config.get("stream_function_call_arguments")))
            return httpx.Response(200, stream=Source(), headers={"content-type": "text/event-stream"})

        client = genai.Client(vertexai=True, api_key="offline-fixture", http_options=types.HttpOptions(
            async_client_args={"transport": httpx.MockTransport(respond),
                               "event_hooks": {"response": [capture_sdk_response]}}))
        self.addCleanup(client.close)
        self.addAsyncCleanup(client.aio.aclose)
        self.enterContext(patch.object(express_sdk, "get_pooled_express_client", return_value=client))
        tools = [{"type": "function", "function": {"name": name, "parameters": {
            "type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"],
        }}} for name in (TOOL, "context")]
        peer = Peer("/v1/chat/completions", payload={
            "model": MODEL, "stream": True, "tool_choice": "required", "tools": tools,
            "messages": [{"role": "user", "content": "Example request"}],
        })
        started = asyncio.Event()

        async def on_send(message):
            if message["type"] == "http.response.start":
                started.set()

        run = asyncio.create_task(peer.run(on_send))

        async def cleanup():
            self.release_tail.set()
            if not run.done():
                run.cancel()
                await asyncio.gather(run, return_exceptions=True)

        self.addAsyncCleanup(cleanup)
        await asyncio.wait_for(self.waiting.wait(), 2)
        await asyncio.wait_for(started.wait(), 2)
        trace = request_registry.get(dict(peer.messages[0]["headers"])[b"x-trace-id"].decode())
        return peer, trace, run

    async def test_usage_keeps_arriving_while_tool_arguments_are_buffered(self):
        peer, trace, run = await self.start(frame(argument("answer", continuing=False), finishReason="STOP"))
        live = trace.snapshot(detail=True)
        fragments = live["upstream_fragments"]
        self.assertEqual(fragments["total"], 4)
        self.assertEqual(fragments["first"], ("usage",))
        self.assertEqual(fragments["last"], ("usage",))
        self.assertEqual(fragments["counts"], {"usage": 2, "tool_start": 1, "tool_arguments": 1})
        self.assertEqual(fragments["tool_names"], [TOOL])
        self.assertEqual(fragments["pending_tools"], 1)
        self.assertLessEqual(fragments["last_tool_arguments_ms"], live["timings"]["last_upstream"]["elapsed_ms"])
        self.assertNotIn("upstream_fragments", trace.snapshot())
        self.assertNotIn("first_content", live["timings"])
        self.assertNotIn("private text", json.dumps(live))
        self.assertEqual((await resumable_store.get(peer.receipt)).next_seq, 0)
        self.assertNotIn(b"data:", peer.delivered_body)
        self.assertIn("待合并工具调用 1 个", trace.upstream_wait_summary())

        self.release_tail.set()
        await asyncio.wait_for(run, 2)
        self.assertIn(b'"tool_calls"', peer.delivered_body)
        self.assertIn(b"private text answer", peer.delivered_body)
        result = trace.snapshot(detail=True)
        self.assertEqual(result["outcome"], "succeeded")
        self.assertEqual(result["upstream_fragments"]["pending_tools"], 0)
        self.assertEqual(result["upstream_fragments"]["finish_reasons"], ["STOP"])
        self.assertEqual(fragments["counts"]["tool_arguments"], 1)  # Older snapshots own their counts.

    async def test_provider_error_is_recorded_before_tool_assembly(self):
        peer, trace, run = await self.start(frame(
            {"functionCall": {"name": "unrecognized-private-name"}},
            finishReason="MALFORMED_FUNCTION_CALL", finishMessage="private provider detail",
        ))
        self.release_tail.set()
        await asyncio.wait_for(run, 2)
        result = trace.snapshot(detail=True)
        fragments = result["upstream_fragments"]
        self.assertEqual(result["error_code"], 502)
        self.assertEqual(fragments["finish_reasons"], ["MALFORMED_FUNCTION_CALL"])
        self.assertEqual(fragments["last"], ("finish", "tool_call", "undeclared_tool"))
        self.assertEqual(fragments["tool_names"], [TOOL])
        self.assertEqual(fragments["pending_tools"], 1)
        for private in ("private provider detail", "private text", "unrecognized-private-name"):
            self.assertNotIn(private, json.dumps(result))
        self.assertNotIn(b'"tool_calls"', peer.delivered_body)

    async def test_cancel_preserves_diagnostics_for_unfinished_tool(self):
        peer, trace, run = await self.start(None)
        await peer.drop()
        await asyncio.wait_for(run, 2)
        await asyncio.wait_for(self.closed.wait(), 2)
        async with asyncio.timeout(2):
            while (result := trace.snapshot(detail=True))["active"]:
                await asyncio.sleep(.005)
        self.assertEqual(result["outcome"], "cancelled")
        self.assertEqual(result["upstream_fragments"]["counts"]["tool_arguments"], 1)
        self.assertEqual(result["upstream_fragments"]["pending_tools"], 1)

    async def test_diagnostics_can_be_disabled_without_changing_delivery(self):
        self.settings["request_diagnostics"] = False
        peer, trace, run = await self.start(frame(argument("answer", continuing=False), finishReason="STOP"))
        self.release_tail.set()
        await asyncio.wait_for(run, 2)
        self.assertIn(b"private text answer", peer.delivered_body)
        detail = trace.snapshot(detail=True)
        self.assertNotIn("upstream_fragments", detail)
        self.assertIn("last_upstream", detail["timings"])

    def test_classifies_synthetic_transport_and_mixed_non_tool_parts(self):
        response = types.GenerateContentResponse.model_validate(frame(
            {"text": "normal text"}, {"text": "hidden thought", "thought": True},
            {"thoughtSignature": "c2ln"}, {"fileData": {"fileUri": "gs://private"}},
            {"executableCode": {"code": "private code"}}, {"functionCall": {}},
            argument("private transport text", continuing=True),
        ))
        summary = sdk_fragment_summary(response, frozenset(), transport_name="gateway_text", transport_streaming=True)
        self.assertEqual(summary, (("media", "native_tool", "signature", "text", "text_transport", "thought"), (), ()))
