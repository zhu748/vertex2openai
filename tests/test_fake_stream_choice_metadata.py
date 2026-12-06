"""Fake SSE must expose the same per-choice OpenAI metadata as buffered delivery."""
import json
import tracemalloc
from unittest import mock

from google.genai import types

from response_harness import DualChannelHarness, request, response
from sse_payloads import chunks
from upstreams import express_pipeline
from upstreams.express_response import chunk_openai_response_dict_for_sse


class FakeChoiceMetadataTests(DualChannelHarness):
    async def test_out_of_order_candidates_round_trip_by_vendor_index(self):
        def candidate(index, label, reason):
            return types.Candidate(index=index, finish_reason=reason,
                content=types.Content(role="model", parts=[types.Part(text=label)]),
                logprobs_result=types.LogprobsResult(chosen_candidates=[
                    types.LogprobsResultCandidate(token=label, log_probability=-0.25)]))
        source = types.GenerateContentResponse(candidates=[
            candidate(1, "second answer", "STOP"), candidate(0, "first answer", "MAX_TOKENS")])
        self.settings["fake_streaming"] = True
        generate = mock.AsyncMock(return_value=source)
        req = request(n=2, logprobs=True).model_copy(update={"model": "gemini-2.5-flash"})
        buffered = await self.express(req, generate)
        self.assertEqual(buffered.status_code, 200, buffered.body)
        expected = json.loads(buffered.body)["choices"]
        streamed = await self.express(req.model_copy(update={"stream": True}), generate)
        body = await self.body(streamed)
        frames = [c for f in chunks(body) for c in f["choices"]]
        self.assertEqual(body.count("data: [DONE]"), 1)
        self.assertEqual([c["index"] for c in frames if c["finish_reason"]], [0, 1])
        self.assertEqual(list(dict.fromkeys(c["index"] for c in frames)), [0, 1])
        for original in expected:
            parts = [c for c in frames if c["index"] == original["index"]]
            self.assertEqual([c["delta"]["role"] for c in parts if "role" in c["delta"]], ["assistant"])
            self.assertEqual("".join(c["delta"].get("content", "") for c in parts),
                             original["message"]["content"])
            self.assertEqual([c["finish_reason"] for c in parts if c["finish_reason"]],
                             [original["finish_reason"]])
            self.assertEqual([c["logprobs"] for c in parts if "logprobs" in c], [original["logprobs"]])
            self.assertFalse(any("logprobs" in c["delta"] for c in parts))

    async def test_role_on_empty_choice_and_stable_index_for_tool_deltas(self):
        payload = {"choices": [
            {"index": 4, "message": {"content": None}, "finish_reason": "content_filter"},
            {"index": 0, "message": {"tool_calls": [
                {"id": "once", "function": {"name": "look", "arguments": "{}"}}]}, "finish_reason": "tool_calls"},
            {"message": {"content": "fallback"}, "finish_reason": "stop"},
            {"index": None, "message": {"content": None}, "finish_reason": "stop"}]}
        body = "".join([f async for f in chunk_openai_response_dict_for_sse(payload)])
        frames = [c for f in chunks(body) for c in f["choices"]]
        self.assertEqual(next(c for c in frames if c["index"] == 4)["delta"].get("role"), "assistant")
        self.assertEqual([c["index"] for c in frames if c["finish_reason"]], [0, 2, 3, 4])
        calls = [(c["index"], tc) for c in frames for tc in c["delta"].get("tool_calls", [])]
        self.assertEqual([index for index, _ in calls], [0, 0])
        self.assertEqual([tc["id"] for _, tc in calls if "id" in tc], ["once"])
        self.assertFalse(any("logprobs" in c for c in frames))

    async def test_done_check_does_not_duplicate_json_or_change_control_frames(self):
        big = 'data: {"text":"' + "中😀" * 65536 + ' data: [DONE]"}\n\n'
        legacy = "\u2028data: [DONE]\r\n"

        class Custom(str):
            # A producer may supply a legacy str subclass whose strip is authoritative.
            def strip(self):
                return "data: [DONE]"

        custom = Custom("data: {not-a-done-frame")
        async def frames(**kwargs):
            for frame in ("warmup", big, legacy, custom):
                yield frame

        self.enterContext(mock.patch.object(express_pipeline, "chunk_openai_response_dict_for_sse", frames))
        accepted = self.enterContext(mock.patch.object(express_pipeline, "note_accepted_destination"))
        stream = express_pipeline._fake_stream_response_frames(
            response(types.Part(text="fixture")), request(stream=True, stream_options={"include_usage": True}),
            prefill_text="", text_transport=None, fake_stream_started=0)
        self.addAsyncCleanup(stream.aclose)
        self.assertEqual(await anext(stream), "warmup")
        tracing = tracemalloc.is_tracing()
        if not tracing:
            tracemalloc.start()
        try:
            self.assertIs(await anext(stream), big)
            if not tracing:
                self.assertLess(tracemalloc.get_traced_memory()[1], len(big))
        finally:
            if not tracing:
                tracemalloc.stop()
        self.assertEqual(accepted.call_count, 0)
        for i, marker in enumerate((legacy, custom), 1):
            self.assertIn("usage", json.loads((await anext(stream))[6:]))
            self.assertIs(await anext(stream), marker)
            self.assertEqual(accepted.call_count, i)
        self.assertIsNone(await anext(stream, None))
