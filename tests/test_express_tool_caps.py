"""Ordinary Express argument streams keep a verified cap without releasing pending tools."""

import asyncio
import json
import unittest
from unittest.mock import call, patch

import httpx
from google import genai
from google.genai import types
from http_options import get_http_options
from request_tracking import request_registry
from response_validation import ToolStreamError
from test_native_sdk_sse_keepalive import MODEL, NativeSDKHarness, encoded
from tool_stream import ToolStreamAssembler
from upstreams import express_pipeline, express_sdk

TEXT = "Checking the city list."
PREFIX = {"text": TEXT, "thoughtSignature": "AQI="}
PREFILL = "Starting the city report."
PENDING = {"text": "Another paragraph not yet delivered.", "thoughtSignature": "BQY="}
TOOL = {"name": "lookup_city", "description": "Look up a city.", "parameters": {
    "type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"],
}}
USAGE = {"promptTokenCount": 5, "candidatesTokenCount": 18, "totalTokenCount": 23}
TOKEN = "BZej"


def result(*parts, index=0, finish=None):
    candidate = {"index": index}
    if parts:
        candidate["content"] = {"role": "model", "parts": parts}
    if finish is not None:
        candidate["finishReason"] = finish
    if finish == "CONTINUATION":
        candidate["continuationToken"] = TOKEN
    return {"candidates": [candidate]}


def events(reply):
    return [json.loads(line[6:]) for line in reply.text.splitlines()
            if line.startswith("data: ") and line != "data: [DONE]"]


def tool(ident, *, signed=None, **fields):
    stored = {"functionCall": {"id": ident, **fields}}
    if signed is not None:
        stored["thoughtSignature"] = signed
    return stored


OPEN = tool("city-1", name=TOOL["name"], willContinue=True, signed="AwQ=")
FRAGMENT = tool("city-1", willContinue=True, partialArgs=[
    {"jsonPath": "$.query", "stringValue": "Par", "willContinue": True},
])
CLOSE = tool("city-1", willContinue=False, partialArgs=[{"jsonPath": "$.query", "stringValue": "is"}])
SECOND_OPEN = tool("city-2", name=TOOL["name"], willContinue=True, signed="Bwg=")
SECOND_COMPLETE = tool("city-2", name=TOOL["name"], args={"query": "Oslo"}, signed="Bwg=")
EARLIER = tool("city-earlier", name=TOOL["name"], args={"query": "Rome"}, signed="CQo=")


class PhysicalBody(httpx.AsyncByteStream):
    def __init__(self, records, terminal, wait_for_prefix=None):
        self.records, self.terminal = records, terminal
        self.wait_for_prefix = wait_for_prefix
        self.closes = 0

    async def __aiter__(self):
        for record in self.records:
            yield encoded(record, studio=False)
        if self.wait_for_prefix is not None:
            await self.wait_for_prefix.wait()
        yield encoded(self.terminal, studio=False)

    async def aclose(self):
        self.closes += 1


class CapAssemblerIsolation(unittest.TestCase):
    def decode(self, *parts, index=0, finish=None):
        return types.GenerateContentResponse.model_validate(result(*parts, index=index, finish=finish))

    def test_only_opted_in_cap_discards_one_queue_and_releases_only_blocked_bytes(self):
        for finish in ("MAX_TOKENS", "CONTINUATION"):
            with self.subTest(finish=finish):
                assembler = ToolStreamAssembler()
                assembler.restore_sdk(self.decode(OPEN, FRAGMENT, SECOND_COMPLETE))
                charged = assembler.bytes
                assembler.restore_sdk(self.decode(PENDING))
                self.assertGreater(assembler.bytes, charged)
                capped = self.decode(PENDING, finish=finish)
                sibling = self.decode(PREFIX, index=1, finish="STOP").candidates[0]
                batch = capped.model_copy(update={"candidates": [capped.candidates[0], sibling]})
                restored = assembler.restore_sdk(batch, can_discard_on_cap=lambda index: index == 0, _lend_unchanged=True)
                self.assertIsNot(restored, batch)
                self.assertEqual((restored.candidates[0].finish_reason.value, restored.candidates[0].content.parts),
                                 (finish, []))
                self.assertEqual(restored.candidates[1], sibling)
                self.assertEqual((assembler.bytes, assembler.calls), (charged, 2))
                assembler.validate_end()

    def test_standalone_or_witness_for_another_candidate_stays_strict(self):
        for scope in ({}, {"can_discard_on_cap": lambda index: index == 0, "_lend_unchanged": True}):
            assembler = ToolStreamAssembler()
            assembler.restore_sdk(self.decode(OPEN, FRAGMENT, index=1))
            with self.assertRaises(ToolStreamError):
                assembler.restore_sdk(self.decode(index=1, finish="MAX_TOKENS"), **scope)

    def test_only_explicit_opt_in_borrows_the_exact_ordinary_wrappers(self):
        raw = self.decode(PREFIX, finish=types.FinishReason.FINISH_REASON_UNSPECIFIED)
        copied = ToolStreamAssembler().restore_sdk(raw, can_discard_on_cap=lambda _: True)
        borrowed = ToolStreamAssembler().restore_sdk(raw, _lend_unchanged=True)
        self.assertIs(borrowed, raw)
        self.assertIsNot(copied, raw)
        self.assertIsNot(copied.candidates[0], raw.candidates[0])
        self.assertIsNot(copied.candidates[0].content, raw.candidates[0].content)
        self.assertIs(copied.candidates[0].content.parts[0], raw.candidates[0].content.parts[0])
        self.assertEqual(copied.model_dump(exclude_unset=True), borrowed.model_dump(exclude_unset=True))

    def test_other_shapes_keep_the_validated_copy_path_even_after_opt_in(self):
        class LocalPart(types.Part):
            pass

        local = self.decode(PREFIX)
        local.candidates[0].content.parts[0] = LocalPart(text=TEXT)
        missing = self.decode(PREFIX)
        missing.candidates[0].content.model_fields_set.remove("parts")
        missing_text = self.decode(PREFIX)
        missing_text.candidates[0].content.parts[0].model_fields_set.remove("text")
        two_candidates = self.decode(PREFIX)
        two_candidates.candidates.extend(self.decode(PREFIX, index=1).candidates)
        for raw in (local, missing, missing_text, two_candidates, self.decode(PREFIX, PENDING), self.decode(PREFIX, finish="STOP"),
                    self.decode({"thoughtSignature": "AQI="}), self.decode({"text": TEXT, "functionCall": {}}),
                    self.decode({"fileData": {"fileUri": "https://example.test/report.pdf", "mimeType": "application/pdf"}}),
                    self.decode({"executableCode": {"language": "PYTHON", "code": "print(42)"}}),
                    self.decode(EARLIER), self.decode()):
            with self.subTest(parts=raw.candidates[0].model_fields_set):
                copied = ToolStreamAssembler().restore_sdk(raw)
                restored = ToolStreamAssembler().restore_sdk(raw, _lend_unchanged=True)
                self.assertIsNot(restored, raw)
                self.assertEqual(restored.model_dump(exclude_unset=True), copied.model_dump(exclude_unset=True))


class ExpressToolCapRoutes(NativeSDKHarness):
    async def request_case(self, api, records, finish, *last_parts, visible_prefix=True, prefill=None, model=MODEL,
                          tool_choice=None, argument_stream=True):
        self.settings.update(fake_streaming=False, retry_max=1, request_diagnostics=True)
        sent = asyncio.Event() if visible_prefix else None
        physical = PhysicalBody(records, {**result(*last_parts, finish=finish), "usageMetadata": USAGE}, sent)
        outbound = []
        self.wire = None

        def upstream(request):
            outbound.append(request)
            self.assertEqual(len(outbound), 1)
            return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=physical)

        def observe(body):
            if sent is not None and TEXT.encode() in body:
                sent.set()

        options = get_http_options(proxy_url="")
        options.async_client_args = dict(options.async_client_args, transport=httpx.MockTransport(upstream))
        sdk = genai.Client(enterprise=True, api_key="offline-fixture", http_options=options)
        self.addCleanup(sdk.close)
        self.addAsyncCleanup(sdk.aio.aclose)
        body = {"model": model, "stream": True, "messages": [{"role": "user", "content": "Find Paris."}]}
        if prefill:
            body["messages"].append({"role": "assistant", "content": prefill})
        if api == "chat":
            path = "/v1/chat/completions"
            body.update(max_completion_tokens=18, stream_options={"include_usage": True},
                        tools=[{"type": "function", "function": TOOL}])
            if tool_choice:
                body["tool_choice"] = tool_choice
        else:
            path = "/v1/messages"
            body.update(max_tokens=18, tools=[{"name": TOOL["name"], "description": TOOL["description"],
                                               "input_schema": TOOL["parameters"]}])
        with (patch.object(express_sdk, "get_pooled_express_client", return_value=sdk),
              patch.object(express_pipeline.stats, "add_tokens", wraps=express_pipeline.stats.add_tokens) as tokens):
            async with httpx.AsyncClient(transport=self.transport(observe), base_url="http://local",
                                         headers={"Authorization": "Bearer test-key", "X-Resumable": "false"}) as client:
                async with asyncio.timeout(3):
                    reply = await client.post(path, json=body)
        self.assertEqual((reply.status_code, len(outbound), physical.closes), (200, 1, 1))
        self.assertTrue(outbound[0].url.path.endswith(":streamGenerateContent"))
        wire = json.loads(outbound[0].content)
        self.wire = wire
        flags = wire.get("toolConfig", {}).get("functionCallingConfig", {})
        self.assertIs(bool(flags.get("streamFunctionCallArguments", flags.get("stream_function_call_arguments"))), argument_stream)
        self.assertEqual(wire["generationConfig"]["maxOutputTokens"], 18)
        trace = request_registry.get(reply.headers["x-trace-id"]).snapshot()
        self.assertEqual((trace["attempts"], trace["retries"]), (1, 0))
        self.assertEqual(trace["usage"], {"prompt_tokens": 5, "completion_tokens": 18, "total_tokens": 23})
        self.assertNotIn(TOKEN, reply.text)
        frames = events(reply)
        errors = [frame["error"] for frame in frames if "error" in frame]
        if api == "chat":
            choices = [choice for frame in frames for choice in frame.get("choices", ())]
            self.assertEqual(reply.text.count("data: [DONE]"), 1)
            finals = [choice["finish_reason"] for choice in choices if choice["finish_reason"] is not None]
            usages = [frame["usage"]["completion_tokens"] for frame in frames if frame.get("usage")]
            text = "".join(choice["delta"].get("content") or "" for choice in choices)
            calls = [tool for choice in choices for tool in choice["delta"].get("tool_calls", ()) if tool.get("id")]
        else:
            terminals = [frame for frame in frames if frame["type"] == "message_delta"]
            finals = [frame["delta"]["stop_reason"] for frame in terminals]
            usages = [frame["usage"]["output_tokens"] for frame in terminals]
            text = "".join(f["delta"]["text"] for f in frames
                           if f["type"] == "content_block_delta" and f["delta"]["type"] == "text_delta")
            calls = [f["content_block"] for f in frames
                     if f["type"] == "content_block_start" and f["content_block"]["type"] == "tool_use"]
            if not errors:
                self.assertEqual(frames[-1]["type"], "message_stop")
        return reply, trace, text, finals, errors, usages, [item["id"] for item in calls], tokens.call_args_list

    async def test_search_alias_keeps_grounding_and_the_call_without_argument_stream(self):
        # "gemini-x-search" adds a Google Search tool. Vertex refuses built-in tools
        # together with the stream flag; grounding and function calls stay.
        complete = tool("city-1", name=TOOL["name"], args={"query": "Paris"}, signed="AwQ=")
        for api, choice in (("chat", None), ("chat", "required"), ("claude", None)):
            with self.subTest(api=api, choice=choice):
                reply, trace, text, finals, errors, usages, calls, tokens = await self.request_case(
                    api, [result(complete)], "STOP", visible_prefix=False, model=MODEL + "-search", tool_choice=choice,
                    argument_stream=False)
                self.assertEqual((finals, errors, usages, calls), (["tool_calls" if api == "chat" else "tool_use"], [], [18], ["city-1"]))
                self.assertEqual(trace["outcome"], "succeeded")
                self.assertEqual(sorted(map(sorted, self.wire["tools"])), [["functionDeclarations"], ["googleSearch"]])
                config = self.wire.get("toolConfig", {}).get("functionCallingConfig", {})
                if choice:
                    self.assertEqual(config.get("mode"), "ANY")
                for spelling in ("streamFunctionCallArguments", "stream_function_call_arguments"):
                    self.assertNotIn(spelling, config)
                self.assertNotIn(TOKEN, reply.text)

    async def test_known_cap_retains_only_the_prior_signed_visible_text(self):
        for api in ("chat", "claude"):
            for finish, blocked, current in (
                ("MAX_TOKENS", [result(PENDING, SECOND_COMPLETE)], (PENDING,)),
                ("CONTINUATION", [result(PENDING)], (CLOSE, SECOND_OPEN, PENDING)),
            ):
                with self.subTest(api=api, finish=finish):
                    records = [result(PREFIX), result(OPEN), result(FRAGMENT), *blocked]
                    reply, trace, text, finals, errors, usages, calls, tokens = await self.request_case(
                        api, records, finish, *current)
                    expected = "length" if api == "chat" else "max_tokens"
                    self.assertEqual((text, finals, errors, usages, calls, tokens), (TEXT, [expected], [], [18], [], [call(5, 18)]))
                    self.assertEqual(trace["outcome"], "succeeded")
                    for value in (PENDING["text"], "city-1", "city-2", "AwQ=", "BQY=", "Bwg="):
                        self.assertNotIn(value, reply.text)
                    if api == "chat":
                        cap, = [choice for event in events(reply) for choice in event.get("choices", ())
                                if choice["finish_reason"]]
                        google = cap["delta"]["extra_content"]["google"]
                        self.assertEqual(google["ordinary_parts"], [
                            {"kind": "text", "text": TEXT, "thought_signature": PREFIX["thoughtSignature"]},
                        ])
                        self.assertEqual(google["part_order"], [{"type": "ordinary", "index": 0}])

    async def test_clean_stop_and_no_call_cap_keep_their_normal_terminal(self):
        self.settings["prefill_mode"] = "smart"
        for api in ("chat", "claude"):
            for prefill in (None, PREFILL):
                for finish, extra in (("STOP", [result(OPEN), result(FRAGMENT), result(CLOSE)]), ("MAX_TOKENS", [])):
                    with self.subTest(api=api, prefill=prefill, finish=finish):
                        reply, trace, text, finals, errors, usages, calls, tokens = await self.request_case(
                            api, [result(PREFIX), *extra], finish, prefill=prefill)
                        index = int(finish == "STOP")
                        expected = ("length", "tool_calls")[index] if api == "chat" else ("max_tokens", "tool_use")[index]
                        self.assertEqual((text, finals, errors, usages, calls, tokens),
                                         ((prefill or "") + TEXT, [expected], [], [18],
                                          ["city-1"] if index else [], [call(5, 18)]))
                        self.assertEqual(trace["outcome"], "succeeded")
                        if prefill and index and api == "chat":
                            tool_call, = [tool for event in events(reply) for choice in event.get("choices", ())
                                          for tool in choice["delta"].get("tool_calls", ())]
                            self.assertEqual(tool_call["function"]["name"], TOOL["name"])
                            self.assertEqual(json.loads(tool_call["function"]["arguments"]), {"query": "Paris"})
                            self.assertEqual(tool_call["extra_content"]["google"]["thought_signature"],
                                             OPEN["thoughtSignature"])

    async def test_thought_only_blank_text_and_a_prior_tool_do_not_opt_in(self):
        self.settings["prefill_mode"] = "smart"
        for api in ("chat", "claude"):
            for prefix, visible, prefill in (
                ([result({"text": "Reasoning", "thought": True}, {"text": "  "})], False, None),
                ([result(PREFIX), result(EARLIER)], True, None),
                ([result(EARLIER), result(PREFIX)], True, PREFILL),
            ):
                with self.subTest(api=api, visible=visible, prefill=prefill):
                    records = [*prefix, result(OPEN), result(FRAGMENT)]
                    reply, trace, _, finals, errors, usages, calls, tokens = await self.request_case(
                        api, records, "MAX_TOKENS", visible_prefix=visible, prefill=prefill)
                    self.assertEqual((trace["outcome"], trace["error_code"]), ("error", 502))
                    self.assertEqual((finals, len(errors), usages, tokens), ([], 1, [], []))
                    self.assertEqual(calls, ["city-earlier"] if visible and api == "chat" else [])
                    self.assertNotIn("city-1", reply.text)
                    self.assertNotIn("AwQ=", reply.text)

    async def test_first_exact_model_text_is_a_prefill_cap_witness(self):
        self.settings["prefill_mode"] = "smart"
        for api in ("chat", "claude"):
            for finish in ("MAX_TOKENS", "CONTINUATION"):
                with self.subTest(api=api, finish=finish):
                    reply, trace, text, finals, errors, usages, calls, tokens = await self.request_case(
                        api, [result(PREFIX), result(OPEN), result(FRAGMENT), result(PENDING)], finish, prefill=PREFILL)
                    expected = "length" if api == "chat" else "max_tokens"
                    self.assertEqual((text, finals, errors, usages, calls, tokens),
                                     (PREFILL + TEXT, [expected], [], [18], [], [call(5, 18)]))
                    self.assertEqual(trace["outcome"], "succeeded")
                    for value in (PENDING["text"], PENDING["thoughtSignature"], "city-1", OPEN["thoughtSignature"]):
                        self.assertNotIn(value, reply.text)
                    if api == "chat":
                        cap, = [choice for event in events(reply) for choice in event.get("choices", ())
                                if choice["finish_reason"]]
                        google = cap["delta"]["extra_content"]["google"]
                        self.assertEqual(google["ordinary_parts"], [
                            {"kind": "text", "text": TEXT, "thought_signature": PREFIX["thoughtSignature"]},
                        ])
                        self.assertEqual(google["part_order"], [{"type": "ordinary", "index": 0}])
                    else:
                        self.assertNotIn(PREFIX["thoughtSignature"], reply.text)

    async def test_typed_unspecified_initial_text_matches_omitted_finish_for_prefill(self):
        self.settings["prefill_mode"] = "smart"
        unspecified = types.FinishReason.FINISH_REASON_UNSPECIFIED
        for finish in ("MAX_TOKENS", "CONTINUATION", "STOP"):
            with self.subTest(finish=finish):
                completed = finish == "STOP"
                tail = CLOSE if completed else PENDING
                frames = []
                for first_reason in (None, unspecified):
                    with patch.object(express_pipeline, "_first_prefill_part_text",
                                      wraps=express_pipeline._first_prefill_part_text) as witness:
                        reply, trace, text, finals, errors, usages, calls, tokens = await self.request_case(
                            "chat", [result(PREFIX, finish=first_reason), result(OPEN), result(FRAGMENT), result(tail)],
                            finish, prefill=PREFILL)
                    self.assertIs(witness.call_args_list[0].args[1].finish_reason, first_reason)
                    self.assertEqual(trace["outcome"], "succeeded")
                    self.assertEqual((text, finals, errors, usages, calls, tokens),
                                     (PREFILL + TEXT, ["tool_calls" if completed else "length"], [], [18],
                                      ["city-1"] if completed else [], [call(5, 18)]))
                    frames.append([{k: v for k, v in frame.items() if k not in ("id", "created")}
                                   for frame in events(reply)])
                self.assertEqual(*frames)

    async def test_pinned_sdk_ordinary_frames_lend_only_to_the_read_only_renderer(self):
        self.settings["prefill_mode"] = "smart"
        head = {
            **result(PREFIX, finish=types.FinishReason.FINISH_REASON_UNSPECIFIED),
            "modelVersion": MODEL, "createTime": "2026-10-12T10:00:00Z", "responseId": "provider-local-receipt",
        }
        records = [head, result({"text": "Checking records. ", "thought": False}),
                   result({"text": "Reviewing figures.", "thought": True, "thoughtSignature": "CxA="}),
                   result({"text": "Additional "}, {"text": "details."}), result(OPEN), result(FRAGMENT), result(PENDING)]
        restore = ToolStreamAssembler.restore_sdk

        def capture(observed, enabled):
            def tracked(assembler, response, *, can_discard_on_cap=None, _lend_unchanged=False):
                self.assertTrue(_lend_unchanged)
                before = response.model_dump(exclude_unset=True)
                output = restore(assembler, response, can_discard_on_cap=can_discard_on_cap, _lend_unchanged=enabled)
                observed.append((response, before, output is response))
                return output
            return tracked

        for api in ("chat", "claude"):
            with self.subTest(api=api):
                results = []
                for enabled in (False, True):
                    observed = []
                    with patch.object(ToolStreamAssembler, "restore_sdk", capture(observed, enabled)):
                        reply, trace, *delivery = await self.request_case(api, records, "MAX_TOKENS", prefill=PREFILL)
                    self.assertEqual(trace["outcome"], "succeeded")
                    self.assertEqual([i for i, (_, _, borrowed) in enumerate(observed) if borrowed],
                                     [0, 1, 2] if enabled else [])
                    self.assertEqual(len(observed), len(records) + 1)
                    self.assertIs(type(observed[0][0].sdk_http_response), types.HttpResponse)
                    self.assertTrue({"model_version", "response_id", "create_time"} <= observed[0][0].model_fields_set)
                    for response, before, _ in observed:
                        self.assertEqual(response.model_dump(exclude_unset=True), before)
                    normalized = events(reply)
                    for frame in normalized:
                        frame.pop("id", None)
                        frame.pop("created", None)
                        if frame.get("type") == "message_start":
                            frame["message"].pop("id", None)
                    results.append((normalized, delivery))
                self.assertEqual(*results)

    async def test_echoed_multipart_and_buffered_prefill_text_stay_strict(self):
        self.settings["prefill_mode"] = "smart"
        first, rest = PREFILL[:8], PREFILL[8:]
        diverged = " a different section. " + TEXT
        cases = (
            ("exact echo", [result({**PREFIX, "text": PREFILL})], False, PREFILL),
            ("trimmed first", [result({**PREFIX, "text": PREFILL + TEXT})], True, PREFILL + TEXT),
            ("split echo first", [result({"text": first}), result({"text": rest}), result(PREFIX)],
             True, PREFILL + TEXT),
            ("typed unspecified echo before real text",
             [result({**PREFIX, "text": PREFILL}, finish=types.FinishReason.FINISH_REASON_UNSPECIFIED), result(PREFIX)],
             True, PREFILL + TEXT),
            ("multiple Parts", [result({"text": TEXT[:8]}, {**PREFIX, "text": TEXT[8:]})], True, PREFILL + TEXT),
            ("buffered first", [result({"text": first}), result({**PREFIX, "text": diverged})],
             True, PREFILL + first + diverged),
        )
        for api in ("chat", "claude"):
            for case, genuine, visible, expected in cases:
                with self.subTest(api=api, case=case):
                    reply, trace, text, finals, errors, usages, calls, tokens = await self.request_case(
                        api, [*genuine, result(OPEN), result(FRAGMENT)], "MAX_TOKENS",
                        visible_prefix=visible, prefill=PREFILL)
                    self.assertEqual(text, expected)
                    self.assertEqual((trace["outcome"], trace["error_code"]), ("error", 502))
                    self.assertEqual((finals, len(errors), usages, calls, tokens), ([], 1, [], [], []))
                    self.assertNotIn("city-1", reply.text)
                    self.assertNotIn(OPEN["thoughtSignature"], reply.text)
