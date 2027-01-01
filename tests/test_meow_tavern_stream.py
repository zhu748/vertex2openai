"""Meowssiah preset through Express SDK, OpenAI SSE and the resumable pump."""
import asyncio
import json
import unittest
from unittest.mock import patch

import httpx
import translated_catalog
from anti_truncation import AntiTruncationError, TextDecoder, buffered_sse, strip_meow_sync_placeholder
from anti_truncation_rules import SOLIUMBRA_TOOL
from anti_truncation_tag_stop import TagStop
from google import genai
from google.genai import types
from models import OpenAIMessage
from sse_payloads import chunks, content
from test_anti_truncation import _PrivateReplyBody, function, response
from test_anti_truncation_alignment import _meow_request
from test_schema_contract_fidelity import SchemaRouteHarness
from upstreams import express_sdk
from upstreams.cookie_response import extract_events, make_openai_chunk

MODEL = "gemini-4-argon"


def fragment(key, value, *, first=False, end_field=False, last=False):
    call = {"partialArgs": [{
        "jsonPath": "$." + key, "stringValue": value, "willContinue": not end_field,
    }], "willContinue": not last}
    part = {"functionCall": call}
    if first:
        call["name"] = SOLIUMBRA_TOOL
        part["thoughtSignature"] = "c2ln"
    return {"candidates": [{"content": {"role": "model", "parts": [part]}}]}


def test_only_standalone_placeholder_after_matching_sync_is_ignored():
    enabled = {"anti_truncation_meow_compat": True}
    request = _meow_request()
    tail = OpenAIMessage(role="assistant", content="...")
    original = [*request.messages, tail]
    request = request.model_copy(update={"messages": original})
    clean = strip_meow_sync_placeholder(request, enabled)
    assert clean.messages == original[:-1]
    assert request.messages == original and request.messages[-1].content == "..."
    assert strip_meow_sync_placeholder(request, {}) is request
    for change in [
        {"model": MODEL}, {"model": MODEL + "-search-antitruncation-stream"},
        {"tool_choice": "none"}, {"tools": []}, {"messages": original[:-2] + [tail]},
        {"messages": original[:-1] + [OpenAIMessage(role="assistant", content="...前文")]},
        {"messages": original[:-1] + [OpenAIMessage(role="user", content="...")]},
        {"messages": original[:-1] + [tail.model_copy(update={"reasoning_content": "规划"})]},
    ]:
        other = request.model_copy(update=change)
        assert strip_meow_sync_placeholder(other, enabled) is other


class MeowTavernStream(SchemaRouteHarness):
    async def deliver(self, records, *, resume=True, placeholder=False):
        self.settings.update(anti_truncation_mode="both", anti_truncation_meow_compat=True,
                             resumable_enabled=resume, retry_max=0)
        self.enterContext(patch.object(translated_catalog, "available_models", return_value=[MODEL]))
        body = _meow_request().model_dump(exclude_none=True)
        body["model"] = MODEL + "-antitruncation-stream"

        if placeholder:
            body["messages"].append({"role": "assistant", "content": "... "})

        def respond(request):
            self.assertIn(":streamGenerateContent", request.url.path)
            self.assertIn(b'"a_think_nya"', request.content)
            return httpx.Response(200, stream=_PrivateReplyBody(records),
                                  headers={"content-type": "text/event-stream"})

        sdk = genai.Client(vertexai=True, api_key="offline-fixture", http_options=types.HttpOptions(
            async_client_args={"transport": httpx.MockTransport(respond)}))
        self.addCleanup(sdk.close)
        self.addAsyncCleanup(sdk.aio.aclose)
        with patch.object(express_sdk, "get_pooled_express_client", return_value=sdk):
            reply = await asyncio.wait_for(self.client.post(
                "/v1/chat/completions", json=body, headers={"X-Resumable": str(resume).lower()},
            ), 8)
        self.assertEqual(reply.status_code, 200, reply.text[:500])
        self.assertFalse([p["error"] for p in chunks(reply.text) if "error" in p])
        self.assertEqual(reply.text.count("data: [DONE]\n\n"), 1)
        self.assertTrue(reply.text.endswith("data: [DONE]\n\n"))
        return reply.text

    async def test_resumable_long_reply_has_small_terminal_and_no_placeholder(self):
        plan = "规划" * 16
        story = "场景" * 16
        pieces = [story] * 225 + ["尾段", "...正文保留省略号及句尾标点"]
        records = [
            fragment("a_think_nya", plan, first=i == 0, end_field=i == 49) for i in range(50)
        ] + [
            fragment("b_game_content", piece, end_field=i == len(pieces) - 1, last=i == len(pieces) - 1)
            for i, piece in enumerate(pieces)
        ] + [{"usageMetadata": {"promptTokenCount": 126754}}] * 2 + [
            {"candidates": [{"finishReason": "STOP"}], "usageMetadata": {
                "promptTokenCount": 126754, "candidatesTokenCount": 7177, "totalTokenCount": 133931}}]
        wire = await self.deliver(records)
        self.assertIn("id: rid-", wire)
        self.assertEqual(wire.count("id: rid-"), 280)
        self.assertEqual(len(content(wire)), 8873)
        self.assertEqual(content(wire), f"<think_nya>\n{plan * 50}\n</think_nya><!--</think>-->\n"
                         f"<game>\n{''.join(pieces)}\n</game>")
        choices = [c for event in chunks(wire) for c in event["choices"]]
        self.assertEqual([c["finish_reason"] for c in choices if c["finish_reason"]], ["stop"])
        self.assertEqual(choices[0]["delta"], {"role": "assistant", "content": ""})
        self.assertTrue(choices[1]["delta"]["content"].startswith("<think_nya>"))
        self.assertEqual(sum("role" in c["delta"] for c in choices), 1)
        self.assertNotIn("tool_calls", wire)
        self.assertEqual(choices[-1]["delta"], {})

    async def test_tavern_placeholder_after_sync_is_not_a_continuation(self):
        records = [fragment("a_think_nya", "规划", first=True, end_field=True),
                   fragment("b_game_content", "...正文", end_field=True, last=True)]
        records[-1]["candidates"][0]["finishReason"] = "STOP"
        wire = await self.deliver(records, placeholder=True)
        self.assertEqual(content(wire), "<think_nya>\n规划\n</think_nya><!--</think>-->\n<game>\n...正文\n</game>")

    async def test_empty_call_header_does_not_consume_role_or_close_with_the_last_text(self):
        header = {"functionCall": {"name": SOLIUMBRA_TOOL, "willContinue": True}}
        records = [{"candidates": [{"content": {"role": "model", "parts": [header]}}]},
                   fragment("a_think_nya", "规划", end_field=True),
                   fragment("b_game_content", "尾段", end_field=True, last=True)]
        records[-1]["candidates"][0]["finishReason"] = "STOP"
        wire = await self.deliver(records)
        choices = [choice for frame in chunks(wire) for choice in frame["choices"]]
        self.assertEqual(choices[0]["delta"], {"role": "assistant", "content": ""})
        self.assertTrue(choices[1]["delta"]["content"].startswith("<think_nya>"))
        self.assertTrue(choices[-2]["delta"]["content"].endswith("尾段\n</game>"))
        self.assertEqual(choices[-1]["delta"], {})
        self.assertEqual([c["finish_reason"] for c in choices if c["finish_reason"]], ["stop"])

    async def test_resume_after_role_last_text_and_stop_replays_exactly_the_unsent_suffix(self):
        records = [fragment("b_game_content", "先到的正文", first=True, end_field=True),
                   fragment("a_think_nya", "规划", end_field=True, last=True)]
        records[-1]["candidates"][0]["finishReason"] = "STOP"
        wire = await self.deliver(records)
        ids = [line[4:] for line in wire.split("\n") if line.startswith("id: ")]
        self.assertEqual(len(ids), 4)
        self.assertTrue(content(wire).startswith("<think_nya>"))
        self.assertTrue(content(wire).endswith("<game>\n先到的正文\n</game>"))
        body = _meow_request().model_dump(exclude_none=True)
        body["model"] = MODEL + "-antitruncation-stream"
        for index, cursor in enumerate(ids[:-1]):
            with self.subTest(cursor=index):
                replay = await asyncio.wait_for(self.client.post(
                    "/v1/chat/completions", json=body,
                    headers={"Last-Event-ID": cursor, "X-Resumable": "true"},
                ), 5)
                self.assertEqual(replay.status_code, 200, replay.text[:300])
                self.assertEqual(chunks(replay.text), chunks(wire)[index + 1:])
                self.assertEqual(replay.text.count("data: [DONE]\n\n"), 1)
                self.assertTrue(replay.text.endswith("data: [DONE]\n\n"))
                self.assertEqual([ln[4:] for ln in replay.text.split("\n") if ln.startswith("id: ")],
                                 ids[index + 1:])

    async def test_js_line_separators_are_escaped_without_changing_text(self):
        story = "第一行\u2028第二行\u2029下一段" + r"\u2028"
        records = [fragment("a_think_nya", "想法", first=True, end_field=True),
                   fragment("b_game_content", story, end_field=True, last=True)]
        records[-1]["candidates"][0]["finishReason"] = "STOP"
        wire = await self.deliver(records, resume=False)
        self.assertIn(story, content(wire))
        self.assertNotRegex(wire, "[\u2028\u2029]")

    async def test_preset_formatter_guards_split_thoughts_without_touching_body(self):
        for think, expected in [
            ("[REDACTED: 历史思考]", ""),
            ("例 _.set ('x') _.delete(y) _.settings", ("<think_nya>\n例 _\u200c.set ('x') _\u200c.delete(y) "
             "_.settings\n</think_nya><!--</think>-->\n")),
        ]:
            with self.subTest(think=think):
                records = [
                    fragment("a_think_nya", ch, first=i == 0, end_field=i == len(think) - 1)
                    for i, ch in enumerate(think)
                ] + [fragment("b_game_content", "... _.set('x')", end_field=True, last=True)]
                records[-1]["candidates"][0]["finishReason"] = "STOP"
                wire = await self.deliver(records, resume=False)
                self.assertEqual(content(wire), expected + "<game>\n... _.set('x')\n</game>")

    async def test_signed_thought_and_real_context_call_keep_topology(self):
        records = [fragment("a_think_nya", "规划", first=True, end_field=True),
                   fragment("b_game_content", "正文", end_field=True, last=True)]
        records[0]["candidates"][0]["content"]["parts"].insert(
            0, {"thought": True, "text": "分析", "thoughtSignature": "QQ=="})
        records.append({"candidates": [{"finishReason": "STOP", "content": {
            "role": "model", "parts": [{"functionCall": {"name": "context", "args": {"query": "sync"}},
                                        "thoughtSignature": "Qg=="}]}}]})
        wire = await self.deliver(records, resume=False)
        final = chunks(wire)[-1]["choices"][0]
        self.assertEqual(final["finish_reason"], "tool_calls")
        self.assertEqual(final["delta"]["tool_calls"][0]["function"]["name"], "context")
        google = final["delta"]["extra_content"]["google"]
        self.assertEqual(google["ordinary_parts"][0]["thought_signature"], "QQ==")
        self.assertEqual(google["part_order"][-1], {"type": "tool_call", "index": 0})

    async def test_length_cap_does_not_lose_a_buffered_story_when_plan_is_open(self):
        for outer_closed in (False, True):
            with self.subTest(outer_closed=outer_closed):
                records = [fragment("b_game_content", "先到的正文", first=True, end_field=True),
                           fragment("a_think_nya", "规划", last=outer_closed),
                           {"candidates": [{"finishReason": "MAX_TOKENS"}]}]
                wire = await self.deliver(records, resume=False)
                self.assertEqual(content(wire), "<think_nya>\n规划\n</think_nya><!--</think>-->\n"
                                 "<game>\n先到的正文\n</game>")
                self.assertEqual([c["finish_reason"] for event in chunks(wire)
                                  for c in event["choices"] if c["finish_reason"]], ["length"])

    async def test_interleaved_context_and_story_use_their_own_fields(self):
        for public_id, story_id, story_first in [(None, None, True), (None, "private", True),
                                                 ("public", None, False)]:
            with self.subTest(public_id=public_id, story_id=story_id, story_first=story_first):
                plan = fragment("a_think_nya", "计划", first=True, end_field=True)
                plan["candidates"][0]["content"]["parts"][0]["functionCall"]["id"] = "private"
                header = {"name": "context", "willContinue": True}
                if public_id:
                    header["id"] = public_id
                context = {"candidates": [{"content": {"role": "model", "parts": [
                    {"functionCall": header, "thoughtSignature": "Qg=="}
                ]}}]}
                story = fragment("b_game_content", "正文", end_field=True, last=True)
                if story_id:
                    story["candidates"][0]["content"]["parts"][0]["functionCall"]["id"] = story_id
                query = fragment("query", "sync", end_field=True, last=True)
                records = [plan, context, *([story, query] if story_first else [query, story]),
                           {"candidates": [{"finishReason": "STOP"}]}]
                wire = await self.deliver(records, resume=False)
                self.assertEqual(content(wire), "<think_nya>\n计划\n</think_nya><!--</think>-->\n"
                                 "<game>\n正文\n</game>")
                choices = [c for event in chunks(wire) for c in event["choices"]]
                self.assertEqual(choices[-1]["finish_reason"], "tool_calls")
                call, = [tc for c in choices for tc in c["delta"].get("tool_calls", [])]
                self.assertEqual(call["function"]["name"], "context")
                self.assertEqual(json.loads(call["function"]["arguments"]), {"query": "sync"})
                self.assertEqual(call["extra_content"]["google"]["thought_signature"], "Qg==")


def meow_decoder(**kwargs):
    keys = ["think_nya", "game_content", "options", "summary"]
    schema = {"properties": {key: {"type": "string"} for key in keys}, "required": keys[:2]}
    return TextDecoder(SOLIUMBRA_TOOL, {"context"}, soliumbra_schema=schema, meow_compat=True,
                       meow_aliases={"a_think_nya": "think_nya", "b_game_content": "game_content"}, **kwargs)


def field(key, text, more=False):
    return types.PartialArg(json_path="$." + key, string_value=text, will_continue=more)


class MeowDecoderEdges(unittest.TestCase):
    def test_stop_requires_started_optional_fields_to_finish(self):
        for tail in ("半个选项", "选项\ud83d"):
            dec = meow_decoder()
            dec.call(SOLIUMBRA_TOOL, None, [field("think_nya", "计划"), field("game_content", "正文"),
                     field("options", tail, True), field("summary", "总结")], False)
            with self.assertRaisesRegex(AntiTruncationError, "未完整结束"):
                dec.finish("STOP")

    def test_length_keeps_raw_markup_and_never_releases_unfinished_surrogates(self):
        dec = meow_decoder()
        first = dec.call(SOLIUMBRA_TOOL, None, [
            field("game_content", "<novel>开头\ud83d", True), field("think_nya", "[REDA", True),
            field("summary", "总结")], True)
        text = first + "".join(p.text for p in dec.finish("CONTINUATION"))
        self.assertEqual(text, "<novel>开头\n<summary>\n总结\n</summary>")
        dec.validate_end()

    def test_length_preserves_safe_text_held_for_lookahead(self):
        dec = meow_decoder()
        head = dec.call(SOLIUMBRA_TOOL, None, [field("think_nya", "规划_.set", True),
                        field("game_content", "<3", True)], False)
        self.assertEqual(head + "".join(p.text for p in dec.finish("MAX_TOKENS")),
                         "<think_nya>\n规划_.set\n</think_nya><!--</think>-->\n<3")

    def test_trailing_half_emoji_in_closed_field_is_allowed_only_at_length_limit(self):
        for reason in ("STOP", "MAX_TOKENS"):
            dec = meow_decoder()
            out = dec.restore_sdk(response(function(SOLIUMBRA_TOOL, partial_args=[
                field("think_nya", "规划"), field("game_content", "完整前缀\ud83d")
            ], will_continue=False), finish=None))
            if reason == "STOP":
                with self.assertRaisesRegex(AntiTruncationError, "Unicode"):
                    dec.finish(reason)
            else:
                parts = [*out.candidates[0].content.parts, *dec.finish(reason)]
                self.assertEqual("".join(p.text for p in parts),
                                 "<think_nya>\n规划\n</think_nya><!--</think>-->\n<game>\n完整前缀\n</game>")
                dec.validate_end()

    def test_length_retains_separate_reasoning_and_honors_tag_clip_once(self):
        dec = meow_decoder(plain_reply=True, think_to_reasoning=True, tag_stop=TagStop("end", 1))
        out = dec.restore_sdk(response(function(SOLIUMBRA_TOOL, partial_args=[
            field("game_content", "正文<end>完</end>忽略"), field("think_nya", "计划", True)],
            will_continue=True), finish="MAX_TOKENS"))
        candidate, = out.candidates
        self.assertEqual([(bool(p.thought), p.text) for p in candidate.content.parts],
                         [(True, "计划"), (False, "正文<end>完</end>")])
        self.assertEqual(candidate.finish_reason, types.FinishReason.MAX_TOKENS)

    def test_safety_finish_does_not_unblock_hidden_fields(self):
        dec = meow_decoder()
        dec.call(SOLIUMBRA_TOOL, None, [field("game_content", "未交付"),
                 field("think_nya", "计划", True)], True)
        self.assertEqual(dec.finish("SAFETY"), [])

    def test_private_call_cannot_reuse_live_context_id(self):
        dec = meow_decoder()
        dec.restore_sdk(response(function("context", id="same", will_continue=True), finish=None),
                        allow_public_partial=True)
        with self.assertRaisesRegex(AntiTruncationError, "冲突"):
            dec.restore_sdk(response(function(SOLIUMBRA_TOOL, id="same", will_continue=True), finish=None),
                            allow_public_partial=True)

    def test_public_id_can_arrive_late_and_its_anonymous_close_does_not_stay_active(self):
        dec = meow_decoder()
        out = dec.restore_sdk(response(
            function(SOLIUMBRA_TOOL, id="story", will_continue=True,
                     partial_args=[field("think_nya", "计划"), field("game_content", "正文")]),
            function("context", will_continue=True),
            function(None, id="public", partial_args=[field("query", "sync")], will_continue=True),
            function(None, partial_args=[field("query2", "ok")], will_continue=False),
            function(None, will_continue=False),
        ), allow_public_partial=True)
        self.assertEqual([p.function_call.id for p in out.candidates[0].content.parts if p.function_call],
                         [None, "public", None])
        dec.validate_end()

    def test_empty_nameless_closure_with_two_possible_owners_is_ambiguous(self):
        dec = meow_decoder()
        dec.restore_sdk(response(function(SOLIUMBRA_TOOL, will_continue=True),
                                 function("context", will_continue=True), finish=None), allow_public_partial=True)
        with self.assertRaises(AntiTruncationError):
            dec.restore_sdk(response(function(None, will_continue=False), finish=None), allow_public_partial=True)


class MeowAlternateStreams(unittest.IsolatedAsyncioTestCase):
    async def test_buffered_and_cookie_frames_escape_js_line_separators(self):
        text = "行一\u2028行二\u2029末行" + r"\u2028"
        payload = {"choices": [{"message": {"content": text}, "finish_reason": "stop"}]}
        buffered = "".join([s async for s in buffered_sse(payload).body_iterator])
        cookie = make_openai_chunk("reply", MODEL, content=text)
        for wire in (buffered, cookie):
            self.assertEqual(content(wire), text)
            self.assertNotRegex(wire, "[\u2028\u2029]")

    async def test_unmatched_tag_stop_keeps_usage_after_cookie_finish(self):
        usage = {"promptTokenCount": 7, "candidatesTokenCount": 6, "totalTokenCount": 13}
        data = {"candidates": [{"content": {"parts": [{"functionCall": {
            "name": SOLIUMBRA_TOOL, "args": {"think_nya": "计划", "game_content": "正文"}
        }}]}, "finishReason": "STOP"}], "usageMetadata": usage}

        async def events():
            for event in extract_events({"results": [{"data": data}]}):
                yield event

        for wait in ("immediate", "250ms", "natural"):
            dec = meow_decoder(tag_stop=TagStop("end", 1, usage_wait=wait))
            result = [item async for item in dec.cookie_stream(events())]
            self.assertEqual(result[-2:], [("finish", "STOP"), ("usage", usage)])
