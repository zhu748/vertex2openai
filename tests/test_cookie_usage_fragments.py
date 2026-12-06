"""Local prompt and stream fragment boundaries must not change Cookie usage."""
import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest import mock

import httpx
from fastapi.responses import StreamingResponse
from models import OpenAIRequest
from request_tracking import request_registry
from response_validation import IncompleteResponseError
from resumable import ResumableStore
from routes import chat_api
from response_harness import MODEL, DualChannelHarness, request
from sse_payloads import chunks
from test_schema_contract_fidelity import SchemaRouteHarness
from upstreams import cookie_delivery as delivery
from upstreams import cookie_proxy
from upstreams.cookie_response import extract_events
from usage import estimate_token_count, estimate_usage


class CookieUsageFragmentsTests(DualChannelHarness):
    @staticmethod
    def provider_wire(parts, usage_meta):
        data = {"candidates": [{"content": {"parts": parts}, "finishReason": "STOP"}]}
        if usage_meta is not None:
            data["usageMetadata"] = usage_meta
        return {"results": [{"data": data}]}

    @staticmethod
    def usage_request(messages, **opts):
        return request(**opts) if messages is None else OpenAIRequest(model=MODEL, messages=messages, **opts)

    async def whole(self, parts, *, messages=None, usage_meta=None):
        wire = self.provider_wire(parts, usage_meta)

        @asynccontextmanager
        async def opened(*args, **kwargs):
            yield SimpleNamespace(post=mock.AsyncMock(return_value=httpx.Response(200, json=wire)))

        with mock.patch.object(delivery, "open_upstream_client", opened), \
             mock.patch.object(delivery.credential_manager, "record_cookie_success"):
            reply = await cookie_proxy.CookieProxyUpstream().chat_completions(
                self.usage_request(messages), self.http_request, credential_record={
                    "id": "offline", "cookie": "SAPISID=offline", "project_id": "offline"})
        self.assertEqual(reply.status_code, 200)
        return json.loads(reply.body)

    async def streamed(self, parts, *, messages=None, usage_meta=None):
        wire = self.provider_wire(parts, usage_meta)

        async def events(*args, **kwargs):
            for event in extract_events(wire):
                yield event

        req = self.usage_request(messages, stream=True, stream_options={"include_usage": True})
        _, body = await self.cookie(req, events)
        self.assertTrue(body.endswith("data: [DONE]\n\n"))
        return next(frame["usage"] for frame in chunks(body) if "usage" in frame)

    async def test_one_or_one_hundred_pieces_agree_with_whole_output(self):
        self.settings.update(usage_estimation=True, fake_streaming=False)
        single = [{"text": "a" * 100}]
        expected = (await self.whole(single))["usage"]
        self.assertEqual(expected["completion_tokens"], 25)
        self.assertEqual(await self.streamed(single), expected)
        self.assertEqual(await self.streamed([{"text": "a"}] * 100), expected)

    async def test_interleaved_fields_and_echoed_prefill_agree_with_whole_output(self):
        self.settings.update(usage_estimation=True, fake_streaming=False,
                             inject_prefill="start", prefill_suppress_thinking=False)
        parts = [{"text": "st"}, {"text": "汉", "thought": True}, {"text": "art"},
                 {"text": "ab한"}, {"text": "🌱a", "thought": True}, {"text": "c日"}]
        parts += [{"text": "b", "thought": True}] * 14
        whole = await self.whole(parts)
        message = whole["choices"][0]["message"]
        self.assertEqual(message["content"], "startab한c日")
        self.assertEqual(message["reasoning_content"], "汉🌱a" + "b" * 14)
        self.assertEqual(whole["usage"]["completion_tokens"],
                         estimate_token_count(message["content"] + "\n" + message["reasoning_content"]))
        self.assertEqual(await self.streamed(parts), whole["usage"])

    async def test_thought_only_uses_the_same_logical_diagnostic_as_whole_output(self):
        self.settings.update(usage_estimation=True, fake_streaming=False)
        parts = [{"text": "still ", "thought": True}, {"text": "thinking", "thought": True}]
        self.assertEqual(await self.streamed(parts), (await self.whole(parts))["usage"])

    async def test_mixed_history_with_parallel_tools_matches_joined_prompt(self):
        self.settings.update(usage_estimation=True, fake_streaming=False)
        note_args = '{"key":"会议纪要"}'
        date_args = '{"name":"review"}'
        note_result = '{"text":"审核记录"}'
        date_result = '{"date":"2026-11-29"}'
        messages = [
            {"role": "system", "content": "Use the local tools."},
            {"role": "user", "content": [{"type": "text", "text": "查一下🌱"},
                                         {"type": "text", "text": ""},
                                         {"type": "text", "text": "and verify the date."}]},
            {"role": "assistant", "content": "Checking.", "reasoning_content": "Do not count old reasoning.",
             "tool_calls": [
                 {"id": "call_note", "type": "function", "function": {"name": "read_note", "arguments": note_args}},
                 {"id": "call_date", "type": "function", "function": {"name": "read_date", "arguments": date_args}},
             ]},
            {"role": "tool", "tool_call_id": "call_note", "content": note_result},
            {"role": "tool", "tool_call_id": "call_date", "content": date_result},
            {"role": "user", "content": "Please summarize."},
        ]
        old_prompt = "\n".join(("Use the local tools.", "查一下🌱", "", "and verify the date.", "Checking.",
                                note_args, date_args, note_result, date_result, "Please summarize."))
        parts = [{"text": "All set."}, {"text": "想🌱", "thought": True}]
        expected = estimate_usage(old_prompt, "All set.\n想🌱")
        self.assertEqual((await self.whole(parts, messages=messages))["usage"], expected)
        self.assertEqual(await self.streamed(parts, messages=messages), expected)

    async def test_ascii_prompt_keeps_empty_text_boundaries_for_rounding(self):
        self.settings.update(usage_estimation=True, fake_streaming=False)
        messages = [
            {"role": "system", "content": ""},
            {"role": "user", "content": [{"type": "text", "text": piece} for piece in ("ab", "", "cd")]},
            {"role": "assistant", "content": ""},
            {"role": "user", "content": "e"},
        ]
        old_prompt = "\n".join(("", "ab", "", "cd", "", "e"))
        expected = {"prompt_tokens": 3, "completion_tokens": 1, "total_tokens": 4, "estimated": True}
        self.assertEqual(estimate_usage(old_prompt, "ok"), expected)
        parts = [{"text": "ok"}]
        self.assertEqual((await self.whole(parts, messages=messages))["usage"], expected)
        self.assertEqual(await self.streamed(parts, messages=messages), expected)

    def test_zero_estimate_keeps_unmetered_usage_shape(self):
        self.settings["usage_estimation"] = True
        req = self.usage_request([{"role": "user", "content": ""}])
        self.assertEqual(delivery._final_usage(None, req, ""),
                         {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0})

    async def test_provider_counts_win_over_estimation_in_both_deliveries(self):
        self.settings.update(usage_estimation=True, fake_streaming=False)
        parts = [{"text": "hello"}]
        for metadata, expected in (
            ({"promptTokenCount": 10, "candidatesTokenCount": 4, "cachedContentTokenCount": 5},
             {"prompt_tokens": 10, "completion_tokens": 4, "total_tokens": 14,
              "prompt_tokens_details": {"cached_tokens": 5}}),
            ({"totalTokenCount": 0}, {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}),
        ):
            with self.subTest(metadata=metadata), mock.patch.object(
                delivery, "messages_prompt_fragments", side_effect=AssertionError("no prompt scan for provider counts")
            ):
                self.assertEqual((await self.whole(parts, usage_meta=metadata))["usage"], expected)
                self.assertEqual(await self.streamed(parts, usage_meta=metadata), expected)

    async def test_no_estimate_never_walks_prompt_or_completion_parts(self):
        class NoScan(list):
            def __iter__(self):
                raise AssertionError("unneeded prompt or completion scan")

        for want, enabled, metadata, expected in (
            (False, True, None, None),
            (False, True, {"totalTokenCount": 11}, None),
            (True, False, None, {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}),
            (True, True, {}, {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}),
            (True, True, {"totalTokenCount": 11, "thoughtsTokenCount": 3},
             {"prompt_tokens": 0, "completion_tokens": 3, "total_tokens": 11,
              "completion_tokens_details": {"reasoning_tokens": 3}}),
        ):
            self.settings["usage_estimation"] = enabled
            req = request()
            req.messages = NoScan(req.messages)
            gen = SimpleNamespace(prefill_text="", request_obj=req, want_usage=want,
                                  response_id="fixture", model_display="local", response_created=0,
                                  account_id="fixture", record=None, base_model_name="local", start_time=0)
            st = delivery._StreamAttemptState(gen)
            st.has_yielded = st.got_text = True
            st.ordinary_metadata = NoScan([{"kind": "text", "text": "x"}])
            st.finish_raw, st.usage_meta = "STOP", metadata
            with self.subTest(want=want, enabled=enabled, metadata=metadata), \
                 mock.patch.object(delivery.credential_manager, "record_cookie_success"):
                body = "".join([frame async for frame in delivery._finalize_cookie_stream(gen, st)])
                usage = [frame["usage"] for frame in chunks(body) if "usage" in frame]
                self.assertEqual(usage, [] if expected is None else [expected])


class CookieUsageTraceTests(SchemaRouteHarness):
    PROVIDER = {"promptTokenCount": 11, "cachedContentTokenCount": 7, "candidatesTokenCount": 3,
                "thoughtsTokenCount": 2, "totalTokenCount": 16}
    MEASURED = {"prompt_tokens": 11, "completion_tokens": 5, "total_tokens": 16,
                "prompt_tokens_details": {"cached_tokens": 7},
                "completion_tokens_details": {"reasoning_tokens": 2}}
    ZERO = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
    PROMPT = "An ordinary local prompt."

    async def whole_reply(self, headers=None):
        self.channel = "web_proxy"
        body = {"model": MODEL, "stream": False, "messages": [{"role": "user", "content": self.PROMPT}]}
        async with asyncio.timeout(4):
            reply = await self.client.post("/v1/chat/completions", json=body, headers=headers)
        self.assertEqual(reply.status_code, 200, reply.text)
        return reply, request_registry.get(reply.headers["x-trace-id"]).snapshot()

    async def test_whole_chat_records_only_provider_counts_without_inspection(self):
        self.settings.update(request_diagnostics=False, usage_estimation=True)
        self.reply = {"text": "The report is ready."}
        for metadata, measured, public in (
            (self.PROVIDER, self.MEASURED, self.MEASURED),
            ({"totalTokenCount": 0}, self.ZERO, self.ZERO),
            ({"trafficType": "ON_DEMAND"}, {}, self.ZERO),
            (None, {}, estimate_usage(self.PROMPT, self.reply["text"])),
        ):
            with self.subTest(metadata=metadata):
                self.usage_metadata = metadata
                self.sent.clear()
                with mock.patch.object(delivery, "record_usage", wraps=delivery.record_usage) as record:
                    reply, trace = await self.whole_reply()
                self.assertEqual(len(self.sent), 1)
                self.assertEqual((trace["usage"], trace["attempts"], trace["retries"], trace["outcome"]),
                                 (measured, 1, 0, "succeeded"))
                self.assertEqual(record.call_args_list, [mock.call(measured)] if measured else [])
                result = reply.json()
                choice, = result["choices"]
                self.assertEqual((result["usage"], choice["message"]["content"], choice["finish_reason"]),
                                 (public, self.reply["text"], "stop"))

    async def test_whole_chat_without_provider_output_does_not_record_measured_usage(self):
        self.settings["request_diagnostics"] = False
        self.reply = []
        self.finish_reason = None
        self.prompt_feedback = {"blockReason": "SAFETY"}
        self.usage_metadata = {"promptTokenCount": 11, "totalTokenCount": 11}
        with mock.patch.object(delivery, "record_usage", wraps=delivery.record_usage) as record:
            reply, trace = await self.whole_reply()
        result = reply.json()
        self.assertEqual(result["choices"][0]["finish_reason"], "content_filter")
        self.assertEqual(result["usage"], {"prompt_tokens": 11, "completion_tokens": 0, "total_tokens": 11})
        self.assertEqual(trace["usage"], {})
        record.assert_not_called()

    async def test_retained_whole_chat_records_winning_measurement_once_not_on_replay(self):
        self.settings.update(request_diagnostics=False, usage_estimation=False, resumable_enabled=True,
                             retry_max=1, retry_backoff_seconds=0, retry_jitter_seconds=0)
        requests = []
        losing = {"results": [{"data": {"usageMetadata": {"promptTokenCount": 96, "totalTokenCount": 96}}}]}
        busy = {"errors": [{"code": 429, "message": "offline rate limit"}]}
        accepted = CookieUsageFragmentsTests.provider_wire([{"text": "The report is ready."}], self.PROVIDER)
        store = ResumableStore()
        self.addAsyncCleanup(store.aclose)

        def wire(req):
            requests.append(req)
            records = (losing, busy) if len(requests) == 1 else (accepted,)
            return httpx.Response(200, content="\n".join(map(json.dumps, records)).encode(),
                                  headers={"content-type": "application/json"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(wire)) as studio:
            @asynccontextmanager
            async def open_studio(*_args, **_kwargs):
                yield studio

            with (mock.patch.object(delivery, "open_upstream_client", open_studio),
                  mock.patch.object(chat_api, "resumable_store", store),
                  mock.patch.object(delivery, "record_usage", wraps=delivery.record_usage) as record):
                reply, trace = await self.whole_reply({"X-Resumable": "true"})
                replay, reader = await self.whole_reply({
                    "X-Resumable": "true", "X-Resume-Id": reply.headers["x-resume-id"],
                })
        self.assertEqual((len(requests), trace["attempts"], trace["retries"], trace["outcome"]),
                         (2, 2, 1, "succeeded"))
        self.assertEqual(trace["usage"], self.MEASURED)
        self.assertEqual(reply.json()["usage"], self.MEASURED)
        self.assertEqual((replay.content, reader["parent_id"], reader["attempts"], reader["usage"]),
                         (reply.content, trace["id"], 0, {}))
        record.assert_called_once_with(self.MEASURED)

    async def streamed(self, *, fake, include=None):
        self.channel = "web_proxy"
        self.settings["fake_streaming"] = fake
        body = {"model": MODEL, "stream": True,
                "messages": [{"role": "user", "content": "An ordinary local prompt."}]}
        if include is not None:
            body["stream_options"] = {"include_usage": include}
        reply = await self.client.post("/v1/chat/completions", json=body)
        self.assertEqual(reply.status_code, 200, reply.text)
        self.assertEqual(reply.text.count("data: [DONE]"), 1)
        self.assertTrue(reply.text.endswith("data: [DONE]\n\n"))
        trace = request_registry.get(reply.headers["x-trace-id"]).snapshot()
        return chunks(reply.text), trace

    async def test_actual_provider_usage_is_traced_independently_of_sse_opt_in_and_inspection(self):
        self.settings["usage_estimation"] = True
        self.usage_metadata = self.PROVIDER
        for fake in (False, True):
            for diagnostics in (False, True):
                self.settings["request_diagnostics"] = diagnostics
                for include in (None, False, True):
                    with self.subTest(fake=fake, diagnostics=diagnostics, include=include):
                        self.sent.clear()
                        with mock.patch.object(delivery, "messages_prompt_fragments", side_effect=AssertionError(
                                "actual provider counters must not scan the prompt")):
                            frames, trace = await self.streamed(fake=fake, include=include)
                        self.assertEqual(len(self.sent), 1)
                        self.assertEqual((trace["usage"], trace["outcome"]), (self.MEASURED, "succeeded"))
                        usage = [frame for frame in frames if "usage" in frame]
                        if include:
                            frame, = usage
                            self.assertEqual(frame["choices"], [])
                            self.assertEqual(frame["usage"], self.MEASURED)
                        else:
                            self.assertEqual(usage, [])

    async def test_absent_unknown_and_explicit_zero_provider_counters_stay_distinct(self):
        self.settings.update(usage_estimation=True, request_diagnostics=True)
        for fake in (False, True):
            for metadata, expected in ((None, {}), ({"trafficType": "ON_DEMAND"}, {}), ({"totalTokenCount": 0}, self.ZERO)):
                with self.subTest(fake=fake, metadata=metadata):
                    self.usage_metadata = metadata
                    frames, trace = await self.streamed(fake=fake)
                    self.assertFalse(any("usage" in frame for frame in frames))
                    self.assertEqual(trace["usage"], expected)
            self.usage_metadata = None
            frames, trace = await self.streamed(fake=fake, include=True)
            self.assertIs(next(frame["usage"] for frame in frames if "usage" in frame)["estimated"], True)
            self.assertIs(trace["usage"]["estimated"], True)

    async def test_a_losing_metadata_snapshot_is_never_recorded_after_retry(self):
        self.settings.update(usage_estimation=True, retry_max=1)
        losing = {"results": [{"data": {"usageMetadata": {"promptTokenCount": 96, "totalTokenCount": 96}}}]}
        busy = {"errors": [{"code": 429, "message": "offline rate limit"}]}
        for fake in (False, True):
            for winner in (None, self.PROVIDER):
                with self.subTest(fake=fake, winner=winner):
                    requests = []

                    def wire(req):
                        requests.append(req)
                        records = (losing, busy) if len(requests) == 1 else (
                            CookieUsageFragmentsTests.provider_wire([{"text": "after retry"}], winner),)
                        return httpx.Response(200, content="\n".join(map(json.dumps, records)).encode(),
                                              headers={"content-type": "application/json"})

                    async with httpx.AsyncClient(transport=httpx.MockTransport(wire)) as studio:
                        @asynccontextmanager
                        async def open_studio(*_args, **_kwargs):
                            yield studio

                        with (mock.patch.object(delivery, "open_upstream_client", open_studio),
                              mock.patch.object(delivery, "record_usage", wraps=delivery.record_usage) as record):
                            frames, trace = await self.streamed(fake=fake)
                    self.assertEqual((len(requests), trace["attempts"], trace["retries"], trace["outcome"]),
                                     (2, 2, 1, "succeeded"))
                    self.assertFalse(any("usage" in frame for frame in frames))
                    self.assertEqual(trace["usage"], self.MEASURED if winner else {})
                    self.assertEqual(record.call_count, int(winner is not None))

    async def test_buffered_source_only_records_usage_on_its_normal_render_terminal(self):
        self.usage_metadata = self.PROVIDER

        def lost_render(*_args, **_kwargs):
            async def frames():
                yield ": preparing buffered response\n\n"
                raise IncompleteResponseError("offline renderer stopped before terminal")
            return StreamingResponse(frames())

        with (mock.patch.object(delivery, "buffered_sse", lost_render),
              mock.patch.object(delivery, "record_usage", wraps=delivery.record_usage) as record):
            frames, trace = await self.streamed(fake=True)
        self.assertEqual(len(self.sent), 1)
        self.assertTrue(any(frame.get("error", {}).get("code") == 502 for frame in frames))
        self.assertEqual((trace["outcome"], trace["usage"]), ("error", {}))
        record.assert_not_called()
