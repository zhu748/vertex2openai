"""Translated Cookie prompt refusals retain the provider outcome and counters."""
import json
from contextlib import asynccontextmanager
from unittest.mock import patch

import httpx

from request_tracking import request_registry
from test_schema_contract_fidelity import MODEL, SchemaRouteHarness
from test_translated_sdk_continuation import PhysicalBody
from upstreams import cookie_delivery


META = {"promptTokenCount": 11, "cachedContentTokenCount": 7,
        "candidatesTokenCount": 0, "thoughtsTokenCount": 0, "totalTokenCount": 11}
TEXT = "The prompt was not accepted."


def envelope(data):
    return {"results": [{"data": data}]}


def block(usage=None, *, reason="SAFETY", **fields):
    data = {"promptFeedback": {"blockReason": reason, "blockReasonMessage": TEXT}, **fields}
    if usage is not None:
        data["usageMetadata"] = usage
    return envelope(data)


def metered(protocol, prompt=11, cached=7):
    if protocol == "claude":
        return {"input_tokens": prompt - cached, "output_tokens": 0,
                "cache_creation_input_tokens": 0, "cache_read_input_tokens": cached}
    usage = {"prompt_tokens": prompt, "completion_tokens": 0, "total_tokens": prompt}
    if cached:
        usage["prompt_tokens_details"] = {"cached_tokens": cached}
    return usage


class CookiePromptBlockUsageRoutes(SchemaRouteHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.channel = "web_proxy"
        self.settings.update(request_diagnostics=False, retry_backoff_seconds=0, retry_jitter_seconds=0)

    async def request(self, protocol, *attempts, mode="true", include_usage=True, retries=0, wrapped=False,
                      expected_status=200, provider_status=200, retry_after=None):
        stream = mode != "json"
        self.settings.update(fake_streaming=mode == "fake", retry_max=retries)
        path = "/v1/messages" if protocol == "claude" else "/v1/chat/completions"
        model = f"{MODEL}-antitruncation-{'stream' if stream else 'nonstream'}" if wrapped else MODEL
        payload = {"model": model, "stream": stream,
                   "messages": [{"role": "user", "content": "Describe the garden."}]}
        if protocol == "claude":
            payload["max_tokens"] = 48
        elif stream:
            payload["stream_options"] = {"include_usage": include_usage}
        sources = []

        def wire(req):
            self.assertEqual(req.method, "POST")
            variables = json.loads(req.content)["variables"]
            private_tools = [fn["name"] for tool in variables.get("tools", [])
                             for fn in tool.get("functionDeclarations", []) if fn["name"].startswith("v2o_emit_")]
            self.assertEqual(len(private_tools), int(wrapped))
            records = attempts[len(sources)]
            source = PhysicalBody(b"\n".join(json.dumps(record).encode() for record in records))
            sources.append(source)
            headers = {"content-type": "application/json"}
            if retry_after is not None:
                headers["Retry-After"] = retry_after
            return httpx.Response(provider_status, stream=source, headers=headers)

        async with httpx.AsyncClient(transport=httpx.MockTransport(wire)) as client:
            @asynccontextmanager
            async def open_upstream(*args, **kwargs):
                yield client
            with patch.object(cookie_delivery, "open_upstream_client", open_upstream):
                reply = await self.client.post(path, json=payload)
        self.assertEqual(reply.status_code, expected_status, reply.text[:400])
        self.assertEqual([s.closes for s in sources], [1] * len(attempts))
        trace = request_registry.get(reply.headers["x-trace-id"]).snapshot()
        self.assertEqual((trace["attempts"], trace["retries"]), (len(attempts), len(attempts) - 1))
        return reply, trace

    def refusal(self, reply, protocol, *, stream=True):
        if not stream:
            payload = reply.json()
            if protocol == "claude":
                reason = payload["stop_reason"]
                text = payload["content"][0]["text"]
            else:
                choice, = payload["choices"]
                reason = choice["finish_reason"]
                text = choice["message"]["content"]
            usage = payload["usage"]
        else:
            data = [line[6:] for line in reply.text.splitlines() if line.startswith("data: ")]
            if protocol == "claude":
                events = list(map(json.loads, data))
                self.assertEqual(events[-1]["type"], "message_stop")
                reason = events[-2]["delta"]["stop_reason"]
                usage = events[-2]["usage"]
                text = "".join(e["delta"]["text"] for e in events if e.get("delta", {}).get("type") == "text_delta")
            else:
                self.assertEqual(data[-1], "[DONE]")
                events = list(map(json.loads, data[:-1]))
                choices = [c for e in events for c in e["choices"]]
                reason, = [c["finish_reason"] for c in choices if c["finish_reason"]]
                text = "".join(c["delta"].get("content", "") for c in choices)
                counters = [e["usage"] for e in events if "usage" in e]
                self.assertLessEqual(len(counters), 1)
                usage = counters[0] if counters else None
        self.assertEqual(reason, "refusal" if protocol == "claude" else "content_filter")
        self.assertIn(TEXT, text)
        return usage, text

    async def test_true_stream_measured_usage_is_independent_of_estimation_and_candidate_defaults(self):
        for protocol in ("chat", "claude"):
            for estimate in (False, True):
                self.settings["usage_estimation"] = estimate
                for fields in ({}, {"candidates": None}, {"candidates": []}):
                    with self.subTest(protocol=protocol, estimate=estimate, fields=fields):
                        reply, trace = await self.request(protocol, [block(META, **fields)])
                        reference, prior = await self.request(
                            protocol, [envelope({"usageMetadata": META}), block(**fields)])
                        usage, notice = self.refusal(reply, protocol)
                        self.assertEqual((usage, notice), self.refusal(reference, protocol))
                        self.assertEqual(usage, metered(protocol))
                        self.assertEqual((trace["outcome"], trace["usage"]), ("succeeded", {}))
                        self.assertEqual(prior["usage"], metered(protocol) if protocol == "chat" else {})

    async def test_unchanged_modes_opt_out_and_known_zero_or_missing(self):
        self.settings["usage_estimation"] = True
        for protocol in ("chat", "claude"):
            for mode in ("json", "fake"):
                with self.subTest(protocol=protocol, mode=mode):
                    reply, _ = await self.request(protocol, [block(META)], mode=mode)
                    self.assertEqual(self.refusal(reply, protocol, stream=mode != "json")[0], metered(protocol))
            absent, _ = await self.request(protocol, [block()])
            estimated, notice = self.refusal(absent, protocol)
            for usage, reason in (({"trafficType": "ON_DEMAND"}, "SAFETY"),
                                  ({"promptTokenCount": 1 << 31}, "SAFETY"), (META, "FUTURE_REASON")):
                with self.subTest(protocol=protocol, usage=usage, reason=reason):
                    reply, _ = await self.request(protocol, [block(usage, reason=reason)])
                    actual, text = self.refusal(reply, protocol)
                    if reason == "SAFETY":
                        self.assertEqual((actual, text), (estimated, notice))
                    else:
                        self.assertNotEqual(actual, metered(protocol))
            reply, _ = await self.request(protocol, [block({"totalTokenCount": 0})])
            self.assertEqual(self.refusal(reply, protocol)[0], metered(protocol, 0, 0))
        opt_out, trace = await self.request("chat", [block(META)], include_usage=False)
        self.assertIsNone(self.refusal(opt_out, "chat")[0])
        self.assertEqual(trace["usage"], {})

    async def test_prior_counts_win_and_only_the_winning_attempt_can_contribute(self):
        prior = {"promptTokenCount": 19, "cachedContentTokenCount": 6, "totalTokenCount": 19}
        prior_record = envelope({"usageMetadata": prior})
        busy = {"errors": [{"code": 429, "message": "Offline provider is busy."}]}
        for protocol in ("chat", "claude"):
            with self.subTest(protocol=protocol):
                reply, _ = await self.request(protocol, [prior_record, block({"promptTokenCount": 11})])
                self.assertEqual(self.refusal(reply, protocol)[0], metered(protocol, 19, 6))
                reply, _ = await self.request(protocol, [prior_record, busy], [block(META)], retries=1)
                self.assertEqual(self.refusal(reply, protocol)[0], metered(protocol))
                failure, trace = await self.request(protocol, [prior_record, busy])
                self.assertIn("Offline provider is busy.", failure.text)
                if protocol == "claude":
                    self.assertIn('"rate_limit_error"', failure.text)
                    self.assertNotIn('"message_stop"', failure.text)
                else:
                    self.assertIn('"code": 429', failure.text)
                    self.assertNotIn('"usage"', failure.text)
                self.assertEqual(trace["usage"], {})

    async def test_wrapped_prompt_refusal_matches_plain_in_all_delivery_modes(self):
        self.settings.update(anti_truncation_mode="both", usage_estimation=False)
        neutral = envelope({"promptFeedback": {"blockReason": "BLOCKED_REASON_UNSPECIFIED"}})
        for protocol in ("chat", "claude"):
            cases = ([block(META)], metered(protocol)), (
                [neutral, block(candidates=None)], metered(protocol, 0, 0)), (
                [block({"totalTokenCount": 0}, candidates=[])], metered(protocol, 0, 0))
            for mode in ("true", "json", "fake"):
                for records, expected_usage in cases:
                    with self.subTest(protocol=protocol, mode=mode, records=records):
                        received, trace = await self.request(protocol, records, mode=mode, wrapped=True)
                        plain, reference = await self.request(protocol, records, mode=mode)
                        refusal = self.refusal(received, protocol, stream=mode != "json")
                        self.assertEqual(refusal, self.refusal(plain, protocol, stream=mode != "json"))
                        self.assertEqual(refusal[0], expected_usage)
                        self.assertEqual((trace["outcome"], trace["usage"]),
                                         (reference["outcome"], reference["usage"]))
            # Same-record counts must not displace a prior cumulative snapshot.
            prior = {"promptTokenCount": 19, "cachedContentTokenCount": 6, "totalTokenCount": 19}
            records = [envelope({"usageMetadata": prior}), block(META)]
            received, _ = await self.request(protocol, records, wrapped=True)
            self.assertEqual(self.refusal(received, protocol)[0], metered(protocol, 19, 6))

    async def test_wrapped_prompt_refusal_needs_unambiguous_raw_evidence(self):
        self.settings.update(anti_truncation_mode="both", usage_estimation=False)
        empty_candidate = envelope({"candidates": [{}]})
        candidate_finish = envelope({"candidates": [{"finishReason": "SAFETY"}]})
        usage_only = envelope({"usageMetadata": META})
        independent_results = {"results": block(META)["results"] + usage_only["results"]}
        nested_error = envelope({"error": {"code": 503, "message": "Offline provider is busy."}})
        result_error = {"results": [{"error": {"code": 503, "message": "Offline provider is busy."}}]}
        for protocol in ("chat", "claude"):
            for mode in ("true", "json", "fake"):
                cases = ([empty_candidate, block(META)], [independent_results], [candidate_finish],
                         [usage_only], [block(META, reason="safety")], [nested_error, block(META)],
                         [result_error, block(META)])
                if mode != "true":
                    cases += ([block(META), empty_candidate], [block(META), block()],
                              [block(META), nested_error], [block(META), result_error])
                for records in cases:
                    with self.subTest(protocol=protocol, mode=mode, records=records):
                        reply, _ = await self.request(protocol, records, mode=mode, wrapped=True,
                                                      expected_status=502 if mode == "json" else 200)
                        self.assertNotIn(TEXT, reply.text)
                        if mode == "json":
                            self.assertIn("抗截断", reply.json()["error"]["message"])
                        else:
                            events = [json.loads(line[6:]) for line in reply.text.splitlines()
                                      if line.startswith("data: {")]
                            if protocol == "claude":
                                self.assertEqual(events[-1]["type"], "error")
                                self.assertFalse(any(e["type"] == "message_stop" for e in events))
                            else:
                                self.assertEqual([e["error"]["code"] for e in events if "error" in e], [502])
                                self.assertEqual(reply.text.count("data: [DONE]"), 1)
                            self.assertFalse(any(event.get("usage") for event in events))

    async def test_wrapped_whole_keeps_http_and_later_provider_errors_and_retry_after(self):
        self.settings["anti_truncation_mode"] = "both"
        busy_message = "Offline provider is busy."
        busy = {"errors": [{"code": 429, "message": busy_message}]}
        for protocol in ("chat", "claude"):
            for provider_status, records in ((200, [block(META), busy]), (429, [busy])):
                with self.subTest(protocol=protocol, provider_status=provider_status):
                    reply, _ = await self.request(protocol, records, mode="json", wrapped=True, expected_status=429,
                                                  provider_status=provider_status, retry_after="19")
                    self.assertEqual(reply.headers["retry-after"], "19")
                    self.assertIn(busy_message, reply.text)
                    self.assertNotIn(TEXT, reply.text)
