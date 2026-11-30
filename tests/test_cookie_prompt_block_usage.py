"""A translated true stream must not estimate prose for a metered prompt block."""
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

    async def request(self, protocol, *attempts, mode="true", include_usage=True, retries=0):
        stream = mode != "json"
        self.settings.update(fake_streaming=mode == "fake", retry_max=retries)
        path = "/v1/messages" if protocol == "claude" else "/v1/chat/completions"
        payload = {"model": MODEL, "stream": stream,
                   "messages": [{"role": "user", "content": "Describe the garden."}]}
        if protocol == "claude":
            payload["max_tokens"] = 48
        elif stream:
            payload["stream_options"] = {"include_usage": include_usage}
        sources = []

        def wire(req):
            self.assertEqual(req.method, "POST")
            self.assertIn("variables", json.loads(req.content))
            records = attempts[len(sources)]
            source = PhysicalBody(b"\n".join(json.dumps(record).encode() for record in records))
            sources.append(source)
            return httpx.Response(200, stream=source, headers={"content-type": "application/json"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(wire)) as client:
            @asynccontextmanager
            async def open_upstream(*args, **kwargs):
                yield client
            with patch.object(cookie_delivery, "open_upstream_client", open_upstream):
                reply = await self.client.post(path, json=payload)
        self.assertEqual(reply.status_code, 200, reply.text[:400])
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
