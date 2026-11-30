"""Opt-in native thinking override does not change the rest of the request."""
import json
from decimal import Decimal
from unittest.mock import patch

import httpx
import pytest

import console_auth
import native_thinking
from native_thinking import forced_native_generation, rewrite_native_generation
from request_tracking import request_registry
from routes import gemini_native
from schema_validation import SchemaValidationError
from test_native_sdk_sse_keepalive import GatedBody, NativeSDKHarness, encoded, mime
from upstreams import native_passthrough


MODEL = "gemini-4-hydrogen"
PATH = f"/v1beta/models/{MODEL}:generateContent"
STREAM = f"/v1beta/models/{MODEL}:streamGenerateContent?alt=sse"
CONFIG = {"native_thinking_mode": "console", "thinking_g3_level": "xhigh"}
REPLY = {"candidates": [{"content": {"role": "model", "parts": [{"text": "offline"}]}, "finishReason": "STOP"}]}
HISTORY = [{"role": "user", "parts": [{"text": "offline"}]}]
TRACE_KEYS = ("thinking_level", "thinking_source", "max_output_tokens")


# A valid response-schema bound that cannot round-trip through a binary float.
# Escapes and formatting are noncanonical so a whole-object dump is visible.
PRECISE = Decimal("0.123456789012345678901234567890")
PRECISION_BODY = br'''{
  "contents": [{"role":"user", "parts":[{"text":"offline"}]}],
  "generation\u0043onfig" : {
    "responseMimeType" : "application/json",
    "responseJsonSchema": { "type":"number", "minimum":0.123456789012345678901234567890,
                            "description":"\u03bb: \"thinkingLevel\" { }, slash=\\\\" },
    "max_output_tokens" : 123,
    "thinking_config": { "includeThoughts" : false, "\u0074hinkingLevel" : "LOW" }
  }
}
'''


def force(raw):
    body = json.loads(raw)
    key, cfg = forced_native_generation(MODEL, CONFIG, body)
    return rewrite_native_generation(raw, key, cfg, has_members=bool(body))


def diagnostic_fields(snapshot):
    return {key: snapshot[key] for key in TRACE_KEYS if key in snapshot}


@pytest.mark.parametrize(("body", "expected"), [
    ({"generationConfig": []}, {}),
    ({"generationConfig": {}, "generation_config": {"maxOutputTokens": 80}}, {}),
    ({"generation_config": {"thinking_config": [], "max_output_tokens": "8e1"}}, {"max_output_tokens": 80}),
    ({"generationConfig": {"thinkingConfig": {}, "thinking_config": {}, "maxOutputTokens": 80}},
     {"max_output_tokens": 80}),
    ({"generationConfig": {"thinkingConfig": {"thinkingLevel": "LOW", "thinking_level": "HIGH"}}},
     {"max_output_tokens": None}),
    ({"generationConfig": {"thinkingConfig": {"thinkingLevel": "LOW"}, "maxOutputTokens": 80,
                           "max_output_tokens": 80}}, {"thinking_level": "LOW", "thinking_source": "client"}),
    ({"generationConfig": {"thinkingConfig": {"thinkingBudget": "-1"}, "maxOutputTokens": 1.25}},
     {"thinking_level": "预算 -1", "thinking_source": "client"}),
    ({"generationConfig": {"thinkingConfig": {"thinkingBudget": True}, "maxOutputTokens": 80}},
     {"max_output_tokens": 80}),
    ({"generationConfig": {"thinkingConfig": {"thinkingLevel": None}, "maxOutputTokens": None}},
     {"thinking_level": None, "thinking_source": "unspecified", "max_output_tokens": None}),
])
def test_native_diagnostic_fields_keep_existing_types_and_mark_only_unrecordable_fields(body, expected):
    assert native_thinking.native_generation_fields(body) == expected


def test_matching_escaped_level_returns_the_original_object():
    already = PRECISION_BODY.replace(b'"LOW"', br'"\u0058HIGH"')
    assert force(already) is already


@pytest.mark.parametrize(("raw", "expected"), [
    (b' { } ', b' {"generationConfig":{"thinkingConfig":{"thinkingLevel":"XHIGH"}} } '),
    (b'{ "generation_config"  : null  }', b'{ "generation_config"  : {"thinkingConfig":{"thinkingLevel":"XHIGH"}}  }'),
    (b'{"generationConfig":{  }}', b'{"generationConfig":{"thinkingConfig":{"thinkingLevel":"XHIGH"}  }}'),
    (b'{"generationConfig":{"thinking_config" : null }}',
     b'{"generationConfig":{"thinking_config" : {"thinkingLevel":"XHIGH"} }}'),
    (b'{"generationConfig":{"thinkingConfig":{ }}}',
     b'{"generationConfig":{"thinkingConfig":{"thinkingLevel":"XHIGH" }}}'),
    (b'{"generationConfig":{"x":1.0000e+400}}',
     b'{"generationConfig":{"thinkingConfig":{"thinkingLevel":"XHIGH"},"x":1.0000e+400}}'),
    (b'{"generationConfig":{"thinkingConfig":{ "future":1.000 }}}',
     b'{"generationConfig":{"thinkingConfig":{"thinkingLevel":"XHIGH", "future":1.000 }}}'),
    (br'{"generationConfig":{"thinkingConfig":{"thinking_budget" : 12,"includeThoughts" : false, '
     br'"thinkingLevel":"HIGH","future" : {"opaque":"\u0041","ratio":1.23000e-06}, "thinking_level":"LOW",'
     br'"thinkingBudget":44}}}',
     br'{"generationConfig":{"thinkingConfig":{"thinkingLevel" : "XHIGH","includeThoughts" : false,'
     br'"future" : {"opaque":"\u0041","ratio":1.23000e-06}}}}'),
])
def test_force_changes_only_policy_owned_spans(raw, expected):
    assert force(raw) == expected


@pytest.mark.parametrize("raw", [
    br'{"generationConfig":{},"generation\u0043onfig":{}}',
    b'{"generationConfig":{},"generation_config":{}}',
    b'{"generationConfig":{"thinkingConfig":{},"thinking_config":{}}}',
    b'{"generationConfig":{"thinkingConfig":{},"thinkingConfig":{}}}',
    br'{"generationConfig":{"thinkingConfig":{"thinkingLevel":"XHIGH","thinking\u004cevel":"XHIGH"}}}',
    br'{"generationConfig":{"thinkingConfig":{"thinkingBudget": [{"k":1,"\u006b":2}]}}}',
    br'{"generationConfig":{"responseJsonSchema":{"allOf":[{"type":"number","\u0074ype":"number"}]},'
    br'"thinkingConfig":{"thinkingLevel":"XHIGH"}}}',
    # Keys larger than the control-name bound must still compare by decoded text.
    b'{"generationConfig":{"' + b"x" * 160 + b'":0,"' + b"x" * 159 + br'\u0078":1}}',
])
def test_ambiguous_or_duplicate_config_members_still_fail_including_nested_arrays(raw):
    with pytest.raises(SchemaValidationError):
        force(raw)


def test_force_replaces_only_the_root_generation_member():
    # Numeric spelling, whitespace, and opaque provider bytes outside that
    # member must remain intact even when conventional JSON dumps would differ.
    prefix = b'''{
   "contents": [{"parts":[{"functionCall":{"name":"fixture","args":{"ratio":0.0125000000000000009}},"thoughtSignature":"A+/="}]}],
   "generation_config":'''
    suffix = b''',"tools":[{"fixture":"} \\"generationConfig\\": {}"}]}'''
    raw = (prefix + b' {"thinking_config":{"thinking_budget":80,"includeThoughts":false}, "max_output_tokens":33}'
           + suffix)
    parsed = json.loads(raw)
    key, gen = forced_native_generation(MODEL, CONFIG, parsed)
    out = rewrite_native_generation(raw, key, gen, has_members=True)
    assert out.startswith(prefix) and out.endswith(suffix)
    assert json.loads(out)[key] == {"thinking_config": {"thinkingLevel": "XHIGH", "includeThoughts": False},
                                   "max_output_tokens": 33}


def test_insert_for_missing_config_and_ignore_non_level_policy():
    raw = b' \n{ "contents": [] } \n'
    result = rewrite_native_generation(raw, "generationConfig", {"thinkingConfig": {"thinkingLevel": "XHIGH"}},
                                       has_members=True)
    assert result.endswith(b' "contents": [] } \n')
    assert json.loads(result)["generationConfig"]["thinkingConfig"]["thinkingLevel"] == "XHIGH"
    assert forced_native_generation("gemini-2.5-flash", CONFIG, {}) is None
    assert forced_native_generation(MODEL, {**CONFIG, "native_thinking_mode": "request"}, {}) is None


class TestNativeForce(NativeSDKHarness):
    async def request(self, body, path=PATH, **headers):
        if not isinstance(body, bytes):
            body = json.dumps(body, ensure_ascii=False, indent=2).encode()
        async with httpx.AsyncClient(transport=self.transport(lambda _: None), base_url="http://local") as client:
            response = await client.post(path, content=body, headers={"x-goog-api-key": "test-key", **headers})
        return response, body

    def provider_response(self, studio, streaming):
        if studio:
            return httpx.Response(200, content=encoded(REPLY, studio=True), headers=mime(True))
        if streaming:
            return httpx.Response(200, headers=mime(False), stream=GatedBody(encoded(REPLY, studio=False)))
        return httpx.Response(200, json=REPLY)

    def fields(self, response):
        return request_registry.get(response.headers["x-trace-id"]).snapshot()

    async def test_express_unrecorded_client_level_does_not_hide_a_recordable_cap(self):
        self.settings.update(CONFIG, native_thinking_mode="request")
        self.client.cookies.set(console_auth.AUTH_COOKIE, console_auth.issue_session())
        for level in (3, "FUTURE_TEST_LEVEL"):
            with self.subTest(level=level):
                # The upstream fixture deliberately does not assert a meaning
                # or supported model for this numeric or unknown symbolic enum.
                cfg = {"thinkingConfig": {"thinkingLevel": level}, "maxOutputTokens": "7.7e1"}
                async with self.provider(lambda *_: self.provider_response(False, False)) as calls:
                    response, original = await self.request({"contents": HISTORY, "generationConfig": cfg})
                assert response.status_code == 200 and [call.content for call in calls] == [original]
                retained = await self.client.get("/api/requests/" + response.headers["x-trace-id"])
                assert retained.status_code == 200
                assert diagnostic_fields(retained.json()) == {"max_output_tokens": 77}

    async def test_native_bad_cap_does_not_hide_the_forced_outbound_level(self):
        self.settings.update(CONFIG)
        original = {"contents": HISTORY, "generationConfig": {"max_output_tokens": "oops"}}
        problem = {"error": {"code": 400, "status": "INVALID_ARGUMENT", "message": "Invalid output cap"}}
        for self.channel in ("api_key", "web_proxy"):
            with self.subTest(channel=self.channel):
                async with self.provider(lambda *_: httpx.Response(400, json=problem)) as calls:
                    response, raw = await self.request(original)
                assert response.status_code == 400 and len(calls) == 1
                if self.channel == "api_key":
                    assert calls[0].content == raw.replace(b'{\n    "max_output_tokens"',
                        b'{"thinkingConfig":{"thinkingLevel":"XHIGH"},\n    "max_output_tokens"')
                else:
                    assert json.loads(calls[0].content)["variables"]["generationConfig"] == {
                        "maxOutputTokens": "oops", "thinkingConfig": {"thinkingLevel": "XHIGH"}}
                assert diagnostic_fields(self.fields(response)) == {"thinking_level": "XHIGH", "thinking_source": "console"}

    async def test_cookie_trace_uses_the_normalized_outbound_settings(self):
        self.channel = "web_proxy"
        self.settings.update(CONFIG, native_thinking_mode="request")
        cfg = {"thinking_config": {"thinking_budget": 64}, "max_output_tokens": 77}
        async with self.provider(lambda *_: self.provider_response(True, False)) as calls:
            response, _ = await self.request({"contents": HISTORY, "generationConfig": cfg})
        assert response.status_code == 200 and len(calls) == 1
        assert json.loads(calls[0].content)["variables"]["generationConfig"] == {
            "maxOutputTokens": 77, "thinkingConfig": {"thinkingLevel": "LOW"}}
        assert diagnostic_fields(self.fields(response)) == {
            "thinking_level": "LOW", "thinking_source": "client", "max_output_tokens": 77}

    async def test_skip_wire_scan_only_when_exact_parsed_root_has_neither_generation_alias(self):
        self.settings.update(CONFIG)
        raw = br' { "contents": [{"role":"user","parts":[{"text":"Example: \"generationConfig\""}]}] } '
        with patch.object(native_thinking, "_find_member", wraps=native_thinking._find_member) as scan:
            async with self.provider(lambda *_: self.provider_response(False, False)) as calls:
                response, _ = await self.request(raw)
            assert response.status_code == 200, response.text
            assert [request.content for request in calls] == [raw.replace(
                b"{", b'{"generationConfig":{"thinkingConfig":{"thinkingLevel":"XHIGH"}},', 1)]
            scan.assert_not_called()

        for alias in (br"generation\u0043onfig", br"generation_\u0063onfig"):
            with self.subTest(alias=alias):
                original = PRECISION_BODY.replace(br"generation\u0043onfig", alias)
                async with self.provider(lambda *_: self.provider_response(False, False)) as calls:
                    response, _ = await self.request(original)
                assert response.status_code == 200, response.text
                assert [request.content for request in calls] == [original.replace(b'"LOW"', b'"XHIGH"')]

        # An escaped key that decodes to a duplicate must still take the raw
        # validation path, even though the parsed dict collapses the pair.
        duplicate = PRECISION_BODY.replace(b'"generation', b'"generationConfig":{}, "generation', 1)
        async with self.provider(lambda *_: self.provider_response(False, False)) as calls:
            response, _ = await self.request(duplicate)
        assert response.status_code == 400, response.text
        assert not calls

    async def test_release_unused_rewrite_before_native_cookie_whole_response(self):
        self.settings.update(CONFIG)
        self.channel = "web_proxy"
        rewrite_live = False
        active_during_send = []

        class TrackedWire(bytes):
            def __del__(self):
                nonlocal rewrite_live
                rewrite_live = False

        def track_rewrite(*args, **kwargs):
            nonlocal rewrite_live
            wire = TrackedWire(rewrite_native_generation(*args, **kwargs))
            rewrite_live = True
            return wire

        def send(*_):
            active_during_send.append(rewrite_live)
            return self.provider_response(True, False)

        with patch.object(gemini_native, "rewrite_native_generation", side_effect=track_rewrite) as rewrite:
            async with self.provider(send) as calls:
                response, _ = await self.request({"contents": HISTORY})
        assert response.status_code == 200, response.text
        rewrite.assert_called_once()
        assert active_during_send == [False]
        assert json.loads(calls[0].content)["variables"]["generationConfig"]["thinkingConfig"] == {
            "thinkingLevel": "XHIGH"}

    async def test_native_cookie_still_checks_rewritten_size_before_dispatch(self):
        self.settings.update(CONFIG)
        self.channel = "web_proxy"
        raw = json.dumps({"contents": HISTORY}).encode()
        with patch.object(gemini_native, "MAX_NATIVE_BODY_BYTES", len(raw)):
            async with self.provider(lambda *_: self.provider_response(True, False)) as calls:
                response, _ = await self.request(raw)
        assert response.status_code == 413, response.text
        assert not calls

    async def test_consistent_force_on_native_express_and_cookie_json_and_sse(self):
        self.settings.update(CONFIG)
        for studio in (False, True):
            self.channel = "web_proxy" if studio else "api_key"
            for streaming in (False, True):
                for client_level in (None, "LOW", "XHIGH"):
                    with self.subTest(studio=studio, streaming=streaming, client_level=client_level):
                        gen = {"maxOutputTokens": 123}
                        if client_level:
                            gen["thinkingConfig"] = {"thinkingLevel": client_level, "includeThoughts": False}
                        original = {"contents": HISTORY, "generationConfig": gen}
                        async with self.provider(lambda *_: self.provider_response(studio, streaming)) as calls:
                            response, exact = await self.request(original, STREAM if streaming else PATH)
                        assert response.status_code == 200, response.text
                        assert len(calls) == 1
                        body = json.loads(calls[0].content)
                        sent = (body["variables"] if studio else body)["generationConfig"]
                        expected = {"thinkingLevel": "XHIGH"}
                        if client_level:
                            expected["includeThoughts"] = False
                        assert sent["thinkingConfig"] == expected
                        assert sent["maxOutputTokens"] == 123
                        if not studio and client_level == "XHIGH":
                            assert calls[0].content == exact
                        fields = self.fields(response)
                        assert (fields["thinking_level"], fields["thinking_source"], fields["max_output_tokens"]) == (
                            "XHIGH", "console", 123)
                        assert fields["upstream_model"].endswith(MODEL)

    async def test_express_preserves_schema_decimal_and_exact_wire_under_force(self):
        self.settings.update(CONFIG)
        for old_level in (b'"LOW"', br'"\u0058HIGH"'):
            raw = PRECISION_BODY.replace(b'"LOW"', old_level)
            async with self.provider(lambda *_: self.provider_response(False, False)) as calls:
                response, _ = await self.request(raw)
            assert response.status_code == 200, response.text
            assert len(calls) == 1
            wire = calls[0].content
            cfg = json.loads(wire, parse_float=Decimal)["generationConfig"]
            assert cfg["responseJsonSchema"]["minimum"] == PRECISE
            assert cfg["thinking_config"]["thinkingLevel"] == "XHIGH"
            assert wire == (raw if old_level != b'"LOW"' else raw.replace(b'"LOW"', b'"XHIGH"'))
            fields = self.fields(response)
            assert (fields["thinking_level"], fields["thinking_source"], fields["max_output_tokens"]) == (
                "XHIGH", "console", 123)

    async def test_cookie_uses_existing_projection_for_client_and_forced_level(self):
        self.channel = "web_proxy"
        wires = []
        for mode, raw in (("request", PRECISION_BODY.replace(b'"LOW"', b'"XHIGH"')), ("console", PRECISION_BODY)):
            self.settings.update(CONFIG, native_thinking_mode=mode)
            async with self.provider(lambda *_: self.provider_response(True, False)) as calls:
                response, _ = await self.request(raw)
            assert response.status_code == 200, response.text
            assert len(calls) == 1
            cfg = json.loads(calls[0].content)["variables"]["generationConfig"]
            assert cfg["thinkingConfig"] == {"thinkingLevel": "XHIGH", "includeThoughts": False}
            assert cfg["maxOutputTokens"] == 123 and "responseSchema" in cfg
            fields = self.fields(response)
            assert fields["thinking_source"] == ("console" if mode == "console" else "client")
            wires.append(cfg)
        # Cookie is a protocol translation, not an Express byte-passthrough.
        assert wires[0] == wires[1]

    async def test_followed_native_bytes_and_declared_client_vs_unspecified(self):
        self.settings.update(CONFIG, native_thinking_mode="request")
        for cfg, source in (({}, "unspecified"), ({"thinkingConfig": {"thinkingLevel": "LOW"}}, "client")):
            async with self.provider(lambda *_: self.provider_response(False, False)) as calls:
                response, raw = await self.request({"contents": HISTORY, "generationConfig": cfg})
            assert calls[0].content == raw
            fields = self.fields(response)
            assert fields["thinking_level"] == ("LOW" if cfg else None)
            assert fields["thinking_source"] == source

    async def test_existing_replay_does_not_change_after_force_setting_changes(self):
        from resumable import ResumableStore
        store = ResumableStore()
        self.addAsyncCleanup(store.aclose)
        self.enterContext(patch.object(native_passthrough, "resumable_store", store))
        self.settings.update(CONFIG, resumable_enabled=True)
        params = {"x-resumable": "true", "idempotency-key": "native-force-replay"}
        async with self.provider(lambda *_: self.provider_response(False, True)) as calls:
            first, raw = await self.request(PRECISION_BODY, STREAM, **params)
            assert first.status_code == 200 and first.headers.get("x-resume-id")
            original = {"thinking_level": "XHIGH", "thinking_source": "console", "max_output_tokens": 123}
            assert diagnostic_fields(self.fields(first)) == original
            self.settings["thinking_g3_level"] = "low"
            again, _ = await self.request(raw, STREAM, **params)
            assert again.headers["x-resumable-replay"] == "1"
            assert calls[0].content == raw.replace(b'"LOW"', b'"XHIGH"')
            replay = self.fields(again)
            assert replay["parent_id"] == first.headers["x-trace-id"]
            assert not diagnostic_fields(replay)
            assert diagnostic_fields(self.fields(first)) == original
            # A distinct wire bound rounds to the same Python float, but must
            # not alias the generation that was saved under the original bytes.
            changed = raw.replace(b"5678901234567890,", b"5678901234567891,")
            assert changed != raw and json.loads(changed) == json.loads(raw)
            mismatch, _ = await self.request(changed, STREAM, **{"x-resume-id": first.headers["x-resume-id"]})
            assert mismatch.status_code == 409 and len(calls) == 1
