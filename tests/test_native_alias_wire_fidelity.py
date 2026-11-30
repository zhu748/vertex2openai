"""Only the native alias's own fields may change on the Express wire."""
from decimal import Decimal
import json
from unittest.mock import patch

from fastapi.responses import JSONResponse
import httpx

from resumable import ResumableStore
from routes import gemini_native
from test_native_sdk_sse_keepalive import NativeSDKHarness, encoded, mime
from upstreams import cookie_native, native_catalog, native_passthrough


TEXT = "gemini-4-hydrogen"
IMAGE = "gemini-3.1-flash-image"
SEARCH_ALIAS, IMAGE_ALIAS = TEXT + "-search", IMAGE + "-2k"
RATIO = b"0.123456789012345678901234567890"
HISTORY = br'''{
    "contents" : [{ "parts" : [{ "text" : "Report the ratio . } [ \"tools\" ..." }] }],
    "futureInput" : [{"ratio":''' + RATIO + b"}]"
SCHEMA = b'"responseJsonSchema" : {"type":"number","minimum":' + RATIO + b"}"
TOOLS = b'[{"google_search":{}}]'
IMAGE_CONFIG = b'{"imageSize":"2K"}'
STOP = {"candidates": [{"content": {"role": "model", "parts": [{"text": "Offline."}]},
                        "finishReason": "STOP"}]}


class NativeAliasWireFidelity(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.channel = "api_key"
        self.settings.update(native_thinking_mode="request", resumable_enabled=True, resumable_image_streams=True)

    @staticmethod
    def provider_reply(request, _count):
        if request.url.path.endswith(":streamGenerateContent"):
            return httpx.Response(200, content=encoded(STOP, studio=False), headers=mime(False))
        if request.url.path.endswith(":countTokens"):
            return httpx.Response(200, json={"totalTokens": 5})
        return httpx.Response(200, json=STOP)

    def request(self, model, body, *, action="generateContent", headers=None):
        return self.client.post(f"/v1beta/models/{model}:{action}", content=body, headers=headers)

    async def assert_wire(self, alias, base, raw, expected, action="generateContent"):
        async with self.provider(self.provider_reply) as calls:
            response = await self.request(alias, raw, action=action)
        self.assertEqual(response.status_code, 200, response.text)
        sent, = calls
        self.assertEqual(sent.url.path, f"/v1beta1/publishers/google/models/{base}:" + action.split("?")[0])
        self.assertEqual(sent.content, expected)
        self.assertEqual(json.loads(sent.content, parse_float=Decimal)["futureInput"], [{"ratio": Decimal(RATIO.decode())}])

    async def test_search_only_edits_tools_member_or_array(self):
        prefix = HISTORY + b',"generationConfig":{' + SCHEMA + b'}'
        declarations = b'{ "functionDeclarations" : [ { "name" : "measure", "parametersJsonSchema" : {' + SCHEMA + b"} } ] }"
        for tail, expected in (
            (b"}\n", b'{"tools":' + TOOLS + b"," + prefix[1:] + b"}\n"),
            (br', "\u0074ools" : null }', prefix + br', "\u0074ools" : ' + TOOLS + b' }'),
            (b', "tools" : [ \n ] }', prefix + b', "tools" : [ \n {"google_search":{}}] }'),
            (b', "tools" : [' + declarations + b' \n ] }',
             prefix + b', "tools" : [' + declarations + b' \n ,{"google_search":{}}] }'),
        ):
            with self.subTest(tail=tail):
                await self.assert_wire(SEARCH_ALIAS, TEXT, prefix + tail, expected)
        for tail in (b', "tools" : [{"googleSearch":{}}] }', b', "tools" : "client data" }'):
            with self.subTest(no_rewrite=tail):
                await self.assert_wire(SEARCH_ALIAS, TEXT, prefix + tail, prefix + tail)

    async def test_aliases_do_not_rewrite_non_generation_actions(self):
        raw = HISTORY + b'}'
        for alias, base in ((SEARCH_ALIAS, TEXT), (IMAGE_ALIAS, IMAGE)):
            with self.subTest(alias=alias):
                await self.assert_wire(alias, base, raw, raw, action="countTokens")

    async def test_image_only_edits_missing_or_null_size_ancestors(self):
        root_payload = b'{"imageConfig":' + IMAGE_CONFIG + b'}'
        for tail, expected in (
            (b'}', b'{"generationConfig":' + root_payload + b',' + HISTORY[1:] + b'}'),
            (b', "generationConfig" : null }', HISTORY + b', "generationConfig" : ' + root_payload + b' }'),
            (b', "generationConfig" : { ' + SCHEMA + b' } }',
             HISTORY + b', "generationConfig" : {"imageConfig":' + IMAGE_CONFIG + b', ' + SCHEMA + b' } }'),
            (b', "generation_config" : {"image_config" : null,' + SCHEMA + b' } }',
             HISTORY + b', "generation_config" : {"image_config" : {"image_size":"2K"},' + SCHEMA + b' } }'),
            (br', "generation_config" : {"\u0069mage_config" : { "aspect_ratio":"1:1" } } }',
             HISTORY + br', "generation_config" : {"\u0069mage_config" : {"image_size":"2K", "aspect_ratio":"1:1" } } }'),
        ):
            with self.subTest(tail=tail):
                await self.assert_wire(IMAGE_ALIAS, IMAGE, HISTORY + tail, expected)
        for value in (b'null', b'"1K"', b'""'):
            tail = b', "generationConfig":{"imageConfig":{"imageSize":' + value + b'}}}'
            with self.subTest(explicit_size=value):
                await self.assert_wire(IMAGE_ALIAS, IMAGE, HISTORY + tail, HISTORY + tail)

    async def test_alias_followed_by_force_preserves_other_literals_and_replay_identity(self):
        store = ResumableStore()
        self.addAsyncCleanup(store.aclose)
        self.enterContext(patch.object(native_passthrough, "resumable_store", store))
        body = HISTORY + b',"generationConfig":{' + SCHEMA + b',"thinkingConfig":{"thinkingLevel":"LOW"}}}'
        action = "streamGenerateContent?alt=sse"
        key = {"x-resumable": "true", "idempotency-key": "wire-fixture"}
        for alias in (SEARCH_ALIAS, IMAGE_ALIAS):
            for encoding in ("utf-8", "utf-16-le", "utf-32-be"):
                with self.subTest(alias=alias, encoding=encoding):
                    self.settings.update(native_thinking_mode="console", thinking_g3_level="high")
                    raw = body.decode().encode(encoding)
                    async with self.provider(self.provider_reply) as calls:
                        result = await self.request(alias, raw, action=action, headers=key)
                        self.assertEqual(result.status_code, 200, result.text)
                        rid = result.headers["x-resume-id"]
                        self.settings["thinking_g3_level"] = "low"
                        again = await self.request(alias, raw, action=action, headers=key)
                        self.assertEqual(again.headers["x-resume-id"], rid)
                        self.assertEqual(again.headers["x-resumable-replay"], "1")
                        if encoding != "utf-8":
                            # Identity is the client's original bytes, not
                            # equivalent text after outbound transcoding.
                            wrong = await self.request(alias, body, action=action,
                                                       headers={"x-resumable": "true", "x-resume-id": rid})
                            self.assertEqual(wrong.status_code, 409, wrong.text)
                    sent, = calls
                    wire = json.loads(sent.content.decode("utf-8"), parse_float=Decimal)
                    gen = wire["generationConfig"]
                    self.assertEqual(gen["responseJsonSchema"]["minimum"], Decimal(RATIO.decode()))
                    self.assertEqual(gen["thinkingConfig"]["thinkingLevel"], "HIGH")
                    self.assertEqual(sent.content.count(RATIO), 2)

    async def test_non_utf8_noop_keeps_wire_until_a_thinking_edit_is_requested(self):
        for alias, base, tail in (
            (SEARCH_ALIAS, TEXT, b',"tools":[{"googleSearch":{}}]}'),
            (IMAGE_ALIAS, IMAGE, b',"generationConfig":{"imageConfig":{"imageSize":"1K"}}}'),
        ):
            for encoding in ("utf-16-le", "utf-32-be"):
                with self.subTest(alias=alias, encoding=encoding):
                    body = HISTORY + tail
                    raw = body.decode().encode(encoding)
                    self.settings["native_thinking_mode"] = "request"
                    await self.assert_wire(alias, base, raw, raw)
                    self.settings.update(native_thinking_mode="console", thinking_g3_level="high")
                    async with self.provider(self.provider_reply) as calls:
                        result = await self.request(alias, raw)
                    self.assertEqual(result.status_code, 200, result.text)
                    sent, = calls
                    wire = json.loads(sent.content.decode("utf-8"), parse_float=Decimal)
                    self.assertEqual(wire["generationConfig"]["thinkingConfig"], {"thinkingLevel": "HIGH"})
                    self.assertIn(RATIO, sent.content)
                    if base == IMAGE:
                        self.assertEqual(wire["generationConfig"]["imageConfig"], {"imageSize": "1K"})
                    else:
                        self.assertEqual(wire["tools"], [{"googleSearch": {}}])

    async def test_rebuilt_alias_keeps_historical_duplicate_normalization_before_force(self):
        self.settings.update(native_thinking_mode="console", thinking_g3_level="high")
        # Historical alias rewriting normalized duplicate members before the
        # force validator. Do not newly reject old requests in this patch.
        raw = b'{"contents":[{"parts":[{"text":"Offline."}]}],"generationConfig":{' \
              b'"responseJsonSchema":{"description":"old","description":"current","type":"number"}}}'
        for alias in (SEARCH_ALIAS, IMAGE_ALIAS):
            with self.subTest(alias=alias):
                async with self.provider(self.provider_reply) as calls:
                    result = await self.request(alias, raw)
                self.assertEqual(result.status_code, 200, result.text)
                sent, = calls
                self.assertNotIn(b'"old"', sent.content)
                self.assertEqual(json.loads(sent.content)["generationConfig"]["responseJsonSchema"]["description"],
                                 "current")

    async def test_final_wire_limit_still_applies_after_alias_edit(self):
        raw = HISTORY + b'}'
        with patch.object(gemini_native, "MAX_NATIVE_BODY_BYTES", len(raw)):
            async with self.provider(self.provider_reply) as calls:
                for alias in (SEARCH_ALIAS, IMAGE_ALIAS):
                    with self.subTest(alias=alias):
                        result = await self.request(alias, raw)
                        self.assertEqual(result.status_code, 413, result.text)
            self.assertEqual(calls, [])

    async def test_cookie_uses_updated_tree_and_releases_unneeded_alias_wire(self):
        self.channel = "web_proxy"
        released = []
        normal_rewrite = native_catalog.rewrite_native_alias

        class TrackedWire(bytes):
            def __del__(self):
                released.append(True)

        def observe_rewrite(*args, **kwargs):
            return TrackedWire(normal_rewrite(*args, **kwargs))

        async def bridge(_request, model, _action, parsed, **_kwargs):
            self.assertEqual(released, [True])
            if model == TEXT:
                self.assertEqual(parsed["tools"], [{"google_search": {}}])
            else:
                self.assertEqual(model, IMAGE)
                self.assertEqual(parsed["generationConfig"]["imageConfig"], {"imageSize": "2K"})
            return JSONResponse({"fixture": True})

        with (patch.object(native_catalog, "rewrite_native_alias", observe_rewrite),
              patch.object(cookie_native, "handle_native_request", bridge)):
            for alias in (SEARCH_ALIAS, IMAGE_ALIAS):
                with self.subTest(alias=alias):
                    released.clear()
                    result = await self.request(alias, HISTORY + b'}')
                    self.assertEqual(result.json(), {"fixture": True})
