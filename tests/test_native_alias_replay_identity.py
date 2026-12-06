"""Native retries identify the pre-rewrite request, not the normalized provider wire."""
import asyncio
from decimal import Decimal
import gc
import json
from unittest.mock import patch
from weakref import ref

import httpx
from starlette.requests import Request

from admission import generation_limiter
from express_fingerprint import sdk_label
from request_ingress import ingress_budget
from resumable import ResumableStore
from test_native_sdk_sse_keepalive import NativeSDKHarness, encoded, mime
from test_native_sse_setup_peer_ownership import PhysicalBody, observed
from asgi_peer import Peer
from routes import gemini_native
from upstreams import native_passthrough


SCOPE = "projects/fixture/locations/global/publishers/google/models/"
TEXT = "gemini-4-hydrogen"
IMAGE = "gemini-3.1-flash-image"
ALIASES = ((TEXT, "-search"), (IMAGE, "-2k"))
INPUT = b'{"contents":[{"role":"user","parts":[{"text":"Report a calibration ratio."}]}]'
CONFIG = b',"generationConfig":{"thinkingConfig":{"thinkingLevel":"HIGH"}'
BODY = INPUT + CONFIG + b"}}"
LEFT = b"0.123456789012345678901"
RIGHT = b"0.123456789012345678902"
SCHEMA = b',"responseJsonSchema":{"type":"number","minimum":' + LEFT + b"}}}"
PRECISE = INPUT + CONFIG + SCHEMA
STOP = {"candidates": [{"content": {"role": "model", "parts": [{"text": "Offline result."}]},
                        "finishReason": "STOP"}]}


class NativeAliasReplayIdentity(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.channel = "api_key"
        self.settings.update(resumable_enabled=True, resumable_image_streams=True,
                             native_thinking_mode="console", thinking_g3_level="high")
        store = ResumableStore()
        self.addAsyncCleanup(store.aclose)
        self.enterContext(patch.object(native_passthrough, "resumable_store", store))

    @staticmethod
    def upstream(*_args):
        return httpx.Response(200, content=encoded(STOP, studio=False), headers=mime(False))

    async def post(self, model, body, *, key=None, cursor=None, query="alt=sse"):
        headers = {"x-resumable": "true"}
        if key:
            headers["idempotency-key"] = key
        if cursor:
            headers["x-resume-id"] = cursor
        return await self.client.post(f"/v1beta/models/{model}:streamGenerateContent?{query}",
                                      content=body, headers=headers)

    def assert_new(self, response):
        self.assertEqual(response.status_code, 200, response.text)
        self.assertNotIn("x-resumable-replay", response.headers)
        return response.headers["x-resume-id"]

    def assert_replay(self, response, generation):
        self.assertEqual(response.status_code, 200, response.text)
        self.assertEqual(response.headers["x-resume-id"], generation)
        self.assertEqual(response.headers["x-resumable-replay"], "1")

    def assert_alias_wire(self, sent, base, suffix, level="HIGH"):
        self.assertEqual(sent.url.path, f"/v1beta1/{SCOPE}{base}:streamGenerateContent")
        body = json.loads(sent.content)
        gen = body["generationConfig"]
        self.assertEqual(gen["thinkingConfig"]["thinkingLevel"], level)
        if suffix == "-search":
            self.assertEqual(body["tools"], [{"google_search": {}}])
        else:
            self.assertEqual(gen["imageConfig"]["imageSize"], "2K")

    async def test_rewritten_generation_does_not_keep_the_departed_reader_request(self):
        replay = native_passthrough.resumable_native
        self.settings.update(first_reply_timeout_seconds=0, resumable_disconnect_grace_seconds=10)
        for (base, suffix), spec in zip(ALIASES, ("2.3", "2.4"), strict=True):
            with self.subTest(alias=suffix, spec=spec):
                alias = SCOPE + base + suffix
                peer = Peer(f"/v1beta/models/{alias}:streamGenerateContent", query=b"alt=sse", spec=spec,
                            headers=[(b"x-resumable", b"true")])
                peer.body = PRECISE
                first = PhysicalBody((b'{"error":{"code":503,"message":"Offline provider busy."}}',), gated=True)
                wire = encoded(STOP, studio=False)
                second = PhysicalBody((wire,))
                opened = asyncio.Event()
                refs = []
                active, ingress = generation_limiter.active, tuple(ingress_budget.used)

                async def observe(request, *args, **kwargs):
                    if kwargs.get("allow_admit", True):
                        self.assertIs(type(request), Request)
                        refs.append(ref(request))  # No input bytes or Request stored by the observer.
                    return await replay(request, *args, **kwargs)

                async def sent(message):
                    if message["type"] == "http.response.start":
                        opened.set()

                def provider(_request, attempt):
                    if attempt == 1:
                        return httpx.Response(503, stream=first, headers={"content-type": "application/json"})
                    return httpx.Response(200, stream=second, headers=mime(False))

                with (patch.object(gemini_native, "resumable_native", observe),
                      patch.object(native_passthrough, "SETUP_FAST_WINDOW_SECONDS", 0)):
                    async with self.provider(provider, retries=(1, 0, 0)) as calls:
                        task = asyncio.create_task(peer.run(sent))
                        try:
                            await observed(first.closing)
                            await observed(opened)
                            generation = peer.receipt
                            (reader,) = refs
                            self.assertIsNotNone(reader())
                            await peer.drop()
                            await asyncio.wait_for(task, 2)
                            gc.collect()
                            self.assertIsNone(reader())
                            self.assertEqual((len(calls), generation_limiter.active, first.close_count), (1, active + 1, 1))
                            self.assertFalse(first.closed.is_set())
                            self.assertEqual(ingress_budget.used[1], ingress[1] + len(PRECISE))
                        finally:
                            first.release.set()
                            if not task.done():
                                await asyncio.wait_for(task, 2)
                        follow = await self.post(alias, PRECISE, cursor=generation)
                        self.assert_replay(follow, generation)
                        self.assertEqual(follow.content, b": keep-alive\n\n" + f"id: {generation}:0\n".encode() + wire)
                        sdk = await self.client.post(peer.scope["path"] + "?alt=sse", content=PRECISE, headers={
                            "X-Resumable": "true", "X-Resume-Id": generation,
                            "User-Agent": f"{sdk_label()} gl-python/3.12.14"})
                        self.assert_replay(sdk, generation)
                        self.assertEqual(sdk.content, b"\n\n" + wire)
                        self.assertEqual((len(calls), first.close_count, second.close_count), (2, 1, 1))
                        self.assert_alias_wire(calls[0], base, suffix)
                        self.assertNotEqual(calls[0].content, PRECISE)
                        self.assertEqual((calls[0].url, calls[0].content), (calls[1].url, calls[1].content))
                        self.assertIn(LEFT, calls[0].content)
                        self.assertEqual((generation_limiter.active, tuple(ingress_budget.used)), (active, ingress))

    async def test_blank_forwarded_query_options_belong_to_replay_identity(self):
        model = SCOPE + TEXT + "-search"
        keyed = "offline-query"
        original = "alt=sse&fields=&fields=name"
        equivalent = "fields&alt=sse&fields=%6eame&resume_from="
        async with self.provider(self.upstream) as calls:
            first = self.assert_new(await self.post(model, BODY, key=keyed, query=original))
            self.assertEqual(calls[0].url.params.get_list("fields"), ["", "name"])
            self.assertNotIn("resume_from", calls[0].url.params)
            self.assert_replay(await self.post(model, BODY, cursor=first, query=equivalent), first)
            for query, expected in (("alt=sse&fields=name", ["name"]),
                                    ("alt=sse&fields=name&fields=", ["name", ""])):
                with self.subTest(query=query):
                    conflict = await self.post(model, BODY, cursor=first, query=query)
                    self.assertEqual(conflict.status_code, 409, conflict.text)
                    other = self.assert_new(await self.post(model, BODY, key=keyed, query=query))
                    self.assertNotEqual(other, first)
                    self.assertEqual(calls[-1].url.params.get_list("fields"), expected)
                    self.assert_replay(await self.post(model, BODY, key=keyed, query=query), other)
            self.assertEqual(len(calls), 3)

    async def test_original_numeric_literals_control_alias_replay(self):
        changed = PRECISE.replace(LEFT, RIGHT)
        self.assertEqual(json.loads(PRECISE), json.loads(changed))
        self.assertNotEqual(json.loads(PRECISE, parse_float=Decimal), json.loads(changed, parse_float=Decimal))
        for base, suffix in ALIASES:
            with self.subTest(base=base, suffix=suffix):
                alias = SCOPE + base + suffix
                self.settings["thinking_g3_level"] = "high"
                async with self.provider(self.upstream) as calls:
                    first = await self.post(alias, PRECISE, key="same-operation")
                    generation = self.assert_new(first)
                    self.assertEqual(len(calls), 1)
                    self.assert_alias_wire(calls[0], base, suffix)

                    self.settings["thinking_g3_level"] = "low"
                    self.assert_replay(await self.post(alias, PRECISE, cursor=generation), generation)
                    self.assert_replay(await self.post(alias, PRECISE, key="same-operation"), generation)
                    self.assertEqual(len(calls), 1)

                    mismatch = await self.post(alias, changed, cursor=generation)
                    self.assertEqual(mismatch.status_code, 409, mismatch.text)
                    self.assertEqual(len(calls), 1)

                    second = await self.post(alias, changed, key="same-operation")
                    new_generation = self.assert_new(second)
                    self.assertNotEqual(new_generation, generation)
                    self.assertEqual(len(calls), 2)
                    self.assert_alias_wire(calls[1], base, suffix, "LOW" if base == TEXT else "MINIMAL")
                    self.assert_replay(await self.post(alias, changed, key="same-operation"), new_generation)
                    self.assertEqual(len(calls), 2)

    async def test_alias_and_bare_model_do_not_share_identity_even_for_identical_dispatch(self):
        for base, suffix in ALIASES:
            with self.subTest(base=base, suffix=suffix):
                alias, bare = SCOPE + base + suffix, SCOPE + base
                async with self.provider(self.upstream) as calls:
                    first = await self.post(alias, BODY, key="alias-then-bare")
                    generation = self.assert_new(first)
                    self.assertEqual(len(calls), 1)
                    self.assert_alias_wire(calls[0], base, suffix)
                    # A bare request explicitly supplying the alias's injected
                    # fields is a different request even though the next hop agrees.
                    normalized = calls[0].content
                    self.assertNotEqual(normalized, BODY)
                    mismatch = await self.post(bare, normalized, cursor=generation)
                    self.assertEqual(mismatch.status_code, 409, mismatch.text)
                    self.assertEqual(len(calls), 1)
                    second = await self.post(bare, normalized, key="alias-then-bare")
                    self.assertNotEqual(self.assert_new(second), generation)
                    self.assertEqual(len(calls), 2)
                    self.assertEqual((calls[1].url, calls[1].content), (calls[0].url, normalized))

    async def test_plain_model_keeps_raw_bytes_normalized_query_and_cosmetic_model_aliases(self):
        self.settings["native_thinking_mode"] = "request"
        raw = b" " + BODY + b"\n"
        async with self.provider(self.upstream) as calls:
            first = await self.post(TEXT, raw, key="ordinary",
                                    query="alt=sse&prettyPrint=true&key=ignored")
            generation = self.assert_new(first)
            self.assertEqual(calls[0].content, raw)
            self.assertEqual(calls[0].url.path, f"/v1beta1/publishers/google/models/{TEXT}:streamGenerateContent")
            self.assertEqual(list(calls[0].url.params.multi_items()), [("alt", "sse"), ("prettyPrint", "true")])

            normalized_query = "prettyPrint=true&alt=sse"
            for model in (TEXT, "models/" + TEXT, f" {TEXT} "):
                with self.subTest(cosmetic_name=model):
                    self.assert_replay(await self.post(model, raw, key="ordinary", query=normalized_query), generation)
                    self.assert_replay(await self.post(model, raw, cursor=generation, query=normalized_query),
                                       generation)
            for model, body, query in (
                (TEXT, BODY, normalized_query),
                (TEXT, raw, "alt=sse&prettyPrint=false"),
                (SCOPE + TEXT, raw, normalized_query),
            ):
                with self.subTest(model=model, body=body, query=query):
                    mismatch = await self.post(model, body, cursor=generation, query=query)
                    self.assertEqual(mismatch.status_code, 409, mismatch.text)
            self.assertEqual(len(calls), 1)
