"""Invalid Candidate.index values cannot complete a native tool turn."""

import asyncio
import json
from unittest.mock import patch

import httpx
from google.genai import errors, types

import resumable
from test_native_cookie_candidate_groups import PARTS, RESULTS, USER, candidate, model
from test_native_null_usage_trailer import BUSY, CountedBody
from test_native_sdk_sse_keepalive import MODEL, NativeSDKHarness, encoded, mime
from upstreams import native_passthrough as native


class NativeCandidateIndexRange(NativeSDKHarness):
    async def test_actual_afc_bounds_raw_group_and_late_provider_error(self):
        self.settings["resumable_enabled"] = True
        store = resumable.ResumableStore()
        self.addAsyncCleanup(store.aclose)
        self.enterContext(patch.object(native, "resumable_store", store))
        express = ((2**31 - 1, [], None), (2**31, [], 502), (0, [BUSY], 429), (-1, [], 502))
        cookie = ((False, [], 502), (True, [], 502), (0, [], None), (None, [], None), (0, [BUSY], 429))
        for studio, retained, cases in ((False, False, express), (False, True, express), (True, False, cookie)):
            self.channel = "web_proxy" if studio else "api_key"
            for index, suffix, status in cases:
                with self.subTest(studio=studio, retained=retained, index=index, status=status):
                    calls, bodies, sources = [], [], []

                    def read_color_one():
                        """Read local fixture one."""
                        calls.append("one")
                        return "blue"

                    def read_color_two():
                        """Read local fixture two."""
                        calls.append("two")
                        return "red"

                    def provider(req, n):
                        root = json.loads(req.content)
                        bodies.append(root.get("variables", root)["contents"])
                        first = candidate(PARTS, index=index, finishReason="STOP")
                        records = [first, *suffix] if n == 1 else [candidate([{"text": "done"}], finishReason="STOP")]
                        body = CountedBody(b"".join(json.dumps(o).encode() + b"\n" if studio and o is BUSY
                                                    else encoded(o, studio=studio) for o in records))
                        sources.append(body)
                        return httpx.Response(200, headers=mime(studio), stream=body)

                    sdk = self.api(lambda _: None, headers={"X-Resumable": str(retained).lower()})
                    chat = sdk.aio.chats.create(model=MODEL, config=types.GenerateContentConfig(tools=[read_color_one, read_color_two]))
                    actual = None
                    async with self.provider(provider), asyncio.timeout(4):
                        try:
                            async for _ in await chat.send_message_stream(USER["parts"][0]["text"]):
                                pass
                        except errors.APIError as exc:
                            actual = exc.code
                            if status == 429 and not studio:
                                self.assertEqual(exc.details, BUSY)
                    self.assertEqual((actual, calls, [s.closes for s in sources]),
                                     (status, [] if status == 502 else ["one", "two"], [1] if status else [1, 1]))
                    self.assertEqual(bodies, [[USER]] if status else [[USER], [USER, model(PARTS), RESULTS]])
