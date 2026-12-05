"""The proxy's streaming prefix uses SDK text lengths, not the downstream JSON charge."""

import sys
import unittest
import weakref
from types import SimpleNamespace

from google.genai import types

from proxy_failover import FailoverSDKClient, ProxyChain


def _metadata_with_string(text):
    class Row:
        candidates = None
        prompt_feedback = None

        def __str__(self):
            return text

    return Row()


class SDKProxyMetadataCharge(unittest.IsolatedAsyncioTestCase):
    async def _run(self, first, terminal):
        closed = []

        async def open_stream(**_):
            async def rows():
                try:
                    yield first
                    yield terminal
                finally:
                    closed.append(True)
            return rows()

        client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(generate_content_stream=open_stream)))
        facade = FailoverSDKClient(ProxyChain(candidates=[""]), lambda *_: client)
        stream = await facade.generate_content_stream()
        self.assertEqual([chunk async for chunk in stream], [first, terminal])
        self.assertEqual(closed, [True])

    async def test_exact_ascii_sdk_text_does_not_allocate_a_second_utf8_buffer(self):
        text = "local-ascii-row:" + ("a" * (256 * 1024))
        first = _metadata_with_string(text)
        terminal = types.GenerateContentResponse(candidates=[types.Candidate(finish_reason="STOP")])
        encodes = []

        def observe(_frame, event, arg):
            if event == "c_call" and arg.__name__ == "encode" and arg.__self__ is text:
                encodes.append(True)

        previous = sys.getprofile()
        try:
            sys.setprofile(observe)
            await self._run(first, terminal)
        finally:
            sys.setprofile(previous)
        self.assertEqual(encodes, [])

    async def test_embedded_sdk_text_subclass_still_uses_its_own_encoder(self):
        calls = []

        class Rendered(str):
            def encode(self, encoding="utf-8"):
                calls.append(encoding)
                return b"local metadata"

            def isascii(self):
                raise AssertionError("custom SDK strings own their encoding")

        first = _metadata_with_string(Rendered("local"))
        terminal = types.GenerateContentResponse(candidates=[types.Candidate(finish_reason="STOP")])
        await self._run(first, terminal)
        self.assertEqual(calls, ["utf-8"])

    async def test_invalid_custom_encoder_does_not_keep_rendered_text_alive_during_close(self):
        refs, close_state = [], []

        class Rendered(str):
            def encode(self, encoding="utf-8"):
                return None

        class Row:
            candidates = None
            prompt_feedback = None

            def __str__(self):
                text = Rendered("local metadata")
                refs.append(weakref.ref(text))
                return text

        async def open_stream(**_):
            async def rows():
                try:
                    yield Row()
                finally:
                    close_state.append([r() is not None for r in refs])
            return rows()

        client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(generate_content_stream=open_stream)))
        facade = FailoverSDKClient(ProxyChain(candidates=[""]), lambda *_: client)
        events = await facade.generate_content_stream()
        try:
            with self.assertRaises(TypeError):
                await anext(events)
        finally:
            await events.aclose()
        self.assertEqual(close_state, [[False]])
