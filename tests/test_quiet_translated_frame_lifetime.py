"""Only staged metadata and a still-undecided primary error need to survive a quiet pull."""
import asyncio
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import weakref

from starlette.responses import StreamingResponse

import channel_dispatch as dispatch
from routes import claude_api


class Frame(str):
    pass


def content():
    return Frame('data: {"choices":[{"delta":{"content":"' + 'x' * 65536 + '"}}]}\n\n')


class Quiet:
    def __init__(self, make):
        self.make, self.ref = make, None
        self.paused, self.release = asyncio.Event(), asyncio.Event()
        self.reads = self.closes = 0

    def __aiter__(self):
        return self

    async def __anext__(self):
        self.reads += 1
        if self.reads == 1:
            produced = self.make()
            self.ref = weakref.ref(produced)
            return produced
        self.paused.set()
        await self.release.wait()
        raise StopAsyncIteration

    async def aclose(self):
        self.closes += 1


class QuietTranslatedFrames(unittest.IsolatedAsyncioTestCase):
    def fallback(self, source):
        return dispatch._stream_with_fallback_frames(
            StreamingResponse(source), SimpleNamespace(_chat_origin_delivery=None), None,
            'cookie', 'express', time.monotonic() + 10)

    async def test_primary_release_and_staged_role(self):
        for staged in (False, True):
            with self.subTest(staged=staged):
                role = 'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n'
                source = Quiet((lambda: Frame(role)) if staged else content)
                relay = self.fallback(source)
                try:
                    if not staged:
                        self.assertEqual(await anext(relay), content())
                    next_item = asyncio.create_task(anext(relay, None))
                    try:
                        await asyncio.wait_for(source.paused.wait(), 1)
                        self.assertEqual(source.ref() is not None, staged)
                    finally:
                        source.release.set()
                        self.assertEqual(await next_item, role if staged else None)
                finally:
                    await relay.aclose()
                self.assertEqual((source.reads, source.closes), (2, 1))

    async def test_primary_error_lives_until_not_through_selected_standby(self):
        primary = Quiet(lambda: Frame('data: {"error":{"code":503,"message":"temporarily unavailable"}}\n\n'))
        standby = Quiet(content)
        choosing, selected = asyncio.Event(), asyncio.Event()

        async def alternate(*args):
            choosing.set()
            await selected.wait()
            return StreamingResponse(standby)

        relay = self.fallback(primary)
        with patch.object(dispatch, '_invoke_channel', alternate):
            first = asyncio.create_task(anext(relay))
            try:
                await asyncio.wait_for(choosing.wait(), 1)
                self.assertEqual(primary.closes, 1)
                self.assertIsNotNone(primary.ref())
            finally:
                selected.set()
            self.assertEqual(await first, content())
            del first  # a completed Task also owns the value it returned
            next_item = asyncio.create_task(anext(relay, None))
            try:
                await asyncio.wait_for(standby.paused.wait(), 1)
                self.assertIsNone(primary.ref())
                self.assertIsNone(standby.ref())
            finally:
                standby.release.set()
                self.assertIsNone(await next_item)
                await relay.aclose()
        self.assertEqual((primary.reads, standby.closes), (1, 1))

    async def test_claude_byte_projection_does_not_retain_rendered_text(self):
        source = Quiet(content)
        relay = claude_api._claude_stream_response(
            StreamingResponse(source), 'test', omit_thinking=False).body_iterator
        try:
            self.assertIn('message_start', await anext(relay))
            self.assertIn('content_block_start', await asyncio.wait_for(anext(relay), 1))
            self.assertIn('x' * 65536, await anext(relay))
            await asyncio.wait_for(source.paused.wait(), 1)
            self.assertIsNone(source.ref())
        finally:
            source.release.set()
            await relay.aclose()
