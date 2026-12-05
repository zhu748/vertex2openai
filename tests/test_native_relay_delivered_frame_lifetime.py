"""Native SSE keeps the delivered view, not the superseded upstream frame."""
import asyncio
from contextlib import aclosing
import unittest
from unittest.mock import patch
import weakref

import httpx

import streaming
from upstreams import native_passthrough as native


DATA = b'data: {"candidates":[{"index":0,"content":{"parts":[{"text":"hello"}]}}]}\r\n\r\n'
CONTROL = b"id: row1\r\n"
STOP = b'data: {"candidates":[{"index":0,"finishReason":"STOP"}]}\r\n\r\n'


class SplitBody(httpx.AsyncByteStream):
    def __init__(self):
        self.reading, self.release = asyncio.Event(), asyncio.Event()
        self.close_tasks = []

    async def __aiter__(self):
        yield CONTROL
        yield DATA
        self.reading.set()
        await self.release.wait()
        yield STOP

    async def aclose(self):
        self.close_tasks.append(asyncio.current_task())

    def response(self):
        return httpx.Response(200, headers={"content-type": "text/event-stream"}, stream=self)


class NativeFrameLifetimeTests(unittest.IsolatedAsyncioTestCase):
    async def test_next_read_only_keeps_the_frame_if_the_reader_owns_it(self):
        class Frame(bytes):
            pass

        class Witness:
            pass

        for sdk_view in (True, False):
            with self.subTest(sdk_view=sdk_view):
                refs = []
                copy_frame = streaming._frame_bytes

                def observed_frame(*args):
                    # Attach a weakly observable witness to the actual reconstructed
                    # frame, not either source fragment or the SDK's projected bytes.
                    frame = Frame(copy_frame(*args))
                    frame.witness = Witness()
                    refs.append(weakref.ref(frame.witness))
                    return frame

                body = SplitBody()
                relay = await native._relay_stream(body.response(), data_only=sdk_view)
                with patch.object(streaming, "_frame_bytes", observed_frame):
                    async with asyncio.timeout(3), aclosing(relay.body_iterator) as events:
                        delivered = await anext(events)
                        self.assertEqual(delivered, DATA if sdk_view else CONTROL + DATA)
                        second = asyncio.create_task(anext(events))
                        try:
                            await body.reading.wait()
                            self.assertEqual(len(refs), 1)
                            self.assertEqual(refs[0]() is None, sdk_view)
                            self.assertEqual(delivered, DATA if sdk_view else CONTROL + DATA)
                        finally:
                            body.release.set()
                            self.assertEqual(await second, STOP)
                        with self.assertRaises(StopAsyncIteration):
                            await anext(events)
                self.assertEqual(body.close_tasks, [asyncio.current_task()])

    async def test_client_write_error_and_cancel_close_in_their_original_task(self):
        for cancelled_read in (False, True):
            with self.subTest(cancelled_read=cancelled_read):
                body = SplitBody()
                relay = await native._relay_stream(body.response(), data_only=True)
                async with asyncio.timeout(3), aclosing(relay.body_iterator) as events:
                    self.assertEqual(await anext(events), DATA)
                    if cancelled_read:
                        owner = asyncio.create_task(anext(events))
                        try:
                            await body.reading.wait()
                            owner.cancel("reader cancelled")
                            with self.assertRaisesRegex(asyncio.CancelledError, "reader cancelled"):
                                await owner
                        finally:
                            body.release.set()
                            await asyncio.gather(owner, return_exceptions=True)
                    else:
                        owner = asyncio.current_task()
                        error = OSError("client write failed")
                        with self.assertRaises(OSError) as caught:
                            await events.athrow(error)
                        self.assertIs(caught.exception, error)
                self.assertEqual(body.close_tasks, [owner])
