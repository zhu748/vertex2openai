"""An abandoned SSE read settles before its iterator and original consumer exit."""
import asyncio
from contextlib import aclosing, suppress
import gc
import unittest
import weakref

import httpx

from streaming import HEARTBEAT, StreamReadDeadline, with_heartbeats


class Data(str):
    pass


class HeartbeatSettlementTests(unittest.IsolatedAsyncioTestCase):
    async def test_late_pull_failure_drops_its_payload_before_slow_iterator_close(self):
        for coordinated in (False, True):
            with self.subTest(coordinated=coordinated):
                started, allow_read, closing, allow_close = (asyncio.Event() for _ in range(4))
                refs = []

                class Source:
                    def __aiter__(self):
                        return self

                    async def __anext__(self):
                        started.set()
                        try:
                            await asyncio.Future()
                        except asyncio.CancelledError:
                            await allow_read.wait()
                        chunk = Data("x" * (256 << 10))
                        refs.append(weakref.ref(chunk))
                        raise ValueError("abandoned read")

                    async def aclose(self):
                        closing.set()
                        await allow_close.wait()

                deadline = StreamReadDeadline(asyncio.get_running_loop().time() + 30) if coordinated else None
                events = with_heartbeats(Source(), interval=.001, read_deadline=deadline)
                async with asyncio.timeout(5):
                    self.assertIs(await anext(events), HEARTBEAT)
                    await started.wait()
                    if deadline is not None:
                        await deadline.stop_pending()
                    enabled = gc.isenabled()
                    gc.disable()
                    closer = asyncio.create_task(events.aclose())
                    try:
                        await asyncio.sleep(0)  # close observes an unfinished pull, also after stop_pending
                        allow_read.set()
                        await closing.wait()
                        self.assertEqual(len(refs), 1)
                        self.assertTrue(refs[0]() is None, "late failure retained its payload before cyclic GC")
                    finally:
                        allow_close.set()
                        if enabled:
                            gc.enable()
                        await closer

    async def test_second_host_cancel_preserves_original_exit_and_physical_pool_slot(self):
        for exit_kind in ("write", "host"):
            with self.subTest(exit_kind=exit_kind):
                async with asyncio.timeout(5):
                    await self.check_pool_slot(exit_kind)

    async def check_pool_slot(self, exit_kind):
        read, parked, finish, closing, allow = (asyncio.Event() for _ in range(5))
        writers, sockets, closes, paths = [], [], [], []

        async def serve(reader, writer):
            writers.append(writer)
            try:
                head = await reader.readuntil(b"\r\n\r\n")
                path = head.split(b" ")[1]
                paths.append(path)
                if path == b"/next":
                    writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK")
                    await writer.drain()
                else:
                    writer.write(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
                    await writer.drain()
                    await reader.read(1)
            except (asyncio.IncompleteReadError, ConnectionResetError):
                pass
            finally:
                writer.close()
                with suppress(ConnectionResetError):
                    await writer.wait_closed()

        async def trace(event, _info):
            if event == "http11.receive_response_body.started":
                read.set()
            elif event == "http11.response_closed.started":
                closing.set()
                await allow.wait()

        async with (await asyncio.start_server(serve, "127.0.0.1", 0)) as server:
            url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            async with httpx.AsyncClient(base_url=url, limits=httpx.Limits(max_connections=1),
                                         timeout=httpx.Timeout(3, pool=.5), trust_env=False) as client:
                class Source:
                    def __aiter__(self):
                        return self

                    async def __anext__(self):
                        async with client.stream("GET", "/quiet", extensions={"trace": trace}) as response:
                            sockets.append(response.extensions["network_stream"].get_extra_info("socket"))
                            return await anext(response.aiter_raw())

                    async def aclose(self):
                        closes.append(asyncio.current_task())

                async def consume():
                    async with aclosing(with_heartbeats(Source(), interval=.001)) as events:
                        self.assertIs(await anext(events), HEARTBEAT)
                        parked.set()
                        await finish.wait()
                        raise OSError("first write error")

                owner = asyncio.create_task(consume())
                try:
                    await read.wait()
                    await parked.wait()
                    if exit_kind == "host":
                        owner.cancel("first host cancellation")
                    else:
                        finish.set()
                    await closing.wait()
                    owner.cancel("second cancellation")
                    await asyncio.sleep(0)
                    allow.set()
                    expected = asyncio.CancelledError if exit_kind == "host" else OSError
                    with self.assertRaisesRegex(expected, "first"):
                        await owner
                    self.assertEqual(closes, [owner])
                    self.assertEqual(sockets[0].fileno(), -1)
                    self.assertEqual((await client.get("/next")).text, "OK")
                    self.assertEqual(paths, [b"/quiet", b"/next"])
                finally:
                    allow.set()
                    finish.set()
                    if not owner.done():
                        owner.cancel()
                    await asyncio.gather(owner, return_exceptions=True)
                    for writer in writers:
                        writer.close()
