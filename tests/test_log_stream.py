"""Bounded log delivery and the console's Last-Event-ID wire contract."""

import asyncio
import os
import threading
import unittest
from datetime import UTC, datetime, timedelta
from unittest.mock import patch

import console_auth
from log_stream import BEIJING_TZ, SSELogger
from main import app
from routes import console


class DeferredLoop:
    def __init__(self):
        self.callbacks = []
        self.closed = False
        self.fail = False

    def is_closed(self):
        return self.closed

    def call_soon_threadsafe(self, callback, *args):
        if self.fail:
            raise RuntimeError("loop stopped")
        self.callbacks.append((callback, args))

    def flush(self):
        callbacks, self.callbacks = self.callbacks, []
        for callback, args in callbacks:
            callback(*args)


def sequences(queue):
    result = []
    while not queue.empty():
        result.append(queue.get_nowait()[0])
    return result


class LogBackpressureTests(unittest.TestCase):
    def test_push_uses_beijing_time_regardless_of_system_timezone(self):
        logger = SSELogger()
        utc_now = datetime(2026, 12, 24, 6, 15, 30, tzinfo=UTC)
        self.assertEqual(BEIJING_TZ.utcoffset(utc_now), timedelta(hours=8))
        with patch("log_stream.datetime") as mock_dt:
            mock_dt.now.return_value = utc_now.astimezone(BEIJING_TZ)
            logger.push("hello beijing")
        mock_dt.now.assert_called_once_with(BEIJING_TZ)
        self.assertEqual(logger.snapshot_history()[0][1], "[14:15:30] hello beijing")

    def test_inherited_logger_renews_its_epoch_once_in_new_process(self):
        logger = SSELogger()
        original = logger.epoch
        with patch("log_stream.os.getpid", return_value=os.getpid() + 1):
            inherited = logger.epoch
            self.assertNotEqual(original, inherited)
            self.assertEqual(logger.epoch, inherited)

    def test_burst_schedules_one_callback_and_keeps_latest_messages(self):
        loop = DeferredLoop()
        logger = SSELogger(max_history=3, queue_size=8)
        queue = logger.subscribe(loop)
        for index in range(2000):
            logger.push(f"message {index}")
        self.assertEqual(len(loop.callbacks), 1)
        self.assertEqual(queue.qsize(), 0)
        loop.flush()
        self.assertEqual(sequences(queue), list(range(1993, 2001)))
        self.assertEqual([seq for seq, _ in logger.snapshot_history()], [1998, 1999, 2000])

    def test_slow_subscriber_does_not_block_other_subscribers(self):
        fast, slow = DeferredLoop(), DeferredLoop()
        logger = SSELogger(queue_size=2)
        fast_queue, slow_queue = logger.subscribe(fast), logger.subscribe(slow)
        for index in range(6):
            logger.push(str(index))
            fast.flush()
            self.assertEqual(sequences(fast_queue), [index + 1])
        self.assertEqual(len(slow.callbacks), 1)
        slow.flush()
        self.assertEqual(sequences(slow_queue), [5, 6])

    def test_unsubscribe_discards_a_scheduled_batch(self):
        loop = DeferredLoop()
        logger = SSELogger()
        queue = logger.subscribe(loop)
        logger.push("before unsubscribe")
        logger.unsubscribe(queue)
        loop.flush()
        self.assertTrue(queue.empty())
        logger.push("after unsubscribe")
        self.assertFalse(loop.callbacks)

    def test_stopped_loop_does_not_prevent_later_delivery(self):
        loop = DeferredLoop()
        logger = SSELogger(queue_size=1)
        queue = logger.subscribe(loop)
        loop.closed = True
        logger.push("closed")
        loop.closed, loop.fail = False, True
        logger.push("stopped while scheduling")
        loop.fail = False
        logger.push("recovered")
        loop.flush()
        self.assertEqual(sequences(queue), [3])

    def test_multiple_batches_replace_old_queue_items_in_order(self):
        loop = DeferredLoop()
        logger = SSELogger(queue_size=2)
        queue = logger.subscribe(loop)
        for index in range(8):
            logger.push(str(index))
            loop.flush()
        self.assertEqual(sequences(queue), [7, 8])


class ThreadedLogTests(unittest.IsolatedAsyncioTestCase):
    async def test_worker_threads_preserve_sequence_on_a_live_loop(self):
        logger = SSELogger(queue_size=1000)
        queue = logger.subscribe()
        threads = [threading.Thread(target=lambda: [logger.push("worker") for _ in range(100)])
                   for _ in range(4)]
        for thread in threads:
            thread.start()
        await asyncio.to_thread(lambda: [thread.join(1) for thread in threads])
        await asyncio.sleep(0)
        self.assertFalse(any(thread.is_alive() for thread in threads))
        self.assertEqual(sequences(queue), list(range(1, 401)))


class LogReconnectHTTPTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        token = console_auth.issue_session()
        self.addCleanup(console_auth.revoke_session, token)
        self.cookie = f"{console_auth.AUTH_COOKIE}={token}".encode()

    async def retained(self, logger, tail, cursor=None):
        """Read the real GET route, disconnecting after the tail (or an idle heartbeat)."""
        headers = [(b"cookie", self.cookie)]
        if cursor is not None:
            headers.append((b"last-event-id", cursor.encode()))
        scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"},
                 "method": "GET", "scheme": "http", "http_version": "1.1",
                 "path": "/stream-logs", "query_string": b"", "headers": headers}
        done = asyncio.Event()
        start = {}
        wire = bytearray()
        end_markers = (f"] {tail}\n\n".encode(), b": keep-alive\n\n")

        async def receive():
            await done.wait()
            return {"type": "http.disconnect"}

        async def send(message):
            if message["type"] == "http.response.start":
                start.update(message)
                return
            wire.extend(message.get("body", b""))
            if wire.endswith(end_markers):
                done.set()

        with patch.object(console, "rt_logger", logger):
            await asyncio.wait_for(app(scope, receive, send), timeout=3)
        self.assertEqual(start["status"], 200)
        self.assertIn(b"text/event-stream", dict(start["headers"])[b"content-type"])
        self.assertFalse(logger._subscribers)
        self.assertTrue(wire.endswith(b"\n\n"))
        records = []
        for frame in wire.decode().split("\n\n"):
            if not frame or frame.startswith(":"):
                continue
            event_id, data = frame.splitlines()
            self.assertTrue(event_id.startswith("id: "))
            self.assertTrue(data.startswith("data: ["))
            records.append((event_id.removeprefix("id: "), data.split("] ", 1)[1]))
        return records

    async def test_restart_with_overlapping_sequences_then_same_instance_delta(self):
        old = SSELogger()
        for n in range(1, 4):
            old.push(f"old-{n}")
        old_id, _ = (await self.retained(old, "old-3"))[-1]
        old_epoch, old_seq = old_id.split(":")
        self.assertEqual(old_seq, "3")

        fresh = SSELogger()
        for n in range(1, 6):
            fresh.push(f"new-{n}")
        received = await self.retained(fresh, "new-5", old_id)
        fresh_epoch = received[-1][0].split(":")[0]
        self.assertTrue(fresh_epoch)
        self.assertNotEqual(fresh_epoch, old_epoch)
        self.assertEqual(received, [(f"{fresh_epoch}:{n}", f"new-{n}") for n in range(1, 6)])
        self.assertEqual(await self.retained(fresh, "new-5", received[2][0]), received[3:])
        self.assertEqual(await self.retained(fresh, "new-5", received[-1][0]), [])

    async def test_legacy_future_and_unusable_cursors_replay_only_retained_records(self):
        logger = SSELogger(max_history=3)
        for n in range(1, 6):
            logger.push(f"log-{n}")
        retained = await self.retained(logger, "log-5")
        self.assertEqual([msg for _, msg in retained], ["log-3", "log-4", "log-5"])
        epoch = retained[-1][0].split(":")[0]
        for cursor in ("4", f"{epoch}:6", f"{epoch}:04", f"{epoch}:", f"{epoch}:1:4",
                       f"{epoch}:" + "9" * 5000, f"{epoch}:1"):
            with self.subTest(cursor=cursor[:64]):
                self.assertEqual(await self.retained(logger, "log-5", cursor), retained)
        # A legacy reader gets new-format IDs on that first full replay; the next
        # reconnect can use the last delivered ID and no longer repeats the window.
        rolled_out = await self.retained(logger, "log-5", "4")
        logger.push("log-6")
        self.assertEqual(await self.retained(logger, "log-6", rolled_out[-1][0]),
                         [(f"{epoch}:6", "log-6")])
