import asyncio
from enum import IntEnum
import json
import sys
import threading
from unittest import IsolatedAsyncioTestCase, mock

import json_encoding as encoding


def logprobs(n):
    return {"tokens": [{"text": '中文"🙂', "bytes": [117, 118, 119], "prob": -0.2,
                        "alternatives": [{"text": "ok", "prob": -0.4}]} for _ in range(n)]}


class DenseSizing(IsolatedAsyncioTestCase):
    async def test_dense_job_yields_to_ready_loop_work_and_uses_exact_canonical_size(self):
        payload = logprobs(1400)
        expected = len(json.dumps(payload, ensure_ascii=False).encode())
        entered, release = threading.Event(), threading.Event()
        loop_thread = threading.get_ident()
        exact = encoding.encoded_json_size

        def measure(value):
            self.assertNotEqual(threading.get_ident(), loop_thread)
            entered.set()
            if not release.wait(2):
                raise AssertionError("event loop blocked")
            return exact(value)

        with mock.patch.object(encoding, "encoded_json_size", measure):
            task = asyncio.create_task(encoding.json_size_offloop(payload))
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait, 1))
            finally:
                release.set()
            self.assertEqual(await task, expected)

    async def test_cancelled_worker_keeps_reservation_and_saturated_count_stays_cooperative(self):
        one = threading.BoundedSemaphore(1)
        entered, release = threading.Event(), threading.Event()
        actual = encoding.encoded_json_size
        payload = logprobs(500)

        def measure(value):
            entered.set()
            if not release.wait(2):
                raise AssertionError("worker release timed out")
            return actual(value)

        with mock.patch.object(encoding, "_SIZE_WORKERS", one), \
             mock.patch.object(encoding, "encoded_json_size", side_effect=measure) as worker:
            waiting = asyncio.create_task(encoding.json_size_offloop(payload))
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait, 1))
                waiting.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await waiting
                next_job = asyncio.create_task(encoding.json_size_offloop(payload))
                await asyncio.sleep(0)
                self.assertFalse(next_job.done())
                self.assertEqual(await next_job, len(json.dumps(payload, ensure_ascii=False).encode()))
                self.assertEqual(worker.call_count, 1)
            finally:
                release.set()
            self.assertTrue(await asyncio.to_thread(one.acquire, True, 1))
            one.release()

    def test_preflight_stops_at_wide_container_without_iterating_the_entire_tree(self):
        class Wide(list):
            def __iter__(self):
                raise AssertionError("eager scan of oversized container")

        self.assertFalse(encoding._small_size_job({"nested": Wide([0] * 300)}))
        self.assertTrue(encoding._small_size_job({"small": (True, 1.2, None)}))


class IntegerFragments(IsolatedAsyncioTestCase):
    def test_only_exact_integer_values_bypass_the_generic_encoder(self):
        class Tagged(int):
            def __str__(self):
                raise AssertionError("an int subclass must keep the standard JSON policy")

            __repr__ = __str__

        class Code(IntEnum):
            OK = 200

        values = [None, False, True, -13, 0, 2 ** 80, Tagged(6), Code.OK, 0.0, -0.0]
        value = {17: values}
        options = dict(compact=True, allow_nan=False, sort_keys=True)
        with mock.patch.object(encoding.json, "dumps", wraps=json.dumps) as generic:
            parts = list(encoding.iter_json_bytes(value, **options))
        self.assertEqual(parts, [
            b"{", b'"17"', b":", b"[", b"null", b",", b"false", b",", b"true", b",",
            b"-13", b",", b"0", b",", b"1208925819614629174706176", b",", b"6", b",", b"200",
            b",", b"0.0", b",", b"-0.0", b"]", b"}",
        ])
        # Numeric *keys*, int subclasses (including IntEnum), and floats still
        # go through JSONEncoder; bool is not an integer when emitted as JSON.
        self.assertEqual([(type(call.args[0]), int(call.args[0])) for call in generic.call_args_list],
                         [(int, 17), (Tagged, 6), (Code, 200), (float, 0.0), (float, -0.0)])

    def test_integer_digit_limit_keeps_partial_output_and_encoder_error(self):
        limit = sys.get_int_max_str_digits()
        if not 0 < limit <= 10000:
            self.skipTest("requires the interpreter's usual bounded decimal conversion")
        inside = -(10 ** (limit - 1))
        self.assertEqual(list(encoding.iter_json_bytes(inside)), [json.dumps(inside).encode()])
        outside = inside * -10
        with self.assertRaises(ValueError) as expected:
            json.dumps(outside)
        for value in (outside, -outside):
            parts = encoding.iter_json_bytes([1, value], compact=True)
            self.assertEqual([next(parts) for _ in range(3)], [b"[", b"1", b","])
            with self.assertRaises(ValueError) as caught:
                next(parts)
            self.assertEqual(str(caught.exception), str(expected.exception))

    async def test_integer_dense_cooperative_payload_preserves_exact_buffer_limit(self):
        from resumable import ResumableBuffer

        payload = {"token_bytes": [0, 127, 128, 255] * 300, "usage": {"prompt_tokens": 13}}
        hint = "1.5"
        charge = len(json.dumps(payload, ensure_ascii=False).encode()) + len(hint)
        slot = threading.BoundedSemaphore(1)
        with slot, mock.patch.object(encoding, "_SIZE_WORKERS", slot):
            for budget in (charge, charge - 1):
                buf = ResumableBuffer("integer-quota", kind="json")
                buf.max_buffer_bytes = budget
                bill = []
                buf._account_bytes = lambda count, terminal: bill.append((count, terminal)) or True
                task = asyncio.create_task(buf.finish("error", payload=payload, status_code=429, retry_after=hint))
                await asyncio.sleep(0)
                self.assertFalse(task.done())
                self.assertTrue(await task)
                if budget == charge:
                    self.assertIs(buf.payload, payload)
                    self.assertEqual((buf.status_code, buf.json_retry_after, buf.bytes_stored), (429, hint, charge))
                    self.assertEqual(bill, [(charge, False)])
                else:
                    self.assertEqual((buf.status_code, buf.json_retry_after, buf.payload["error"]["type"]),
                                     (503, None, "buffer_capacity"))
                    self.assertEqual(bill, [(buf.bytes_stored, True)])
