"""The SSE wire framer and request observer must agree at arbitrary chunk boundaries."""
import asyncio
import codecs
import itertools
import sys
import unittest
import weakref
from unittest import mock

import request_tracking as tracking
import streaming
from response_validation import IncompleteResponseError
from streaming import sse_frames


async def chunks(parts):
    for part in parts:
        yield part


# CR followed directly by LF is *one* CRLF, not a pair of logical endings.
ENDINGS = tuple(a + b for a, b in itertools.product((b"\n", b"\r", b"\r\n"), repeat=2)
                if (a, b) != (b"\r", b"\n"))


class WireFramingTests(unittest.IsolatedAsyncioTestCase):
    async def test_all_mixed_endings_and_split_points_preserve_raw_events(self):
        for sep in ENDINGS:
            first = b": note\r\nevent: message\ndata: A" + sep
            last = b"data: B" + sep
            wire = first + last
            parts = [[wire[i:i + 1] for i in range(len(wire))]]
            parts.extend((wire[:i], wire[i:]) for i in range(len(wire) + 1))
            for cut, fragments in enumerate(parts):
                with self.subTest(separator=sep, cut=cut):
                    self.assertEqual([f async for f in sse_frames(chunks(fragments))], [first, last])

    async def test_complete_immutable_frame_is_transferred_without_a_staging_copy(self):
        for sep in (b"\n\n", b"\r\n\r\n", b"\n\r\n", b"\r\r\n"):
            frame = b"data: " + (b"x" * 256000) + sep
            with self.subTest(end=sep):
                source = chunks([b"", frame, b"data: next\n\n"])
                events = sse_frames(source, len(frame))
                self.assertIs(await anext(events), frame)
                self.assertEqual(await anext(events), b"data: next\n\n")
                await events.aclose()
                with self.assertRaises(IncompleteResponseError):
                    _ = [item async for item in sse_frames(chunks([frame]), len(frame)-1)]

    async def test_mutable_or_packed_frames_are_not_borrowed(self):
        for wrap in (bytearray, memoryview):
            raw = bytearray(b"data: original\n\n")
            events = sse_frames(chunks([wrap(raw)]))
            first = await anext(events)
            raw[:4] = b"oops"
            self.assertEqual(first, b"data: original\n\n")
            self.assertIs(type(first), bytes)
            await events.aclose()
        events = sse_frames(chunks([b"data: first\n\ndata: last\n", b"\n"]))
        self.assertEqual([item async for item in events], [b"data: first\n\n", b"data: last\n\n"])

    async def test_only_one_stream_initial_utf8_bom_is_ignored(self):
        bom, frame = codecs.BOM_UTF8, b"data: A\n\n"
        wire = bom + bom + frame + bom + frame
        for i in range(5):
            events = sse_frames(chunks([b"", wire[:i], wire[i:]]), max_frame_bytes=len(bom + frame))
            self.assertEqual([item async for item in events], [bom + frame, bom + frame])

    async def test_large_frame_slices_release_view_before_buffer_compaction(self):
        # A partial/multiple-frame chunk exercises the slice path rather than
        # bytes(buffer). Holding an exported view when compacting raises BufferError.
        large = b"data: " + b"z" * (64 * 1024) + b"\n\n"
        small = b"data: b\n\n"
        parts = [small + large + b"dat", b"a: tail\n\n"]
        events = sse_frames(chunks(parts))
        self.assertEqual(await anext(events), small)
        saved = await anext(events)
        self.assertIs(type(saved), bytes)
        self.assertEqual(await anext(events), b"data: tail\n\n")
        with self.assertRaises(StopAsyncIteration):
            await anext(events)
        self.assertEqual(saved, large)

    async def test_large_drained_staging_is_empty_while_reader_and_close_wait(self):
        head, end = b'data: {"text":"', b'"}\r\n\r\n'
        large = head + b"x" * (64 * 1024 - len(head) - len(end)) + end
        small = b": upstream is ready\n\n"
        tail = b'data: {"text":"finished"}\n\n'
        parts = (small + large[:4096], large[4096:-1], large[-1:])
        frame_bytes = streaming._frame_bytes
        for abandon in (False, True):
            with self.subTest(abandon=abandon):
                reading_tail, closing, release = (asyncio.Event() for _ in range(3))
                staged = []

                async def source():
                    try:
                        for fragment in parts:
                            yield fragment
                        reading_tail.set()
                        yield tail
                    finally:
                        closing.set()
                        await release.wait()

                def observe(buffer, start, end):
                    if end - start == len(large):
                        self.assertGreater(start, 0)  # owned slice, not bytes(buffer)
                        staged.append(buffer)
                    return frame_bytes(buffer, start, end)

                events = sse_frames(source(), max_frame_bytes=len(large))
                closer = None
                try:
                    with mock.patch.object(streaming, "_frame_bytes", side_effect=observe):
                        self.assertEqual(await anext(events), small)
                        self.assertEqual(await anext(events), large)
                    self.assertFalse(reading_tail.is_set())
                    self.assertEqual(len(staged), 1)
                    self.assertEqual(len(staged[0]), 0, "staged bytes held across backpressure")
                    if not abandon:
                        self.assertEqual(await anext(events), tail)
                    closer = asyncio.create_task(events.aclose())
                    await asyncio.wait_for(closing.wait(), 2)
                    self.assertFalse(closer.done())
                    self.assertEqual(reading_tail.is_set(), not abandon)
                    if abandon:
                        self.assertEqual(len(staged[0]), 0, "staged bytes held across close")
                finally:
                    release.set()
                    if closer is not None:
                        await asyncio.wait_for(closer, 2)
                    else:
                        await events.aclose()

        with self.assertRaisesRegex(IncompleteResponseError, "超过字节上限"):
            _ = [event async for event in sse_frames(chunks(parts), max_frame_bytes=len(large) - 1)]

    async def test_large_frame_compacts_only_a_bounded_suffix_before_yield(self):
        large = b'data: {"text":"' + b"x" * (64 * 1024) + b'"}\r\n\r\n'
        usage = b'data: {"usageMetadata":{"totalTokenCount":12}}\r\n\r\n'
        longer = b'data: {"text":"' + b"y" * (24 * 1024) + b'"}\r\n\r\n'
        frame_bytes = streaming._frame_bytes
        for tail, cut in ((usage, 17), (usage, len(usage)), (longer, 16 * 1024), (longer, 16 * 1024 + 1)):
            for abandon in (False, True):
                with self.subTest(cut=cut, abandon=abandon):
                    prefix = tail[:cut]
                    expected_size = cut if cut <= 16 * 1024 else len(large) + cut
                    staged = []
                    pulling, closing, release = (asyncio.Event() for _ in range(3))

                    async def source():
                        try:
                            yield large[:4096]
                            yield large[4096:] + prefix
                            pulling.set()
                            yield tail[cut:]
                        finally:
                            closing.set()
                            await release.wait()

                    def observe(buffer, start, end):
                        staged.append(buffer)
                        return frame_bytes(buffer, start, end)

                    events = sse_frames(source(), max_frame_bytes=len(large))
                    closer = None
                    try:
                        with mock.patch.object(streaming, "_frame_bytes", side_effect=observe):
                            self.assertEqual(await anext(events), large)
                        self.assertFalse(pulling.is_set())
                        self.assertEqual(len(staged[0]), expected_size)
                        self.assertTrue(staged[0].endswith(prefix))
                        if not abandon:
                            self.assertEqual(await anext(events), tail)
                        closer = asyncio.create_task(events.aclose())
                        await asyncio.wait_for(closing.wait(), 2)
                        self.assertFalse(closer.done())
                        self.assertEqual(pulling.is_set(), not abandon and cut < len(tail))
                        if abandon:
                            self.assertEqual(len(staged[0]), expected_size)
                    finally:
                        release.set()
                        if closer is not None:
                            await asyncio.wait_for(closer, 2)
                        else:
                            await events.aclose()

        # A valid next frame still has to fit the same local wire budget.
        next_frame = large.replace(b'"}', b'x"}', 1)
        events = sse_frames(chunks((large[:4096], large[4096:] + next_frame[:17], next_frame[17:])),
                            max_frame_bytes=len(large))
        self.assertEqual(await anext(events), large)
        with self.assertRaisesRegex(IncompleteResponseError, "超过字节上限"):
            await anext(events)

    async def test_last_fragment_is_not_held_during_another_pull_or_owned_close(self):
        raw = b"data: " + b"x" * (64 * 1024)
        seen, refs = [], []

        def fragment():
            view = memoryview(raw)
            refs.append(weakref.ref(view))
            return view

        class Source:
            async def __aiter__(self):
                yield fragment()
                seen.append(refs[0]() is None)
                yield b"\r\r"

            async def aclose(self):
                seen.append(refs[0]() is None)

        self.assertEqual([frame async for frame in sse_frames(Source())], [raw + b"\r\r"])
        self.assertEqual(seen, [True, True])

    async def test_fast_immutable_input_is_not_kept_through_close_or_rejection(self):
        frame = b"data: " + b"z" * (64 * 1024) + b"\n\n"
        for valid in (False, True):
            with self.subTest(valid=valid):
                seen = []

                class Source:
                    def __aiter__(self):
                        return self

                    async def __anext__(self):
                        return frame

                    async def aclose(self):
                        seen.append(sys.getrefcount(frame))

                source = Source()
                original = sys.getrefcount(frame)
                events = sse_frames(source, max_frame_bytes=len(frame) - int(not valid))
                if valid:
                    self.assertIs(await anext(events), frame)
                    await events.aclose()
                else:
                    with self.assertRaisesRegex(IncompleteResponseError, "超过字节上限"):
                        await anext(events)
                self.assertEqual(seen, [original])

    async def test_final_event_and_discarded_tails_release_staging_before_close(self):
        small = b": ready\n\n"
        prefix = b"data: " + b"z" * (64 * 1024)
        for tail, limit, result in ((prefix + b"\r\r", len(prefix) + 2, "ok"),
                                    (prefix + b"\r\n\r", len(prefix) + 3, "ok"),
                                    (prefix + b"\r", len(prefix) + 1, "incomplete"),
                                    (prefix + b"\r\r", len(prefix) + 1, "oversize"),
                                    (b" \t\x0b\x0c" * 16384, len(prefix), "empty")):
            with self.subTest(result=result, ending=tail[-3:]):
                refs, close_sizes = [], []

                class Staging(bytearray):
                    def __init__(self):
                        super().__init__()
                        refs.append(weakref.ref(self))

                class Source:
                    def __aiter__(self):
                        return chunks((small + tail[:1024], tail[1024:]))

                    async def aclose(self):
                        close_sizes.append(len(refs[0]() or b""))

                events = sse_frames(Source(), max_frame_bytes=limit)
                with mock.patch.object(streaming, "bytearray", new=Staging, create=True):
                    self.assertEqual(await anext(events), small)
                    if result == "ok":
                        self.assertEqual(await anext(events), tail)
                        staged_at_delivery = len(refs[0]() or b"")
                        await events.aclose()  # the client can pause/leave at this yield
                        self.assertEqual(staged_at_delivery, 0)
                    elif result == "empty":
                        with self.assertRaises(StopAsyncIteration):
                            await anext(events)
                    else:
                        message = "完整结束前断开" if result == "incomplete" else "超过字节上限"
                        with self.assertRaisesRegex(IncompleteResponseError, message):
                            await anext(events)
                    self.assertEqual(close_sizes, [0])

    async def test_single_crlf_is_not_a_blank_line(self):
        with self.assertRaises(IncompleteResponseError):
            _ = [f async for f in sse_frames(chunks([b"data: unfinished\r", b"\n"]))]

    async def test_trailing_cr_waits_for_optional_lf_then_delivers_without_extra_read(self):
        requested_lf = asyncio.Event()
        release_lf = asyncio.Event()
        keep_open = asyncio.Event()
        closed = asyncio.Event()

        async def source():
            try:
                yield b"data: partial\n\r"
                requested_lf.set()
                await release_lf.wait()
                yield b"\n"
                await keep_open.wait()
            finally:
                closed.set()

        events = sse_frames(source())
        first = asyncio.create_task(anext(events))
        try:
            await asyncio.wait_for(requested_lf.wait(), 1)
            self.assertFalse(first.done())
            release_lf.set()
            self.assertEqual(await asyncio.wait_for(first, 1), b"data: partial\n\r\n")
        finally:
            release_lf.set()
            if not first.done():
                first.cancel()
                await asyncio.gather(first, return_exceptions=True)
            await events.aclose()
        self.assertTrue(closed.is_set())

    async def test_limit_includes_all_separator_bytes_even_across_chunks_and_eof(self):
        frame = b"1234\n\r"
        exact = [f async for f in sse_frames(chunks([frame, b""]), len(frame))]
        self.assertEqual(exact, [frame])
        for parts in ([frame], [frame[:4], frame[4:]], [frame, b"\n"]):
            with self.subTest(parts=parts), self.assertRaises(IncompleteResponseError):
                _ = [f async for f in sse_frames(chunks(parts), len(b"".join(parts)) - 1)]


class ReplayDispatchTests(unittest.TestCase):
    def test_data_only_view_preserves_fields_and_line_boundaries_without_json_reencoding(self):
        from replay_event import ReplayEvent, data_only_frame

        # A bare CR followed by metadata then an LF-only empty line must
        # remain two line breaks after the metadata is removed.
        raw = ('id: receipt:0\n: keep-alive\r\nevent: message\n'
               'data:  {\rdata\rdata:"text":"中文\u2028🌱"}\rretry: 2\n\n')
        projected = data_only_frame(raw)
        self.assertEqual(projected, 'data:  {\rdata: \rdata: "text":"中文\u2028🌱"}\r\n\n')
        self.assertEqual(data_only_frame(raw.encode()), projected.encode())
        self.assertEqual(ReplayEvent(projected).data(), ReplayEvent(raw).data())

    def test_standard_data_only_frame_is_reused_without_copy_for_either_reader(self):
        from replay_event import data_only_frame

        standard = 'data: {"inlineData":{"data":"' + "A" * (2 * 1024 * 1024) + '"}}\r\n\r\n'
        for frame in (standard, standard.encode()):
            self.assertIs(data_only_frame(frame), frame)

    def test_sdk_view_pads_only_a_single_exact_empty_data_value(self):
        from replay_event import ReplayEvent, data_only_frame

        for field in ('data', 'data:', 'data: '):
            for ending in ('\r', '\n', '\r\n'):
                raw = ending.join((': upstream keepalive', 'id: upstream', field, '', ''))
                with self.subTest(raw=raw):
                    self.assertEqual(data_only_frame(raw), '\n\n')
                    self.assertEqual(data_only_frame(raw.encode()), b'\n\n')

        for raw in ('data:  \n\n', 'data:\t\n\n', 'data: [DONE]\n\n', 'data:\ndata: \n\n'):
            with self.subTest(raw=raw):
                projected = data_only_frame(raw)
                event = ReplayEvent(projected)
                self.assertTrue(event.has_data)
                self.assertEqual(event.data(), ReplayEvent(raw).data())
                self.assertEqual(data_only_frame(raw.encode()), projected.encode())

    def test_data_bearing_dispatch_owns_the_only_server_cursor(self):
        from replay_event import ReplayEvent

        for newline in ("\r", "\n", "\r\n"):
            with self.subTest(newline=newline):
                raw = newline.join(["id: stale-before", "", ": wait", "", "", "event: issue",
                                    'data: {"error":', 'data: {"code":503}}', "id: stale-in",
                                    "", ": tail", "id: stale-after", "", ""])
                event = ReplayEvent(raw)
                self.assertEqual(event.error(), {"code": 503})
                self.assertEqual(event.with_id("rid:0"), newline.join([
                    "", ": wait", "", "", "id: rid:0\nevent: issue", 'data: {"error":',
                    'data: {"code":503}}', "", ": tail", "", ""]))

    def test_two_data_dispatches_in_one_item_never_become_a_joined_payload(self):
        from replay_event import ReplayEvent

        for first in ("data", "data:", 'data: {"error":'):
            with self.subTest(first=first), self.assertRaisesRegex(ValueError, "多个 SSE 事件"):
                ReplayEvent(first + '\n\r\n: intermediate\r\n\rdata: {"code":503}}\n\n')


class ObserverFramingTests(unittest.TestCase):
    def test_bytewise_events_match_wire_including_bare_cr_at_eof(self):
        first = b'data: {"choices":[{"delta":{"content":"ab"}}]}'
        last = b'data: {"choices":[{"delta":{"content":"c"}}]}'
        for sep in ENDINGS:
            with self.subTest(separator=sep):
                trace = tracking.RequestTrace("/v1/chat/completions")
                observer = tracking.PayloadObserver(trace)
                wire = first + sep + last + sep
                for i in range(len(wire)):
                    observer.feed(wire[i:i + 1])
                observer.feed(b"", final=True)
                self.assertEqual(trace.data["generated_frames"], 2)
                self.assertEqual(trace.data["content_chars"], 3)
                self.assertEqual(trace.data["generated_bytes"], len(wire))

    def test_oversized_mixed_event_does_not_swallow_following_data(self):
        for sep in ENDINGS:
            with self.subTest(separator=sep):
                trace = tracking.RequestTrace("/v1/messages")
                observer = tracking.PayloadObserver(trace)
                oversized = b"data: " + b"a" * 1024 + sep
                ok = b'data: {"choices":[{"delta":{"content":"ok"}}]}' + sep
                with mock.patch.object(tracking, "MAX_INSPECTION_BYTES", len(ok)):
                    for part in (oversized[:-2], oversized[-2:-1], oversized[-1:], ok):
                        observer.feed(part)
                    observer.feed(b"", final=True)
                self.assertEqual(trace.data["generated_frames"], 1)
                self.assertEqual(trace.data["inspection_skipped_bytes"], len(oversized))
                self.assertEqual(trace.data["content_chars"], 2)
