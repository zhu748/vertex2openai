"""Do not retain the parsed native response tree across downstream backpressure."""
import json
import weakref
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch

from upstreams import native_passthrough as native


class ParsedTree(dict):
    pass


class Wire:
    def __init__(self, *frames):
        self.frames = frames

    async def aiter_bytes(self):
        for frame in self.frames:
            yield frame


class FrameLifetime(IsolatedAsyncioTestCase):
    async def test_only_intentional_state_survives_a_frame_and_following_comment(self):
        first = (b'data: {"candidates":[{"content":{"parts":[{"text":"reply"}]},'
                 b'"finishReason":"STOP"}],"usageMetadata":{"totalTokenCount":1}}\r\n\r\n')
        heartbeat = b": heartbeat\n\n"
        refs = []
        original = json.loads

        def tracked(raw):
            obj = ParsedTree(original(raw))
            refs.append(weakref.ref(obj))
            return obj

        state = native._NativeStreamState()
        source = native._native_sse_frames(Wire(first, heartbeat), state=state)
        self.addAsyncCleanup(source.aclose)
        with patch.object(native.json, "loads", tracked):
            self.assertEqual(await anext(source), first)
            self.assertIsNone(refs[0]())
            self.assertEqual(state.usage, {"totalTokenCount": 1})
            self.assertEqual(await anext(source), heartbeat)
            with self.assertRaises(StopAsyncIteration):
                await anext(source)

    async def test_large_one_line_inspection_preserves_wire_and_releases_decoded_tree(self):
        usage = {"promptTokenCount": 4, "candidatesTokenCount": 12, "totalTokenCount": 16}

        def response(report):
            return {"candidates": [{"content": {"parts": [{"text": report}]}, "finishReason": "STOP"}],
                    "usageMetadata": usage}

        def encode(report):
            return json.dumps(response(report), ensure_ascii=False, separators=(",", ":")).encode("utf-8")

        boundary_chars = 64 * 1024 - len(b"data: \n\n") - len(encode(""))
        report = ("An ordinary report on changing climate conditions. " * 1600)[:boundary_chars]
        mixed = report + " 日照 ☀️\n"
        raw, unicode_wire = encode(report), encode(mixed)
        heartbeat = b": provider idle\n\n"
        cases = (
            ("below threshold", b"data: " + encode(report[:-1]) + b"\n\n", report[:-1], bytes),
            ("exact threshold", b"data: " + raw + b"\n\n", report, str),
            ("Unicode CRLF", b"data: " + unicode_wire + b"\r\n\r\n", mixed, str),
            ("two data lines", b"data: {\r\ndata: " + raw[1:] + b"\r\n\r\n", report, bytes),
            ("interior comment", b"data: " + raw + b"\r\n: note\r\n\r\n", report, bytes),
            ("extra space", b"data:  " + raw + b"\r\n\r\n", report, bytes),
            ("UTF-8 BOM", b"data: \xef\xbb\xbf" + raw + b"\r\n\r\n", report, bytes),
            ("UTF-16 data", b"data: " + raw.decode("ascii").encode("utf-16-le") + b"\r\n\r\n", report, bytes),
        )
        loads = json.loads
        for shape, frame, report_text, encoding_type in cases:
            with self.subTest(shape=shape):
                parsed = []

                def tracked(data):
                    tree = ParsedTree(loads(data))
                    self.assertEqual(tree, response(report_text))
                    parsed.append((type(data), weakref.ref(tree)))
                    return tree

                state = native._NativeStreamState()
                source = native._native_sse_frames(Wire(frame[:1024], frame[1024:-1], frame[-1:], heartbeat), state=state)
                try:
                    with patch.object(native.json, "loads", tracked):
                        self.assertEqual(await anext(source), frame)
                        self.assertEqual(len(parsed), 1)
                        self.assertIs(parsed[0][0], encoding_type)
                        self.assertIsNone(parsed[0][1]())
                        self.assertEqual(state.usage, usage)
                        self.assertEqual(await anext(source), heartbeat)
                        with self.assertRaises(StopAsyncIteration):
                            await anext(source)
                finally:
                    await source.aclose()
