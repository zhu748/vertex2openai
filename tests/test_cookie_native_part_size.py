"""Cookie native Parts keep the exact JSON byte budget for large values."""

import base64
import io
import json
import random
import unittest
import weakref
from unittest.mock import patch

from PIL import Image

from upstreams import cookie_native


_CHUNK_CHARS = 64 * 1024
_REPORT = "Report section summary with dates and numbers 0123456789. " * 2500


def _wire_size(value):
    return len(json.dumps(value, ensure_ascii=False).encode("utf-8"))


class CookieNativePartSizeTests(unittest.TestCase):
    def test_long_text_and_nested_tool_arguments_match_the_standard_encoder(self):
        for chars in (_CHUNK_CHARS - 1, _CHUNK_CHARS, _CHUNK_CHARS + 1, len(_REPORT)):
            with self.subTest(chars=chars):
                part = {"text": _REPORT[:chars]}
                self.assertEqual(cookie_native._part_json_size(part), _wire_size(part))

        for inserted in ('"quoted"', r"C:\Report\Summary.txt", "\n\t", "résumé 中文", "\x7f"):
            with self.subTest(inserted=inserted):
                # Put mixed content on the old chunk boundary inside a nested argument.
                note = _REPORT[:_CHUNK_CHARS - 1] + inserted + _REPORT[_CHUNK_CHARS - 1:]
                part = {"functionCall": {"name": "store_report", "args": {
                    "reports": [{"text": _REPORT}, {"text": note}], "final": True, "revision": 2
                }}}
                self.assertEqual(cookie_native._part_json_size(part), _wire_size(part))

    def test_ascii_tool_batch_is_charged_without_an_encoded_copy(self):
        # Observe the encoder result, not the application values. Non-ASCII
        # text (including invalid surrogates) must still take strict UTF-8.
        dumps = json.dumps
        encoded = []

        class ObservedJSON(str):
            def encode(self, encoding="utf-8", errors="strict"):
                encoded.append(self.isascii())
                return super().encode(encoding, errors)

        lead = {"functionCall": {"name": "catalog", "args": {"paths": ["src/notes"] * 8000}},
                "thoughtSignature": "AQI="}
        sibling = {"functionCall": {"id": "b", "name": "report", "args": {"summary": '"\n' * 40000}}}
        parts = [lead, sibling]
        wire_size = sum(map(_wire_size, parts))
        with patch.object(cookie_native.json, "dumps", lambda *a, **kw: ObservedJSON(dumps(*a, **kw))):
            for retain in (True, False):
                assembler = cookie_native.NativeAssembler("model", retain_parts=retain, max_response_bytes=wire_size)
                self.assertIs(assembler.feed("native_parts", parts), parts)
                self.assertEqual(assembler.response_bytes, wire_size)
            self.assertEqual(encoded, [])
            self.assertEqual(cookie_native._part_json_size({"text": "茶"}), 15)
            with self.assertRaises(UnicodeEncodeError):
                cookie_native._part_json_size({"text": "\ud800"})
            self.assertEqual(encoded, [False, False])

    def test_long_string_subclass_still_uses_its_original_slices(self):
        slices = []

        class Report(str):
            def __getitem__(self, index):
                slices.append(index)
                return super().__getitem__(index)

        part = {"text": Report(_REPORT[:_CHUNK_CHARS + 1])}
        self.assertEqual(cookie_native._part_json_size(part), _wire_size(part))
        self.assertEqual(slices, [slice(0, _CHUNK_CHARS), slice(_CHUNK_CHARS, 2 * _CHUNK_CHARS)])

    def test_long_unicode_slice_is_released_before_its_utf8_encoding(self):
        slices = []
        dumps = json.dumps

        class Slice(str):
            pass

        class Report(str):
            def __getitem__(self, index):
                value = Slice(super().__getitem__(index))
                slices.append(weakref.ref(value))
                return value

        class ObservedJSON(str):
            def encode(self, encoding="utf-8", errors="strict"):
                self_test.assertIsNone(slices[-1]())
                return super().encode(encoding, errors)

        self_test = self
        part = {"text": Report("说明" * _CHUNK_CHARS)}
        expected = _wire_size(part)
        with patch.object(cookie_native.json, "dumps", lambda *a, **kw: ObservedJSON(dumps(*a, **kw))):
            self.assertEqual(cookie_native._part_json_size(part), expected)
        self.assertEqual(len(slices), 2)

    def test_real_png_keeps_the_exact_cumulative_budget_and_part_identity(self):
        # Local deterministic pixels produce a valid PNG whose base64 crosses the cutoff.
        pixels = random.Random(42).randbytes(256 * 256)
        with Image.frombytes("L", (256, 256), pixels) as image, io.BytesIO() as buffer:
            image.save(buffer, format="PNG")
            encoded = base64.b64encode(buffer.getvalue()).decode("ascii")
        self.assertGreater(len(encoded), _CHUNK_CHARS)
        image_part = {"inlineData": {"mimeType": "image/png", "data": encoded}}
        self.assertEqual(cookie_native._part_json_size(image_part), _wire_size(image_part))
        intro = {"text": "Here is the completed chart."}
        group = [image_part, {"text": "The chart shows the annual figures."}]
        exact_cap = sum(_wire_size(part) for part in (intro, *group))

        for retain in (False, True):
            with self.subTest(retain_parts=retain):
                exact = cookie_native.NativeAssembler(
                    "image-model", retain_parts=retain, max_response_bytes=exact_cap)
                self.assertIs(exact.feed("native_part", intro), intro)
                self.assertIs(exact.feed("native_parts", group), group)
                self.assertEqual(exact.response_bytes, exact_cap)
                self.assertEqual(exact.last_parts_bytes, _wire_size(group))
                self.assertEqual(exact.part_count, 3)
                self.assertEqual(exact.parts, [intro, *group] if retain else [])

                short = cookie_native.NativeAssembler(
                    "image-model", retain_parts=retain, max_response_bytes=exact_cap - 1)
                self.assertIs(short.feed("native_part", intro), intro)
                with self.assertRaises(cookie_native.NativeBridgeError) as error:
                    short.feed("native_parts", group)
                self.assertEqual(error.exception.code, 502)
                self.assertEqual(short.response_bytes, _wire_size(intro))
                self.assertEqual(short.last_parts_bytes, _wire_size([intro]))
                self.assertEqual(short.part_count, 1)
                self.assertEqual(short.parts, [intro] if retain else [])
