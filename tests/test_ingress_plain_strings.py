"""Large wire chunks can skip general string scans without changing the upload guard."""
import unittest
from unittest.mock import patch

import request_ingress as ingress


class PlainChunkPreflight(unittest.TestCase):
    def test_large_backslash_free_wire_bytes_only(self):
        # A timing-independent work receipt; bracket/comma characters inside
        # JSON strings still do not consume the request's item/depth budget.
        for size in (16383, 16384, 16385):
            plain = b'{"x":"' + (b'[]:,{}' * size)[:size - 8] + b'"}'
            self.assertEqual(len(plain), size)
            for body, use_literal in (
                (plain, size >= 16384), (bytearray(plain), False),
                (memoryview(plain), False), (plain[:-2] + b'\\n"}', False),
            ):
                with self.subTest(size=size, body_type=type(body), use_literal=use_literal):
                    with patch.object(ingress, "_STRING_SPECIAL", wraps=ingress._STRING_SPECIAL) as general:
                        guard = ingress.JSONPreflight()
                        guard.feed(body, final=True)
                        self.assertEqual((guard.depth, guard.items), (0, 4 + (b"\\" in bytes(body))))
                    self.assertEqual(general.search.called, not use_literal)

    def test_fragment_state_limits_and_error_details_match_general_parser(self):
        # memoryview keeps the original general scanner on the very same bytes.
        pad = "这里🙂[,]".encode() * 3000
        cases = (
            ((b'["', pad, b'"]'), 100, 4),
            ((b'["\\', b'"' + pad, b'"]'), 100, 4),             # escaped quote crosses chunks
            ((b'["\\uD83D\\uD', b'E42' + pad, b'"]'), 100, 4),  # low escape crosses chunks
            ((b'["\\uD83D', b'\\uDE42' + pad + b'"]'), 100, 4),
            ((b'["\\uD83D', pad + b'"]'), 100, 4),
            ((b'["', pad, b'\\uD8'), 100, 4),
            ((b'["', pad, b'"]'), 2, 1),                       # exactly at both limits
            ((b'["', pad + b'",0]'), 2, 1),                    # one additional item
            ((b'["', pad + b'",[]]'), 100, 1),                  # one additional depth
        )

        def run(chunks, wrapper):
            guard, trace = ingress.JSONPreflight(), []
            for index, body in enumerate(chunks):
                try:
                    result = guard.feed(wrapper(body), final=index == len(chunks) - 1)
                except ingress.IngressError as exc:
                    result = (exc.status_code, exc.detail)
                trace.append((result, guard.depth, guard.items, guard.string, guard.escape,
                              bytes(guard.hex_digits), guard.unicode_left, guard.high_surrogate))
                if isinstance(result, tuple):
                    break
            return trace

        for i, (chunks, items, depth) in enumerate(cases):
            with (self.subTest(case=i), patch.object(ingress, "MAX_JSON_ITEMS", items),
                  patch.object(ingress, "MAX_JSON_DEPTH", depth)):
                self.assertEqual(run(chunks, bytes), run(chunks, memoryview))
