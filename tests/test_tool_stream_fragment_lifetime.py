"""Parsed SDK fragments must not be retained by a long-lived unfinished call."""
import gc
import json
import tracemalloc
import unittest
import weakref
from unittest.mock import patch

import tool_stream

from response_validation import ToolStreamError
from test_tool_stream_deadline import call, chunk, fragment, parts
from tool_stream import ToolStreamAssembler, _Arguments


class HeaderFragmentLifetime(unittest.TestCase):
    def test_consumed_wrappers_can_be_collected_before_close_without_changing_wire_values(self):
        expected = {f"row{i}": f"值 {i}" for i in range(1400)}
        signature = b"\xff\x00original"
        header = call(name="read", will_continue=True,
                      partial_args=[fragment(f"$.{key}", value) for key, value in expected.items()])
        header.thought_signature = signature
        refs = [weakref.ref(item) for item in header.function_call.partial_args]
        stream = ToolStreamAssembler()
        self.assertEqual(parts(stream.restore_sdk(chunk(header))), [])
        start_bytes = stream.bytes
        self.assertGreater(start_bytes, len(expected))
        # The provider/caller still owns its wrappers; no destructive clear.
        self.assertEqual(header.function_call.partial_args[-1].string_value, expected["row1399"])
        self.assertIsNone(header.function_call.id)
        del header
        gc.collect()
        self.assertEqual(sum(ref() is not None for ref in refs), 0)

        close = call(id="late-id", will_continue=False, partial_args=[fragment("$.last", "✓")])
        delivered, = parts(stream.restore_sdk(chunk(close, finish="STOP")))
        stream.validate_end()
        fc = delivered.function_call
        expected["last"] = "✓"
        self.assertEqual(json.dumps(fc.args, ensure_ascii=False).encode(),
                         json.dumps(expected, ensure_ascii=False).encode())
        self.assertEqual((fc.name, fc.id, delivered.thought_signature), ("read", "late-id", signature))
        self.assertIsNone(fc.partial_args)
        self.assertIsNone(fc.will_continue)
        self.assertGreater(stream.bytes, start_bytes)  # Release lifetime, not the cumulative budget.
        self.assertEqual(close.function_call.partial_args[0].string_value, "✓")

    def test_completed_sibling_keeps_only_its_ordered_materialized_call(self):
        stream = ToolStreamAssembler()
        first = call(id="summary", name="write_document", will_continue=True,
                     partial_args=[fragment("$.text", "Summary ", continuing=True)])
        second = call(id="detail", name="write_document", will_continue=True,
                      partial_args=[fragment("$.sections[0].text", "项目复核", continuing=True)])
        first.thought_signature, second.thought_signature = b"summary signature", b"detail signature"
        self.assertEqual(parts(stream.restore_sdk(chunk(first, second))), [])
        charged = stream.bytes
        # Keep witnesses, not the builder/header being tested. The source
        # still owns its input and the completed result keeps its metadata.
        blocked = stream.active[0]["detail"]
        header_ref, builder_ref = weakref.ref(blocked.part), weakref.ref(blocked.arguments)

        close_second = call(id="detail", will_continue=False, partial_args=[
            fragment("$.sections[0].text", " complete"), fragment("$.file", "detail.txt")])
        self.assertEqual(parts(stream.restore_sdk(chunk(close_second))), [])
        pending, completed = stream.queues[0]
        self.assertEqual(list(stream.active[0]), ["summary"])
        held_builder = pending.arguments
        self.assertTrue(held_builder.root)
        self.assertIsNone(header_ref())
        self.assertIsNone(builder_ref())
        self.assertEqual(second.function_call.partial_args[0].string_value, "项目复核")
        self.assertEqual(completed.part.function_call.args,
                         {"sections": [{"text": "项目复核 complete"}], "file": "detail.txt"})
        self.assertGreater(stream.bytes, charged)
        charge_after_second = stream.bytes

        close_first = call(id="summary", will_continue=False, partial_args=[fragment("$.text", "ready")])
        delivered = parts(stream.restore_sdk(chunk(close_first, finish="STOP")))
        self.assertEqual([part.function_call.id for part in delivered], ["summary", "detail"])
        self.assertEqual([part.thought_signature for part in delivered], [b"summary signature", b"detail signature"])
        self.assertEqual(delivered[0].function_call.args, {"text": "Summary ready"})
        self.assertIs(delivered[1], completed.part)
        self.assertFalse(held_builder.root)  # A caller-held builder is emptied on completion.
        self.assertGreater(stream.bytes, charge_after_second)
        self.assertEqual(stream.calls, 2)
        stream.validate_end()


class IncrementalArrayAssembly(unittest.TestCase):
    def test_large_reverse_array_needs_only_its_ordered_output(self):
        args = _Arguments()
        n = 8192
        for i in reversed(range(n)):
            args.add(fragment(f"$.page[{i}]", bool(i % 2), kind="bool_value"))
        tracemalloc.start()
        try:
            result = args.finish()
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()
        self.assertEqual(result, {"page": [bool(i % 2) for i in range(n)]})
        # Includes the output list, but not sorted keys + a boxed range copy.
        self.assertLess(peak, n * 24)

    def test_reject_outer_gap_before_visiting_an_incomplete_nested_string(self):
        for indexes in ((0, 2), (2, 1), (65535,)):
            with self.subTest(indexes=indexes):
                args = _Arguments()
                for i in indexes:
                    args.add(fragment(f"$.rows[{i}].value", "unfinished", continuing=True))
                with self.assertRaisesRegex(ToolStreamError, "数组存在缺失元素"):
                    args.finish()


class IncrementalStringAssembly(unittest.TestCase):
    def test_only_exact_ascii_skips_the_surrogate_scan(self):
        class Text(str):
            def isascii(self):
                raise AssertionError("subclass cannot opt out of validation")

        ascii_value = "line\n\x00\x7f" * 2048
        with patch.object(tool_stream, "_SURROGATES", wraps=tool_stream._SURROGATES) as regex:
            self.assertIs(tool_stream._normalize_string(ascii_value), ascii_value)
            regex.search.assert_not_called()
            for value in ("文", Text("ascii"), "\ud83d\ude3a", Text("\ud800")):
                if value == "\ud800":
                    with self.assertRaisesRegex(ToolStreamError, "未配对"):
                        tool_stream._normalize_string(value)
                else:
                    self.assertEqual(tool_stream._normalize_string(value),
                                     "😺" if value == "\ud83d\ude3a" else value)
                regex.search.assert_called_with(value)
