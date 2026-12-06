"""A JSON-per-line SSE assertion must not invent events or split JSON strings."""
import json
import unittest

import test_anti_truncation as anti
import sse_payloads as req  # 与 test_anti_truncation 的本地分帧器对照


class SSEChunkAssertions(unittest.TestCase):
    def test_literal_text_and_non_data_fields_survive_physical_line_split(self):
        for sep in ("\x85", "\u2028", "\u2029", ";"):
            value = {"choices": [{"delta": {"content": "before" + sep + "after"}}]}
            for ending in ("\r", "\n", "\r\n"):
                # JSON from commentary, event names, IDs or extensions is not an event.
                fields = [prefix + sep + 'data: {"phantom": 1}' for prefix in
                          (": comment", "id: abc", "event: status", "x-extra: note")]
                lines = [*fields, "", "data: " + json.dumps(value, ensure_ascii=False), "",
                         "data: [DONE]", ""]
                for parser in (anti, req):
                    with self.subTest(parser=parser.__name__, sep=repr(sep), ending=repr(ending)):
                        wire = ending.join(lines)
                        self.assertEqual(parser.chunks(wire), [value])
                        self.assertEqual(parser.content(wire), value["choices"][0]["delta"]["content"])

    def test_only_physical_line_starts_can_create_chunks(self):
        for sep in ("\v", "\f", "\x1c", "\x1d", "\x1e", "\x85", "\u2028", "\u2029", ";"):
            lines = [": metadata" + sep + 'data: {"phantom": 1}', "", "data: true", "", 'data: "[DONE]"', ""]
            for parser in (anti, req):
                with self.subTest(parser=parser.__name__, sep=repr(sep)):
                    self.assertEqual(parser.chunks("\r\n".join(lines)), [True, "[DONE]"])

    def test_existing_prefix_done_and_bad_json_contract_is_unchanged(self):
        # This helper describes JSON-per-line fixtures; it is not a general SSE client.
        wire = "data:{}\r\n\r\n: ignored\rdata:  null\n\ndata: [DONE]\r"
        for parser in (anti, req):
            with self.subTest(parser=parser.__name__):
                self.assertEqual(parser.chunks(wire), [None])
                self.assertEqual(parser.chunks(""), [])
                with self.assertRaises(json.JSONDecodeError):
                    parser.chunks("data: not JSON\n\n")
