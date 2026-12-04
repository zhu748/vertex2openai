"""The private function's text decoder keeps Unicode state across argument fragments."""
import unittest
from unittest.mock import patch

import anti_truncation as at


class PrivateTextUnicode(unittest.TestCase):
    def test_only_exact_ascii_with_no_pending_pair_skips_the_scan(self):
        class Text(str):
            def isascii(self):
                raise AssertionError("a subclass cannot choose the fast path")

        decoder = at.TextDecoder("owned")
        for text, scanned in (("", False), ("\t" + "notes. " * 4096, False), ("résumé", True),
                              ("目录🌳", True), (Text("notes"), True)):
            with self.subTest(kind=type(text), length=len(text)), patch.object(
                at, "_SURROGATE_RE", wraps=at._SURROGATE_RE
            ) as check:
                self.assertIs(decoder._unicode(text), text)
                self.assertEqual(check.search.call_count, int(scanned))

    def test_pending_high_survives_empty_but_not_ascii(self):
        for closing, expected in (("\ude80 next", "🚀 next"), ("ASCII", None), ("中文", None)):
            with self.subTest(closing=ascii(closing)):
                decoder = at.TextDecoder("owned")
                self.assertEqual(decoder._unicode("start \ud83d"), "start ")
                self.assertEqual(decoder._unicode(""), "")
                self.assertEqual(decoder.pending_high, "\ud83d")
                if expected is None:
                    with self.assertRaisesRegex(at.AntiTruncationError, "无效的 Unicode 代理项"):
                        decoder._unicode(closing)
                else:
                    self.assertEqual(decoder._unicode(closing), expected)
                self.assertEqual(decoder.pending_high, "")
