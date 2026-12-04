"""Discard each temporary decoded Markdown attachment before decoding its successor."""

import base64
import unittest
import weakref
from unittest.mock import patch

import message_processing


class MarkdownImageLifetimeTests(unittest.TestCase):
    def test_previous_decoded_image_expires_before_next_decode(self):
        class TrackedBuffer(bytearray):
            pass

        refs, prior_alive = [], []

        def decode(value):
            if refs:
                prior_alive.append(refs[-1]() is not None)
            raw = TrackedBuffer(base64.b64decode(value, validate=True))
            refs.append(weakref.ref(raw))
            return raw

        def optimize(raw, _mime):
            return bytes(raw), "image/jpeg"

        text = "  A\n![x](data:image/png;base64,YQ==) B ![y](data:image/png;base64,Yg==)\t"
        with patch.object(message_processing, "decode_data_url_image", decode), \
                patch.object(message_processing, "optimize_image_bytes", optimize):
            parts, visible = message_processing._extract_markdown_images_to_parts(text)
        self.assertEqual([(p.inline_data.mime_type, p.inline_data.data) for p in parts],
                         [("image/jpeg", b"a"), ("image/jpeg", b"b")])
        self.assertEqual(visible, "  A\n B \t")
        self.assertEqual(prior_alive, [False])
