"""Inline image decoding keeps strict validation on both real wire shapes."""
import base64
import io
from unittest import TestCase, mock

import image_processing as images
from PIL import Image
from test_schema_contract_fidelity import MODEL, SchemaRouteHarness


class InlineBase64Contract(TestCase):
    def test_only_space_tab_cr_lf_are_removed(self):
        self.assertEqual(images.decode_data_url_image(" +\t/\r8=\n"), b"\xfb\xff")
        for value in ("+/\v8=", "+/\f8=", "+/\x008=", "+/\u00a08=", "-_8=",
                      "+/=8", "+/8=AA==", "+/8", " \t\r\n"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                images.decode_data_url_image(value)
        with self.assertRaisesRegex(ValueError, "^string argument should contain only ASCII characters$"):
            images.decode_data_url_image("+/字=")
        for value in (b"+/8=", bytearray(b"+/8="), memoryview(b"+/8="), None):
            with self.subTest(kind=type(value)), self.assertRaises(TypeError):
                images.decode_data_url_image(value)

    def test_uses_underlying_text_not_subclass_conversions(self):
        class ImageText(str):
            def encode(self, *args, **kwargs):
                raise AssertionError("do not call subclass encoders")

            def __contains__(self, value):
                raise AssertionError("do not dispatch membership on subclass")

        for value in ("+/8=", " +\t/\r8=\n"):
            self.assertEqual(images.decode_data_url_image(ImageText(value)), b"\xfb\xff")

    def test_original_encoded_length_and_decoded_size_have_separate_inclusive_limits(self):
        with (mock.patch.object(images, "MAX_DATA_URL_IMAGE_B64_CHARS", 8),
              mock.patch.object(images, "MAX_REMOTE_IMAGE_BYTES", 2)):
            self.assertEqual(images.decode_data_url_image(" +\t/\r8=\n"), b"\xfb\xff")
            with self.assertRaisesRegex(ValueError, "base64 超过"):
                images.decode_data_url_image(" +\t/\r8=\n ")  # Folds still count against the input limit.
            with self.assertRaisesRegex(ValueError, "解码后超过"):
                images.decode_data_url_image("QUJD")


class InlineBase64Routes(SchemaRouteHarness):
    async def test_clean_and_folded_png_preserve_exact_bytes_on_both_channels(self):
        with Image.new("RGB", (13, 7), (34, 45, 56)) as image, io.BytesIO() as stream:
            image.save(stream, "PNG")
            raw = stream.getvalue()
        encoded = base64.b64encode(raw).decode("ascii")
        folded = "\r\n".join(encoded[i:i + 12] for i in range(0, len(encoded), 12))
        for self.channel in ("api_key", "web_proxy"):
            for data in (encoded, folded):
                with self.subTest(channel=self.channel, folded=data != encoded):
                    self.sent.clear()
                    response = await self.client.post("/v1/chat/completions", json={
                        "model": MODEL, "messages": [{"role": "user", "content": [{
                            "type": "image_url", "image_url": {"url": "data:image/png;base64," + data}}]}],
                    })
                    self.assertEqual(response.status_code, 200, response.text)
                    self.assertEqual(len(self.sent), 1)
                    body = self.sent[0].get("variables", self.sent[0])
                    blob = body["contents"][0]["parts"][0]["inlineData"]
                    self.assertEqual(blob["mime_type" if self.channel == "api_key" else "mimeType"], "image/png")
                    self.assertEqual(base64.b64decode(blob["data"], altchars=b"-_", validate=True), raw)
