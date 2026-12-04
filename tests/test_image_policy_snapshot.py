"""An input image is encoded using one saved compression policy on either channel."""
import base64
import hashlib
import io
from pathlib import Path
import random
from tempfile import TemporaryDirectory
from unittest.mock import patch

from PIL import Image

import image_processing
import runtime_state
from test_schema_contract_fidelity import MODEL, SchemaRouteHarness


class ImageCompressionPolicyRoutes(SchemaRouteHarness):
    async def test_upload_uses_one_durable_edge_quality_pair(self):
        directory = self.enterContext(TemporaryDirectory())
        self.enterContext(patch.object(runtime_state, "STATE_FILE", str(Path(directory) / "state.json")))
        state = runtime_state.AppState()
        self.enterContext(patch.object(image_processing, "app_state", state))
        pixels = random.Random(7).randbytes(320 * 280 * 3)
        with Image.frombytes("RGB", (320, 280), pixels) as image, io.BytesIO() as buf:
            image.save(buf, format="PNG")
            url = "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode()

        async def upload():
            self.sent.clear()
            answer = await self.client.post("/v1/chat/completions", json={"model": MODEL, "messages": [
                {"role": "user", "content": [{"type": "image_url", "image_url": {"url": url}}]}]})
            self.assertEqual(answer.status_code, 200, answer.text[:300])
            self.assertEqual(len(self.sent), 1)
            body = self.sent[0].get("variables", self.sent[0])
            blob = body["contents"][0]["parts"][0]["inlineData"]
            self.assertEqual(blob.get("mimeType", blob.get("mime_type")), "image/jpeg")
            return hashlib.sha256(base64.urlsafe_b64decode(blob["data"])).digest()

        def policy(edge, quality):
            return {"img_compress_enabled": True, "img_compress_max_mb": 0.05,
                    "img_compress_max_dim": edge, "img_compress_quality": quality}

        for self.channel in ("api_key", "web_proxy"):
            for old, new in ((policy(128, 50), policy(256, 95)), (policy(256, 95), policy(128, 50))):
                with self.subTest(channel=self.channel, old=old["img_compress_max_dim"]):
                    state.update_settings(new)
                    expected_next = await upload()
                    state.update_settings(old)
                    expected_current = await upload()
                    self.assertNotEqual(expected_current, expected_next)

                    def publish_after_read(reader):
                        def read(*keys, **kwargs):
                            nonlocal published
                            result = reader(*keys, **kwargs)
                            if "img_compress_max_dim" in keys and not published:
                                published = True
                                state.update_settings(new)
                            return result
                        return read

                    published = False
                    with (patch.object(state, "get_setting", publish_after_read(state.get_setting)),
                          patch.object(state, "get_committed_settings", publish_after_read(state.get_committed_settings))):
                        self.assertEqual(await upload(), expected_current)
                    self.assertTrue(published)
                    self.assertEqual(await upload(), expected_next)


def test_unused_compression_fields_are_not_read(tmp_path, monkeypatch):
    monkeypatch.setattr(runtime_state, "STATE_FILE", str(tmp_path / "state.json"))
    state = runtime_state.AppState()
    monkeypatch.setattr(image_processing, "app_state", state)
    with Image.new("RGB", (40, 30)) as image, io.BytesIO() as source:
        image.save(source, format="PNG")
        raw = source.getvalue()

    def used_keys(data, limit=None):
        with patch.object(state, "_setting_from", wraps=state._setting_from) as read:
            result = image_processing.optimize_image_bytes(data, "image/png", limit)
        assert result[0] is data
        return {call.args[1] for call in read.call_args_list}

    assert used_keys(b"unknown format") == set()
    state.update_settings({"img_compress_enabled": False})
    assert used_keys(raw) == {"img_compress_enabled"}
    state.update_settings({"img_compress_enabled": True})
    assert "img_compress_max_mb" not in used_keys(raw, len(raw))
