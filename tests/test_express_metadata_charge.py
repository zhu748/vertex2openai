"""Exact byte charging before first output without copying already-ASCII metadata."""

import json
from types import SimpleNamespace
from unittest.mock import patch

from google.genai import types
from test_req_round15_contracts import MODEL, Round15Harness, request, response
from upstreams import express_pipeline


def _probe_first_serialization(signature):
    seen, encoded = [], []

    class Counted(str):
        def encode(self, *args, **kwargs):
            encoded.append(True)
            return super().encode(*args, **kwargs)

    def dumps(value, **kwargs):
        text = json.dumps(value, **kwargs)
        if not seen and isinstance(value, dict) and signature in text:
            seen.append(text.isascii())
            return Counted(text)
        return text
    return seen, encoded, dumps


class MetadataCharge(Round15Harness):
    async def test_only_serialized_non_ascii_staged_frames_need_utf8_encoding(self):
        signature = "c2lnLWFhYQ=="
        async def stream(**_kwargs):
            async def rows():
                yield response(types.Part(thought_signature=signature), finish=None)
                yield response(types.Part(text="done"))
            return rows()

        for model, expect_encode in ((MODEL, False), (MODEL + "-备注", True)):
            seen, encoded, dumps = _probe_first_serialization(signature)

            with self.subTest(model=model), patch.object(express_pipeline, "json", SimpleNamespace(dumps=dumps)):
                req = request(stream=True)
                req.model = model
                stream_response = await self.express(req, stream=stream)
                wire = await self.body(stream_response)
                self.assertIn(signature, wire)
                self.assertIn('"content": "done"', wire)
                self.assertEqual(seen, [not expect_encode])
                self.assertEqual(encoded, [True] if expect_encode else [])
