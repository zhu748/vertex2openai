"""The cached SDK options must use the same committed application label as the key."""

from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import httpx
from google import genai

import client_pool as pools
import express_fingerprint as labels
import runtime_state
from test_schema_contract_fidelity import MODEL, SchemaRouteHarness
from upstreams import express_sdk


class SdkLabelSnapshotTests(SchemaRouteHarness):
    async def test_admin_save_between_key_and_build_never_mislabels_cached_clients(self):
        names = ("workspace-app-a/1.0", "workspace-app-b/1.0")
        self.settings.update(first_reply_timeout_seconds=0)
        with TemporaryDirectory() as directory, patch.object(runtime_state, "STATE_FILE", str(Path(directory) / "state.json")):
            state = runtime_state.AppState()
            for old, new, revert in (
                (names[0], names[1], True), (names[1], names[0], False), (names[0], names[0], False)
            ):
                with self.subTest(initial=old, updated=new, revert=revert):
                    await self._exercise(state, old, new, revert)

    async def _exercise(self, state, initial, updated, revert):
        constructor, options = genai.Client, pools.get_http_options

        def save(label):
            state.update_settings({"express_ua_profile": "custom", "express_ua_custom": label})

        observed = []
        def provider(request):
            header = request.headers["user-agent"]
            self.assertEqual(header, request.headers["x-goog-api-client"])
            observed.append(next(name for name in (initial, updated) if name in header.split()))
            return httpx.Response(200, json={"candidates": [{"finishReason": "STOP",
                "content": {"role": "model", "parts": [{"text": "ok"}]}}]})

        def client(**kwargs):
            opts = kwargs["http_options"]
            local = httpx.MockTransport(provider)
            opts.client_args = dict(opts.client_args, transport=local)
            opts.async_client_args = dict(opts.async_client_args, transport=local)
            return constructor(**kwargs)

        save(initial)
        saves = [updated]
        def edit_before_build(*args, **kwargs):
            if saves:
                save(saves.pop())
            return options(*args, **kwargs)

        pool, closer = pools.SdkClientPool(), pools._GracefulCloser()
        with patch.object(labels, "app_state", state), patch.object(pools, "express_sdk_pool", pool), \
             patch.object(pools, "_closer", closer), patch.object(pools.genai, "Client", side_effect=client) as made, \
             patch.object(pools, "get_http_options", side_effect=edit_before_build), \
             patch.object(express_sdk, "get_pooled_express_client", pools.get_pooled_express_client):
            try:
                for i in range(3):
                    if i == 2 or (i == 1 and revert):
                        save(initial)
                    response = await self.client.post("/v1/chat/completions", json={"model": MODEL,
                        "messages": [{"role": "user", "content": "hello"}], "stream": False})
                    self.assertEqual(response.status_code, 200, response.text[:128])
                    self.assertEqual(response.json()["choices"][0]["message"]["content"], "ok")
                # The mounted route reacquires after setup. Its first physical POST
                # sees the new label; restoring the old revision reuses the retired client.
                expected = [updated, initial if revert else updated, initial]
                self.assertEqual(made.call_count, len(set(expected)))
                self.assertEqual(observed, expected)
            finally:
                await pool.aclose()
                await closer.aclose()
