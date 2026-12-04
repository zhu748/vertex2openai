"""A concurrent console save must not change how an admitted prefix is sent or echoed."""
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import runtime_state
from test_schema_contract_fidelity import MESSAGES, SchemaRouteHarness
from upstreams import cookie_proxy, express_sdk, request_preparation


class PrefillModeSnapshot(SchemaRouteHarness):
    async def test_prefill_mode_and_injection_share_one_saved_snapshot(self):
        directory = self.enterContext(TemporaryDirectory())
        self.enterContext(patch.object(runtime_state, "STATE_FILE", str(Path(directory) / "state.json")))
        state = runtime_state.AppState()
        for name in ("get_model_settings", "get_setting"):
            self.enterContext(patch.object(runtime_state.app_state, name, getattr(state, name)))

        def save(mode):
            state.update_settings({"prefill_mode": mode, "inject_prefill": f"{mode}-prefix:",
                                   "prefill_instruction": f"{mode} template"})

        async def observed():
            response = await self.client.post("/v1/chat/completions", json={
                "model": "gemini-3.6-flash", "messages": MESSAGES})
            self.assertEqual(response.status_code, 200, response.text)
            body, = self.sent
            self.sent.clear()
            wire = body.get("variables", body)
            return wire["contents"], wire["generationConfig"], response.json()["choices"][0]["message"]["content"]

        for self.channel, adapter in (("api_key", express_sdk), ("web_proxy", cookie_proxy)):
            for before, after in (("smart", "off"), ("off", "smart"),
                                  ("keep_turn", "minimal"), ("minimal", "keep_turn")):
                with self.subTest(channel=self.channel, before=before, after=after):
                    save(before)
                    initial = await observed()
                    save(after)
                    latest = await observed()
                    self.assertNotEqual(initial, latest)

                    def edit_after_snapshot(*args, new_mode=after, **kwargs):
                        save(new_mode)
                        return request_preparation.prepare_messages(*args, **kwargs)

                    save(before)
                    with patch.object(adapter, "prepare_messages", edit_after_snapshot):
                        admitted = await observed()
                    self.assertEqual(await observed(), latest)
                    self.assertEqual(admitted, initial)
