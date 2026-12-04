"""Keep selected model policy, exact row ownership, and native timeout scope distinct."""
import json
import tempfile
from pathlib import Path
from unittest.mock import patch

import httpx

import runtime_state
from models import OpenAIRequest
from request_tracking import request_registry
from runtime_state import AppState, app_state
from test_native_sdk_sse_keepalive import MODEL, PROMPT, NativeSDKHarness, encoded, mime
from test_parallel_tool_controls import MODES
from upstreams import express_sdk


SCOPED = f"projects/fixture/locations/global/publishers/google/models/{MODEL}"
SEARCH = SCOPED + "-search"
BARE_SEARCH = MODEL + "-search"
RELATIVE_SEARCH = "models/" + BARE_SEARCH
MESSAGES = [{"role": "user", "content": "offline fixture"}]


def policy(tokens, label, level):
    return {"default_max_tokens": tokens, "inject_system_instruction": label,
            "native_thinking_mode": "console", "thinking_g3_level": level}


GLOBAL = policy(104, "global", "low")
BASE = policy(321, "scoped base", "minimal")
LEAF = policy(322, "leaf base", "medium")
BARE_ALIAS = policy(711, "bare alias", "high")
EXACT = policy(719, "qualified search", "high")


class ModelSettingsWireProjection(NativeSDKHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.state_file = Path(directory) / "state.json"
        self.enterContext(patch.multiple(runtime_state, STATE_DIR=directory, STATE_FILE=str(self.state_file)))
        self.state = AppState()
        # Exercise the published state, not the harness's flat settings mock. A
        # request must not consult the public copy of every other model's row.
        for name in ("get_model_settings", "get_model_settings_with_owner"):
            self.enterContext(patch.object(app_state, name, getattr(self.state, name)))
        self.enterContext(patch.object(app_state, "get_effective_settings",
                                      side_effect=AssertionError("unexpected full model settings read")))

    def load_rows(self, rows):
        # Old persisted rows may contain {}, unrecognized fields or a non-map.
        # Public editor writes quite properly cannot create all these forms.
        self.state_file.write_text(json.dumps({"settings": {**GLOBAL, "model_overrides": rows}}), encoding="utf-8")
        self.state.reload()

    async def send_search(self, name, *, claude=False):
        payload = {"model": name, "messages": MESSAGES}
        if claude:
            payload["max_tokens"] = 128
        self.sent.clear()
        result = await self.client.post("/v1/messages" if claude else "/v1/chat/completions", json=payload)
        self.assertEqual(result.status_code, 200, result.text)
        wire, = self.sent  # serialized by the actual Google SDK
        self.assertEqual(wire["tools"], [{"googleSearch": {}}])
        config = wire["generationConfig"]
        thinking = config["thinkingConfig"]
        return (config["maxOutputTokens"], wire["systemInstruction"]["parts"][0]["text"],
                thinking.get("thinkingLevel", thinking.get("thinking_level")))

    async def test_only_an_exact_qualified_search_dict_owns_injection_and_thinking(self):
        common = {MODEL: LEAF, BARE_SEARCH: BARE_ALIAS}
        scoped = {**common, SCOPED: BASE}
        cases = (
            (SEARCH, {**scoped, SEARCH: EXACT}, EXACT, EXACT),
            (SEARCH, scoped, BASE, BASE),  # normalized full path before bare alias
            (SEARCH, common, BARE_ALIAS, LEAF),
            (BARE_SEARCH, common, BARE_ALIAS, LEAF),
            (RELATIVE_SEARCH, {**common, RELATIVE_SEARCH: EXACT}, EXACT, LEAF),
            (SEARCH + "-search", {**scoped, SEARCH + "-search": EXACT}, EXACT, BASE),
            (SEARCH, {**scoped, SEARCH: {}}, GLOBAL, GLOBAL),
            (SEARCH, {**scoped, SEARCH: {"unrecognized": True}}, GLOBAL, GLOBAL),
            (SEARCH, {**scoped, SEARCH: ["not a model row"]}, BASE, BASE),
            (SEARCH, {MODEL: LEAF, BARE_SEARCH: {}}, GLOBAL, LEAF),
        )
        for name, rows, sampling, injection in cases:
            self.load_rows(rows)
            for claude in (False, True):
                with self.subTest(name=name, exact_row=rows.get(name), claude=claude):
                    self.assertEqual(await self.send_search(name, claude=claude),
                                     (128 if claude else sampling["default_max_tokens"],
                                      injection["inject_system_instruction"], injection["thinking_g3_level"].upper()))
        self.sent.clear()
        result = await self.client.post("/v1/responses", json={"model": SEARCH, "input": "offline", "store": False})
        self.assertEqual((result.status_code, self.sent), (400, []))

    async def test_adding_or_removing_exact_row_after_lookup_cannot_reassign_its_snapshot(self):
        fallback = {MODEL: LEAF, BARE_SEARCH: BARE_ALIAS}
        exact = {**fallback, SEARCH: EXACT}
        for before, after, expected in ((exact, fallback, (719, "qualified search", "HIGH")),
                                        (fallback, exact, (711, "leaf base", "MEDIUM"))):
            self.load_rows(before)

            def reload_after_lookup(model):
                snapshot = self.state.get_model_settings_with_owner(model)
                self.load_rows(after)
                return snapshot

            with self.subTest(expected=expected), patch.object(
                app_state, "get_model_settings_with_owner", side_effect=reload_after_lookup
            ) as lookup:
                self.assertEqual(await self.send_search(SEARCH), expected)
                lookup.assert_called_once_with(SEARCH)

    async def test_ordinary_text_generation_keeps_its_selected_row_across_a_save(self) -> None:
        before = {**policy(128, "before", "high"), "sampling_policy": "allowed",
                  "default_temperature": 0.2, "default_top_p": 0.3}
        after = {**policy(1024, "after", "low"), "sampling_policy": "allowed",
                 "default_temperature": 0.8, "default_top_p": 0.9}
        prepare = express_sdk.prepare_messages

        def receipt(wire: dict) -> tuple:
            config = wire["generationConfig"]
            thinking = config["thinkingConfig"]
            return (wire["systemInstruction"]["parts"][0]["text"],
                    thinking.get("thinkingLevel", thinking.get("thinking_level")),
                    *(config.get(k) for k in ("temperature", "topP", "topK", "maxOutputTokens")))

        for name in (MODEL, SCOPED):
            for claude in (False, True):
                for stream, fake in MODES:
                    for case in ("defaults", "explicit", "policy"):
                        with self.subTest(model=name, claude=claude, stream=stream, fake=fake, case=case):
                            self.settings["fake_streaming"] = fake
                            self.state.set_model_override(name, before)
                            newest = {**after, "sampling_policy": "deprecated"} if case == "policy" else after
                            path = "/v1/messages" if claude else "/v1/chat/completions"
                            body = {"model": name, "messages": MESSAGES, "stream": stream, "top_k": 7}
                            if claude:
                                body["max_tokens"] = 48
                            if case == "explicit":
                                body.update(temperature=0, top_p=0.5, max_tokens=256)

                            def save(request: OpenAIRequest, profile: dict, settings: dict) -> tuple:
                                self.state.set_model_override(name, newest)
                                return prepare(request, profile, settings)

                            self.sent.clear()
                            with patch.object(express_sdk, "prepare_messages", save):
                                current = await self.client.post(path, json=body)
                            fresh = await self.client.post(path, json=body)
                            for response in (current, fresh):
                                self.assertEqual(response.status_code, 200, response.text)
                                self.assertIn("ok", response.text)
                            admitted = (0.2, 0.3, 7, 48 if claude else 128)
                            updated = (0.8, 0.9, 7, 48 if claude else 1024)
                            if case == "explicit":
                                admitted = updated = (0, 0.5, 7, 256)
                            elif case == "policy":
                                updated = (None, None, None, updated[-1])
                            self.assertEqual([receipt(wire) for wire in self.sent],
                                             [("before", "HIGH", *admitted), ("after", "LOW", *updated)])

    async def test_global_wire_score_setting_remains_live_at_config_build(self) -> None:
        prepare = express_sdk.prepare_messages
        for before, after in ((False, True), (True, False)):
            self.state.update_settings({"safety_score": before})

            def save(request: OpenAIRequest, profile: dict, settings: dict) -> tuple:
                self.state.update_settings({"safety_score": after})
                return prepare(request, profile, settings)

            with self.subTest(before=before, after=after):
                self.sent.clear()
                with patch.object(express_sdk, "prepare_messages", save):
                    resp = await self.client.post("/v1/chat/completions", json={"model": MODEL, "messages": MESSAGES})
                self.assertEqual(resp.status_code, 200, resp.text)
                wire, = self.sent
                self.assertEqual({group["threshold"] for group in wire["safetySettings"]},
                                 {"BLOCK_NONE" if after else "OFF"})

    async def test_native_scoped_thinking_and_leaf_first_reply_reach_both_channels(self):
        self.load_rows({MODEL: {**LEAF, "first_reply_timeout_seconds": 7},
                        SCOPED: {**BASE, "first_reply_timeout_seconds": 31},
                        SEARCH: {**EXACT, "first_reply_timeout_seconds": 47}})
        item = {"candidates": [{"content": {"parts": [{"text": "offline reply"}]}, "finishReason": "STOP"}]}
        for self.channel in ("api_key", "web_proxy"):
            studio = self.channel == "web_proxy"
            for name, level in ((SCOPED, "MINIMAL"), (SEARCH, "HIGH")):
                for stream in (False, True):
                    action = "streamGenerateContent" if stream else "generateContent"
                    if stream or studio:
                        result = httpx.Response(200, content=encoded(item, studio=studio), headers=mime(studio))
                    else:
                        result = httpx.Response(200, json=item)
                    with self.subTest(channel=self.channel, name=name, stream=stream):
                        async with self.provider(lambda *_: result) as sent:
                            response = await self.client.post(f"/v1beta/models/{name}:{action}" +
                                                              ("?alt=sse" if stream else ""), json={"contents": PROMPT})
                        self.assertEqual(response.status_code, 200, response.text)
                        self.assertIn("offline reply", response.text)
                        request, = sent
                        wire = json.loads(request.content)
                        if studio:
                            wire = wire["variables"]
                            self.assertEqual(wire["model"], SCOPED)
                        else:
                            self.assertEqual(request.url.path, f"/v1beta1/{SCOPED}:{action}")
                        self.assertEqual(wire["generationConfig"]["thinkingConfig"]["thinkingLevel"], level)
                        trace = request_registry.get(response.headers["x-trace-id"]).snapshot()
                        # Studio reads a private stream even to assemble a whole reply;
                        # only Express's whole REST response disables the stream guard.
                        self.assertEqual(trace["first_reply_timeout_seconds"], 7 if stream or studio else 0)
