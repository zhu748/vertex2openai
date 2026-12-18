"""Mounted text-generation ceilings follow the selected delivery, not the client's stream bit."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import httpx

import runtime_state

from test_schema_contract_fidelity import MESSAGES, SchemaRouteHarness
from upstreams import cookie_delivery, express_sdk

HYDROGEN = "gemini-4-hydrogen"
BUFFERED = "-antitruncation-nonstream"
STREAM = "-antitruncation-stream"


class TranslatedOutputCeiling(SchemaRouteHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.settings["anti_truncation_mode"] = "both"
        self.reply = {"text": "method fixture"}
        self.methods = []
        send = httpx.AsyncClient.send

        async def observe(client, request, *, stream=False, **kwargs):
            operation = request.url.path.rsplit(":", 1)[-1]
            if operation in ("generateContent", "streamGenerateContent"):
                self.methods.append(("api_key", operation == "streamGenerateContent"))
            elif operation == "batchGraphql":
                # Studio uses one GraphQL operation; distinguish the streamed
                # HTTP reader from the buffered POST rather than inventing a second RPC.
                self.methods.append(("web_proxy", stream))
            return await send(client, request, stream=stream, **kwargs)

        self.enterContext(patch.object(httpx.AsyncClient, "send", observe))

    async def post(self, protocol, model, stream=True, maximum=80000, *, bypass=False, extra=None):
        self.sent.clear()
        self.methods.clear()
        paths = {"chat": "/v1/chat/completions", "messages": "/v1/messages", "responses": "/v1/responses"}
        body = {"model": model, "stream": stream}
        if protocol == "responses":
            body.update(input=MESSAGES, max_output_tokens=maximum, store=False)
        else:
            body.update(messages=MESSAGES, max_tokens=maximum)
        self.settings["anti_truncation_transport_tool_name"] = "preset_reply" if bypass else ""
        if bypass:
            body["tool_choice"] = {"type": "none"} if protocol == "messages" else "none"
        body.update(extra or {})
        response = await self.client.post(paths[protocol], json=body)
        self.assertEqual(response.status_code, 200, response.text[:600])
        delivered = response.text
        if protocol == "messages" and stream:
            delivered = "".join(json.loads(line[6:]).get("delta", {}).get("text", "")
                                for line in delivered.splitlines() if line.startswith("data: "))
        self.assertIn("method fixture", delivered)
        return [body.get("variables", body) for body in self.sent]

    def assert_single_wire(self, bodies, *, real, maximum, private):
        self.assertEqual(self.methods, [(self.channel, real)])
        wire, = bodies
        self.assertEqual(wire["generationConfig"].get("maxOutputTokens"), maximum)
        names = [d["name"] for t in wire.get("tools", []) for d in t.get("functionDeclarations", [])]
        self.assertEqual("router_emit" in names, private)

    async def test_ceiling_uses_actual_delivery_in_all_translated_protocols(self):
        # model, requested suffix, client stream, incompatible tool choice, fake delivery, requested cap, unary cap
        cases = (
            (HYDROGEN, BUFFERED, True, False, False, 80000, 65536),
            (HYDROGEN, "", True, False, False, 80000, 65536),
            (HYDROGEN, BUFFERED, True, True, False, 80000, 65536),
            (HYDROGEN, STREAM, True, False, False, 80000, 65536),
            (HYDROGEN, "", True, False, True, 80000, 65536),
            (HYDROGEN, STREAM, False, False, False, 80000, 65536),
            ("gemini-4-argon", BUFFERED, True, False, False, 80000, 32768),
            ("gemini-3.6-flash", BUFFERED, True, False, False, 80000, None),
            (HYDROGEN, BUFFERED, True, False, False, 65536, 65536),
            (HYDROGEN, BUFFERED, True, False, False, 32, 65536),
        )
        for self.channel in ("api_key", "web_proxy"):
            for protocol in ("chat", "messages", "responses"):
                for base, suffix, stream, bypass, fake, requested, unary_limit in cases:
                    with self.subTest(channel=self.channel, protocol=protocol, model=base + suffix,
                                      stream=stream, bypass=bypass, fake=fake, requested=requested):
                        self.settings["fake_streaming"] = fake
                        bodies = await self.post(protocol, base + suffix, stream, requested, bypass=bypass)
                        private = bool(suffix and not bypass)
                        real = (protocol != "responses" and stream and not fake and not (private and suffix == BUFFERED))
                        expected = requested if real or unary_limit is None else min(requested, unary_limit)
                        self.assert_single_wire(bodies, real=real, maximum=expected, private=private)

    async def test_console_edit_uses_selected_method_and_fresh_request_sees_edit(self):
        directory = self.enterContext(TemporaryDirectory())
        self.enterContext(patch.object(runtime_state, "STATE_FILE", str(Path(directory) / "state.json")))
        state = runtime_state.AppState()
        state.update_settings(self.settings)
        self.enterContext(patch.object(runtime_state.app_state, "get_setting", state.get_setting))
        for self.channel, module, entry in (
            ("api_key", express_sdk, "execute_gemini_call"),
            ("web_proxy", cookie_delivery, "build_request_body_async"),
        ):
            dispatch = getattr(module, entry)
            for before in (False, True):
                after = not before
                for suffix in ("", STREAM):
                    with self.subTest(channel=self.channel, before=before, after=after, suffix=suffix):
                        state.update_settings({"fake_streaming": before})

                        async def during_setup(*args, **kwargs):
                            # Express selects the method after preparing the prompt.
                            # Studio has already selected the reader before building its body.
                            state.update_settings({"fake_streaming": after})
                            return await dispatch(*args, **kwargs)

                        with patch.object(module, entry, during_setup):
                            current = await self.post("chat", HYDROGEN + suffix)
                        current_real = not (after if self.channel == "api_key" else before)
                        self.assert_single_wire(current, real=current_real, maximum=80000 if current_real else 65536,
                                                private=bool(suffix))
                        fresh = await self.post("chat", HYDROGEN + suffix)
                        self.assert_single_wire(fresh, real=not after, maximum=65536 if after else 80000,
                                                private=bool(suffix))

    async def test_legacy_inactive_selector_and_token_precedence(self):
        for self.channel in ("api_key", "web_proxy"):
            self.settings["default_max_tokens"] = 90000
            for selector, cap, alias_cap, expected, private in (
                ("auto", 80000, 100000, 80000, False),    # Valid old clients bypass the optional wrapper.
                ("none", None, 70000, 70000, False),
                (None, None, None, 65536, True),          # Configured default on the buffered alias.
                (None, 64000, 100000, 64000, True),
            ):
                with self.subTest(channel=self.channel, selector=selector, cap=cap, alias_cap=alias_cap):
                    items = await self.post("chat", HYDROGEN + BUFFERED, maximum=cap,
                                            extra={"function_call": selector, "max_completion_tokens": alias_cap})
                    self.assert_single_wire(items, real=not private, maximum=expected, private=private)

    async def test_each_eligible_standby_keeps_its_own_delivery_budget(self):
        self.settings["cross_channel_fallback"] = True
        for self.channel, standby in (("api_key", "web_proxy"), ("web_proxy", "api_key")):
            for suffix, real, maximum in ((BUFFERED, False, 65536), ("", True, 80000)):
                with self.subTest(channel=self.channel, suffix=suffix):
                    self.status_by_provider = {self.channel: 503}
                    bodies = await self.post("chat", HYDROGEN + suffix)
                    self.assertEqual(self.methods, [(self.channel, real), (standby, real)])
                    self.assertEqual([v["generationConfig"]["maxOutputTokens"] for v in bodies],
                                     [maximum, maximum])
