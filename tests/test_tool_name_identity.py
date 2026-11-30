"""The gateway must not normalize a caller-specified tool into another declaration."""
import json
from unittest.mock import patch

from routes import chat_api, claude_api
from test_parallel_tool_controls import _request
from test_schema_contract_fidelity import SchemaRouteHarness


class ToolNameIdentity(SchemaRouteHarness):
    async def test_reject_ambiguous_declarations_and_choice_before_active_replay_or_count(self):
        with (patch.object(chat_api, "resumable_enabled", return_value=True),
              patch.object(chat_api, "_resumable_json") as buffered,
              patch.object(chat_api, "_resumable_stream") as buffered_stream,
              patch.object(claude_api, "_express_exact_input_tokens") as count):
            for channel in ("api_key", "web_proxy"):
                self.channel = channel
                for protocol in ("openai", "claude"):
                    for in_decl, stream in ((True, False), (True, True), (False, False), (False, True)):
                        with self.subTest(channel=channel, protocol=protocol, in_decl=in_decl, stream=stream):
                            path, body = _request(protocol, "named", stream=stream)
                            decl = body["tools"][0]
                            if in_decl:
                                if protocol == "openai":
                                    decl["function"]["name"] = " weather "
                                else:
                                    decl["name"] = " weather "
                            elif protocol == "openai":
                                body["tool_choice"]["function"]["name"] = " weather "
                            else:
                                body["tool_choice"]["name"] = " weather "
                            result = await self.client.post(path, json=body, headers={"X-Resumable": "true"})
                            self.assertEqual(result.status_code, 400, result.text[:200])
                            self.assertNotIn("X-Resume-Id", result.headers)
                            if protocol == "claude":
                                counted = await self.client.post(path + "/count_tokens", json=body)
                                self.assertEqual(counted.status_code, 400)
            buffered.assert_not_called()
            buffered_stream.assert_not_called()
            count.assert_not_called()
        self.assertEqual(self.sent, [])

    async def test_unambiguous_case_and_punctuation_remain_literal(self):
        name, ident = "Weather-2_city", "weather-paris"
        args, output = {"city": "Paris"}, {"temperature": 12}
        provider_call = {"id": ident, "name": name, "args": args}
        for channel in ("api_key", "web_proxy"):
            self.channel = channel
            for protocol in ("openai", "claude"):
                with self.subTest(channel=channel, protocol=protocol):
                    path, body = _request(protocol, "named")
                    body["messages"] = [{"role": "user", "content": "What is the temperature in Paris?"}]
                    decl = body["tools"][0]
                    if protocol == "openai":
                        body["tools"].append({**decl, "function": {**decl["function"], "name": name}})
                        body["tool_choice"]["function"]["name"] = name
                    else:
                        body["tools"].append({**decl, "name": name})
                        body["tool_choice"]["name"] = name
                    self.sent.clear()
                    self.reply = {"functionCall": provider_call}
                    result = await self.client.post(path, json=body)
                    self.assertEqual(result.status_code, 200, result.text[:200])
                    sent, = self.sent
                    wire = sent.get("variables", sent)
                    declarations = wire["tools"][0]["functionDeclarations"]
                    self.assertEqual([d["name"] for d in declarations], ["weather", name])
                    config = wire["toolConfig"]["functionCallingConfig"]
                    self.assertEqual(config["mode"], "ANY")
                    self.assertEqual(config.get("allowedFunctionNames", config.get("allowed_function_names")), [name])

                    public = result.json()
                    if protocol == "openai":
                        assistant = public["choices"][0]["message"]
                        call, = assistant["tool_calls"]
                        actual = call["id"], call["function"]["name"], json.loads(call["function"]["arguments"])
                        result_block = answer = {"role": "tool", "tool_call_id": call["id"]}
                        choice = "auto"
                        empty_results = (("", {"result": ""}), ([], {"result": []}))
                    else:
                        assistant = {"role": "assistant", "content": public["content"]}
                        call, = (block for block in assistant["content"] if block["type"] == "tool_use")
                        actual = call["id"], call["name"], call["input"]
                        result_block = {"type": "tool_result", "tool_use_id": call["id"]}
                        answer = {"role": "user", "content": [result_block]}
                        choice = {"type": "auto"}
                        empty_results = (([], {"result": ""}),)
                    self.assertEqual(actual, (ident, name, args))

                    for content, expected in ((json.dumps(output), output), *empty_results):
                        with self.subTest(tool_result=content):
                            result_block["content"] = content
                            self.sent.clear()
                            self.reply = {"text": "Tool result received."}
                            result = await self.client.post(path, json={**body, "tool_choice": choice,
                                "messages": [*body["messages"], assistant, answer]})
                            self.assertEqual(result.status_code, 200, result.text[:200])
                            sent, = self.sent
                            wire = sent.get("variables", sent)
                            self.assertEqual(wire["contents"][1:], [
                                {"role": "model", "parts": [{"functionCall": provider_call}]},
                                {"role": "user", "parts": [{"functionResponse": {
                                    "id": ident, "name": name, "response": expected}}]},
                            ])
