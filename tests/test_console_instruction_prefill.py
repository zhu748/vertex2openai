"""Operator instructions follow client instructions without hiding a client continuation."""
import unittest

from models import OpenAIMessage, OpenAIRequest
from prefill import apply_console_injection
from test_schema_contract_fidelity import MODEL, SchemaRouteHarness
from upstreams.request_preparation import prepare_messages


class ConsoleInjectionCopies(unittest.TestCase):
    def test_skipped_service_prefill_retains_original_request(self):
        user = OpenAIMessage(role="user", content="hello")
        prefix = OpenAIMessage(role="assistant", content="Client: ")
        for messages, tools, image in (([user], True, False), ([user], False, True),
                                       ([user, prefix], False, False), ([], True, False)):
            with self.subTest(tools=tools, image=image, count=len(messages)):
                request = OpenAIRequest(model=MODEL, messages=messages)
                history = request.messages
                actual, text, active = prepare_messages(
                    request, {"is_image": image}, {"prefill_mode": "off", "inject_prefill": "Service:"},
                    has_tools=tools)
                self.assertIs(actual, request)
                self.assertIs(actual.messages, history)
                self.assertEqual((text, active), ("", False))

    def test_actual_edits_stay_detached(self):
        history = [OpenAIMessage(role="developer", content="client"),
                   OpenAIMessage(role="user", content="hello")]
        for system, prefix, expected in (("operator", "", ["client", "operator", "hello"]),
                                         ("", "service", ["client", "hello", "service"]),
                                         ("operator", "service", ["client", "operator", "hello", "service"])):
            with self.subTest(system=system, prefix=prefix):
                result, _ = apply_console_injection(history, system_text=system, prefill_text=prefix)
                self.assertIsNot(result, history)
                self.assertEqual([m.content for m in history], ["client", "hello"])
                self.assertEqual([m.content for m in result], expected)


class ConsoleInstructionRoutes(SchemaRouteHarness):
    async def submit(self, path, messages, **extra):
        self.sent.clear()
        body = ({"messages": messages} if path.endswith("completions")
                else {"input": messages, "store": False})
        response = await self.client.post(path, json={"model": MODEL, **body, **extra})
        self.assertEqual(response.status_code, 200, response.text[:256])
        self.assertEqual(len(self.sent), 1)
        data = response.json()
        output = (data["choices"][0]["message"]["content"] if "choices" in data
                  else data["output"][0]["content"][0]["text"])
        return self.sent[0].get("variables", self.sent[0]), output

    async def test_real_instruction_order_is_the_only_wire_change(self):
        rows = [{"role": "system", "content": "system"}, {"role": "developer", "content": "first"},
                {"role": "user", "content": "question"}, {"role": "developer", "content": "second"},
                {"role": "user", "content": "again"}]
        for channel in ("api_key", "web_proxy"):
            self.channel = channel
            for path in ("/v1/chat/completions", "/v1/responses"):
                with self.subTest(channel=channel, path=path):
                    extra = {"instructions": "top"} if path.endswith("responses") else {}
                    self.settings.update(inject_system_instruction="", inject_prefill="")
                    before, before_text = await self.submit(path, rows, **extra)
                    self.settings["inject_system_instruction"] = "operator"
                    after, after_text = await self.submit(path, rows, **extra)
                    base_parts = before.pop("systemInstruction")["parts"]
                    parts = after.pop("systemInstruction")["parts"]
                    expected = ("top\n" if extra else "") + "system\nfirst\nsecond"
                    self.assertEqual(base_parts, [{"text": expected}])
                    self.assertEqual(parts, [{"text": expected + "\noperator"}])
                    self.assertEqual(after, before)
                    self.assertEqual((after_text, before_text), ("ok", "ok"))

    async def test_empty_developer_tail_does_not_supplant_client_prefix(self):
        self.settings.update(inject_system_instruction="operator", inject_prefill="Service:", prefill_mode="smart")
        for channel in ("api_key", "web_proxy"):
            self.channel = channel
            for path in ("/v1/chat/completions", "/v1/responses"):
                text_type = "input_text" if path.endswith("responses") else "text"
                for blank in ("", " \n", [{"type": text_type, "text": " "}]):
                    with self.subTest(channel=channel, path=path, blank=blank):
                        rows = [{"role": "user", "content": "question"}, {"role": "assistant", "content": "Client: "},
                                {"role": "developer", "content": blank}]
                        wire, output = await self.submit(path, rows)
                        self.assertEqual(output, "Client: ok")
                        self.assertNotIn("Service:", str(wire["contents"]))
