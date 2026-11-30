"""An empty signed Gemini thought must remain a thought in translated history."""
import base64

from test_req_round15_contracts import chunks
from test_responses_api import MODEL, assistant, continuation, event_list, request, signature
import test_responses_outcomes
from test_schema_contract_fidelity import SchemaRouteHarness


TEXT_FIELDS = (("absent", {}), ("null", {"text": None}), ("empty", {"text": ""}))
THOUGHT, STANDALONE, FUNCTION = b"\x01actual-thought", b"\x02standalone", b"\x03function-call"
THOUGHT_B64, STANDALONE_B64 = (base64.b64encode(value).decode() for value in (THOUGHT, STANDALONE))
TOOL_ID = "offline-empty-thought-tool"
PROMPT = "Read the offline fixture."
REPORT = "I can check."
CHAT = {"model": MODEL, "tools": [{"type": "function", "function": {
    "name": "count_colors", "parameters": {"type": "object"}}}]}


def provider_parts(text_fields, *, default_shell=False):
    thought = {"thought": True, "thoughtSignature": THOUGHT_B64, **text_fields}
    if default_shell:
        thought["functionCall"] = {"name": "", "id": "", "args": {}, "partialArgs": [], "willContinue": False}
    return [{"text": REPORT}, thought, {"thoughtSignature": STANDALONE_B64}, assistant(TOOL_ID, FUNCTION)]


class SignedEmptyThoughtRoutes(SchemaRouteHarness):
    post_at = test_responses_outcomes.ResponsesOutcomes.post_at

    def chat_message(self, response, delivery):
        if delivery == "json":
            choice, = response.json()["choices"]
            self.assertEqual(choice["finish_reason"], "tool_calls")
            return choice["message"]
        self.assertTrue(response.text.rstrip().endswith("data: [DONE]"))
        message = {"role": "assistant", "content": ""}
        tool = {"type": "function", "function": {"arguments": ""}}
        terminal = []
        for chunk in chunks(response.text):
            self.assertNotIn("error", chunk)
            for choice in chunk["choices"]:
                if choice["finish_reason"]:
                    terminal.append(choice["finish_reason"])
                delta = choice["delta"]
                message["content"] += delta.get("content") or ""
                self.assertFalse(delta.get("reasoning_content"))
                if delta.get("extra_content"):
                    message["extra_content"] = delta["extra_content"]
                for fragment in delta.get("tool_calls", ()):
                    self.assertEqual(fragment["index"], 0)
                    for key in ("id", "extra_content"):
                        if fragment.get(key):
                            tool[key] = fragment[key]
                    function = fragment.get("function", {})
                    if function.get("name"):
                        tool["function"]["name"] = function["name"]
                    tool["function"]["arguments"] += function.get("arguments") or ""
        self.assertEqual(terminal, ["tool_calls"])
        return {**message, "tool_calls": [tool]}

    def assert_replayed_originals(self):
        self.assertEqual(len(self.sent), 2)
        wire = self.sent[-1].get("variables", self.sent[-1])
        model, = [turn for turn in wire["contents"] if turn["role"] == "model"]
        caption, thought, standalone, function = model["parts"]
        self.assertEqual(caption, {"text": REPORT})
        self.assertEqual((thought.get("text"), thought.get("thought"), signature(thought)), ("", True, THOUGHT))
        self.assertEqual((standalone.get("text"), standalone.get("thought"), signature(standalone)),
                         ("", None, STANDALONE))
        self.assertEqual((function["functionCall"]["id"], signature(function)), (TOOL_ID, FUNCTION))
        result, = (part for turn in wire["contents"] for part in turn["parts"] if "functionResponse" in part)
        self.assertEqual(result["functionResponse"]["id"], TOOL_ID)
        self.assertNotIn("thoughtSignature", result)

    async def test_chat_json_live_and_buffered_stream_round_trip(self):
        user = {"role": "user", "content": PROMPT}
        for self.channel in ("api_key", "web_proxy"):
            for delivery in ("json", "stream", "fake"):
                self.settings["fake_streaming"] = delivery == "fake"
                for variant, text_fields in TEXT_FIELDS:
                    with self.subTest(channel=self.channel, delivery=delivery, variant=variant):
                        self.sent.clear()
                        # Cookie can return an empty FunctionCall shell on a
                        # separate thought. It does not own this signature.
                        self.reply = provider_parts(text_fields, default_shell=self.channel == "web_proxy")
                        first = await self.client.post("/v1/chat/completions", json={
                            **CHAT, "messages": [user], "stream": delivery != "json"})
                        self.assertEqual(first.status_code, 200, first.text[:320])
                        message = self.chat_message(first, delivery)
                        self.assertEqual(message["content"], REPORT)
                        self.assertFalse(message.get("reasoning_content"))
                        self.reply = {"text": "Done."}
                        result = {"role": "tool", "tool_call_id": TOOL_ID, "content": "offline result"}
                        second = await self.client.post("/v1/chat/completions", json={
                            **CHAT, "messages": [user, message, result]})
                        self.assertEqual(second.status_code, 200, second.text[:320])
                        self.assert_replayed_originals()

    async def test_responses_json_and_sse_round_trip(self):
        for self.channel in ("api_key", "web_proxy"):
            for phase in ("json", "late"):
                for variant, text_fields in TEXT_FIELDS:
                    with self.subTest(channel=self.channel, phase=phase, variant=variant):
                        self.sent.clear()
                        self.reply = provider_parts(text_fields)
                        first = await self.post_at(request(input=PROMPT, stream=phase == "late"), phase)
                        self.assertEqual(first.status_code, 200, first.text[:320])
                        public = event_list(first.text)[-1]["response"] if phase == "late" else first.json()
                        self.assertEqual(public["status"], "completed")
                        self.reply = {"text": "Done."}
                        again = await self.post_at(request(input=continuation(PROMPT, public["output"])), "json")
                        self.assertEqual(again.status_code, 200, again.text[:320])
                        self.assert_replayed_originals()

    async def test_cookie_native_keeps_the_raw_thought_without_inventing_text(self):
        self.channel = "web_proxy"
        body = {"contents": [{"role": "user", "parts": [{"text": PROMPT}]}]}
        for action in ("generateContent", "streamGenerateContent?alt=sse"):
            for variant, text_fields in TEXT_FIELDS:
                with self.subTest(action=action, variant=variant):
                    self.reply = provider_parts(text_fields, default_shell=True)
                    response = await self.client.post(f"/v1beta/models/{MODEL}:{action}", json=body)
                    self.assertEqual(response.status_code, 200, response.text[:320])
                    stream = "?alt=sse" in action
                    docs = chunks(response.text) if stream else [response.json()]
                    parts = [part for doc in docs for candidate in doc["candidates"]
                             for part in candidate.get("content", {}).get("parts", ())]
                    thought, = (part for part in parts if signature(part) == THOUGHT)
                    blank, = (part for part in parts if signature(part) == STANDALONE)
                    expected = {"thought": True, "thoughtSignature": THOUGHT_B64}
                    if variant == "empty":
                        expected["text"] = ""
                    self.assertEqual(thought, expected)
                    self.assertEqual(blank, {"thoughtSignature": STANDALONE_B64})
