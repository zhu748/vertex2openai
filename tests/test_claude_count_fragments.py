"""Anthropic fallback counts the original virtual prompt, not individual rounded turns."""
import json
from unittest import IsolatedAsyncioTestCase, TestCase, mock

import httpx

import claude_protocol as protocol
from main import app
from routes import claude_api
from usage import estimate_token_count


class CountFields(TestCase):
    def test_text_order_empty_fields_tool_json_and_separate_image_rounding(self):
        class SourceText(str):
            def __bool__(self):
                return True

            def __len__(self):
                raise AssertionError("join uses the underlying string")

            def isascii(self):
                raise AssertionError("only the underlying string is counted")

            def __str__(self):
                raise AssertionError("join does not call __str__")

        arguments = {"p": '字"\n🙂'}
        schema = {"type": "object", "description": "标记"}
        body = {
            "system": [None, {"text": ""}, {"text": SourceText("开")}],
            "messages": [{"content": "a"}, {"content": [
                {"type": "text", "text": 33}, {"type": "tool_use", "input": arguments},
                {"type": "tool_result", "content": [
                    {"type": "image", "source": "12"}, {"type": "text", "text": "z"},
                    {"type": "tool_use", "input": {"not": "a result text"}},
                ]},
                {"type": "image", "source": {"data": "1234"}},
                {"type": "image", "source": "not a top-level image source"},
            ]}],
            "tools": [{"name": "t", "description": "", "input_schema": schema},
                      {"input_schema": {object()}}],  # unsupported JSON remains ignored
        }
        fields = ["开", "a", json.dumps(arguments, ensure_ascii=False), "z", "t", json.dumps(schema, ensure_ascii=False)]
        expected = estimate_token_count("\n".join(fields)) + round(6 / 4)

        def inspect(fragments):
            self.assertNotIsInstance(fragments, str, "do not materialize the virtual join")
            parts = list(fragments)
            self.assertEqual(parts[::2], fields)
            self.assertEqual(parts[1::2], ["\n"] * (len(fields) - 1))
            self.assertTrue(all(type(piece) is str for piece in parts))
            return estimate_token_count(parts)

        with mock.patch.object(protocol, "_estimate_token_count", side_effect=inspect):
            self.assertEqual(protocol.estimate_request_tokens(body), expected)


class CountRoute(IsolatedAsyncioTestCase):
    async def test_fallback_and_exact_counts_through_messages_route(self):
        words = ["a" * 8192] * 16 + ["字🙂"]
        body = {"model": "gemini-3-flash-preview", "messages": [
            {"role": ("user", "assistant")[i % 2], "content": word} for i, word in enumerate(words)
        ]}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://offline",
                                     headers={"x-api-key": "test-key"}) as client:
            with (mock.patch.object(claude_api, "_express_exact_input_tokens", side_effect=[None, 37]) as count,
                  mock.patch.object(claude_api, "estimate_request_tokens", wraps=protocol.estimate_request_tokens) as estimate):
                for expected in (estimate_token_count("\n".join(words)), 37):
                    response = await client.post("/v1/messages/count_tokens", json=body)
                    self.assertEqual(response.status_code, 200, response.text)
                    self.assertEqual(response.json(), {"input_tokens": expected})
            self.assertEqual(count.await_count, 2)
            estimate.assert_called_once()
