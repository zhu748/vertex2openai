"""Translated Messages retire the parsed input, not the authenticated raw request."""
import json
import weakref
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

import httpx
from starlette import requests as starlette_requests
from starlette.responses import JSONResponse

from failed_request_bodies import FailedRequestBodies
from main import app
from request_ingress import current_ingress, ingress_budget
from routes import claude_api


PATH = "/v1/messages"
CURRENT_THOUGHT = "Summarize the review before answering."


class TrackedRoot(dict):
    pass


class TrackedThought(str):
    pass


def request_body(thinking):
    return {
        "model": "gemini-4-hydrogen", "max_tokens": 2048,
        "metadata": {"user_id": "offline-fixture"}, "thinking": thinking,
        "messages": [
            {"role": "user", "content": "Review the first build note."},
            {"role": "assistant", "content": [
                {"type": "thinking", "thinking": "Compare the output with the build note. " * 100,
                 "signature": "archived-fixture"},
                {"type": "text", "text": "The earlier build passed."},
            ]},
            {"role": "user", "content": "Now summarize the review."},
        ],
    }


def wire_body(body):
    return json.dumps(body, ensure_ascii=False, indent=2).encode("utf-8")


class ClaudeRequestLifetime(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.roots = []
        self.thoughts = []
        self.baseline = ingress_budget.used.copy()
        self.client = await self.enterAsyncContext(httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://offline",
            headers={"x-api-key": "test-key", "content-type": "application/json"},
        ))
        decoder = SimpleNamespace(loads=self.track_request)
        self.enterContext(patch.object(starlette_requests, "json", decoder))
        self.enterContext(patch.object(claude_api, "json", decoder))

    def track_request(self, raw):
        parsed = json.loads(raw)
        if not isinstance(parsed, dict) or "messages" not in parsed:
            return parsed
        root = TrackedRoot(parsed)
        self.roots.append(weakref.ref(root))
        thought = root["messages"][1]["content"][0]
        thought["thinking"] = TrackedThought(thought["thinking"])
        self.thoughts.append(weakref.ref(thought["thinking"]))
        return root

    async def assert_raw_and_lease(self, request, raw):
        self.assertEqual(await request.body(), raw)
        lease = current_ingress.get()
        self.assertTrue(lease.done)
        self.assertEqual(lease.held[1], len(raw))
        self.assertGreater(lease.held[2], 0)

    async def test_messages_releases_discarded_thoughts_without_changing_public_visibility(self):
        modes = ({"type": "disabled"}, {"type": "enabled", "budget_tokens": 1024})
        for thinking in modes:
            disabled = thinking["type"] == "disabled"
            raw = wire_body(request_body(thinking))

            async def upstream(translated, request):
                self.assertFalse(hasattr(request, "_json"), "Messages must not cache the decoded tree")
                self.assertIsNone(self.roots[-1]())
                self.assertIsNone(self.thoughts[-1]())
                await self.assert_raw_and_lease(request, raw)
                self.assertEqual(translated._claude_disable_thinking, disabled)
                self.assertEqual(translated.messages[1].content, "The earlier build passed.")
                self.assertIsNone(translated.messages[1].reasoning_content)
                return JSONResponse({"choices": [{"finish_reason": "stop", "message": {
                    "role": "assistant", "content": "The review is complete.", "reasoning_content": CURRENT_THOUGHT,
                }}]})

            with self.subTest(thinking=thinking), patch.object(claude_api, "call_upstream", side_effect=upstream):
                reply = await self.client.post(PATH, content=raw)
                self.assertEqual(reply.status_code, 200, reply.text)
                blocks = reply.json()["content"]
                self.assertEqual([block["type"] for block in blocks], ["text"] if disabled else ["thinking", "text"])
                if not disabled:
                    self.assertEqual(blocks[0]["thinking"], CURRENT_THOUGHT)
                self.assertEqual(blocks[-1]["text"], "The review is complete.")
                self.assertEqual(ingress_budget.used, self.baseline)
        self.assertEqual(len(self.thoughts), 2)

    async def test_token_count_keeps_original_body_for_fallback(self):
        body = request_body({"type": "disabled"})
        raw = wire_body(body)

        async def count(_translated, request, _model):
            self.assertIs(request._json, self.roots[-1]())
            self.assertIsNotNone(self.thoughts[-1]())
            await self.assert_raw_and_lease(request, raw)
            return None

        with patch.object(claude_api, "_express_exact_input_tokens", side_effect=count) as exact:
            reply = await self.client.post(PATH + "/count_tokens", content=raw)
        exact.assert_awaited_once()
        self.assertEqual(reply.status_code, 200, reply.text)
        self.assertEqual(reply.json(), {"input_tokens": claude_api.estimate_request_tokens(body)})
        self.assertEqual(ingress_budget.used, self.baseline)

    async def test_bad_input_keeps_anthropic_error_and_exact_failure_capture(self):
        store = FailedRequestBodies()
        store.set_enabled(True)
        examples = ((b'{"model":', "invalid JSON request body"),
                    (b" [1, 2] ", "request body must be a JSON object"))
        with (patch.object(claude_api.app_state, "failed_request_bodies", store),
              patch.object(claude_api, "call_upstream", new_callable=AsyncMock) as upstream):
            for raw, message in examples:
                with self.subTest(raw=raw):
                    reply = await self.client.post(PATH, content=raw)
                    self.assertEqual(reply.status_code, 400, reply.text)
                    payload = reply.json()
                    self.assertEqual(payload["type"], "error")
                    self.assertEqual(payload["error"], {"type": "invalid_request_error", "message": message})
                    self.assertEqual(store.get(reply.headers["x-trace-id"]), raw)
                    self.assertEqual(ingress_budget.used, self.baseline)
            upstream.assert_not_awaited()
