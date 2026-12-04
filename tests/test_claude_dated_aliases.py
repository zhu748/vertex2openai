"""A dated Claude alias must not silently change the selected upstream family member."""
import unittest
from unittest.mock import patch

import httpx
from starlette.responses import JSONResponse

import claude_protocol as protocol
from main import app
from routes import claude_api

BASE = "claude-sonnet-4-5"
STATIC = "gemini-3.8-flash"
NEWER = "gemini-4.0-flash"
CATALOG = [STATIC, NEWER]


class DatedAliases(unittest.TestCase):
    def test_only_a_real_eight_digit_date_on_a_known_version_base(self):
        for spelling in (
            BASE + "-20240229", BASE + "-20250630", BASE.upper() + "-20251015",
            BASE, BASE + "-20250929", BASE + "-251015", BASE + "-９９９９９９",
            BASE + "-latest-251015",  # Existing six-digit/-latest compatibility.
        ):
            with self.subTest(spelling=spelling):
                self.assertEqual(protocol.resolve_claude_model(spelling, CATALOG), (spelling, STATIC))

        for spelling in (
            BASE + "-20250229", BASE + "-20250631", BASE + "-00000101",
            BASE + "-2025101", BASE + "-202510159", BASE + "-２０２５１０１５",
            BASE + "-2025W011", BASE + "-20251015x", "claude-sonnet-other-20251015",
            BASE + "-20250929-20251015", BASE + "-20250101-20251015",
            BASE + "-251015-20251015", "claude-3-7-sonnet-latest-20251015",
            BASE + "-latest-20251015", BASE + "-20251015-latest",
        ):
            with self.subTest(spelling=spelling):
                self.assertEqual(protocol.resolve_claude_model(spelling, CATALOG), (spelling, NEWER))

        other = "other-20251015"
        self.assertEqual(protocol.resolve_claude_model(other, CATALOG), (other, other))

    def test_full_name_wins_even_when_it_looks_like_a_base_with_a_date(self):
        explicit = "gemini-2.5-flash"
        for spelling in (BASE + "-20250929", BASE + "-20250631"):
            with self.subTest(spelling=spelling), patch.dict(protocol._CLAUDE_MODEL_ALIASES, {spelling: explicit}):
                self.assertEqual(protocol.resolve_claude_model(spelling, [*CATALOG, explicit]), (spelling, explicit))
                # Unavailable exact target: select the family, not the available base alias.
                self.assertEqual(protocol.resolve_claude_model(spelling, CATALOG), (spelling, NEWER))


class MountedDatedAliases(unittest.IsolatedAsyncioTestCase):
    async def test_messages_and_count_use_the_same_reachable_model(self):
        alias = BASE + "-20251015"
        body = {"model": alias, "max_tokens": 2, "messages": [{"role": "user", "content": "hi"}]}
        completion = JSONResponse({"choices": [{"message": {"role": "assistant", "content": "ok"},
                                                "finish_reason": "stop"}]})
        with (patch.object(app.state.express_key_manager, "get_total_keys", return_value=1),
              patch.object(claude_api.translated_catalog, "available_models") as catalog,
              patch.object(claude_api, "call_upstream", return_value=completion) as send,
              patch.object(claude_api, "_express_exact_input_tokens", return_value=3) as count):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://offline",
                                         headers={"x-api-key": "test-key"}) as client:
                for models, expected in ((CATALOG, STATIC), ([NEWER], NEWER)):
                    catalog.return_value = models
                    with self.subTest(route="messages", models=models):
                        reply = await client.post("/v1/messages", json=body)
                        self.assertEqual(reply.status_code, 200, reply.text)
                        self.assertEqual(reply.json()["model"], alias)
                        self.assertEqual(send.await_args.args[0].model, expected)
                    with self.subTest(route="count_tokens", models=models):
                        reply = await client.post("/v1/messages/count_tokens", json=body)
                        self.assertEqual(reply.status_code, 200, reply.text)
                        self.assertEqual(reply.json(), {"input_tokens": 3})
                        request, _, target = count.await_args.args
                        self.assertEqual((request.model, target), (expected, expected))
