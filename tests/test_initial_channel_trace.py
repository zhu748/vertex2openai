"""A translated ingress label describes one configuration, not a selected provider."""
import unittest
from unittest.mock import patch

import httpx
from starlette.responses import JSONResponse

from main import app
from request_tracking import current_trace
from routes import chat_api, claude_api, responses_api
from runtime_state import app_state


class InitialChannelTrace(unittest.IsolatedAsyncioTestCase):
    async def test_mounted_translated_routes_sample_one_mode_before_dispatch(self):
        message = {"role": "user", "content": "hi"}
        model = "gemini-test"
        routes = (
            ("/v1/chat/completions", "openai", chat_api, "_call_upstream", {"messages": [message]}),
            ("/v1/messages", "claude", claude_api, "call_upstream", {"messages": [message], "max_tokens": 4}),
            ("/v1/responses", "responses", responses_api, "call_upstream", {"input": "hi"}),
        )
        sample = []

        async def upstream(*_args):
            data = current_trace.get().data
            sample.append((data["protocol"], data["channel"], data["model"], data["stream"]))
            return JSONResponse({"error": {"message": "not available"}}, status_code=429,
                                headers={"retry-after": "30"})

        modes = (("web_proxy", "mixed", "cookie"), ("api_key", "web_proxy", "express"),
                 ("mixed", "api_key", "mixed"))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test",
                                     headers={"authorization": "Bearer test-key", "x-resumable": "false"}) as client:
            for path, protocol, route, method, fields in routes:
                for stream in (False, True):
                    for before, after, expected in modes:
                        sample.clear()
                        with (self.subTest(path=path, stream=stream, before=before, after=after),
                              patch.object(app_state, "get_channel_mode", side_effect=(before, after)) as mode,
                              patch.object(route, method, side_effect=upstream) as send):
                            reply = await client.post(path, json={"model": model, "stream": stream, **fields})
                            self.assertEqual(reply.status_code, 429, reply.text)
                            self.assertEqual(reply.headers.get("retry-after"), "30")
                            self.assertEqual(sample, [(protocol, expected, model, stream)])
                            mode.assert_called_once_with()
                            send.assert_awaited_once()
