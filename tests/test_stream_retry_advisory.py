"""Retry-After survives stream fallback and HTTP-to-SSE error projection."""
import asyncio
import json
from unittest.mock import AsyncMock, patch

import httpx
from fastapi.responses import JSONResponse, StreamingResponse

import channel_dispatch as dispatch
from resumable import DONE_FRAME, ResumableStore
from routes import chat_api
from test_parallel_tool_controls import _request
from test_replay_http_delivery import Peer
from test_schema_contract_fidelity import SchemaRouteHarness


PRIMARY = {"error": {"code": 503, "message": "主通道不可用", "type": "upstream_error", "param": None,
                     "details": {"source": "primary"}}, "request_id": "primary"}
STANDBY = {"error": {"code": 429, "message": "standby quota"}}
OUTPUT = 'data: {"choices":[{"index":0,"delta":{"content":"already visible"}}]}\n\n'
PRIMARY_FRAME = f"data: {json.dumps(PRIMARY, ensure_ascii=False)}\n\n"


def _headers(hint):
    return {} if hint is None else {"Retry-After": hint}


def _http_error(code, message, hint):
    request = httpx.Request("POST", "https://offline.invalid/mock")
    response = httpx.Response(code, headers=_headers(hint), request=request)
    return httpx.HTTPStatusError(message, request=request, response=response)


def _data(text):
    values = [line[6:] for line in text.splitlines() if line.startswith("data: ")]
    return [value if value == "[DONE]" else json.loads(value) for value in values]


class StreamRetryAdvisoryTests(SchemaRouteHarness):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.settings.update(resumable_enabled=True, cross_channel_fallback=True)
        self.store = ResumableStore()
        self.addAsyncCleanup(self.store.aclose)
        self.enterContext(patch.object(chat_api, "resumable_store", self.store))

    @staticmethod
    def _adapter(phase, *, primary_hint=None, primary_header=None, committed=False):
        async def produce(*_args, **_kwargs):
            details = PRIMARY["error"]
            if primary_hint is not None:
                details = {**details, "retry_after": primary_hint}
            payload = {**PRIMARY, "error": details}
            if phase == "setup":
                return JSONResponse(payload, status_code=503, headers=_headers(primary_header))

            async def frames():
                if committed:
                    yield OUTPUT
                dispatch.stats.add_error()
                yield f"data: {json.dumps(payload, ensure_ascii=False)}\n\n".encode()
                yield DONE_FRAME

            return StreamingResponse(frames(), media_type="text/event-stream")

        return AsyncMock(side_effect=produce)

    @staticmethod
    def _standby(mode, hint):
        if mode == "raise":
            return AsyncMock(side_effect=_http_error(429, STANDBY["error"]["message"], hint))
        return AsyncMock(return_value=JSONResponse(STANDBY, status_code=429, headers=_headers(hint)))

    def assert_chat(self, text, payload):
        self.assertEqual(_data(text), [payload, "[DONE]"])
        self.assertNotIn("standby quota", text)

    def assert_claude(self, text, message, hint, *, error_type="overloaded_error"):
        error, = [frame for frame in _data(text) if frame["type"] == "error"]
        self.assertEqual(error["error"], {"message": message, "type": error_type})
        expected = [] if hint is None else [f": retry-after {hint}"]
        self.assertEqual([line for line in text.splitlines() if line.startswith(": retry-after")], expected)
        self.assertNotIn("standby quota", text)
        self.assertNotIn("event: message_stop", text)

    async def test_failed_standby_preserves_primary_error_in_direct_replay_and_cursor(self):
        hint = "42.5"
        expected = {**PRIMARY, "error": {**PRIMARY["error"], "retry_after": hint}}
        for phase in ("setup", "event"):
            for mode in ("return", "raise"):
                with self.subTest(phase=phase, mode=mode):
                    primary, standby = self._adapter(phase), self._standby(mode, hint)
                    path, body = _request("openai", None, tools=False, stream=True)
                    headers = {"X-Resumable": "true", "Idempotency-Key": phase + mode}
                    with (patch.object(dispatch.express_upstream, "chat_completions", primary),
                          patch.object(dispatch.cookie_upstream, "chat_completions", standby)):
                        direct = await self.client.post(path, json=body)
                        self.assertEqual(direct.status_code, 200)
                        self.assertNotIn("retry-after", direct.headers)  # already committed
                        self.assert_chat(direct.text, expected)

                        first = await self.client.post(path, json=body, headers=headers)
                        rid = first.headers["x-resume-id"]
                        again = await self.client.post(path, json=body, headers=headers)
                        cursor = await self.client.post(path, params={"resume_from": 0}, json=body,
                            headers={"X-Resumable": "true", "X-Resume-Id": rid})
                        suffix = await self.client.post(path, json=body,
                            headers={"X-Resumable": "true", "Last-Event-ID": f"{rid}:0"})
                        for response in (first, again, cursor):
                            self.assertEqual((response.status_code, response.headers["x-resume-id"]), (200, rid))
                            self.assert_chat(response.text, expected)
                        self.assertEqual((again.headers["x-resumable-replay"], cursor.headers["x-resumable-replay"]),
                                         ("1", "1"))
                        self.assertEqual(_data(suffix.text), ["[DONE]"])
                        self.assertEqual((primary.await_count, standby.await_count), (2, 2))
                        retained = await self.client.get(f"/v1/resumable/{rid}")
                        self.assertEqual(retained.json()["status"], "error")
                        self.assert_chat("".join(event["data"] for event in retained.json()["events"]), expected)

    async def test_failed_standby_projects_only_the_advisory_in_claude(self):
        path, body = _request("claude", None, tools=False, stream=True)
        hint = "Fri, 01 Jan 2100 00:00:00 GMT"
        for phase in ("setup", "event"):
            for mode in ("return", "raise"):
                with self.subTest(phase=phase, mode=mode):
                    primary, standby = self._adapter(phase), self._standby(mode, hint)
                    with (patch.object(dispatch.express_upstream, "chat_completions", primary),
                          patch.object(dispatch.cookie_upstream, "chat_completions", standby)):
                        response = await self.client.post(path, json=body)
                    self.assertEqual(response.status_code, 200)
                    self.assertNotIn("retry-after", response.headers)
                    self.assert_claude(response.text, PRIMARY["error"]["message"], hint)
                    primary.assert_awaited_once()
                    standby.assert_awaited_once()

    async def test_invalid_or_missing_standby_advisories_never_change_the_primary(self):
        path, body = _request("openai", None, tools=False, stream=True)
        for phase in ("setup", "event"):
            for mode in ("return", "raise"):
                for hint in (None, "invalid", "7" * 129, "0"):
                    with self.subTest(phase=phase, mode=mode, hint=hint):
                        primary, standby = self._adapter(phase), self._standby(mode, hint)
                        with (patch.object(dispatch.express_upstream, "chat_completions", primary),
                              patch.object(dispatch.cookie_upstream, "chat_completions", standby)):
                            response = await self.client.post(path, json=body)
                        self.assert_chat(response.text, PRIMARY)
                        if phase == "event":
                            self.assertIn(PRIMARY_FRAME, response.text)  # no wire rewrite without a useful hint
                        primary.assert_awaited_once()
                        standby.assert_awaited_once()

    async def test_primary_hint_and_content_commit_boundaries_stay_authoritative(self):
        path, body = _request("openai", None, tools=False, stream=True)
        past = "Fri, 01 Jan 1999 00:00:00 GMT"
        cases = (("setup", None, "5", False, "42", "5", 0),
                 ("setup", None, "0", False, "42", "42", 1),
                 ("setup", None, past, False, "42", "42", 1),
                 ("setup", None, "0", False, "bad", "0", 1),
                 ("setup", "3", None, False, "42", "3", 1),
                 ("event", "5", None, False, "42", "5", 0),
                 ("event", "0", None, False, "42", "42", 1),
                 ("event", "0", None, False, None, "0", 1),
                 ("event", past, None, False, "42", "42", 1),
                 ("event", None, None, True, "42", None, 0))
        for phase, own, header, committed, alternate, expected, switches in cases:
            with self.subTest(phase=phase, own=own, header=header, committed=committed):
                primary = self._adapter(phase, primary_hint=own, primary_header=header, committed=committed)
                standby = self._standby("return", alternate)
                with (patch.object(dispatch.express_upstream, "chat_completions", primary),
                      patch.object(dispatch.cookie_upstream, "chat_completions", standby)):
                    response = await self.client.post(path, json=body)
                self.assertEqual(standby.await_count, switches)
                if phase == "setup" and header == "5":
                    self.assertEqual(response.status_code, 503)
                    self.assertEqual(response.headers["retry-after"], "5")
                    self.assertEqual(response.json(), PRIMARY)
                else:
                    primary_error = (PRIMARY if expected is None else
                                     {**PRIMARY, "error": {**PRIMARY["error"], "retry_after": expected}})
                    if committed:
                        self.assertIn(OUTPUT + PRIMARY_FRAME, response.text)
                        self.assertEqual(_data(response.text), [*_data(OUTPUT), primary_error, "[DONE]"])
                    else:
                        self.assert_chat(response.text, primary_error)

    async def test_setup_exception_retains_only_its_valid_advisory_across_http_commit(self):
        self.settings["cross_channel_fallback"] = False
        message = "primary request must wait"
        for dialect in ("openai", "claude"):
            for late, hint in ((False, "8"), (False, "bad"), (True, "8"), (True, "0"), (True, "bad"),
                               (True, None), (True, "9" * 129)):
                with self.subTest(late=late, hint=hint, dialect=dialect):
                    started = asyncio.Event()
                    path, body = _request(dialect, None, tools=False, stream=True)
                    peer = Peer(path, payload=body, headers=[(b"x-resumable", b"false")])

                    async def primary(*_args, **_kwargs):
                        if late:
                            await started.wait()
                        raise _http_error(429, message, hint)

                    async def watch(message):
                        if message["type"] == "http.response.start":
                            started.set()

                    with patch.object(dispatch.express_upstream, "chat_completions", side_effect=primary) as call:
                        await asyncio.wait_for(peer.run(watch), 2)
                        call.assert_awaited_once()
                    status = peer.messages[0]["status"]
                    headers = dict(peer.messages[0]["headers"])
                    wire = b"".join(m.get("body", b"") for m in peer.messages).decode()
                    expected = hint if hint in ("8", "0") else None
                    if not late:
                        self.assertEqual(status, 429)
                        self.assertEqual(headers.get(b"retry-after"), expected.encode() if expected else None)
                        self.assertEqual(json.loads(wire)["error"]["message"], message)
                    elif dialect == "claude":
                        self.assertEqual(status, 200)
                        self.assertNotIn(b"retry-after", headers)
                        self.assert_claude(wire, message, expected, error_type="rate_limit_error")
                    else:
                        self.assertEqual(status, 200)
                        self.assertNotIn(b"retry-after", headers)
                        error = {"message": message, "type": "upstream_error", "code": 429, "param": None}
                        if expected is not None:
                            error["retry_after"] = expected
                        self.assert_chat(wire, {"error": error})
