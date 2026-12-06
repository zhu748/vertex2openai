"""The Lab keeps its translated chat stream alive without treating comments as model output."""
import asyncio
import json
from unittest.mock import patch

import pytest
from asgi_peer import Peer
from channel_dispatch import express_upstream
from console_auth import AUTH_COOKIE, issue_session, revoke_session
from credential_config import credential_target
from fastapi.responses import JSONResponse, StreamingResponse
from runtime_state import app_state
from sse_payloads import chunks
from streaming import HEARTBEAT_FRAME


@pytest.mark.parametrize("spec", ["2.3", "2.4"])
@pytest.mark.parametrize("stream", [False, True])
@pytest.mark.parametrize("failure", [False, True])
def test_lab_delivers_only_complete_gateway_heartbeats_before_content_or_error(spec, stream, failure):
    async def run(token):
        waiting, release = asyncio.Event(), asyncio.Event()
        calls, closed = [], []
        record = {"key": "fixture", "project_id": "fixture-project", "enabled": True}
        payload = ({"error": {"code": 429, "message": "provider busy", "retry_after": "17"}} if failure else
                   {"choices": [{"delta": {"content": "答"}, "finish_reason": "stop"}]})

        async def wait():
            waiting.set()
            await release.wait()

        async def express(completion, request, *, credential_record):
            calls.append((completion.stream, credential_record))
            if not completion.stream:
                await wait()
                return JSONResponse(payload, status_code=429 if failure else 200)

            async def source():
                try:
                    # One real heartbeat, split across chunks and followed by unrelated fields.
                    yield ": keep-"
                    yield b"alive\n\n: ping\r\n\r\n: keep-alive\nid: private-id\n\n: private-note\n\n"
                    await wait()
                    # A comment next to data is not a standalone heartbeat and must not hide the data.
                    yield ": keep-alive\ndata: " + json.dumps(payload) + "\n\n"
                    yield "data: [DONE]\n\n"
                finally:
                    closed.append(True)
            return StreamingResponse(source(), media_type="text/event-stream")

        peer = Peer("/api/lab/run", spec=spec, headers=[(b"cookie", f"{AUTH_COOKIE}={token}".encode())],
                    payload={"model": "gemini-4-neon", "target": credential_target("express", record),
                             "stream": stream})
        with patch.object(app_state, "get_express_keys", return_value=[record]), patch.object(
                express_upstream, "chat_completions", express):
            task = asyncio.create_task(peer.run())
            try:
                await asyncio.wait_for(waiting.wait(), 3)
                early = [m["body"] for m in peer.messages if m.get("body")]
            finally:
                release.set()
                await asyncio.wait_for(task, 3)

        assert calls == [(stream, record)] and len(closed) == int(stream)
        assert peer.messages[0]["status"] == 200
        assert chunks(early[0].decode())[0]["type"] == "inspect"
        # Shared dispatch emits one startup heartbeat; the selected stream supplies the other.
        assert early[1:] == [HEARTBEAT_FRAME.encode()] * (2 if stream else 0)
        raw = peer.delivered_body
        assert raw.count(HEARTBEAT_FRAME.encode()) == (2 if stream else 0)
        assert b": ping" not in raw and b"private-id" not in raw and b"private-note" not in raw
        events = chunks(raw.decode())
        if failure:
            assert [e["type"] for e in events] == ["inspect", "error"]
            assert (events[-1]["code"], events[-1]["message"]) == (429, "provider busy")
        else:
            assert [e["type"] for e in events] == ["inspect", "content", "done"]
            assert (events[1]["delta"], events[-1]["finish_reason"]) == ("答", "stop")

    token = issue_session()
    try:
        asyncio.run(run(token))
    finally:
        revoke_session(token)


@pytest.mark.parametrize(("stream", "media_type", "expected"), [
    (True, "application/json; note=text/event-stream", 0),
    (True, "text/event-stream-extra", 0),
    (True, None, 0),
    (False, "text/event-stream", 0),
    (True, "Text/Event-Stream; charset=utf-8", 1),
])
def test_lab_keepalive_requires_stream_intent_and_sse_media(stream, media_type, expected):
    from fastapi.testclient import TestClient
    from main import app
    from routes import console_lab

    async def adapter(*_args, **_kwargs):
        async def body():
            yield HEARTBEAT_FRAME
            yield 'data: {"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}\n\n'
        return StreamingResponse(body(), media_type=media_type)

    token = issue_session()
    client = TestClient(app)
    try:
        client.cookies.set(AUTH_COOKIE, token)
        with patch.object(console_lab, "call_upstream", adapter):
            result = client.post("/api/lab/run", json={"model": "gemini-4-neon", "stream": stream})
        assert result.status_code == 200
        assert [e["type"] for e in chunks(result.text)] == ["inspect", "content", "done"]
        assert result.content.count(HEARTBEAT_FRAME.encode()) == expected
    finally:
        client.close()
        revoke_session(token)


def test_heartbeat_releases_previous_joined_data_before_delivery_and_next_read():
    from contextlib import aclosing
    import sys
    from types import SimpleNamespace

    from routes import console_lab

    async def run():
        waiting, release = asyncio.Event(), asyncio.Event()
        size = 512 * 1024
        parsed = []

        def loads(data):
            # Hold one observable reference to the joined JSON bytes, not its frame or decoded payload.
            parsed.append(data)
            return json.loads(data)

        async def source():
            yield b'data: {"text":"' + b'x' * size + b'"}\n\n'
            yield HEARTBEAT_FRAME
            waiting.set()
            await release.wait()
            yield b'data: [DONE]\n\n'

        response = StreamingResponse(source(), media_type="text/event-stream")
        with patch.object(console_lab, "json", SimpleNamespace(loads=loads)):
            async with asyncio.timeout(3), aclosing(console_lab._payloads(response, forward_heartbeats=True)) as items:
                assert len((await anext(items))["text"]) == size
                assert await anext(items) == HEARTBEAT_FRAME.encode()
                assert len(parsed) == 1
                # At heartbeat delivery only our list and getrefcount should own the previous join.
                owners = sys.getrefcount(parsed[0])
                assert owners == 2
                following = asyncio.create_task(anext(items, None))
                try:
                    await waiting.wait()
                    owners = sys.getrefcount(parsed[0])
                    assert owners == 2
                finally:
                    release.set()
                    assert await following is None

    asyncio.run(run())
