"""Offline regression for console-only generation and persisted summaries."""

import json
from unittest.mock import patch

from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.testclient import TestClient

import config
from channel_dispatch import cookie_upstream, express_upstream
from console_history import history, token_counts
from usage import map_usage
from generation_policy import retry_settings_snapshot
from main import app
from metrics_store import MetricsStore
from request_tracking import RequestTrace
from routes import console_lab


def _login(client, monkeypatch):
    monkeypatch.setattr(config, "API_KEY", "lab-test-password")
    monkeypatch.delenv("ADMIN_PASSWORD", raising=False)
    assert client.post("/api/login", json={"password": "lab-test-password"}).status_code == 200


def _events(response):
    return [json.loads(line[5:]) for line in response.text.splitlines() if line.startswith("data:")]


def test_lab_requires_console_session_and_checks_origin(monkeypatch):
    client = TestClient(app, raise_server_exceptions=True)
    try:
        client.cookies.clear()
        for path in ("/api/lab/run", "/api/lab/inspect", "/api/records/clear"):
            assert client.post(path, json={"model": "gemini-4-neon"}).status_code == 401
        for path in ("/api/lab/targets", "/api/live", "/api/records", "/api/console/overview"):
            assert client.get(path).status_code == 401
        _login(client, monkeypatch)
        assert client.post("/api/lab/run", headers={"Origin": "https://different.example"},
                           json={"model": "gemini-4-neon"}).status_code == 403
    finally:
        client.close()


def test_lab_stream_and_json_use_only_the_selected_credential(monkeypatch):
    record = {"key": "fixture-key", "project_id": "project-fixture", "enabled": False}
    monkeypatch.setattr(console_lab.app_state, "get_express_keys", lambda: [record])
    monkeypatch.setattr(console_lab.app_state, "get_cookie_accounts", lambda: [])
    calls = []

    async def express(request, fastapi_request, credential_record=None):
        calls.append((credential_record, retry_settings_snapshot(console_lab.app_state)["retry_max"]))
        usage = {"prompt_tokens": 12, "completion_tokens": 6,
                 "prompt_tokens_details": {"cached_tokens": 4},
                 "completion_tokens_details": {"reasoning_tokens": 2}}
        if not request.stream:
            return JSONResponse({"choices": [{"message": {"content": "OK"}, "finish_reason": "stop"}],
                                 "usage": usage})

        async def frames():
            yield 'data: {"choices":[{"delta":{"reasoning_content":"think"}}]}\n\n'
            yield 'data: {"choices":[{"delta":{"content":"OK"},"finish_reason":"stop"}]}\n\n'
            yield f'data: {json.dumps({"usage": usage})}\n\n'
            yield "data: [DONE]\n\n"
        return StreamingResponse(frames(), media_type="text/event-stream")

    with patch.object(express_upstream, "chat_completions", express), patch.object(
            cookie_upstream, "chat_completions", side_effect=AssertionError("unexpected fallback")):
        client = TestClient(app)
        _login(client, monkeypatch)
        targets = client.get("/api/lab/targets").json()["items"]
        assert len(targets) == 1
        assert record["key"] not in json.dumps(targets)
        assert "已停用" in targets[0]["label"]
        body = {"model": "gemini-4-neon", "target": targets[0]["id"]}
        assert client.post("/api/lab/inspect", json=body).json()["payload"]["project_id"] == "project-fixture"
        for stream in (False, True):
            response = client.post("/api/lab/run", json={**body, "stream": stream})
            assert response.headers["x-trace-id"].startswith("trace-")
            assert response.headers["cache-control"] == "no-store"
            events = _events(response)
            assert [event["type"] for event in events] == (
                ["inspect", "thought", "content", "done"] if stream else ["inspect", "content", "done"]), events[-1].get("message")
            assert events[-2]["delta"] == "OK"
            assert events[-1]["usage"]["output_tokens"] == 4
            assert events[-1]["usage"]["cached_tokens"] == 4
        assert calls == [(record, 0), (record, 0)]
        assert client.post("/api/lab/run", json={**body, "target": "key:missing"}).status_code == 400
        client.close()


def test_completed_trace_persists_metrics_without_diagnostic_content(monkeypatch, tmp_path):
    store = MetricsStore(str(tmp_path / "metrics.db"))
    monkeypatch.setattr(history, "store", store)
    trace = RequestTrace("/v1/chat/completions", history.submit)
    trace.configure(model="gemini-4-neon", channel="express", protocol="openai", mode="stream",
                    credential_target="key:fixture")
    trace.start_generation()
    trace.attempt()
    trace.log("fixture-diagnostic-content")
    trace.inspect_payload({"choices": [{"delta": {"content": "hello"}}], "usage": {
        "prompt_tokens": 30, "completion_tokens": 20,
        "prompt_tokens_details": {"cached_tokens": 10},
        "completion_tokens_details": {"reasoning_tokens": 5},
    }})
    trace.configure(credential_target="key:never-attempted")
    trace.end_connection()
    assert history.pending.empty()
    trace.end_generation()
    history.flush()
    store.close()
    reopened = MetricsStore(str(tmp_path / "metrics.db"))
    monkeypatch.setattr(history, "store", reopened)

    client = TestClient(app)
    try:
        _login(client, monkeypatch)
        overview = client.get("/api/console/overview?range=7d").json()
        assert overview["total"] == overview["sparkline_7d"][-1]["total"] == 1
        assert overview["cached_tokens"] == 10
        assert overview["thought_tokens"] == 5
        assert overview["output_tokens"] == 15
        records = client.get("/api/records").json()
        assert records["total"] == 1
        assert records["records"][0]["model"] == "gemini-4-neon"
        assert "fixture-diagnostic-content" not in json.dumps(records)
        assert client.post("/api/records/clear").status_code == 200
        assert client.get("/api/records").json()["total"] == 0
        assert client.get("/api/console/overview?range=all").json()["total"] == 1
        assert reopened.credential_counts(["key:fixture", "key:never-attempted"]) == {"key:fixture": 1}
    finally:
        client.close()
        reopened.close()


def test_console_catalog_groups_preserve_flat_and_legacy_sources():
    from model_loader import _normalize_models_config

    config = _normalize_models_config({
        "models": ["legacy", "first"],
        "categories": [
            {"id": " group ", "label": " group ", "models": [" first ", "first", "second"],
             "capabilities": {"thinking_levels": ["low", "high"], "supports_search": False}},
            {"id": "later", "models": ["second", "third"]},
            {"label": "ignored", "models": [None, " "]},
        ],
        "model_capabilities": {"first": {"thinking_levels": ["high"], "max_nonstream_output_tokens": 2048}},
    })
    assert config == {
        "models": ["first", "second", "third", "legacy"],
        "categories": [
            {"id": "group", "label": "group", "models": ["first", "second"],
             "capabilities": {"thinking_levels": ["low", "high"], "supports_search": False}},
            {"id": "later", "label": "later", "models": ["third"]},
        ],
        "capability_overrides": {
            "first": {"thinking_levels": ["high"], "supports_search": False,
                      "max_nonstream_output_tokens": 2048},
            "second": {"thinking_levels": ["low", "high"], "supports_search": False},
        },
    }
    assert _normalize_models_config({"vertex_express_models": ["test"]}) == {"models": ["test"]}
    assert _normalize_models_config({"categories": [{"label": "new", "models": ["third"]}]})["models"] == ["third"]


def test_catalog_merge_keeps_local_groups_and_adds_remote_models():
    from model_loader import _merge_models_config, _normalize_models_config

    local = _normalize_models_config({"categories": [
        {"id": "shared", "label": "本地分组", "models": ["kept", "shared"],
         "capabilities": {"thinking_levels": ["low", "high"]}},
    ]})
    remote = _normalize_models_config({"categories": [
        {"id": "shared", "label": "远程分组", "models": ["shared", "added"],
         "capabilities": {"supports_search": False}},
        {"id": "new", "models": ["remote-only"]},
    ], "models": ["remote-only", "plain"]})

    merged = _merge_models_config(remote, local)
    assert merged["models"] == ["kept", "shared", "added", "remote-only", "plain"]
    assert merged["categories"] == [
        {"id": "shared", "label": "本地分组", "models": ["kept", "shared", "added"],
         "capabilities": {"thinking_levels": ["low", "high"], "supports_search": False}},
        {"id": "new", "label": "new", "models": ["remote-only"]},
    ]
    assert merged["capability_overrides"]["added"]["supports_search"] is False


def test_catalog_capabilities_apply_to_runtime_profile_and_output_limits(monkeypatch):
    import model_capabilities as capabilities
    import anti_truncation
    import model_loader

    catalog = model_loader._normalize_models_config({"categories": [{
        "id": "fixture", "label": "Fixture", "models": ["gemini-3.8-flash"],
        "capabilities": {"thinking_levels": ["low", "medium", "high"], "max_nonstream_output_tokens": 4096,
                         "supports_search": False, "supports_stream_fc_args": False},
    }]})
    monkeypatch.setattr(model_loader, "_model_cache", catalog)
    capabilities.clear_profile_cache()
    profile = capabilities.get_profile("gemini-3.8-flash")
    assert profile["thinking_levels"] == {"low", "medium", "high"}
    assert profile["supports_search"] is False
    assert profile["supports_stream_fc_args"] is False
    assert anti_truncation.supports_argument_stream("gemini-3.8-flash") is False
    assert capabilities.clamp_max_output_tokens("gemini-3.8-flash", 8192, False) == 4096
    assert capabilities.clamp_max_output_tokens("gemini-3.8-flash", 8192, True) == 8192
    assert capabilities.capabilities_summary("gemini-3.8-flash")["max_nonstream_output_tokens"] == 4096
    capabilities.clear_profile_cache()


def test_console_abort_publishes_one_retained_terminal_and_preserves_partial_output(monkeypatch):
    import asyncio

    import httpx

    from auth import API_KEY
    from routes import chat_api
    from resumable import resumable_store

    async def scenario(stream):
        waiting, closed = asyncio.Event(), asyncio.Event()

        async def upstream(model, request):
            if not stream:
                waiting.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    closed.set()
            else:
                async def chunks():
                    try:
                        yield 'data: {"choices":[{"index":0,"delta":{"content":"partial"}}]}\n\n'
                        waiting.set()
                        await asyncio.Event().wait()
                    finally:
                        closed.set()
                return StreamingResponse(chunks(), media_type="text/event-stream")

        with patch.object(chat_api, "call_upstream", upstream):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://testserver") as client:
                assert (await client.post("/api/login", json={"password": "lab-test-password"})).status_code == 200
                body = {"model": "fixture-live", "stream": stream,
                        "messages": [{"role": "user", "content": "stop fixture"}]}
                headers = {"Authorization": f"Bearer {API_KEY}", "X-Resumable": "true",
                           "Idempotency-Key": f"stop-{stream}"}
                request = asyncio.create_task(client.post("/v1/chat/completions", headers=headers, json=body))
                try:
                    await asyncio.wait_for(waiting.wait(), 2)
                    live = (await client.get("/api/live")).json()["active"]
                    item = next(item for item in live if item["model"] == body["model"] and not item["finished"])
                    assert item["can_abort"]
                    trace_id = item["req_id"]
                    path = f"/api/live/{trace_id}/abort"
                    assert (await client.post(path, headers={"Origin": "https://other.invalid"})).status_code == 403
                    assert (await client.post(path)).status_code == 200
                    response = await asyncio.wait_for(request, 2)
                    if stream:
                        assert "partial" in response.text
                        assert response.text.count('"type": "cancelled_by_console"') == 1
                        assert response.text.count("data: [DONE]") == 1
                    else:
                        assert response.status_code == 499
                        assert response.json()["error"]["type"] == "cancelled_by_console"
                    assert (await client.post(path)).status_code == 409
                    await asyncio.wait_for(closed.wait(), 2)
                    detail = (await client.get(f"/api/requests/{trace_id}")).json()
                    assert detail["outcome"] == "cancelled" and not detail["can_abort"]
                finally:
                    if not request.done():
                        request.cancel()
                        await asyncio.gather(request, return_exceptions=True)
                    await resumable_store.aclose()

    monkeypatch.setattr(config, "API_KEY", "lab-test-password")
    monkeypatch.delenv("ADMIN_PASSWORD", raising=False)
    async def run():
        for stream in (True, False):
            await scenario(stream)
    asyncio.run(run())


def test_console_retry_only_ends_an_eligible_local_backoff(monkeypatch):
    import asyncio

    from request_tracking import current_trace, request_registry
    from retry_policy import retry_delay, wait_for_retry

    client = TestClient(app)
    trace = request_registry.create("/v1/chat/completions")
    trace.start_generation()
    trace.attempt()
    token = current_trace.set(trace)
    try:
        _login(client, monkeypatch)
        path = f"/api/live/{trace.id}/retry"
        retry_delay("12", 30, jitter=0, identity_rotates=False)
        assert client.post(path).status_code == 409
        retry_delay(None, 30, jitter=0)
        assert client.post(path).status_code == 200
        assert client.post(path).status_code == 409
        async def wait():
            assert await asyncio.wait_for(wait_for_retry(None, 30), timeout=0.1)
        asyncio.run(wait())
        trace.attempt()
        assert not trace.retry_expedited
    finally:
        trace.end_generation("cancelled")
        trace.end_connection()
        current_trace.reset(token)
        client.close()


def test_native_and_translated_history_count_tool_prompts_once():
    native = {"promptTokenCount": 10, "toolUsePromptTokenCount": 3, "cachedContentTokenCount": 6,
              "thoughtsTokenCount": 4, "candidatesTokenCount": 8}
    assert token_counts(native) == token_counts(map_usage(native)) == (13, 6, 4, 8)
    assert token_counts({"toolUsePromptTokenCount": 3}) == (3, 0, 0, 0)
    assert token_counts({"prompt_tokens": 13, "toolUsePromptTokenCount": 3}) == (13, 0, 0, 0)
    assert token_counts({"input_tokens": 10, "cache_read_input_tokens": 3, "output_tokens": 7}) == (10, 3, 0, 7)
