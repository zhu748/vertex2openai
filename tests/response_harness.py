"""Express / Cookie 双通道共用的测试装配。

提供 `DualChannelHarness`（假 SDK 客户端 / 假 Cookie 事件流驱动两条上游）与
`request()` / `response()` 两个最小请求、响应构造器，供 30 余个交付类测试复用。
"""
from settings_fixture import saved_settings
import unittest
from types import SimpleNamespace
from unittest import mock

from google.genai import types

import config
from models import OpenAIRequest
from runtime_state import app_state
from upstreams import cookie_delivery, cookie_proxy, express_sdk

MODEL = "gemini-3.6-flash"


def request(**kwargs):
    return OpenAIRequest(model=MODEL, messages=[{"role": "user", "content": "hello"}], **kwargs)


def cookie_record_patch(project_id):
    record = {"cookie": "SAPISID=test", "project_id": project_id, "id": "test"}
    return mock.patch.object(cookie_proxy.credential_manager, "get_cookie_record", return_value=record)


def image_generation(obj, http_request, *, model=None, retry_max=0, account_id="", record=None):
    """Image collector tests share the same request context as the delivery code."""
    name = model or obj.model
    return cookie_proxy.CookieGeneration(
        request_obj=obj, fastapi_request=http_request, base_model_name=name, model_display=name,
        record=record if record is not None else {}, account_id=account_id, cookie_str="SAPISID=test",
        project_id="p", response_id="chatcmpl-test", client_kwargs={}, retry_max=retry_max,
        backoff_sec=0, jitter_sec=0, start_time=0, prefill_text="", prefill_active=False,
        force_builtin_search=False, native_custom_tools=False, text_transport=None, strip_thoughts=False,
        want_usage=False, cookie_debug=False, mode="fake_stream", is_image=True,
    )


def response(*parts, finish="STOP", usage=False):
    return types.GenerateContentResponse(
        candidates=[types.Candidate(content=types.Content(role="model", parts=list(parts)), finish_reason=finish)],
        usage_metadata=(types.GenerateContentResponseUsageMetadata(
            prompt_token_count=10, candidates_token_count=5, total_token_count=15) if usage else None))


SAFETY_RATINGS = [{"category": "HARM_CATEGORY_HARASSMENT",
                   "probability": "LOW", "probabilityScore": 0.2}]


class DualChannelHarness(unittest.IsolatedAsyncioTestCase):
    """Express / Cookie 双通道驱动的公共装配（仿 test_anti_truncation）。"""

    async def asyncSetUp(self):
        self.settings = dict(config.DEFAULT_SETTINGS, retry_max=0,
                             retry_backoff_seconds=0, fake_streaming_interval=0,
                             express_location="", proxy_url="", resumable_enabled=False,
                             safety_score=False, inject_prefill="")
        for patch in (
            mock.patch.object(app_state, "get_settings", side_effect=lambda: dict(self.settings)),
            mock.patch.object(app_state, "get_model_settings",
                              side_effect=lambda model, base=None: (dict(self.settings) if base is None else dict(base))),
            saved_settings(app_state, self.settings),
        ):
            patch.start()
            self.addCleanup(patch.stop)
        self.key_manager = SimpleNamespace(get_total_keys=lambda: 1,
            get_express_record=lambda **kwargs: {"key": "test-key", "project_id": ""})
        self.http_request = SimpleNamespace(
            app=SimpleNamespace(state=SimpleNamespace(express_key_manager=self.key_manager)),
            is_disconnected=mock.AsyncMock(return_value=False))

    async def express(self, req, generate=None, stream=None):
        client = SimpleNamespace(aio=SimpleNamespace(models=SimpleNamespace(
            generate_content=generate, generate_content_stream=stream)))
        patch = mock.patch.object(express_sdk, "get_pooled_express_client", return_value=client)
        patch.start()
        self.addCleanup(patch.stop)
        return await express_sdk.ExpressSDKUpstream().chat_completions(req, self.http_request)

    async def body(self, result):
        return "".join([part async for part in result.body_iterator])

    async def cookie(self, req, events, *, settings=None):
        """以假 stream_events 驱动 Cookie 通道（不触网）。"""
        if settings:
            self.settings.update(settings)
        from contextlib import asynccontextmanager

        @asynccontextmanager
        async def open_client(*args, **kwargs):
            yield SimpleNamespace()

        with cookie_record_patch("test-project"), \
             mock.patch.object(cookie_delivery, "open_upstream_client", open_client), \
             mock.patch.object(cookie_delivery, "stream_events", events):
            result = await cookie_proxy.CookieProxyUpstream().chat_completions(req, self.http_request)
            if hasattr(result, "body_iterator"):
                return result, await self.body(result)
            return result, result.body.decode()


