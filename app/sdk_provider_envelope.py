"""Preserve provider status on the pinned SDK's translated HTTP 200 stream."""
from typing import Any, Callable

from google.genai._api_client import BaseApiClient, HttpResponse
from google.genai.models import AsyncModels


def _load_envelope(data: str) -> Any:
    value = HttpResponse._load_json_from_response(data)
    # 2.31.0 tests the *first* serialized member for "error" before it
    # projects away unknown fields. Keep sibling output out of diagnostics.
    if isinstance(value, dict) and len(value) > 1 and isinstance(error := value.get("error"), dict):
        code = error.get("code")
        if type(code) is int and 400 <= code <= 599:
            return {"error": error}
    return value


class _StreamApi:
    """One call-local view of the same transport; never alter the pooled client."""
    async_request_streamed = BaseApiClient.async_request_streamed

    def __init__(self, api: BaseApiClient, responses: Any) -> None:
        self.api, self.responses = api, responses

    def __getattr__(self, name: str) -> Any:
        return getattr(self.api, name)

    async def _async_request(self, **kwargs: Any) -> HttpResponse:
        response = await self.api._async_request(**kwargs)
        target = self.responses.sse_target
        if (type(response) is HttpResponse and target is not None and target() is response.response_stream
                and "_load_json_from_response" not in vars(response)):
            # The instance is private to this physical response. Its own
            # parser, streaming segmentation and SDK error/close paths remain.
            response._load_json_from_response = _load_envelope
        return response


def stream_with_provider_errors(generate: Callable, responses: Any) -> Callable:
    models = generate.__self__
    # Preserve per-instance instrumentation, custom models and replay clients.
    if type(models) is not AsyncModels or vars(models).keys() != {"_api_client"}:
        return generate
    api = models._api_client
    if type(api) is BaseApiClient and getattr(api.async_request_streamed, "__func__", None) is _StreamApi.async_request_streamed:
        return AsyncModels(_StreamApi(api, responses)).generate_content_stream
    return generate
