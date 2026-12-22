"""共享 HTTP 状态提取、OpenAI 错误体和上游异常映射。"""

import re
from typing import Any

import httpx
from curl_cffi.requests.exceptions import ConnectionError as CurlConnectionError, Timeout as CurlTimeout
from google.genai.errors import APIError
from protocol_errors import google_status_detail as google_status_detail
from request_tracking import redact


def error_status(error: Exception) -> int | None:
    response = getattr(error, "response", None)
    for value in (
        getattr(error, "code", None),
        getattr(error, "status_code", None),
        getattr(response, "status_code", None),
    ):
        if isinstance(value, int) and 400 <= value <= 599:
            return value
    return None


def adapt_thinking_config(config: dict, status: int | None, detail: str, *,
                          config_key: str = "thinking_config", level_key: str = "thinking_level") -> dict | None:
    """Return one smaller configuration for an explicit provider validation error."""
    original = config.get(config_key)
    if status != 400 or not isinstance(original, dict) or not original:
        return None
    message = detail.lower().replace("_", "").replace(" ", "")
    if not ("thinkinglevel" in message or "thinkingconfig" in message):
        return None
    if not any(word in message for word in ("unsupported", "notsupported", "doesnotsupport",
                                             "invalid", "unknown", "notallowed", "mustbeoneof")):
        return None
    reduced = dict(config)
    if "thinkinglevel" not in message or level_key not in original:
        reduced.pop(config_key)
        return reduced
    level = str(original[level_key]).upper()
    if fallback := {"MINIMAL": "LOW", "XHIGH": "HIGH"}.get(level):
        reduced[config_key] = {**original, level_key: fallback}
    else:
        remaining = {key: value for key, value in original.items() if key != level_key}
        if remaining:
            reduced[config_key] = remaining
        else:
            reduced.pop(config_key)
    return reduced


def create_openai_error_response(status_code: int, message: str, error_type: str) -> dict[str, Any]:
    safe_message = redact(message)
    return {"error": {"message": safe_message, "type": error_type, "code": status_code, "param": None}}


def sdk_error_message(e: Exception) -> str | None:
    """Redact the primary Google status message, never a supplemental entry or raw HTTP body."""
    if not isinstance(e, APIError) or type(e.code) is not int or not 400 <= e.code <= 599:
        return None
    body = e.details
    if not isinstance(body, dict):
        return None
    # The SDK also wraps non-JSON HTTP bodies as {message, status}. Do not
    # promote such a body (or a lookalike with a different code) as a status.
    status = body.get("error", body)
    if status is body and (type(body.get("code")) is not int or body["code"] != e.code):
        return None
    message = status.get("message") if isinstance(status, dict) else None
    return redact(message) if isinstance(message, str) and message else None


def extract_upstream_error(e: Exception) -> tuple[int, str]:
    """从上游异常里尽力提取 (HTTP 状态码, 简明消息)。

    google-genai 的 ClientError/ServerError 带 .code 与结构化 message；
    其余异常回退 500 + 类名+摘要。用于把 404/403/400 等如实透传给客户端，
    避免笼统的 500 Internal Server Error。
    """
    code = error_status(e)
    if code is not None and (primary := sdk_error_message(e)) is not None:
        return code, primary
    if code is None and isinstance(e, (TimeoutError, httpx.TimeoutException, CurlTimeout)):
        code = 504
    elif code is None and isinstance(e, (httpx.NetworkError, httpx.RemoteProtocolError, CurlConnectionError)):
        code = 502
    msg = str(e)
    # 从形如 "{'error': {'code':404,'message':...}}" 的 message 里提取更干净的说明
    match = re.search(r"'message':\s*'([^']+)'", msg) or re.search(r'"message":\s*"([^"]+)"', msg)
    if match:
        msg = match.group(1)
    if code is None:
        low = str(e).lower()
        if "not found" in low or "404" in low:
            code = 404
        elif "permission" in low or "403" in low or "denied" in low:
            code = 403
        elif "invalid" in low or "400" in low:
            code = 400
        else:
            code = 500
    return code, redact(msg)
