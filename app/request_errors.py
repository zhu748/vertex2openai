"""Request boundary errors shared by ASGI guards and application handlers."""

from fastapi.responses import JSONResponse
from protocol_errors import anthropic_error_type, claude_error, native_error

# QUA-P3-1（2026-11 审查收敛）：生成端点请求体体积上限的单一来源。
# 此前 middleware（OpenAI/Claude 端点）与 routes/gemini_native（原生透传）
# 各写一份 32MiB 常量，注释口径也不一致；原始 bytes 在解析、指纹、重试
# 全程被持有，不设限等于允许认证后的内存放大。32MiB 远大于任何正常
# 请求（含数张 4K 图的 base64）。消费方保留自己的模块级别名（测试按
# 模块 patch），值改动只改这里。
MAX_GENERATION_BODY_BYTES = 32 * 1024 * 1024
MAX_RESPONSES_REQUEST_BYTES = 8 * 1024 * 1024  # Text/function only; no inline media.

_PARAM_UNSET = object()


def generation_protocol(path: str) -> str | None:
    """Classify generation paths for ingress policy and protocol errors."""
    if path == "/v1/messages" or path.startswith("/v1/messages/"):
        return "anthropic"
    if path.startswith(("/v1/models/", "/v1beta/models/")):
        return "gemini"
    if path == "/v1/responses":
        return "responses"
    if path == "/v1/chat/completions":
        return "chat"
    return None


def _protocol_error(protocol: str | None, code: int, message: str, *,
                    gemini_status: str | None = None, openai_type: str = "invalid_request_error",
                    detail: list | None = None, with_error: bool = True, param=_PARAM_UNSET) -> JSONResponse:
    if protocol == "anthropic":
        return claude_error(code, anthropic_error_type(code), message)
    if protocol == "gemini":
        return native_error(code, message, gemini_status)

    content = {"detail": message if detail is None else detail}
    if with_error:
        error = {"message": message, "type": openai_type, "code": code}
        if param is not _PARAM_UNSET:
            error["param"] = param
        content["error"] = error
    return JSONResponse(status_code=code, content=content)


def _no_store(response: JSONResponse, *, retry_after: bool = False) -> JSONResponse:
    response.headers["Cache-Control"] = "no-store"
    if retry_after:
        response.headers["Retry-After"] = "1"
    return response


def ingress_error_response(path: str, code: int, message: str) -> JSONResponse:
    error_type = {401: "authentication_error", 503: "overloaded_error"}.get(code, "invalid_request_error")
    return _no_store(
        _protocol_error(generation_protocol(path), code, message, openai_type=error_type,
                        gemini_status="DEADLINE_EXCEEDED" if code == 408 else None),
        retry_after=code == 503)


def declared_body_exceeds(value: str, limit: int) -> bool:
    """Compare an ASCII Content-Length without converting an untrusted integer.

    Actual bytes are always counted as well. Invalid values belong to the HTTP
    server; Unicode digits and very long numbers must never cause a 500 here.
    """
    if not value or not value.isascii() or not value.isdecimal():
        return False
    digits = value.lstrip("0") or "0"
    maximum = str(limit)
    return len(digits) > len(maximum) or (len(digits) == len(maximum) and digits > maximum)


def body_too_large_response(path: str, limit: int) -> JSONResponse:
    size = f"{limit // (1024 * 1024)}MiB" if limit >= 1024 * 1024 else f"{max(1, limit // 1024)}KiB"
    message = f"请求体超过 {size} 上限。"
    return _no_store(_protocol_error(generation_protocol(path), 413, message))


def validation_error_response(path: str, errors: list) -> JSONResponse:
    # Pydantic's raw `input` may contain passwords, whole request bodies or
    # non-finite floats that JSONResponse cannot serialize. Keep actionable
    # field locations/messages and preserve management clients' detail shape.
    details = [{"type": str(error.get("type", "value_error"))[:100],
                "loc": [item if isinstance(item, int) else str(item)[:200]
                        for item in error.get("loc", ())[:16]],
                "msg": str(error.get("msg", "Invalid request"))[:500]}
               for error in errors[:50]]
    first = details[0] if details else {"loc": [], "msg": "Invalid request"}
    field = ".".join(str(item) for item in first["loc"])
    message = f"{field}: {first['msg']}" if field else first["msg"]
    protocol = generation_protocol(path)
    if protocol in ("anthropic", "gemini"):
        return _no_store(_protocol_error(protocol, 400, message))
    return _no_store(_protocol_error(protocol, 422, message, detail=details,
                                     with_error=protocol is not None, param=field or None))
