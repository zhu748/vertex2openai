"""Public Anthropic and Gemini error payloads used by routes and ingress."""

import secrets

from fastapi.responses import JSONResponse


class ClaudeAPIError(Exception):
    def __init__(self, response: JSONResponse):
        self.response = response
        super().__init__("ClaudeAPIError")


class NativeAPIError(Exception):
    def __init__(self, response: JSONResponse):
        self.response = response
        super().__init__("NativeAPIError")


def new_request_id() -> str:
    return f"req_{secrets.token_hex(12)}"


def anthropic_error_type(status: int) -> str:
    return {
        400: "invalid_request_error",
        401: "authentication_error",
        403: "permission_error",
        404: "not_found_error",
        408: "invalid_request_error",
        413: "invalid_request_error",
        429: "rate_limit_error",
        503: "overloaded_error",
        529: "overloaded_error",
    }.get(int(status), "api_error")


def claude_error(status: int, err_type: str, message: str) -> JSONResponse:
    return JSONResponse(status_code=status, content={
        "type": "error",
        "error": {"type": err_type, "message": message},
        "request_id": new_request_id(),
    })


def google_status_detail(code: int) -> str:
    return {
        400: "INVALID_ARGUMENT", 401: "UNAUTHENTICATED", 403: "PERMISSION_DENIED",
        404: "NOT_FOUND", 413: "RESOURCE_EXHAUSTED", 429: "RESOURCE_EXHAUSTED",
        499: "CANCELLED", 500: "INTERNAL", 502: "UNAVAILABLE",
        503: "UNAVAILABLE", 504: "DEADLINE_EXCEEDED",
    }.get(code, "UNKNOWN")


def google_error_body(code: int, message: str, status_detail: str | None = None, *,
                      retry_after: str | None = None) -> dict:
    error = {"code": code, "message": message, "status": status_detail or google_status_detail(code)}
    if retry_after is not None:
        error["details"] = [{"@type": "type.googleapis.com/google.rpc.ErrorInfo",
                             "reason": "UPSTREAM_HTTP_ERROR", "domain": "upstream",
                             "metadata": {"retryAfter": retry_after}}]
    return {"error": error}


def native_error(status: int, message: str, status_detail: str | None = None) -> JSONResponse:
    return JSONResponse(status_code=status, content=google_error_body(status, message, status_detail))
