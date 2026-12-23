"""Delivery receipt and slow-setup SSE wrapper for direct native Express SSE."""
import asyncio
import re
from collections.abc import Callable
from typing import Any, Optional

from fastapi.responses import Response, StreamingResponse
from starlette.types import Message, Send

from admission import ManagedStreamingResponse
from request_connection import ClientConnection
from request_tracking import current_trace
from retry_policy import bounded_sse_advisory
from streaming import GEMINI_HEARTBEAT_FRAME, SSE_NO_BUFFER_HEADERS, close_setup_task, keepalive_sse


class NativeSSEDeadlineReceipt:
    __slots__ = ("connection", "_pending", "_selected")

    def __init__(self, connection: ClientConnection | None) -> None:
        self.connection = connection
        self._pending: tuple[bytes, str] | None = None
        self._selected: NativeSSEDeadlineReceipt | None = None

    def stage(self, body: bytes, message: str) -> None:
        if type(body) is bytes:
            self._pending = (body, message)

    def adopt(self, receipt: "NativeSSEDeadlineReceipt") -> None:
        if receipt.connection is self.connection:
            self._selected = receipt

    def sent(self, message: Message, connection: ClientConnection | None) -> None:
        receipt = self._selected or self
        pending = receipt._pending
        if pending is None or message["type"] != "http.response.body" or message.get("body") is not pending[0]:
            return
        receipt._pending = None
        if (connection is not None and connection is receipt.connection and not connection.closed
                and connection.delivery_possible and (trace := current_trace.get()) is not None):
            with trace._lock:
                if trace.data["outcome"] != "error" or trace.data.get("error_code") != 504:
                    trace.note_error(pending[1], 504)


class NativeSSEReceiptResponse(ManagedStreamingResponse):
    def __init__(self, *args, deadline_receipt: NativeSSEDeadlineReceipt,
                 before_stream: Callable[[], None] | None = None, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.deadline_receipt = deadline_receipt
        self.before_stream = before_stream

    async def stream_response(self, send: Send) -> None:
        async def send_then_note(message: Message) -> None:
            await send(message)
            # The frame can be ready behind an earlier, blocked write. Only
            # its own successful ASGI send acknowledges this exact object.
            self.deadline_receipt.sent(message, self.client_connection)

        if self.before_stream is not None:
            self.before_stream()
        await super().stream_response(send_then_note)


def _sse_json_error(payload: bytes) -> bytes:
    # Pretty-printed upstream JSON is still one SSE event. Add only framing;
    # do not parse and reserialize an error that already has a Google body.
    return b"data: " + re.sub(rb"\r\n?|\n", rb"\g<0>data: ", payload) + b"\n\n"


async def prepare_sse(operation: Callable, request: Optional[Any],
                      error_body: Optional[Callable], on_error: Optional[Callable], *,
                      error_first: bool = False,
                      setup_deadline_message: Callable[[Response], str | None] | None = None,
                      setup_connection: ClientConnection | None = None,
                      ) -> StreamingResponse:
    """Keep native Gemini preparation and first-reply retries alive.

    快窗口（_FAST_ERROR_WINDOW，250ms）：上游立即拒绝（DNS 失败/401/429 等
    通常 <250ms）能以真实 HTTP 状态码 + Retry-After 头返回。超窗后只能
    200+SSE 包裹（状态头已提交）；此时把状态码与 Retry-After 以 SSE
    注释行带出，供排障/客户端旁路读取。
    """
    _FAST_ERROR_WINDOW = 0.25

    setup = asyncio.create_task(operation())

    def setup_peer_lost(gone: bool) -> None:
        if gone and not setup.done():
            # The observed peer loss owns one cancellation, independent of
            # an attempt timer that may already be unwinding the same read.
            setup.cancel()

    def stop_watching_setup() -> None:
        if setup_connection is not None and setup_peer_lost in setup_connection.listeners:
            setup_connection.listeners.remove(setup_peer_lost)

    if setup_connection is not None:
        setup_connection.listen(setup_peer_lost)

    async def cleanup():
        stop_watching_setup()
        await close_setup_task(setup, join=True)

    try:
        done, _ = await asyncio.wait({setup}, timeout=_FAST_ERROR_WINDOW)
        if done and (setup_connection is None or not setup_connection.disconnected):
            stop_watching_setup()
            return setup.result()
    except BaseException:
        stop_watching_setup()
        await close_setup_task(setup)
        raise

    receipt = NativeSSEDeadlineReceipt(setup_connection)

    async def frames():
        try:
            response = await setup
            if isinstance(response, StreamingResponse):
                if isinstance(response, NativeSSEReceiptResponse):
                    # Only this outer ASGI sender runs; the selected inner
                    # response's body/cleanup still have their original owner.
                    receipt.adopt(response.deadline_receipt)
                async for frame in response.body_iterator:
                    yield frame
            else:
                on_error()
                # Retain existing status/Retry-After comments for raw REST.
                # The affected SDK stops on the actual Google APIError, so
                # let it see that dispatch before reading the advisory.
                status = getattr(response, "status_code", 0) or 0
                headers = getattr(response, "headers", None) or {}
                retry_after = bounded_sse_advisory(headers.get("retry-after"))
                advisory = (f": upstream-status {status}\n" if status else "")
                if retry_after:
                    advisory += f": retry-after {retry_after}\n"
                comments = advisory.encode("ascii")
                frame = _sse_json_error(error_body(response))
                wire = frame + comments + b"\n" if error_first and comments else comments + frame
                if setup_deadline_message is not None and (message := setup_deadline_message(response)) is not None:
                    receipt.stage(wire, message)
                yield wire
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            on_error()
            yield _sse_json_error(error_body(exc))

    body = keepalive_sse(frames(), request, heartbeat_frame=GEMINI_HEARTBEAT_FRAME)
    options = dict(media_type="text/event-stream", headers=SSE_NO_BUFFER_HEADERS, cleanup=cleanup)
    if setup_deadline_message is not None or setup_connection is not None:
        # Transfer peer watching at actual ASGI entry, with no await between
        # removing the setup listener and installing the existing sender's.
        return NativeSSEReceiptResponse(body, deadline_receipt=receipt, before_stream=stop_watching_setup, **options)
    return ManagedStreamingResponse(body, **options)
