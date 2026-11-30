"""Delivery receipt for a known local deadline in direct native Express SSE."""
from collections.abc import Callable

from starlette.types import Message, Send

from admission import ManagedStreamingResponse
from request_connection import ClientConnection
from request_tracking import current_trace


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
