"""Physical SSE lines for the gateway's translated google-genai HTTPX reader."""
from collections.abc import AsyncIterable, AsyncIterator
from weakref import ref

import httpx


async def _sse_lines(source: AsyncIterable[str]) -> AsyncIterator[str]:
    pending = []
    after_cr = False
    async for text in source:
        if not text:
            continue
        if "\n" not in text and "\r" not in text:
            pending.append(text)
            after_cr = False
            continue
        # Dispatch bare CR immediately. Only swallow an LF when it completes
        # that same previous CR, even across separate decoded transport pieces.
        skip = after_cr and text.startswith("\n")
        after_cr = text.endswith("\r")
        if "\r" in text:
            text = text.replace("\r\n", "\n").replace("\r", "\n")
        lines = text.split("\n")
        if skip:
            del lines[0]
        tail = lines.pop()
        if lines and pending:
            pending.append(lines[0])
            lines[0] = "".join(pending)
            pending.clear()
        if tail:
            pending.append(tail)
        for line in lines:
            yield line
        del lines
    if pending:
        yield "".join(pending)


def install_sse_line_reader(response: httpx.Response) -> ref[httpx.Response] | None:
    if (response.status_code == 200
            and response.headers.get("content-type", "").partition(";")[0].strip().lower() == "text/event-stream"
            and response.request.method == "POST" and response.request.url.path.endswith(":streamGenerateContent")):
        # Override only this SDK response's *line reader*. aiter_text still
        # owns decoding/charset/gzip; raw bytes, headers and closure are untouched.
        # Holding a bound response method here would create a reference cycle.
        target = ref(response)
        response.aiter_lines = lambda: _sse_lines(target().aiter_text())
        return target
    return None
