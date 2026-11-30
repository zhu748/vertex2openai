"""Inspect one complete SSE frame for buffering or protocol conversion."""
import json
from itertools import chain
from typing import TypeVar


_WireFrame = TypeVar("_WireFrame", str, bytes)


def _lines(text):
    """Yield (start, end, next_start), recognizing only SSE's CR, LF and CRLF."""
    cr_token, lf_token = (b"\r", b"\n") if isinstance(text, bytes) else ("\r", "\n")
    start, size = 0, len(text)
    cr, lf = text.find(cr_token), text.find(lf_token)
    while start < size:
        if cr != -1 and (lf == -1 or cr < lf):
            end = cr
            after = cr + (2 if lf == cr + 1 else 1)
            cr = text.find(cr_token, after)
            if lf == end + 1:
                lf = text.find(lf_token, after)
        elif lf != -1:
            end, after = lf, lf + 1
            lf = text.find(lf_token, after)
        else:
            end = after = size
        yield start, end, after
        start = after


def _append_lines(parts, raw, start, end):
    if start < end:
        # Cutting out a control line can put two formerly separate bare endings next
        # to each other (CR + LF). Keep both logical lines on the wire.
        if isinstance(raw, bytes):
            if parts and parts[-1][-1] == 13 and raw[start] == 10:
                parts.append(b"\n")
            # Join selected immutable ranges once, even for a giant data line.
            parts.append(memoryview(raw)[start:end])
        else:
            if parts and parts[-1].endswith("\r") and raw[start] == "\n":
                parts.append("\n")
            parts.append(raw[start:end])


def data_only_frame(raw: _WireFrame) -> _WireFrame:
    """Project native SSE to the pinned SDK's JSON-only data view."""
    field, colon, prefix, empty, heartbeat = (b"data", b"data:", b"data: ", b"", b"\n\n") if isinstance(raw, bytes) else (
        "data", "data:", "data: ", "", "\n\n")
    parts = []
    keep_from = 0
    data_fields = 0
    empty_field = False
    for start, end, after in _lines(raw):
        if start == end:
            continue
        if raw.startswith(prefix, start, end):
            data_fields += 1
            empty_field = end == start + len(prefix)
            continue
        _append_lines(parts, raw, keep_from, start)
        if raw.startswith(colon, start, end) or (end == start + 4 and raw.startswith(field, start)):
            # The pinned SDK only recognizes "data: ". A missing colon or
            # optional separator space changes no part of the SSE field value.
            parts.append(prefix)
            keep_from = min(start + 5, end)
            data_fields += 1
            empty_field = end == keep_from
        else:
            keep_from = after
    # The SDK tries to decode even an empty event as JSON. Only suppress the
    # exact empty value: a newline joining two fields is already nonempty.
    if data_fields == 1 and empty_field:
        return heartbeat
    # Standard provider frames (including large inline data) need no copy.
    if not keep_from:
        return raw
    _append_lines(parts, raw, keep_from, len(raw))
    return empty.join(parts)


class ReplayEvent:
    """Parse SSE field boundaries once; only allocate joined data when needed."""
    def __init__(self, raw: str):
        self.raw = raw
        self._data = []
        self._ids = []
        dispatch_start = self._data_start = 0
        for start, end, after in _lines(raw):
            if start == end:
                dispatch_start = after
                continue
            if raw.startswith("data:", start, end) or (end == start + 4 and raw.startswith("data", start)):
                # Empty/comment-only dispatches do not deliver a data event.
                if self._data and dispatch_start != self._data_start:
                    raise ValueError("同一续传帧包含多个 SSE 事件。")
                self._data_start = dispatch_start
                value = min(start + 5, end)
                if raw.startswith(" ", value, end):
                    value += 1
                self._data.append((value, end))
            elif raw.startswith("id:", start, end) or (end == start + 2 and raw.startswith("id", start)):
                self._ids.append((start, after))

    @property
    def has_data(self) -> bool:
        return bool(self._data)

    def data(self) -> str:
        """SSE joins the data fields of this physical event with a single LF."""
        if len(self._data) == 1:
            start, end = self._data[0]
            return self.raw[start:end]
        return "\n".join(self.raw[start:end] for start, end in self._data)

    def is_done(self) -> bool:
        if len(self._data) != 1:
            return False
        start, end = self._data[0]
        return self.raw.startswith("[DONE]", start, end) and end == start + 6

    def error(self):
        if not self._data:
            return None
        try:
            obj = json.loads(self.data())
        except ValueError:
            return None
        return obj.get("error") if isinstance(obj, dict) else None

    def with_id(self, cursor: str) -> str:
        if not self.has_data:
            return self.raw
        field = f"id: {cursor}\n"
        if not self._ids and not self._data_start:
            return field + self.raw
        # Bind the cursor to the dispatch that actually carries data. Remove
        # upstream IDs everywhere: even a later data-less ID could override it.
        parts, start = [], 0
        size = len(self.raw)
        for left, right in chain(self._ids, ((size, size),)):
            if start <= self._data_start <= left:
                _append_lines(parts, self.raw, start, self._data_start)
                parts.append(field)
                start = self._data_start
            _append_lines(parts, self.raw, start, left)
            start = right
        return "".join(parts)
