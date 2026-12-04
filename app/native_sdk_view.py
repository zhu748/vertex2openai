"""Reader-only presentation for native SSE consumed by the pinned Google Python SDK."""
import re
from typing import TypeVar

from starlette.requests import Request

_Wire = TypeVar("_Wire", str, bytes)

_TEXT_ESCAPES = (("\u0085", r"\u0085"), ("\u2028", r"\u2028"), ("\u2029", r"\u2029"))
# A single-byte find uses a much faster negative scan on typical large ASCII,
# CJK or emoji frames than three unconditional variable-width replacements.
_BYTE_ESCAPES = tuple((raw[:1], raw[-1:], re.compile(raw), replacement.encode("ascii"))
                      for text, replacement in _TEXT_ESCAPES for raw in (text.encode("utf-8"),))

# Only the audited Python SDK version and its emitted chat/AFC usage labels.
# This selects a reader format, not an identity or a server SDK version.
_PINNED_PYTHON_SDK_LABEL = "google-genai-sdk/2.31.0"
_DATA_ONLY_PYTHON_SDK_USAGE_LABELS = frozenset(
    f"{_PINNED_PYTHON_SDK_LABEL}{suffix}" for suffix in ("+chat", "+afc", "+afc+chat")
)
_DATA_ONLY_PYTHON_SDK_LABELS = _DATA_ONLY_PYTHON_SDK_USAGE_LABELS | {_PINNED_PYTHON_SDK_LABEL}
_PYTHON_RUNTIME_LABEL = re.compile(r"gl-python/[0-9]+\.[0-9]+\.[0-9]+(?:(?:a|b|rc)[0-9]+)?\+?")


def sdk_native_data_only_view(request: Request, *, usage_labels_only: bool = False) -> bool:
    accepted = _DATA_ONLY_PYTHON_SDK_USAGE_LABELS if usage_labels_only else _DATA_ONLY_PYTHON_SDK_LABELS
    headers = getattr(request, "headers", {})
    for name in ("x-goog-api-client", "user-agent"):
        labels = headers.get(name, "").split()
        if not accepted.isdisjoint(labels) and any(_PYTHON_RUNTIME_LABEL.fullmatch(label) for label in labels):
            return True
    return False


def escape_sdk_json(wire: _Wire) -> _Wire:
    """Escape only literal characters which HTTPX 0.28.1 splits as extra lines.

    Use only on validated/serialized native SSE data for this reader. These
    JSON escapes preserve the key/value; an existing escape and all other
    bytes (including SSE CR/LF) are untouched. Never put this view in storage.
    """
    if isinstance(wire, str):
        if not wire.isascii():
            for char, escaped in _TEXT_ESCAPES:
                if char in wire:
                    wire = wire.replace(char, escaped)
        return wire
    for lead, tail, pattern, replacement in _BYTE_ESCAPES:
        start = wire.find(lead)
        if start < 0:
            continue
        # A quote/currency symbol can share the leading byte without being a
        # separator. Only inspect the plausible interval before allocating.
        end = wire.rfind(lead) + len(pattern.pattern)
        if wire.find(tail, start, end) >= 0 and pattern.search(wire, start, end):
            wire = wire.replace(pattern.pattern, replacement)
    return wire
