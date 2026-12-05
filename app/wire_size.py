"""Byte charges for serialized wire values, without importing renderers or adapters."""


def serialized_utf8_size(text: str) -> int:
    """Exact byte charge for serialized JSON; ASCII does not need another buffer."""
    return len(text) if text.isascii() else len(text.encode("utf-8"))
