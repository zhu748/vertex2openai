"""Test helpers for gateway streams with one JSON value per 'data: ' line."""
import json


def chunks(body: str) -> list:
    # Unlike str.splitlines(), SSE only treats CR, LF and CRLF as line endings.
    lines = body.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    return [json.loads(line[6:]) for line in lines if line.startswith("data: ") and line != "data: [DONE]"]


def content(body: str) -> str:
    return "".join(c.get("delta", {}).get("content") or ""
                   for chunk in chunks(body) for c in chunk.get("choices", []))
