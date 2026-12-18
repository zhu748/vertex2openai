"""Multi-field Soliumbra / Meowssiah reply renderer for anti-truncation.

Exact port of ken050210/vertex-streaming-anti-truncation (src/soliumbra.mjs):
renders think_nya, game_content/game, story_body, extra, options, summary,
comment, and dynamic registered parts in deterministic order while streaming
partialArgs incrementally, holding high surrogates and open tag prefixes,
and enforcing required-field completeness on normal completion.
"""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any

from anti_truncation_rules import SOLIUMBRA_PRIORITY, soliumbra_field_order
from anti_truncation_tag_stop import TagStop
from response_validation import AntiTruncationError

MAX_SOLIUMBRA_CHARS = 8 * 1024 * 1024

_SOLIUMBRA_PRIORITY_SET = frozenset(SOLIUMBRA_PRIORITY)
_FIELD_TAGS = {
    "think_nya": "think_nya",
    "game_content": "game",
    "game": "game",
    "options": "options",
    "summary": "summary",
    "comment": "comment",
}
_TRAILING_BACKTICKS_RE = re.compile(r"`+$")
_TRIPLE_BACKTICKS_RE = re.compile(r"`{3,}")
_CUSTOM_GAME_CLOSED_RE = re.compile(r"^<([a-zA-Z0-9_-]+)>[\s\S]*</\1>$")
_CUSTOM_GAME_OPEN_RE = re.compile(r"^<[a-zA-Z0-9_-]+>")
_DETAILS_OPEN_RE = re.compile(r"^<details[\s>]", re.IGNORECASE)
_TAG_PATTERNS = {
    tag: (
        re.compile(rf"<{tag}[\s>]", re.IGNORECASE),
        re.compile(rf"</{tag}[\s>]", re.IGNORECASE),
    )
    for tag in set(_FIELD_TAGS.values())
}


@dataclass
class _FieldState:
    raw: str = ""
    closed: bool = False
    style: str = ""
    pending_high: str = ""


def _fold_surrogates(field: _FieldState, text: str) -> str:
    """Combine split UTF-16 surrogate pairs across fragments into valid Unicode code points."""
    if not field.pending_high and (
        (type(text) is str and text.isascii())
        or not any(0xD800 <= ord(ch) <= 0xDFFF for ch in text)
    ):
        return text
    out: list[str] = []
    for ch in text:
        code = ord(ch)
        if field.pending_high:
            high = field.pending_high
            field.pending_high = ""
            if 0xDC00 <= code <= 0xDFFF:
                out.append(chr(0x10000 + ((ord(high) - 0xD800) << 10) + code - 0xDC00))
                continue
            raise AntiTruncationError("抗截断：上游返回了无效的 Unicode 代理项。")
        if 0xD800 <= code <= 0xDBFF:
            field.pending_high = ch
        elif 0xDC00 <= code <= 0xDFFF:
            raise AntiTruncationError("抗截断：上游返回了无效的 Unicode 代理项。")
        else:
            out.append(ch)
    return "".join(out)


def _render_field(key: str, field: _FieldState) -> str:
    value = field.raw.strip()
    if not value:
        return ""
    tag = _FIELD_TAGS.get(key)
    if not tag:
        return value
    if key == "think_nya":
        if not field.closed:
            value = _TRAILING_BACKTICKS_RE.sub("", value)
        value = _TRIPLE_BACKTICKS_RE.sub("", value).replace("<", "&lt;").replace(">", "&gt;")
        if not value:
            return ""
    elif not field.style:
        if not field.closed and value.startswith("<") and ">" not in value:
            return ""
        open_re, close_re = _TAG_PATTERNS[tag]
        open_match = open_re.search(value)
        prewrapped = bool(
            open_match is not None
            and (close_re.search(value) is not None or (not field.closed and open_match.start() == 0))
        )
        custom = bool(
            tag == "game"
            and (
                _CUSTOM_GAME_CLOSED_RE.match(value)
                if field.closed
                else _CUSTOM_GAME_OPEN_RE.match(value)
            )
        )
        is_details = tag == "comment" and _DETAILS_OPEN_RE.match(value) is not None
        field.style = "raw" if (prewrapped or custom or is_details) else "wrap"

    if field.style == "raw":
        return value
    suffix = ""
    if field.closed:
        suffix = f"\n</{tag}>" + ("<!--</think>-->" if key == "think_nya" else "")
    return f"<{tag}>\n{value}{suffix}"


class SoliumbraReply:
    """Incrementally render structured soliumbra_reply fields into visible text."""

    def __init__(
        self,
        schema: dict[str, Any],
        tag_stop: TagStop | None = None,
        meow_aliases: dict[str, str] | None = None,
    ) -> None:
        self.schema = schema
        self.tag_stop = tag_stop
        self.fields: dict[str, _FieldState] = {}
        self.order = soliumbra_field_order(schema["properties"])
        self.dynamic_order = bool(meow_aliases)
        if self.dynamic_order:
            self.order = [key for key in self.order if key in _SOLIUMBRA_PRIORITY_SET]
        self.size = 0
        self.position = 0
        self.offset = 0
        self.has_text = False
        self._pending = ""

    def append(
        self,
        key: str,
        fragment: str,
        closed: bool = False,
        allow_early_story: bool = False,
    ) -> None:
        if self.tag_stop and self.tag_stop.marker():
            return
        if key not in self.schema["properties"] or not isinstance(fragment, str):
            raise AntiTruncationError("抗截断：结构化正文函数的字段或值类型不正确。")
        self.size += len(fragment)
        if self.size > MAX_SOLIUMBRA_CHARS:
            raise AntiTruncationError("抗截断：结构化正文参数超出缓冲上限。")
        field = self.fields.get(key)
        if field is not None and field.closed:
            raise AntiTruncationError("抗截断：结构化正文函数的字段被重复写入。")
        if field is None:
            field = _FieldState()
            self.fields[key] = field
            if self.dynamic_order and key != "nya_oath" and key not in _SOLIUMBRA_PRIORITY_SET:
                self.order.append(key)
        folded = _fold_surrogates(field, fragment)
        if closed and field.pending_high:
            raise AntiTruncationError("抗截断：上游返回了无效的 Unicode 代理项。")
        field.raw += folded
        field.closed = closed

        # Vertex can stream the story before its first planning fragment even
        # with propertyOrdering; swap them so the story streams immediately
        # when allow_early_story is enabled (non-meowCompat mode).
        if (
            allow_early_story
            and self.position == 0
            and len(self.order) >= 2
            and self.order[0] == "think_nya"
            and self.order[1] == key
            and key in ("game_content", "game", "story_body")
            and not (self.fields.get("think_nya") and self.fields["think_nya"].raw.strip())
            and field.raw.strip()
        ):
            self.order[0], self.order[1] = key, "think_nya"
        self.flush(False)

    def flush(self, final: bool) -> None:
        while self.position < len(self.order) and not (self.tag_stop and self.tag_stop.marker()):
            key = self.order[self.position]
            field = self.fields.get(key)
            if field is None and not final:
                break
            if field is not None:
                rendered = _render_field(key, field)
                end = len(rendered)
                if not field.closed and end > 0 and 0xD800 <= ord(rendered[-1]) <= 0xDBFF:
                    end -= 1
                if end > self.offset:
                    prefix = "\n" if (not self.offset and self.has_text) else ""
                    delta = prefix + rendered[self.offset : end]
                    self._pending += self.tag_stop.clip(delta, "tool") if self.tag_stop else delta
                    self.has_text = True
                    self.offset = end
                if not field.closed:
                    break
            self.position += 1
            self.offset = 0

    def take(self) -> str:
        text = self._pending
        self._pending = ""
        return text

    def validate_required(self) -> None:
        for key in self.schema["required"]:
            field = self.fields.get(key)
            if field is None or not field.closed or not field.raw.strip():
                raise AntiTruncationError("抗截断：结构化正文函数缺少必填栏目或未完整结束。")

    def finish(self, cut_short: bool = False) -> str:
        self.flush(True)
        if not (self.tag_stop and self.tag_stop.marker()) and not cut_short:
            self.validate_required()
        return self.take()
