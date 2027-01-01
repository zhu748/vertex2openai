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
from typing import Any, Literal

from anti_truncation_rules import (
    MAX_SOLIUMBRA_CHARS,
    SOLIUMBRA_PRIORITY,
    soliumbra_field_order,
)
from anti_truncation_tag_stop import TagStop
from response_validation import AntiTruncationError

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
_SURROGATE_RE = re.compile(r"[\ud800-\udfff]")
_REDACTED_UPPER = "REDACTED"
# Delimit REDACTED with non-ASCII-alphanumeric lookahead instead of \b: CJK text is
# \w in Python's Unicode regex, so \b between "D" and "喵" never matches.
_REDACTED_RE = re.compile(r"^\[?\s*REDACTED(?![A-Za-z0-9_])", re.IGNORECASE)
# The preset's toolCallFormatter neutralizes MVU examples inside think_nya.
# When the gateway consumes the call, the client never runs that formatter.
_MVU_CALL_RE = re.compile(r"_\.(?=(?:set|insert|assign|remove|unset|delete|add)\s*\()")
_MVU_PENDING_RE = re.compile(r"_\.[a-z]{0,6}\s*\Z")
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


def fold_surrogates(pending_high: str, text: str) -> tuple[str, str]:
    """Fold split UTF-16 surrogates into ``(text, next_pending_high)``.

    Pure text without a pending high surrogate or surrogate code units is
    returned unchanged (same ``str`` object, ``next_pending_high == ""``).
    """
    if not pending_high and (text.isascii() or _SURROGATE_RE.search(text) is None):
        return text, ""
    out: list[str] = []
    for ch in text:
        code = ord(ch)
        if pending_high:
            high = pending_high
            pending_high = ""
            if 0xDC00 <= code <= 0xDFFF:
                out.append(chr(0x10000 + ((ord(high) - 0xD800) << 10) + code - 0xDC00))
                continue
            raise AntiTruncationError("抗截断：上游返回了无效的 Unicode 代理项。")
        if 0xD800 <= code <= 0xDBFF:
            pending_high = ch
        elif 0xDC00 <= code <= 0xDFFF:
            raise AntiTruncationError("抗截断：上游返回了无效的 Unicode 代理项。")
        else:
            out.append(ch)
    return "".join(out), pending_high


def _redacted_action(raw: str, closed: bool) -> Literal["none", "hold", "drop"]:
    """Classify a ``think_nya`` value as normal (``none``), prefix-pending (``hold``) or placeholder (``drop``)."""
    s = raw.strip()
    if not s:
        return "none"
    if _REDACTED_RE.match(s):
        return "drop"
    if not closed:
        t = s[1:].lstrip() if s.startswith("[") else s
        t_up = t.upper()
        if (not t_up and s.startswith("[")) or (
            len(t_up) < len(_REDACTED_UPPER) and _REDACTED_UPPER.startswith(t_up)
        ):
            return "hold"
    return "none"


def _render_plain_field(key: str, field: _FieldState, *, at_limit: bool) -> str:
    value = field.raw.strip()
    if not value:
        return ""
    if key != "think_nya":
        return value
    if _redacted_action(field.raw, field.closed) != "none":
        return ""
    if not field.closed and not at_limit:
        value = _TRAILING_BACKTICKS_RE.sub("", value)
    return _TRIPLE_BACKTICKS_RE.sub("", value)


def _render_wrapped_field(key: str, field: _FieldState, *, meow_compat: bool, at_limit: bool) -> str:
    value = field.raw.strip()
    if not value:
        return ""
    tag = _FIELD_TAGS.get(key)
    if not tag:
        return value
    if key == "think_nya":
        if meow_compat and _redacted_action(value, field.closed) != "none":
            return ""
        if not field.closed and not at_limit:
            value = value.rstrip("`")
        value = _TRIPLE_BACKTICKS_RE.sub("", value).replace("<", "&lt;").replace(">", "&gt;")
        if meow_compat and "_." in value:
            # The dot cannot be sent until we know whether a later fragment
            # will complete a call. Already emitted text is immutable.
            if not field.closed and not at_limit and (pending := _MVU_PENDING_RE.search(value)):
                value = value[:pending.start() + 1]
            value = _MVU_CALL_RE.sub("_\u200c.", value)
        if not value:
            return ""
    elif not field.style:
        if not field.closed and value.startswith("<") and ">" not in value:
            return value if at_limit else ""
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
    if field.closed or at_limit:
        suffix = f"\n</{tag}>" + ("<!--</think>-->" if key == "think_nya" else "")
    return f"<{tag}>\n{value}{suffix}"


class SoliumbraReply:
    """Incrementally render structured soliumbra_reply fields into visible text."""

    def __init__(
        self,
        schema: dict[str, Any],
        tag_stop: TagStop | None = None,
        meow_aliases: dict[str, str] | None = None,
        *,
        meow_compat: bool = False,
        plain_mode: bool = False,
        think_to_reasoning: bool = False,
    ) -> None:
        if think_to_reasoning and not plain_mode:
            raise ValueError("think_to_reasoning requires plain_mode=True")
        self.schema = schema
        self.tag_stop = tag_stop
        self.meow_compat = meow_compat
        self.plain_mode = plain_mode
        self.think_to_reasoning = think_to_reasoning
        self.fields: dict[str, _FieldState] = {}
        self.order = soliumbra_field_order(schema["properties"])
        self.dynamic_order = bool(meow_aliases)
        if self.dynamic_order:
            self.order = [key for key in self.order if key in _SOLIUMBRA_PRIORITY_SET]
        self.size = 0
        self.position = 0
        self.offset = 0
        self.has_text = False
        self._pending: list[tuple[str, str]] = []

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
        pending_high, field.pending_high = field.pending_high, ""
        folded, field.pending_high = fold_surrogates(pending_high, fragment)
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

    def _push_segment(self, kind: str, delta: str, *, new_field: bool) -> None:
        if kind == "thought":
            self._pending.append(("thought", delta))
            return
        prefix = "\n" if (new_field and self.has_text) else ""
        payload = prefix + delta
        clipped = self.tag_stop.clip(payload, "tool") if self.tag_stop else payload
        if clipped:
            self._pending.append(("text", clipped))
        self.has_text = True

    def flush(self, final: bool, *, at_limit: bool = False) -> None:
        # At a token limit no more fragments can arrive. Drain later fields
        # even if an earlier one is open. Only close tags added by this
        # renderer, leaving raw markup and the upstream completion status alone.
        while self.position < len(self.order) and not (self.tag_stop and self.tag_stop.marker()):
            key = self.order[self.position]
            field = self.fields.get(key)
            if field is None and not final:
                break
            if field is not None:
                # The finish reason may follow the call in a separate frame.
                # Hold malformed closures until we can distinguish a length
                # limit from an invalid STOP. raw contains only whole scalars.
                if field.closed and field.pending_high and not at_limit:
                    break
                is_reasoning = self.think_to_reasoning and key == "think_nya"
                if is_reasoning and not at_limit and _redacted_action(field.raw, field.closed) == "hold":
                    break
                rendered = (
                    _render_plain_field(key, field, at_limit=at_limit) if self.plain_mode else
                    _render_wrapped_field(key, field, meow_compat=self.meow_compat, at_limit=at_limit)
                )
                end = len(rendered)
                if end > self.offset:
                    self._push_segment(
                        "thought" if is_reasoning else "text",
                        rendered[self.offset:end],
                        new_field=not self.offset,
                    )
                    self.offset = end
                if not field.closed and not at_limit:
                    break
            self.position += 1
            self.offset = 0

    def take(self) -> str:
        return "".join(val for kind, val in self.take_segments() if kind == "text")

    def take_segments(self) -> list[tuple[str, str]]:
        segments = self._pending
        self._pending = []
        return segments

    def validate_required(self) -> None:
        # Optional fields may be absent, but once started they must finish.
        # Otherwise flush() would silently drop all fields queued behind one.
        if any(not field.closed for field in self.fields.values()):
            raise AntiTruncationError("抗截断：结构化正文函数字段未完整结束。")
        if any(field.pending_high for field in self.fields.values()):
            raise AntiTruncationError("抗截断：上游返回了无效的 Unicode 代理项。")
        for key in self.schema["required"]:
            field = self.fields.get(key)
            if field is None or not field.raw.strip():
                raise AntiTruncationError("抗截断：结构化正文函数缺少必填栏目或未完整结束。")

    def finish(self, cut_short: bool = False) -> str:
        return "".join(val for kind, val in self.finish_segments(cut_short) if kind == "text")

    def finish_segments(self, cut_short: bool = False) -> list[tuple[str, str]]:
        self.flush(True, at_limit=cut_short)
        if not (self.tag_stop and self.tag_stop.marker()) and not cut_short:
            self.validate_required()
        return self.take_segments()
