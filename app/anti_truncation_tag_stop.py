"""Custom tag-stop clipper and post-cutoff usage observer for anti-truncation.

Aligned with ken050210/vertex-streaming-anti-truncation (src/tag-stop.mjs).
Counts exact, case-sensitive, attribute-free outermost <tag>...</tag> pairs
across arbitrary streaming boundaries, optionally ignoring pairs inside an
<exempt_tag>...</exempt_tag> block.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from anti_truncation_rules import DEFAULT_STOP_COUNT, DEFAULT_STOP_TAG

STOP_USAGE_WAIT_SECONDS = 0.25


@dataclass(frozen=True)
class TagStopConfig:
    tag: str = DEFAULT_STOP_TAG
    count: int = DEFAULT_STOP_COUNT
    exempt_tag: str = ""
    usage_wait: str = "immediate"

    def build(self) -> TagStop:
        return TagStop(self.tag, self.count, self.exempt_tag, self.usage_wait)


def _is_nonneg_int(value: Any) -> bool:
    return type(value) is int and value >= 0


def has_usage_totals(usage: Any) -> bool:
    """Check whether an SDK UsageMetadata or Cookie usage dict carries confirmed totals."""
    if usage is None:
        return False
    if isinstance(usage, dict):
        prompt = usage.get("promptTokenCount", usage.get("prompt_token_count"))
        candidates = usage.get("candidatesTokenCount", usage.get("candidates_token_count"))
        total = usage.get("totalTokenCount", usage.get("total_token_count"))
    else:
        prompt = getattr(usage, "prompt_token_count", None)
        candidates = getattr(usage, "candidates_token_count", None)
        total = getattr(usage, "total_token_count", None)
    return _is_nonneg_int(prompt) and (_is_nonneg_int(candidates) or _is_nonneg_int(total))


def _has_candidates_count(usage: Any) -> bool:
    if usage is None:
        return False
    if isinstance(usage, dict):
        val = usage.get("candidatesTokenCount", usage.get("candidates_token_count"))
    else:
        val = getattr(usage, "candidates_token_count", None)
    return _is_nonneg_int(val)


def _merge_usage_dict(base: dict | None, incoming: dict | None) -> dict | None:
    if not isinstance(incoming, dict):
        return base
    merged = dict(base) if isinstance(base, dict) else {}
    merged.update({k: v for k, v in incoming.items() if v is not None})
    return merged


def _sdk_usage_to_dict(usage: Any) -> dict | None:
    if usage is None:
        return None
    if isinstance(usage, dict):
        return {k: v for k, v in usage.items() if v is not None}
    out = {}
    for attr in (
        "prompt_token_count",
        "candidates_token_count",
        "total_token_count",
        "thoughts_token_count",
        "cached_content_token_count",
        "traffic_type",
        "service_tier",
    ):
        val = getattr(usage, attr, None)
        if val is not None:
            out[attr] = val
    return out or None


class TagStop:
    """Stateful per-attempt tag-stop matcher and terminal usage observer."""

    def __init__(
        self,
        tag: str = DEFAULT_STOP_TAG,
        count: int = DEFAULT_STOP_COUNT,
        exempt_tag: str = "",
        usage_wait: str = "immediate",
    ) -> None:
        self.tag = tag
        self.count = count
        self.exempt_tag = exempt_tag
        self.usage_wait = usage_wait if usage_wait in ("immediate", "250ms", "natural") else "immediate"

        self._opening = f"<{tag}>"
        self._closing = f"</{tag}>"
        self._exempt_open = f"<{exempt_tag}>" if exempt_tag else ""
        self._exempt_close = f"</{exempt_tag}>" if exempt_tag else ""
        self._tokens = (
            (self._opening, self._closing, self._exempt_open, self._exempt_close)
            if exempt_tag
            else (self._opening, self._closing)
        )

        self._tail = ""
        self._channel: str | None = None
        self.matched = False
        self._depth = 0
        self._pairs = 0
        self._exempt_depth = 0

        self._latest_sdk_usage: Any = None
        self._terminal_sdk_usage: Any = None
        self._pending_tail_sdk_usage: Any = None
        self._sdk_finished = False

        self._latest_cookie_usage: dict | None = None
        self._terminal_cookie_usage: dict | None = None
        self._pending_tail_cookie_usage: dict | None = None
        self._cookie_finished = False

    def marker(self) -> str | None:
        return self._closing if self.matched else None

    def clip(self, text: str, kind: str) -> str:
        """Feed visible text on the given channel ('tool' or 'plain') and clip at the Nth pair."""
        if self.matched:
            return ""
        if not text:
            return text
        if self._channel is None:
            self._channel = kind
        if self._channel != kind:
            return text

        joined = self._tail + text
        previous_length = len(self._tail)
        self._tail = ""

        idx = joined.find("<")
        while idx >= 0:
            token = next((tok for tok in self._tokens if joined.startswith(tok, idx)), None)
            if token is None:
                rem = joined[idx:]
                if any(len(rem) < len(tok) and tok.startswith(rem) for tok in self._tokens):
                    self._tail = rem
                    break
                idx = joined.find("<", idx + 1)
                continue

            if token == self._exempt_open:
                self._exempt_depth += 1
            elif token == self._exempt_close:
                self._exempt_depth = max(0, self._exempt_depth - 1)
            elif self._exempt_depth == 0:
                if token == self._opening:
                    self._depth += 1
                elif self._depth > 0:
                    self._depth -= 1
                    if self._depth == 0:
                        self._pairs += 1
                        if self._pairs == self.count:
                            self.matched = True
                            return text[: idx + len(token) - previous_length]
            idx = joined.find("<", idx + 1)
        return text

    def observe_sdk_frame(self, response: Any, *, buffered: bool = False) -> None:
        """Observe an upstream SDK chunk before local clipping alters finish_reason."""
        candidates = getattr(response, "candidates", None) or []
        candidate = candidates[0] if candidates else None
        raw_reason = getattr(candidate, "finish_reason", None) if candidate is not None else None
        reason = str(getattr(raw_reason, "value", raw_reason) or "").upper()
        finished = buffered or (bool(reason) and reason not in ("CONTINUATION", "FINISH_REASON_UNSPECIFIED"))
        usage = getattr(response, "usage_metadata", None)
        final_usage = usage

        parts = getattr(getattr(candidate, "content", None), "parts", None) or [] if candidate is not None else []
        if self.matched and not self._sdk_finished:
            if not candidates and usage is not None:
                self._pending_tail_sdk_usage = usage
            elif finished and not parts and self._pending_tail_sdk_usage is not None:
                final_usage = usage if has_usage_totals(usage) else self._pending_tail_sdk_usage
            elif candidate is not None:
                self._pending_tail_sdk_usage = None

        if usage is not None:
            self._latest_sdk_usage = usage
        if finished:
            self._sdk_finished = True
        if self._sdk_finished and final_usage is not None:
            self._terminal_sdk_usage = final_usage

    def has_final_sdk_usage(self) -> bool:
        return has_usage_totals(self._terminal_sdk_usage)

    def final_sdk_usage(self) -> Any:
        """Return confirmed final SDK usage when present with output counts, else None."""
        if has_usage_totals(self._terminal_sdk_usage) and _has_candidates_count(self._terminal_sdk_usage):
            return self._terminal_sdk_usage
        return None

    def observe_cookie_event(self, status: str, data: Any, *, buffered: bool = False) -> None:
        """Observe Cookie stream events before local clipping alters finish/usage."""
        if status == "usage" and isinstance(data, dict):
            if self.matched and not self._cookie_finished:
                self._pending_tail_cookie_usage = _merge_usage_dict(self._pending_tail_cookie_usage, data)
            self._latest_cookie_usage = _merge_usage_dict(self._latest_cookie_usage, data)
            if self._cookie_finished:
                self._terminal_cookie_usage = _merge_usage_dict(self._terminal_cookie_usage, data)
            elif buffered:
                self._cookie_finished = True
                self._terminal_cookie_usage = _merge_usage_dict(self._terminal_cookie_usage, data)
            return

        if status == "finish":
            reason = str(getattr(data, "value", data) or "").upper()
            if reason and reason not in ("CONTINUATION", "FINISH_REASON_UNSPECIFIED"):
                self._cookie_finished = True
                base = self._pending_tail_cookie_usage if self.matched else self._latest_cookie_usage
                if base:
                    self._terminal_cookie_usage = _merge_usage_dict(self._terminal_cookie_usage, base)
            return

        if self.matched and not self._cookie_finished and status in ("text", "thought", "function_call", "image"):
            self._pending_tail_cookie_usage = None

    def has_final_cookie_usage(self) -> bool:
        return has_usage_totals(self._terminal_cookie_usage)

    def final_cookie_usage(self) -> dict | None:
        if has_usage_totals(self._terminal_cookie_usage) and _has_candidates_count(self._terminal_cookie_usage):
            return dict(self._terminal_cookie_usage)
        return None

    def latest_cookie_usage(self) -> dict | None:
        return dict(self._latest_cookie_usage) if self._latest_cookie_usage else None
