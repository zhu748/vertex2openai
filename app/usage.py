"""统一 SDK 与原生 usageMetadata 的 OpenAI 用量映射。"""

from collections.abc import Iterable, Iterator
import json
import re
from typing import Any

from models import normalize_content_part

# CJK 字符集（公开导出）：粗估 1 字 ≈ 1 token；其余按 4 字符 ≈ 1 token。
# 取 claude_protocol 与本模块旧定义的并集（部首/注音 + 假名 + 汉字 + 谚文 +
# 兼容表意 + 全角标点），消除两处口径分叉（2026-11 审查收敛：此前
# claude_protocol 的平行正则不含部首、本表不含谚文，同一文本估算不同）。
CJK_CHAR_RE = re.compile(r"[\u2e80-\u9fff\uac00-\ud7af\uf900-\ufaff\uff00-\uffef]")
_CJK_RUN_TAILS = re.compile(f"{CJK_CHAR_RE.pattern}({CJK_CHAR_RE.pattern}*+)")
_CJK_WINDOW = 4096


def _cjk_window_count(text: str, start: int) -> int:
    # One match per maximal CJK run. A singleton contributes only the shared
    # empty string; other matches capture the run minus its first character.
    tails = _CJK_RUN_TAILS.findall(text, start, start + _CJK_WINDOW)
    return len(tails) + len("".join(tails))


def _cjk_count(text: str) -> int:
    if text.isascii():
        return 0
    size = len(text)
    # The original one-window findall read the actual Unicode buffer, even
    # when a str subclass reported a shorter length. Keep that extent bounded.
    if type(text) is not str and size <= _CJK_WINDOW:
        size = str.__len__(text)
    if size <= 128:
        return len(CJK_CHAR_RE.findall(text))
    if size <= _CJK_WINDOW:
        return _cjk_window_count(text, 0)
    return sum(_cjk_window_count(text, pos) for pos in range(0, size, _CJK_WINDOW))


def estimate_token_count(text: str | Iterable[str]) -> int:
    """字符级粗估。片段等同于无分隔拼接：只对总非 CJK 字符数取整一次。"""
    if not text:
        return 0
    if isinstance(text, str):
        size, cjk = len(text), _cjk_count(text)
    else:
        size = cjk = 0
        for piece in text:
            size += len(piece)
            cjk += _cjk_count(piece)
    return cjk + (size - cjk + 3) // 4


def estimate_usage(prompt_text: str | Iterable[str], completion_text: str | Iterable[str]) -> dict[str, Any]:
    """上游未回传 usageMetadata 时的粗估（usage_estimation 开关控制启用）。

    返回值携带 "estimated": true，客户端可区分真实计量与估算。
    """
    prompt = estimate_token_count(prompt_text)
    completion = estimate_token_count(completion_text)
    return {
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        "total_tokens": prompt + completion,
        "estimated": True,
    }


def _message_prompt_parts(messages: Any) -> Iterator[str]:
    for message in messages or []:
        content = getattr(message, "content", None)
        if content is None and isinstance(message, dict):
            content = message.get("content")
        if isinstance(content, str):
            yield content
        elif isinstance(content, list):
            for item in content:
                item = normalize_content_part(item)
                if isinstance(item, dict) and item.get("type") == "text":
                    text = item.get("text")
                    if isinstance(text, str):
                        yield text
        calls = message.get("tool_calls") if isinstance(message, dict) else getattr(message, "tool_calls", None)
        for tc in calls or []:
            fn = (tc or {}).get("function") or {}
            args = fn.get("arguments")
            if isinstance(args, str):
                yield args


def messages_prompt_text(messages: Any) -> str:
    """把 OpenAI messages 里全部文本内容拼成一段（估算 prompt 用量用）。"""
    return "\n".join(_message_prompt_parts(messages))


def newline_fragments(pieces: Iterable[str]) -> Iterator[str]:
    """Yield the exact text of a newline join, without a whole-history copy."""
    for index, piece in enumerate(pieces):
        if index:
            yield "\n"
        # str.join reads the underlying text without calling subclass overrides.
        yield piece if type(piece) is str else str.__str__(piece)


def messages_prompt_fragments(messages: Any) -> Iterator[str]:
    return newline_fragments(_message_prompt_parts(messages))


def map_usage(metadata: Any) -> dict[str, int]:
    def count(snake: str, camel: str) -> int:
        value = (
            metadata.get(camel, metadata.get(snake))
            if isinstance(metadata, dict)
            else getattr(metadata, snake, None)
        )
        try:
            return max(0, int(value or 0))
        except (TypeError, ValueError, OverflowError):
            return 0

    prompt = count("prompt_token_count", "promptTokenCount")
    prompt += count("tool_use_prompt_token_count", "toolUsePromptTokenCount")
    completion = count("candidates_token_count", "candidatesTokenCount")
    thoughts = count("thoughts_token_count", "thoughtsTokenCount")
    completion += thoughts
    cached = count("cached_content_token_count", "cachedContentTokenCount")
    total = count("total_token_count", "totalTokenCount") or (prompt + completion)
    usage: dict[str, Any] = {"prompt_tokens": prompt, "completion_tokens": completion, "total_tokens": total}
    # 细分字段仅在非零时携带（与 OpenAI 官方同形的增量字段，老客户端可安全忽略）：
    # cached → Anthropic 侧映射 cache_read_input_tokens；thinking → 映射
    # output_tokens_details.thinking_tokens（Claude 生态成本统计依赖这两个细节）。
    if cached:
        usage["prompt_tokens_details"] = {"cached_tokens": cached}
    if thoughts:
        usage["completion_tokens_details"] = {"reasoning_tokens": thoughts}
    return usage


NATIVE_USAGE_COUNTERS = {
    "prompt_token_count": "promptTokenCount",
    "tool_use_prompt_token_count": "toolUsePromptTokenCount",
    "candidates_token_count": "candidatesTokenCount",
    "thoughts_token_count": "thoughtsTokenCount",
    "cached_content_token_count": "cachedContentTokenCount",
    "total_token_count": "totalTokenCount",
}


def usage_snapshot_unchanged(previous: dict | None, metadata: Any) -> bool:
    """六个计数器与已合并快照完全一致 → 调用方可跳过 merge（2026-11 O-5）。

    流式 chunk 常携带**不变的**累计 usage 快照，逐帧 merge 都要做一次
    pydantic model_dump；属性直读短路后未变化帧零成本。native-only 附加
    字段（模态明细等）不参与判定——漏检的代价只是少一次非计数字段更新。
    """
    if not previous:
        return False
    for snake, camel in NATIVE_USAGE_COUNTERS.items():
        if isinstance(metadata, dict):
            value = metadata.get(camel, metadata.get(snake))
        else:
            value = getattr(metadata, snake, None)
            if value is None:
                value = getattr(metadata, camel, None)
        if value is None or isinstance(value, bool):
            continue
        try:
            count = max(0, int(value))
        except (TypeError, ValueError, OverflowError):
            continue
        if count != previous.get(camel, previous.get(snake)):
            return False
    return True


def merge_usage_metadata(previous: dict | None, metadata: Any) -> dict:
    """Merge cumulative Gemini snapshots without treating omitted counters as zero."""
    if isinstance(metadata, dict):
        incoming = metadata
    elif callable(getattr(metadata, "model_dump", None)):
        incoming = metadata.model_dump(by_alias=True, exclude_none=True)
    else:
        incoming = {}
    merged = dict(previous or {})
    # Preserve native-only details (e.g. modality breakdowns), also as snapshots.
    merged.update({key: value for key, value in incoming.items()
                   if key not in NATIVE_USAGE_COUNTERS and key not in NATIVE_USAGE_COUNTERS.values() and value is not None})
    updated = set()
    changed = set()
    for snake, camel in NATIVE_USAGE_COUNTERS.items():
        value = incoming.get(camel, incoming.get(snake))
        if value is None or isinstance(value, bool):
            continue
        try:
            count = max(0, int(value))
        except (TypeError, ValueError, OverflowError):
            continue
        if count != merged.get(camel, merged.get(snake)):
            changed.add(camel)
        merged.pop(snake, None)
        merged[camel] = count
        updated.add(camel)
    # A previous total becomes stale when a component changes without a new total.
    if changed.intersection({"promptTokenCount", "toolUsePromptTokenCount",
                             "candidatesTokenCount", "thoughtsTokenCount"}) and "totalTokenCount" not in updated:
        merged.pop("totalTokenCount", None)
        merged.pop("total_token_count", None)
    return merged


def wants_usage(request_obj: Any) -> bool:
    """客户端是否通过 stream_options.include_usage 要求在流末尾附带用量（P1-8）。"""
    opts = getattr(request_obj, "stream_options", None)
    if opts is None and getattr(request_obj, "model_extra", None):
        opts = request_obj.model_extra.get("stream_options")
    if isinstance(opts, dict):
        return bool(opts.get("include_usage"))
    return False


def make_usage_chunk(response_id: str, model: str, usage: dict, *, created: int) -> str:
    """OpenAI 风格的用量尾块（choices 为空，仅携带 usage）。"""
    chunk = {
        "id": response_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [],
        "usage": usage,
    }
    return f"data: {json.dumps(chunk, ensure_ascii=False)}\n\n"
