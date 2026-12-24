"""思考签名元数据、工具调用标识与签名拓扑恢复。"""

import base64
import hashlib
import uuid
from typing import Any, List, Optional, Tuple

import config as app_config
import model_capabilities as mc
from google.genai import types
from logger import log
from ordinary_history import exact_ordinary_slots
from protojson import standard_base64
from schema_validation import SchemaValidationError
from signature_destination import UNTRUSTED
from signature_store import (
    SKIP_VALIDATOR_SENTINEL,
    SKIP_VALIDATOR_SENTINELS,
    SignatureRecord,
    SignatureState,
    signature_store,
)

LEGACY_THOUGHT_SEP = "__thought__"
_LITERAL_ID_KEY = "literal_call_id_sha256_v1"
_PARTIAL_PROJECTION = "partial_part_projection"


_SIGNATURE_LITERALS = frozenset(s.decode("ascii") for s in SKIP_VALIDATOR_SENTINELS)
# A REST/proto client can hand us bytes already decoded from the literal.
# Neither that representation nor Base64 of the literal is a model-issued signature.
_PLACEHOLDER_BYTES = {raw: s for s in SKIP_VALIDATOR_SENTINELS for raw in (
    s, base64.urlsafe_b64decode(s + b"=" * (-len(s) % 4)),
)}
_PLACEHOLDER_MAX = max(map(len, _PLACEHOLDER_BYTES))
MEOW_SYNTHETIC_SENTINEL_KEY = "meow_skip_signature"


def _original_signature(raw):
    return None if not raw or (len(raw) <= _PLACEHOLDER_MAX and raw in _PLACEHOLDER_BYTES) else raw


def _protojson_signature(value: str) -> Optional[bytes]:
    """Strict ProtoJSON bytes, in either alphabet, with optional complete padding."""
    if not value or value in _SIGNATURE_LITERALS:
        return None
    canonical = standard_base64(value)
    if canonical is None:
        return None
    return base64.b64decode(canonical)


def strict_signature_bytes(value: Any) -> Optional[bytes]:
    """Genuine signature bytes from a strict ProtoJSON spelling; placeholders never qualify."""
    checked_public_signature(value)
    if isinstance(value, bytes):
        return _original_signature(value)
    if not isinstance(value, str) or not value or value in _SIGNATURE_LITERALS:
        return None
    raw = _protojson_signature(value)
    return _original_signature(raw) if raw is not None else None


def strict_wire_signature(value: Any) -> Optional[str]:
    """Canonical standard-Base64 wire value for a strict genuine signature."""
    return encode_thought_signature(strict_signature_bytes(value))


def _is_sentinel_wire(value: Any) -> bool:
    """Only the documented sentinel literal or its Base64 wire form qualifies."""
    if isinstance(value, bytes):
        return value in _PLACEHOLDER_BYTES
    if isinstance(value, str) and value:
        return value in _SIGNATURE_LITERALS or _protojson_signature(value) in _PLACEHOLDER_BYTES
    return False


def meow_skip_signature(call: Any) -> Optional[bytes]:
    """Return the documented sentinel for a bridge-marked synthetic tool call.

    Only the explicit ``vertex2openai.meow_skip_signature`` marker together with
    a sentinel wire value qualifies. Ordinary client history keeps the normal
    origin lookup, strict errors, and compatibility warning.
    """
    extra = call.get("extra_content") if isinstance(call, dict) else None
    bridge = extra.get("vertex2openai") if isinstance(extra, dict) else None
    if not (isinstance(bridge, dict) and bridge.get(MEOW_SYNTHETIC_SENTINEL_KEY) is True):
        return None
    if not _is_sentinel_wire(google_metadata(call).get("thought_signature")):
        return None
    return SKIP_VALIDATOR_SENTINEL


def decode_thought_signature(value: Any) -> Optional[bytes]:
    """SDK bytes are already decoded; retain historical literal fallback for text."""
    if isinstance(value, bytes):
        return value or None
    if not isinstance(value, str) or not value:
        return None
    raw = _protojson_signature(value)
    return raw if raw is not None else value.encode("utf-8")


def checked_public_signature(value: Any):
    if value is not None and not isinstance(value, (str, bytes)):
        raise SchemaValidationError("extra_content.google.thought_signature must be a Base64 string, not a JSON object or scalar.")
    return value


def ordinary_signature(value: Any, *, wire=False):
    """Keep genuine optional metadata; a compatibility placeholder is not a signed ordinary Part."""
    checked_public_signature(value)
    if not value:
        return None
    raw = _protojson_signature(value) if isinstance(value, str) else value
    signature = _original_signature(raw if raw is not None else value.encode("utf-8"))
    if signature is None:
        return None
    if wire:
        return encode_thought_signature(raw) if isinstance(raw, bytes) else value
    return signature


def signature_bytes(part: Any, fc: Any) -> Optional[bytes]:
    """从 part / function_call 上取出思考签名，统一成 bytes。"""
    sig = getattr(part, "thought_signature", None)
    if sig is None:
        sig = getattr(fc, "thought_signature", None)
    return decode_thought_signature(sig)


def encode_thought_signature(signature: Optional[bytes]) -> Optional[str]:
    """Encode SDK signature bytes for the documented OpenAI extension."""
    if not signature:
        return None
    return base64.b64encode(signature).decode("ascii")


def sdk_thought_signature_field(signature: Optional[bytes]):
    """把内部签名字节转换成 ``types.Part.thought_signature`` 的出站值（Express/REST）。

    Google 要求官方哨兵以 JSON **字面量字符串**抵达 REST 上游（thought-signatures
    FAQ：``skip_thought_signature_validator`` /
    ``context_engineering_is_the_way_to_go``）。google-genai SDK 对 ``bytes`` 做
    base64 序列化，直接传字节会把哨兵变成 base64；严格端点据此拒绝跳过校验。
    哨兵因此以 ``str`` 传入：pydantic 宽松验证按 base64 解码回字节，SDK 出站
    urlsafe 重编码恰好还原字面量（哨兵本身是 32 个 urlsafe-base64 字符，可无损
    往返）。真实签名保持 ``bytes`` 走正常 base64 路径。

    **只适用于 Express/REST 出站**：Cookie batchGraphql 的 thoughtSignature 是
    GraphQL Bytes 标量，哨兵在那里必须 base64 编码，详见 signature_store 的通道
    差异说明。
    """
    if signature in SKIP_VALIDATOR_SENTINELS:
        return signature.decode("ascii")
    return signature


def thought_signature_extra(signature: Optional[bytes], part_kind: Optional[str] = None) -> Optional[dict]:
    encoded = encode_thought_signature(signature)
    if not encoded:
        return None
    google = {"thought_signature": encoded}
    # Google only standardizes thought_signature. This optional hint lets this
    # bridge put a message-level signature back on a thought/text/signature-only
    # Part instead of moving it during OpenAI flattening.
    if part_kind:
        google["thought_signature_part"] = part_kind
    return {"google": google}


def mark_partial_projection(extra: dict | None = None) -> dict:
    """Only a loss marker, never a carrier or proof of the omitted native Part.

    The plain-origin checker rejects bridge metadata. Thin clients may strip
    it, so producers must still fence the visible turn when accepting delivery.
    """
    if extra is None:
        extra = {}
    extra.setdefault("vertex2openai", {})[_PARTIAL_PROJECTION] = True
    return extra


def has_partial_projection(extra) -> bool:
    bridge = extra.get("vertex2openai") if isinstance(extra, dict) else None
    return isinstance(bridge, dict) and bridge.get(_PARTIAL_PROJECTION) is True


def attach_signature_extra(payload: dict, signature: Optional[bytes]) -> None:
    """Attach real Google bytes and disambiguate only literal IDs that need it.

    This per-call OpenAI extension is an encoding hint, not proof of a signing
    identity. Binding its fixed-size value to the *exact* ID prevents ordinary
    client edits from silently reinterpreting a different historical carrier.
    """
    extra = thought_signature_extra(signature) or {}
    ident = payload.get("id")
    if isinstance(ident, str) and _legacy_components(ident)[1] is not None:
        extra["vertex2openai"] = {_LITERAL_ID_KEY: _literal_id_digest(ident)}
    if extra:
        payload["extra_content"] = extra


def google_metadata(value: Any) -> dict:
    extra = value.get("extra_content") if isinstance(value, dict) else getattr(value, "extra_content", None)
    return (
        (extra.get("google") or {})
        if isinstance(extra, dict) and isinstance(extra.get("google"), dict)
        else {}
    )


def signature_from_extra(value: Any, *, strict_encoding=False) -> Tuple[Optional[bytes], Optional[str]]:
    google = google_metadata(value)
    encoded = checked_public_signature(google.get("thought_signature"))
    raw = (_protojson_signature(encoded) if strict_encoding and isinstance(encoded, str)
           else decode_thought_signature(encoded))
    return raw, google.get("thought_signature_part")


def standalone_message_signature(message: Any) -> Tuple[Optional[bytes], Optional[str]]:
    """Only fall back to an assistant signature when its carrier can be replayed."""
    role = message.get("role") if isinstance(message, dict) else getattr(message, "role", None)
    if role not in ("assistant", "model") or "ordinary_parts" in google_metadata(message):
        return None, None
    signature, kind = signature_from_extra(message)
    # An image signature belongs to a specific Part. Without its ordinary
    # descriptor, neither the caption nor a remaining image identifies it.
    if kind == "image":
        return None, None
    return _original_signature(signature), kind


def ordinary_part_metadata(kind: str, text: str, signature: Optional[bytes], *, thought=False) -> dict:
    item = {"kind": kind, "text": text}
    if kind == "image" and thought:
        item["thought"] = True
    encoded = encode_thought_signature(signature)
    if encoded:
        item["thought_signature"] = encoded
    return item


def ordinary_parts_from_extra(value: Any, image_loader=None, history=None) -> Optional[List[types.Part]]:
    """Restore exact ordinary boundaries only from matching assistant history."""
    slots = exact_ordinary_slots(value, google_metadata(value).get("ordinary_parts"), history)
    if slots is None:
        return None
    parts = []
    for item, media in slots:
        kind = item["kind"]
        signature = ordinary_signature(item.get("thought_signature"))
        if media is not None:
            part = image_loader(media) if image_loader else None
            if part is None:
                return None
            if signature is not None:
                part.thought_signature = signature
            if kind == "thought" or item.get("thought") is True:
                part.thought = True
        else:
            part = types.Part(text=item["text"], thought=True if kind == "thought" else None,
                              thought_signature=signature)
        parts.append(part)
    return parts


def merge_by_order(part_order: Any, call_parts, ordinary_parts, *, remainder_calls_first: bool = True):
    """QUA-P2-3（2026-11 审查收敛）：part_order 交错重组的单一实现。

    google.extra.part_order 记录「工具调用块与普通块」在上游响应中的
    原始交错顺序（生产者：express_response / cookie_response /
    message_processing）。此前 message_processing 与 cookie_request
    各自实现同一套「按 part_order 重放 + 越界与重复索引剔除 + 剩余块
    兜底追加」算法，仅容器类型与兜底顺序不同；现收敛为泛型单实现。
    part_order 不是 list 时返回 None，由调用方保留各自的缺省拼装。
    remainder_calls_first 保留两通道既有兜底顺序（历史行为）：
    Cookie 通道剩余调用在前，SDK 通道剩余普通块在前。
    """
    if not isinstance(part_order, list):
        return None
    ordered: list = []
    used_calls: set = set()
    used_ordinary: set = set()
    for item in part_order:
        if not isinstance(item, dict):
            continue
        idx = item.get("index")
        if (item.get("type") == "tool_call"
                and type(idx) is int
                and 0 <= idx < len(call_parts)
                and idx not in used_calls):
            ordered.append(call_parts[idx])
            used_calls.add(idx)
        elif (item.get("type") == "ordinary"
                and type(idx) is int
                and 0 <= idx < len(ordinary_parts)
                and idx not in used_ordinary):
            ordered.append(ordinary_parts[idx])
            used_ordinary.add(idx)
    if remainder_calls_first:
        ordered.extend(p for i, p in enumerate(call_parts) if i not in used_calls)
        ordered.extend(p for i, p in enumerate(ordinary_parts) if i not in used_ordinary)
    else:
        ordered.extend(p for i, p in enumerate(ordinary_parts) if i not in used_ordinary)
        ordered.extend(p for i, p in enumerate(call_parts) if i not in used_calls)
    return ordered


def merge_replayed_parts(google, calls, ordinary, *, exact_history, remainder_calls_first):
    """Invalid ordinary positions say nothing about the order of explicit calls.

    Keep the tool-only projection used by gemini_history_order to correlate a
    complete result batch. Place new public content outside the rejected order.
    """
    order = google.get("part_order")
    if not exact_history and "ordinary_parts" in google:
        sorted_calls = merge_by_order(order, calls, ())
        return None if sorted_calls is None else sorted_calls + ordinary
    return merge_by_order(order, calls, ordinary, remainder_calls_first=remainder_calls_first)


PendingCallSignatures = list[tuple[str, bytes | None, bool]]


def stage_tool_call_id(pending: PendingCallSignatures, fc: Any, signature: bytes | None,
                       *, unsigned_follower: bool) -> str:
    """Allocate the emitted ID without making a partially converted reply replayable."""
    real_id = getattr(fc, "id", None) or ""
    if not isinstance(real_id, str):
        real_id = str(real_id)
    if not real_id:
        real_id = "call_" + uuid.uuid4().hex[:16]

    pending.append((real_id, signature, unsigned_follower))
    return real_id


def publish_tool_call_signatures(pending: PendingCallSignatures) -> None:
    for call_id, signature, unsigned_follower in pending:
        signature_store.register_call_signature(call_id, signature, unsigned_follower=unsigned_follower)


def _legacy_components(call_id: str) -> tuple[str, bytes | None]:
    """Parse the old format without consulting observation/cache state."""
    base, marker, encoded = call_id.partition(LEGACY_THOUGHT_SEP)
    if not marker or not base or not encoded:
        return call_id, None
    # Legacy carriers were always emitted as canonical standard Base64.
    canonical = standard_base64(encoded)
    if canonical != encoded:
        return call_id, None
    raw = base64.b64decode(canonical)
    if not raw:
        return call_id, None
    return base, raw


def _split_legacy_call_id(call_id: str) -> tuple[str, bytes | None]:
    if LEGACY_THOUGHT_SEP in call_id and signature_store.get_record(call_id) is not None:
        return call_id, None  # Warm unmarked echoes of IDs actually emitted by the bridge.
    return _legacy_components(call_id)


def _literal_id_digest(call_id: str) -> str:
    return hashlib.sha256(call_id.encode("utf-8", errors="surrogatepass")).hexdigest()


def marked_literal_call_id(call: dict) -> str | None:
    """Only accept the bridge's exact ID-format hint, never the signature as an ID hint."""
    extra = call.get("extra_content")
    bridge = extra.get("vertex2openai") if isinstance(extra, dict) else None
    marker = bridge.get(_LITERAL_ID_KEY) if isinstance(bridge, dict) else None
    ident = call.get("id")
    if (isinstance(marker, str) and len(marker) == 64 and isinstance(ident, str)
            and _legacy_components(ident)[1] is not None and marker == _literal_id_digest(ident)):
        return ident
    return None


def replay_tool_call_id(call_id: str, literal_ids=frozenset()) -> str:
    return call_id if call_id in literal_ids else _split_legacy_call_id(call_id)[0]


def historical_literal_id(call: dict, origin_key: bytes | None, claude_ids: bool, *,
                          opaque_ids: bool = False) -> str | None:
    """Prove the interpretation of a full ID before decoding any legacy suffix."""
    ident = call.get("id")
    if not isinstance(ident, str) or not ident:
        return None
    if opaque_ids:
        return ident  # This protocol never encoded a signature in call_id.
    if LEGACY_THOUGHT_SEP not in ident:
        return None
    if claude_ids:
        return ident if _legacy_components(ident)[1] is not None else None
    if origin_key and signature_store.get_record(origin_key) is not None:
        return ident
    return marked_literal_call_id(call)


def origin_slot(message: Any, index: int) -> bytes | None:
    """Private origin key bound to one call slot, or the scoped unsigned marker."""
    slots = getattr(message, "_signature_slots", ())
    return slots[index] if index < len(slots) else (b"" if getattr(message, "_signature_scoped", False) else None)


def literal_tool_ids(message: Any) -> frozenset[str]:
    """All call IDs that this message's exact origin/format context proves literal."""
    calls = message.tool_calls or ()
    return frozenset(
        ident for index, call in enumerate(calls)
        if (ident := historical_literal_id(
            call, origin_slot(message, index), message._claude_literal_tool_ids,
            opaque_ids=message._opaque_tool_call_ids)) is not None
    )


def checked_part_order(order: Any, ordinary_count: int, tool_count: int) -> Optional[list[tuple[str, int]]]:
    """Validate an explicit ordinary/tool_call presentation order.

    Every declared ordinary block and tool call must appear exactly once. The
    returned slots preserve the requested order for callers that rebuild it.
    """
    if not isinstance(order, list) or len(order) != ordinary_count + tool_count:
        return None
    slots: list[tuple[str, int]] = []
    seen = set()
    for item in order:
        if not isinstance(item, dict) or item.keys() != {"type", "index"}:
            return None
        kind, index = item["type"], item["index"]
        if kind not in ("ordinary", "tool_call"):
            return None
        limit = ordinary_count if kind == "ordinary" else tool_count
        if type(index) is not int or not 0 <= index < limit or (kind, index) in seen:
            return None
        seen.add((kind, index))
        slots.append((kind, index))
    return slots


def signature_target_index(parts: Any, kind: Optional[str]) -> Optional[int]:
    """Index of the last text/thought Part that can own an explicitly typed signature.

    Accepts SDK Parts, OpenAI wire dicts, and ``(kind, text, ...)`` descriptors.
    """
    if kind not in ("text", "thought"):
        return None
    for index in range(len(parts) - 1, -1, -1):
        part = parts[index]
        if isinstance(part, tuple):
            if part and part[0] == kind:
                return index
            continue
        if isinstance(part, dict):
            if "text" in part and is_thought_part(part) == (kind == "thought"):
                return index
            continue
        if getattr(part, "text", None) is None:
            continue
        if bool(getattr(part, "thought", None)) == (kind == "thought"):
            return index
    return None


def _missing_required():
    raise SchemaValidationError(
        "Required signature missing: Gemini needs the original thought signature for this tool step. "
        "Retry with the unchanged tool history on the same gateway, preserve "
        "tool_calls[].extra_content.google.thought_signature, or restart the tool turn."
    )


def _reject_origin(real_id: str, strict: bool) -> Tuple[str, Optional[bytes]]:
    if strict:
        _missing_required()
    return real_id, None


def _origin_record(real_id: str, origin_key: bytes | None, known, explicit_unsigned: bool):
    """Return (record, bare_conflict); a bare alias may veto but never authorize."""
    if origin_key is None:
        return (signature_store.get_record(real_id) if not explicit_unsigned else None), False
    record = known or signature_store.get_record(origin_key)
    if record is not None:
        return record, False
    bare = signature_store.get_record(real_id)
    return None, bool(bare and bare.state is not SignatureState.UNKNOWN)


def _origin_allows(record: SignatureRecord, destination: bytes | None) -> bool:
    return not (
        destination == UNTRUSTED or record.destination == UNTRUSTED
        or destination is not None and record.destination is not None and destination != record.destination
    )


def resolve_tool_call_signature(
    tool_call_id: str,
    require_signature: bool = False,
    explicit_signature: Optional[bytes] = None,
    explicit_unsigned: bool = False,
    origin_key: bytes | None = None,
    *, literal_id: bool = False,
    destination: bytes | None = None,
    origin_record=None,
    defer_recovery: bool = False,
    source_call: Optional[dict] = None,
) -> Tuple[str, Optional[bytes]]:
    """Prefer genuine carried bytes, then a proven origin. Never upgrade a placeholder to proof."""
    ident = str(tool_call_id or "")
    if source_call is not None and meow_skip_signature(source_call) is not None:
        # The bridge's own synthetic tool call: the documented sentinel is the
        # whole contract, never an origin lookup or a compatibility warning.
        return (ident if literal_id else _legacy_components(ident)[0]), SKIP_VALIDATOR_SENTINEL
    known = origin_record
    if not literal_id and origin_key and LEGACY_THOUGHT_SEP in ident:
        # Also defend direct resolver callers that didn't precompute the ID set
        # used to correlate adjacent functionResponse parts.
        known = known or signature_store.get_record(origin_key)
        literal_id = known is not None
    real_id, legacy_sig = (ident, None) if literal_id else _split_legacy_call_id(ident)
    sig = _original_signature(explicit_signature) or _original_signature(legacy_sig)
    if sig is not None or defer_recovery:
        return real_id, sig

    required = require_signature and not explicit_unsigned
    strict = required and app_config.GEMINI_STRICT_THOUGHT_SIGNATURES
    record, vetoed = _origin_record(real_id, origin_key, known, explicit_unsigned)
    if vetoed:
        return _reject_origin(real_id, strict)

    if record is not None:
        if not _origin_allows(record, destination):
            # A local origin from another route is evidence against guessing.
            # Leave it unsigned in compatibility mode, not a new bypass.
            return _reject_origin(real_id, strict)
        if record.state is SignatureState.SIGNED:
            if sig := _original_signature(record.signature):
                return real_id, sig
        elif record.state in (SignatureState.UNSIGNED_FOLLOWER, SignatureState.AMBIGUOUS):
            return _reject_origin(real_id, strict)

    if not required:
        return real_id, None
    if strict:
        _missing_required()
    if literal_id:
        # A literal ID or its format hint never carries Google bytes. Preserve
        # the original ID and let Gemini decide whether it needs the signature.
        return real_id, None
    log.warn("⚠️ [工具调用] 必需的思考签名无法恢复，已使用兼容模式的跳过校验哨兵。")
    # Preserve an explicitly selected documented legacy placeholder *only* at
    # the existing compatibility fallback, never as evidence or as a follower.
    return real_id, _PLACEHOLDER_BYTES.get(explicit_signature or legacy_sig, SKIP_VALIDATOR_SENTINEL)


def requires_signature(model_name: str) -> bool:
    """该模型是否强校验思考签名（仅 Gemini 3.x 家族）。"""
    if not model_name:
        return False
    return mc.get_profile(model_name)["family"] == "g3"


def is_thought_part(part: dict) -> bool:
    """健壮的思考 part 判定：兼容 true / "true" / "True" 等表示，
    避免上游把布尔编码成字符串时（"false" 为真值）把正文误判成思考。"""
    t = part.get("thought")
    if isinstance(t, str):
        return t.strip().lower() == "true"
    return bool(t)
