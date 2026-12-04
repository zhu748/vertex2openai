"""Native Gemini console policy, diagnostics, and surgical JSON wire edits."""
import json
import re
from collections.abc import Iterator
from typing import NamedTuple

from model_capabilities import resolve_thinking
from model_resource import parse_google_model_resource
from protojson import int32_value
from schema_validation import SchemaValidationError


_GENERATION = ("generationConfig", "generation_config")
_THINKING = ("thinkingConfig", "thinking_config")
_LEVEL = ("thinkingLevel", "thinking_level")
_BUDGET = ("thinkingBudget", "thinking_budget")
_MAX = ("maxOutputTokens", "max_output_tokens")
_LEVELS = frozenset({"MINIMAL", "LOW", "MEDIUM", "HIGH", "XHIGH", "THINKING_LEVEL_UNSPECIFIED"})
# Only used for an explicit override or alias, after JSON syntax and ingress limits
# have been checked. Opaque strings and number literals stay in the input.
_NONSPACE = re.compile(rb'[^ \t\r\n]')
_SCALAR_END = re.compile(rb'[,}\] \t\r\n]')
_CONTROLLED = frozenset((*_LEVEL, *_BUDGET))


def _key(obj: dict, aliases: tuple[str, str]) -> str:
    present = [name for name in aliases if name in obj]
    if len(present) > 1:
        raise SchemaValidationError(f"不能同时使用 {aliases[0]} 与 {aliases[1]}。")
    return present[0] if present else aliases[0]


def _object(value: object, name: str) -> dict:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise SchemaValidationError(f"{name} 必须是对象。")
    return value


def forced_native_generation(model: str, settings: dict, body: dict) -> tuple[str, dict] | None:
    if settings.get("native_thinking_mode") != "console":
        return None
    policy = resolve_thinking(model, None, settings)
    if policy["mode"] != "level":
        return None
    gen_key = _key(body, _GENERATION)
    gen = dict(_object(body.get(gen_key), gen_key))
    thinking_key = _key(gen, _THINKING)
    original = _object(gen.get(thinking_key), thinking_key)
    # Explicitly forced level supersedes either wire spelling and the mutually
    # exclusive legacy budget. Keep client's includeThoughts / other fields.
    tc = {key: value for key, value in original.items() if key not in _CONTROLLED}
    tc["thinkingLevel"] = policy["level"].upper()
    gen[thinking_key] = tc
    return gen_key, gen


class _Member(NamedTuple):
    delimiter: int  # the preceding '{' or ','
    key_start: int
    key_end: int
    start: int      # value, excluding surrounding whitespace
    end: int


def _member_id(raw: bytes, start: int, end: int) -> bytes | memoryview:
    # Deduplicate decoded names, including a literal and its escaped spelling.
    # A long unescaped key can remain a view; it compares/hashes like bytes.
    if raw.find(b"\\", start, end) != -1:
        return json.loads(raw[start:end]).encode("utf-8", errors="surrogatepass")
    if end - start > 128:
        return memoryview(raw)[start + 1:end - 1]
    return raw[start + 1:end - 1]


def _short_string(raw: bytes, start: int, end: int) -> str | None:
    # All controlled names and enum values fit even if every letter is a
    # six-byte Unicode escape. Opaque keys and values need no decoding.
    if end - start <= 128 and raw[start] == ord('"'):
        if raw.find(b"\\", start, end) == -1:
            return raw[start + 1:end - 1].decode("utf-8")
        return json.loads(raw[start:end])
    return None


def _tokens(raw: bytes, start: int, end: int) -> Iterator[tuple[int, int]]:
    """Offsets only; bytes.find skips an entire unescaped media string in C."""
    while start < end:
        ch = raw[start]
        if ch in b" \t\r\n":
            match = _NONSPACE.search(raw, start + 1, end)
            if match is None:
                return
            start = match.start()
            continue
        if ch == ord('"'):
            quote = raw.find(b'"', start + 1, end)
            while quote >= 0 and raw[quote - 1] == ord("\\"):
                back = quote - 1
                while raw[back - 1] == ord("\\"):
                    back -= 1
                if (quote - back) % 2 == 0:
                    break
                quote = raw.find(b'"', quote + 1, end)
            if quote < 0:
                raise SchemaValidationError("原生请求包含不合法的 JSON 字符串。")
            stop = quote + 1
        elif ch in b"{}[],:":
            stop = start + 1
        else:
            match = _SCALAR_END.search(raw, start + 1, end)
            stop = match.start() if match is not None else end
        yield start, stop
        start = stop


def _members(raw: bytes, opening: int, end: int, *, unique: bool = False) -> Iterator[_Member]:
    """Yield direct object-member spans. Optionally reject duplicates at *any* depth."""
    objects = [set()] if unique else None
    depth, delimiter = 0, opening
    key = value_start = None
    last_start = last_end = opening
    for at, stop in _tokens(raw, opening + 1, end):
        ch = raw[at]
        if objects is not None:
            if ch == ord("{"):
                objects.append(set())
            elif ch == ord("}"):
                objects.pop()
            elif ch == ord(":"):
                name = _member_id(raw, last_start, last_end)
                if name in objects[-1]:
                    raise SchemaValidationError("generationConfig 内有重复或不合法的 JSON 字段。")
                objects[-1].add(name)
            elif ch in b"NI" or (ch == ord("-") and raw.startswith(b"-I", at)):
                # Python's decoder also accepts NaN and +/-Infinity. They are
                # not JSON numbers. A finite JSON literal like 1e400 *is*.
                raise SchemaValidationError("generationConfig 内有重复或不合法的 JSON 字段。")

        if depth == 0:
            if ch in b",}":
                if key is not None:
                    yield _Member(delimiter, *key, value_start, last_end)
                if ch == ord("}"):
                    return
                delimiter, key, value_start = at, None, None
            elif key is None:
                key = (at, stop)
            elif ch != ord(":") and value_start is None:
                value_start = at
        if ch in b"{[":
            depth += 1
        elif ch in b"}]":
            depth -= 1
        last_start, last_end = at, stop


def _find_member(raw: bytes, opening: int, end: int, aliases: tuple[str, ...],
                 *, unique: bool = False) -> _Member | None:
    found = None
    for member in _members(raw, opening, end, unique=unique):
        if _short_string(raw, member.key_start, member.key_end) in aliases:
            if found is not None:
                raise SchemaValidationError(f"原生请求重复声明 {aliases[0]}。")
            found = member
    return found


def _splice(raw: bytes, edits: list[tuple[int, int, bytes]]) -> bytes:
    if not edits:
        return raw
    view = memoryview(raw)
    pieces, pos = [], 0
    for start, end, replacement in edits:
        pieces.extend((view[pos:start], replacement))
        pos = end
    pieces.append(view[pos:])
    return b"".join(pieces)


def _insert(raw: bytes, opening: int, field: bytes, *, populated: bool | None = None) -> bytes:
    at = opening + 1
    if populated is None:
        populated = raw[_NONSPACE.search(raw, at).start()] != ord("}")
    return _splice(raw, [(at, at, field + (b"," if populated else b""))])


def _utf8_for_rewrite(raw: bytes) -> bytes:
    encoding = json.detect_encoding(raw)
    if encoding in ("utf-8", "utf-8-sig"):
        return raw
    # json.loads also accepts UTF-16/32 without a BOM. Transcode the source
    # text only when editing, preserving number literals and field boundaries.
    try:
        return raw.decode(encoding).encode("utf-8")
    except UnicodeError as exc:
        raise SchemaValidationError("原生请求必须是有效的 JSON 文本。") from exc


def wire_has_one_candidate(raw: bytes) -> bool:
    """Prove the restricted default/one count on an already-validated physical request.

    Called lazily for a nullable response index, not during ordinary ingress.
    Scanning only the two relevant object levels rejects duplicate spellings
    (including escaped keys) without decoding opaque payloads or rounding a float.
    """
    if len(raw) > 64 * 1024:
        return False  # no second scan, transcoding or allocation for a large request
    try:
        raw = _utf8_for_rewrite(raw)
        opening = raw.index(b"{")
        cfg = _find_member(raw, opening, len(raw), _GENERATION)
        if cfg is None:
            return True
        if raw[cfg.start] != ord("{"):
            return False
        count = _find_member(raw, cfg.start, cfg.end, ("candidateCount", "candidate_count"))
        return count is None or (count.end == count.start + 1 and raw[count.start] == ord("1"))
    except ValueError:
        return False


def rewrite_native_alias(
    raw: bytes | None, parsed: dict, path: tuple[str, ...], *, append_to_array: bool = False,
) -> bytes:
    """Edit a validated JSON object. Only the parsed tree includes the alias yet."""
    def encode(value):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    if raw is not None:
        raw = _utf8_for_rewrite(raw)
        opening, end = raw.find(b"{"), len(raw)
        # At the root, preserve the old last-wins normalization for duplicate
        # or nonstandard JSON members rather than changing their policy.
        try:
            parent = parsed
            for index, key in enumerate(path):
                member = _find_member(raw, opening, end, (key,), unique=index == 0)
                updated = parent[key]
                if member is None:
                    return _insert(raw, opening, encode(key) + b":" + encode(updated))
                if index == len(path) - 1:
                    if append_to_array and raw[member.start] == ord("["):
                        at = member.end - 1
                        addition = (b"," if len(updated) > 1 else b"") + encode(updated[-1])
                        return _splice(raw, [(at, at, addition)])
                    return _splice(raw, [(member.start, member.end, encode(updated))])
                if raw[member.start] != ord("{"):
                    # A null ancestor was filled by the alias; replace only
                    # that value, not its existing key or the surrounding object.
                    return _splice(raw, [(member.start, member.end, encode(updated))])
                opening, end, parent = member.start, member.end, updated
        except SchemaValidationError:
            pass
    # Historical wire shape for duplicates and direct callers without raw input.
    return encode(parsed)


def rewrite_native_generation(raw: bytes, gen_key: str, gen: dict, *, has_members: bool,
                              parsed_root: dict | None = None) -> bytes:
    """Apply the forced level without re-encoding caller-owned JSON.

    If supplied, parsed_root must describe the exact input bytes.
    """
    # An alias may have been a no-op on accepted non-UTF-8 input.
    raw = _utf8_for_rewrite(raw)
    opening = raw.find(b"{")
    if opening < 0:
        raise SchemaValidationError("原生请求必须是 JSON 对象。")
    thinking_key = _key(gen, _THINKING)
    level = gen[thinking_key]["thinkingLevel"]
    encoded = json.dumps(level, ensure_ascii=True, allow_nan=False).encode("ascii")
    field = b'"thinkingLevel":' + encoded
    thinking = b'{' + field + b'}'
    thinking_field = b'"' + thinking_key.encode("ascii") + b'":' + thinking
    generation = b'{' + thinking_field + b'}'

    # json.loads decodes escaped keys. If neither alias survived in the exact
    # parsed root, no raw occurrence (including a duplicate) can exist. Any
    # present alias still requires the raw scan to detect hidden duplicates.
    cfg = None
    if parsed_root is None or any(key in parsed_root for key in _GENERATION):
        cfg = _find_member(raw, opening, len(raw), _GENERATION)
    if cfg is None:
        return _insert(raw, opening, b'"' + gen_key.encode("ascii") + b'":' + generation, populated=has_members)
    if raw[cfg.start] != ord("{"):  # forced_native_generation already checked object or null
        return _splice(raw, [(cfg.start, cfg.end, generation)])
    tc = _find_member(raw, cfg.start, cfg.end, _THINKING, unique=True)
    if tc is None:
        return _insert(raw, cfg.start, thinking_field)
    if raw[tc.start] != ord("{"):
        return _splice(raw, [(tc.start, tc.end, thinking)])

    edits = []
    controlled = False
    for member in _members(raw, tc.start, tc.end):
        key = _short_string(raw, member.key_start, member.key_end)
        if key not in _CONTROLLED:
            continue
        if controlled:
            # The first controlled member stays in place, so every redundant
            # alias/budget has a preceding comma we can remove with it.
            edits.append((member.delimiter, member.end, b""))
            continue
        controlled = True
        if key != "thinkingLevel":
            edits.append((member.key_start, member.key_end, b'"thinkingLevel"'))
        if _short_string(raw, member.start, member.end) != level:
            edits.append((member.start, member.end, encoded))
    return _splice(raw, edits) if controlled else _insert(raw, tc.start, field)


def native_generation_fields(body: dict, *, forced: bool = False) -> dict:
    """Report supplied wire fields, not a guess based on generated token count."""
    try:
        gen = _object(body.get(_key(body, _GENERATION)), "generationConfig")
    except SchemaValidationError:
        return {}

    # An omitted/null setting is recorded as None. An ambiguous or unreadable
    # setting is not recorded at all and cannot hide the other setting.
    fields = {}
    try:
        raw_max = gen.get(_key(gen, _MAX))
    except SchemaValidationError:
        pass
    else:
        maximum = int32_value(raw_max)
        if raw_max is None or maximum is not None:
            fields["max_output_tokens"] = maximum

    try:
        tc = _object(gen.get(_key(gen, _THINKING)), "thinkingConfig")
        raw_level = tc.get(_key(tc, _LEVEL))
        raw_budget = tc.get(_key(tc, _BUDGET))
    except SchemaValidationError:
        return fields
    level = raw_level.upper() if isinstance(raw_level, str) and len(raw_level) <= 32 else None
    budget = int32_value(raw_budget)
    if ((raw_level is not None and level not in _LEVELS)
            or (raw_budget is not None and budget is None)):
        return fields
    thinking = level if level in _LEVELS else (f"预算 {budget}" if budget is not None else None)
    fields["thinking_level"] = thinking
    fields["thinking_source"] = "console" if forced else ("client" if thinking is not None else "unspecified")
    return fields



def native_destination_fields(model: str, credential_project: str = "") -> dict:
    resource = parse_google_model_resource(model)
    return {"upstream_model": model, "project_id": (resource.project_id if resource else None) or credential_project}
