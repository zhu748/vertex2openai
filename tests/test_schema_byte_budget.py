"""The schema expansion budget must charge the same UTF-8 JSON size."""
import json

import pytest

import schema_validation as sv


class _TextWithCustomLength(str):
    def __len__(self):
        return 1


EDGE_VALUES = (
    "", "feature_name", "a\x7fb", 'quote: "', "path\\name", "line\r\n\t\x00",
    "café 汉字 🌈", _TextWithCustomLength("schema name"), None,
    {"enum": ["a\x7fb", "café", "path\\name"], "default": None},
)


def json_size(value):
    return len(json.dumps(value, ensure_ascii=False).encode("utf-8"))


def test_expansion_charge_matches_json_for_ascii_and_fallback_values():
    chars = [chr(cp) for cp in range(128)]
    for value in (*EDGE_VALUES, *chars, *(f"a{ch}b" for ch in chars), 0, 17.5, True, False):
        budget = sv._ExpansionBudget()
        budget.charge(value)
        assert budget.bytes == json_size(value), repr(value)


@pytest.mark.parametrize("value", EDGE_VALUES)
def test_expansion_byte_limit_accepts_exact_size_and_rejects_one_byte_less(monkeypatch, value):
    prefix = "existing key"
    exact = json_size(prefix) + json_size(value)
    monkeypatch.setattr(sv, "MAX_SCHEMA_SERIALIZED_BYTES", exact)
    budget = sv._ExpansionBudget()
    budget.charge(prefix)
    budget.charge(value)
    assert budget.bytes == exact

    monkeypatch.setattr(sv, "MAX_SCHEMA_SERIALIZED_BYTES", exact - 1)
    budget = sv._ExpansionBudget()
    budget.charge(prefix)
    with pytest.raises(sv.SchemaValidationError, match="Schema 展开超过字节上限"):
        budget.charge(value)


@pytest.mark.parametrize("text", ['quantity "kg"', "库存 café 🍃"])
def test_input_and_normalized_caps_use_their_actual_utf8_serializations(monkeypatch, text):
    schema = {"type": "string", "enum": [text]}
    raw_size = len(json.dumps(schema, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    monkeypatch.setattr(sv, "MAX_SCHEMA_SERIALIZED_BYTES", raw_size)
    sv.validate_schema_size(schema)
    monkeypatch.setattr(sv, "MAX_SCHEMA_SERIALIZED_BYTES", raw_size - 1)
    with pytest.raises(sv.SchemaValidationError, match="serialized-size limit"):
        sv.validate_schema_size(schema)

    full_size = json_size(schema)
    monkeypatch.setattr(sv, "MAX_SCHEMA_SERIALIZED_BYTES", full_size)
    assert sv._normalize_schema(schema, "tool", None) == (schema, full_size)
    monkeypatch.setattr(sv, "MAX_SCHEMA_SERIALIZED_BYTES", full_size - 1)
    with pytest.raises(sv.SchemaValidationError, match="Schema 转换结果超过字节上限"):
        sv._normalize_schema(schema, "tool", None)


def test_ascii_serialized_schema_checks_do_not_encode_a_second_copy(monkeypatch):
    dumps = json.dumps

    class ObservedJSON(str):
        def encode(self, encoding="utf-8", errors="strict"):
            assert not self.isascii(), "ASCII JSON can be charged without a second copy"
            return super().encode(encoding, errors)

    monkeypatch.setattr(sv.json, "dumps", lambda *a, **kw: ObservedJSON(dumps(*a, **kw)))
    schema = {"type": "string", "enum": ['quote " and backslash \\']}
    sv.validate_schema_size(schema)
    sv._ExpansionBudget().charge(schema["enum"])
    result, size = sv._normalize_schema(schema, "tool", None)
    assert size == len(dumps(result, ensure_ascii=False))


def test_invalid_unicode_size_error_preserves_schema_label():
    with pytest.raises(sv.SchemaValidationError, match="tool is not a valid JSON Schema object: .*surrogates"):
        sv.validate_schema_size({"description": "\ud800"}, label="tool")
