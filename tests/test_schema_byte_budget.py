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
