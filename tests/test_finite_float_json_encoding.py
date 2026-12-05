"""Exact float leaves keep stdlib JSON bytes and failures while reusing its default encoder."""

import json
import math
import random
import struct
import sys
from unittest.mock import patch

import pytest

import json_encoding as encoding


def test_finite_leaves_reuse_one_encoder_without_changing_wire_bytes():
    rng = random.Random(4183)
    doubles = [struct.unpack(">d", rng.randbytes(8))[0] for _ in range(2048)]
    values = [0., -0., 1., -1., 5e-324, sys.float_info.min, sys.float_info.max,
              *(x for x in doubles if math.isfinite(x))]
    payload = {"floats": values}
    for allow_nan in (True, False):
        for compact in (True, False):
            expected = json.dumps(payload, ensure_ascii=False, allow_nan=allow_nan,
                                  separators=(",", ":") if compact else None).encode()
            with patch.object(json.JSONEncoder, "__init__", side_effect=AssertionError("per-leaf encoder")):
                actual = b"".join(encoding.iter_json_bytes(payload, compact=compact, allow_nan=allow_nan))
            assert actual == expected


def test_nonfinite_subclasses_numeric_keys_and_nonboolean_flags_keep_the_old_encoder():
    class TaggedFloat(float):
        def __repr__(self):
            raise AssertionError("do not use a subclass's repr")

        __str__ = __repr__

    class NonBooleanFlag:
        def __bool__(self):
            raise RuntimeError("truth-tested allow_nan")

    for value, allow_nan in [(0.125, NonBooleanFlag()), (TaggedFloat(-7.25), False),
                             (math.nan, False), (math.inf, False), (-math.inf, False),
                             (math.nan, True), (math.inf, True), (-math.inf, True),
                             ({-2.75: -1}, False)]:
        chunks = encoding.iter_json_bytes([value], allow_nan=allow_nan)
        assert next(chunks) == b"["
        try:
            expected = json.dumps(value, ensure_ascii=False, allow_nan=allow_nan).encode()
        except (ValueError, RuntimeError) as exc:
            with pytest.raises(type(exc)) as got:
                next(chunks)
            assert got.value.args == exc.args
        else:
            assert b"".join(chunks) == expected + b"]"
