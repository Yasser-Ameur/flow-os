"""Tests for the wire encoding helpers."""

from __future__ import annotations

from datetime import UTC, datetime
from enum import IntEnum, StrEnum
from types import MappingProxyType

import pytest

from flowforge_contracts._wire import (
    as_float,
    as_int,
    as_mapping,
    as_sequence,
    as_str,
    bytes_from_wire,
    datetime_from_wire,
    freeze_mapping,
    intenum_from_wire,
    strenum_from_wire,
    to_wire,
)


class _Color(StrEnum):
    RED = "red"
    GREEN = "green"


class _Level(IntEnum):
    LOW = 1
    HIGH = 2


def test_to_wire_converts_str_enum() -> None:
    assert to_wire(_Color.RED) == "red"


def test_to_wire_converts_int_enum() -> None:
    assert to_wire(_Level.HIGH) == 2


def test_to_wire_aware_datetime_uses_utc_z() -> None:
    value = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert to_wire(value) == "2026-01-02T03:04:05Z"


def test_to_wire_naive_datetime_assumes_utc() -> None:
    value = datetime(2026, 1, 2, 3, 4, 5)
    assert to_wire(value) == "2026-01-02T03:04:05Z"


def test_to_wire_converts_offset_datetime_to_utc() -> None:
    value = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC).astimezone(UTC)
    assert to_wire(value).endswith("Z")


def test_to_wire_bytes_are_base64_ascii() -> None:
    assert to_wire(b"hello") == "aGVsbG8="


def test_to_wire_mapping_are_recursive_and_string_keyed() -> None:
    value = {1: {"nested": b"x"}, "plain": _Color.GREEN}
    assert to_wire(value) == {"1": {"nested": "eA=="}, "plain": "green"}


def test_to_wire_sequences_are_recursive() -> None:
    assert to_wire([1, (_Color.RED, b"a")]) == [1, ["red", "YQ=="]]


def test_to_wire_plain_values_pass_through() -> None:
    assert to_wire(42) == 42
    assert to_wire(None) is None
    assert to_wire(True) is True


def test_strenum_from_wire_accepts_member() -> None:
    assert strenum_from_wire(_Color, "red") is _Color.RED


def test_strenum_from_wire_rejects_non_string() -> None:
    with pytest.raises(ValueError, match="invalid _Color"):
        strenum_from_wire(_Color, 1)


def test_strenum_from_wire_rejects_unknown_value() -> None:
    with pytest.raises(ValueError, match="invalid _Color"):
        strenum_from_wire(_Color, "blue")


def test_intenum_from_wire_accepts_member() -> None:
    assert intenum_from_wire(_Level, 2) is _Level.HIGH


def test_intenum_from_wire_rejects_bool() -> None:
    with pytest.raises(ValueError, match="invalid _Level"):
        intenum_from_wire(_Level, True)


def test_intenum_from_wire_rejects_non_int() -> None:
    with pytest.raises(ValueError, match="invalid _Level"):
        intenum_from_wire(_Level, "2")


def test_intenum_from_wire_rejects_non_member() -> None:
    with pytest.raises(ValueError, match="invalid _Level"):
        intenum_from_wire(_Level, 99)


def test_datetime_from_wire_parses_iso() -> None:
    parsed = datetime_from_wire("2026-01-02T03:04:05+00:00")
    assert parsed == datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


def test_datetime_from_wire_rejects_non_string() -> None:
    with pytest.raises(ValueError, match="ISO-8601"):
        datetime_from_wire(123)


def test_datetime_from_wire_rejects_invalid_string() -> None:
    with pytest.raises(ValueError, match="ISO-8601"):
        datetime_from_wire("not-a-date")


def test_bytes_from_wire_decodes_base64() -> None:
    assert bytes_from_wire("aGVsbG8=") == b"hello"


def test_bytes_from_wire_rejects_non_string() -> None:
    with pytest.raises(ValueError, match="base64"):
        bytes_from_wire(42)


def test_bytes_from_wire_rejects_invalid_base64() -> None:
    with pytest.raises(ValueError, match="base64"):
        bytes_from_wire("!!!")


def test_as_str_returns_default_for_none() -> None:
    assert as_str(None, field="x", default="d") == "d"


def test_as_str_passes_string_through() -> None:
    assert as_str("v", field="x") == "v"


def test_as_str_rejects_non_string() -> None:
    with pytest.raises(ValueError, match="must be a string"):
        as_str(1, field="x")


def test_as_int_returns_default_for_none() -> None:
    assert as_int(None, field="x", default=5) == 5


def test_as_int_passes_int_through() -> None:
    assert as_int(7, field="x") == 7


def test_as_int_rejects_bool() -> None:
    with pytest.raises(ValueError, match="must be an integer"):
        as_int(True, field="x")


def test_as_int_rejects_non_int() -> None:
    with pytest.raises(ValueError, match="must be an integer"):
        as_int("7", field="x")


def test_as_float_returns_default_for_none() -> None:
    assert as_float(None, field="x", default=1.5) == 1.5


def test_as_float_converts_int() -> None:
    assert as_float(3, field="x") == 3.0


def test_as_float_rejects_bool() -> None:
    with pytest.raises(ValueError, match="must be a number"):
        as_float(True, field="x")


def test_as_float_rejects_non_number() -> None:
    with pytest.raises(ValueError, match="must be a number"):
        as_float("3", field="x")


def test_as_mapping_returns_default_for_none() -> None:
    assert as_mapping(None, field="x", default={"a": 1}) == {"a": 1}


def test_as_mapping_string_keys_values() -> None:
    assert as_mapping({1: "v"}, field="x") == {"1": "v"}


def test_as_mapping_rejects_non_mapping() -> None:
    with pytest.raises(ValueError, match="must be an object"):
        as_mapping([1], field="x")


def test_as_sequence_returns_default_for_none() -> None:
    assert as_sequence(None, field="x", default=("a",)) == ("a",)


def test_as_sequence_converts_list() -> None:
    assert as_sequence([1, 2], field="x") == (1, 2)


def test_as_sequence_passes_tuple() -> None:
    assert as_sequence(("a",), field="x") == ("a",)


def test_as_sequence_rejects_string() -> None:
    with pytest.raises(ValueError, match="must be an array"):
        as_sequence("ab", field="x")


def test_as_sequence_rejects_scalar() -> None:
    with pytest.raises(ValueError, match="must be an array"):
        as_sequence(5, field="x")


def test_freeze_mapping_returns_immutable_proxy() -> None:
    frozen = freeze_mapping({"a": 1})
    assert frozen == {"a": 1}
    assert isinstance(frozen, MappingProxyType)
    with pytest.raises(TypeError):
        frozen["b"] = 2  # type: ignore[index]
