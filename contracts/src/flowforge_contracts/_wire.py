"""Helpers that convert contract values to and from JSON-compatible data.

The wire representation is the language-neutral contract every FlowForge
plugin speaks. This module defines the canonical encoding of leaf values so
every contract type's ``to_mapping``/``from_mapping`` stays consistent:

* enums serialize to their member value (a string or integer);
* datetimes serialize to a UTC ISO-8601 string ending in ``Z``;
* bytes serialize to ASCII base64;
* mappings and sequences are converted recursively.

The JSON Schema documents in :mod:`flowforge_contracts.schemas` describe the
shape of each message; the functions here are the Python reference encoding
and decoding of those shapes.
"""

from __future__ import annotations

import base64
import binascii
from collections.abc import Mapping
from datetime import UTC, datetime
from enum import IntEnum, StrEnum
from types import MappingProxyType


def to_wire(value: object) -> object:
    """Return ``value`` with every leaf converted to a JSON-compatible form."""
    if isinstance(value, (StrEnum, IntEnum)):
        return value.value
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    if isinstance(value, Mapping):
        return {str(key): to_wire(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_wire(item) for item in value]
    return value


def strenum_from_wire[T: StrEnum](enum_type: type[T], value: object) -> T:
    """Build an ``enum_type`` member from its wire value.

    Raises:
        ValueError: If ``value`` is not a member of ``enum_type``.
    """
    if not isinstance(value, str):
        raise ValueError(f"invalid {enum_type.__name__} value {value!r}")
    try:
        return enum_type(value)
    except (ValueError, TypeError) as exc:
        raise ValueError(f"invalid {enum_type.__name__} value {value!r}") from exc


def intenum_from_wire[T: IntEnum](enum_type: type[T], value: object) -> T:
    """Build an ``enum_type`` member from an integer wire value.

    Raises:
        ValueError: If ``value`` is not a member of ``enum_type``.
    """
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"invalid {enum_type.__name__} value {value!r}")
    try:
        return enum_type(value)
    except ValueError as exc:
        raise ValueError(f"invalid {enum_type.__name__} value {value!r}") from exc


def datetime_from_wire(value: object) -> datetime:
    """Parse an ISO-8601 wire value into a timezone-aware datetime.

    Raises:
        ValueError: If ``value`` is not a parseable ISO-8601 string.
    """
    if not isinstance(value, str):
        raise ValueError(f"expected an ISO-8601 string, got {type(value).__name__}")
    try:
        return datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"invalid ISO-8601 datetime {value!r}") from exc


def bytes_from_wire(value: object) -> bytes:
    """Decode an ASCII base64 wire value into bytes.

    Raises:
        ValueError: If ``value`` is not valid base64 text.
    """
    if not isinstance(value, str):
        raise ValueError(f"expected a base64 string, got {type(value).__name__}")
    try:
        return base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise ValueError("invalid base64 payload") from exc


def as_str(value: object, *, field: str, default: str | None = None) -> str | None:
    """Coerce ``value`` to a string, or return ``default`` when it is ``None``.

    Raises:
        ValueError: If ``value`` is present but not a string.
    """
    if value is None:
        return default
    if not isinstance(value, str):
        raise ValueError(f"{field} must be a string, got {type(value).__name__}")
    return value


def as_int(value: object, *, field: str, default: int | None = None) -> int | None:
    """Coerce ``value`` to an integer, or return ``default`` when it is ``None``.

    Raises:
        ValueError: If ``value`` is present but not an integer.
    """
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{field} must be an integer, got {type(value).__name__}")
    return value


def as_float(value: object, *, field: str, default: float | None = None) -> float | None:
    """Coerce ``value`` to a float, or return ``default`` when it is ``None``.

    Raises:
        ValueError: If ``value`` is present but not a number.
    """
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field} must be a number, got {type(value).__name__}")
    return float(value)


def as_mapping(
    value: object, *, field: str, default: Mapping[str, object] | None = None
) -> Mapping[str, object] | None:
    """Coerce ``value`` to a string-keyed mapping, or ``default`` when ``None``.

    Raises:
        ValueError: If ``value`` is present but not a mapping.
    """
    if value is None:
        return default
    if not isinstance(value, Mapping):
        raise ValueError(f"{field} must be an object, got {type(value).__name__}")
    return {str(key): item for key, item in value.items()}


def as_sequence(
    value: object, *, field: str, default: tuple[object, ...] | None = None
) -> tuple[object, ...] | None:
    """Coerce ``value`` to a tuple, or return ``default`` when it is ``None``.

    Raises:
        ValueError: If ``value`` is present but not a sequence of items.
    """
    if value is None:
        return default
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
        raise ValueError(f"{field} must be an array, got {type(value).__name__}")
    return tuple(value)


def freeze_mapping(value: Mapping[str, object]) -> Mapping[str, object]:
    """Return an immutable read-only proxy of ``value``."""
    return MappingProxyType(dict(value))
