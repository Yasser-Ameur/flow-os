"""Tests for the domain capability identity."""

from __future__ import annotations

import pytest

from flowforge.domain.capability import CapabilityIdentity
from flowforge.domain.ids import CapabilityId


def _identity() -> CapabilityIdentity:
    return CapabilityIdentity(
        id=CapabilityId("mini.google"),
        namespace="mini.google",
        display_name="Google",
        version="1.2.0",
        description="Search",
        author="Mini",
        node_types=frozenset({"mini.google.search", "mini.google.suggest"}),
        tags=frozenset({"search"}),
        categories=frozenset({"data"}),
    )


def test_blank_id_rejected() -> None:
    with pytest.raises(ValueError, match="id"):
        CapabilityIdentity(id=CapabilityId(""), namespace="n", display_name="N", version="1")


def test_blank_namespace_rejected() -> None:
    with pytest.raises(ValueError, match="namespace"):
        CapabilityIdentity(id=CapabilityId("n.x"), namespace="", display_name="N", version="1")


def test_blank_display_name_rejected() -> None:
    with pytest.raises(ValueError, match="display_name"):
        CapabilityIdentity(id=CapabilityId("n.x"), namespace="n", display_name="", version="1")


def test_blank_version_rejected() -> None:
    with pytest.raises(ValueError, match="version"):
        CapabilityIdentity(id=CapabilityId("n.x"), namespace="n", display_name="N", version=" ")


def test_blank_min_protocol_rejected() -> None:
    with pytest.raises(ValueError, match="min_protocol_version"):
        CapabilityIdentity(
            id=CapabilityId("n.x"),
            namespace="n",
            display_name="N",
            version="1",
            min_protocol_version=" ",
        )


def test_defaults() -> None:
    identity = _identity()
    assert identity.description == "Search"
    assert identity.min_protocol_version == "1.0"


def test_node_types_coerced_to_frozenset() -> None:
    identity = CapabilityIdentity(
        id=CapabilityId("n.x"),
        namespace="n",
        display_name="N",
        version="1",
        node_types=["n.x", "n.y"],
    )
    assert identity.node_types == frozenset({"n.x", "n.y"})


def test_provides_node() -> None:
    identity = _identity()
    assert identity.provides_node("mini.google.search")
    assert not identity.provides_node("other.google.search")


def test_extra_is_immutable() -> None:
    identity = CapabilityIdentity(
        id=CapabilityId("n.x"), namespace="n", display_name="N", version="1", extra={"k": 1}
    )
    with pytest.raises(TypeError):
        identity.extra["k"] = 2  # type: ignore[index]


def test_immutable_frozen() -> None:
    identity = _identity()
    with pytest.raises(AttributeError):
        identity.display_name = "Renamed"  # type: ignore[misc]


def test_equality() -> None:
    assert _identity() == _identity()
    different = _identity()
    different = CapabilityIdentity(
        id=CapabilityId("mini.google"),
        namespace="mini.google",
        display_name="Google",
        version="2.0.0",
        node_types=frozenset({"mini.google.search"}),
    )
    assert _identity() != different
