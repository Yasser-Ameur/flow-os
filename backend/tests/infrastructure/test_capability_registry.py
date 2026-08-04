"""Tests for the capability routing registry."""

from __future__ import annotations

from uuid import uuid4

import pytest

from flowforge.domain.ids import PluginId
from flowforge.infrastructure.plugins.registry import CapabilityRegistry
from flowforge_contracts.capability import CapabilityManifest, NodeContract


class _FakeHost:
    def __init__(self, name: str) -> None:
        self.name = name


def _manifest(capability_id: str, node_types: tuple[str, ...] = ("acme.a",)) -> CapabilityManifest:
    return CapabilityManifest(
        id=capability_id,
        namespace=capability_id,
        display_name=capability_id,
        version="1.0.0",
        nodes=tuple(
            NodeContract(node_type=node_type, display_name=node_type) for node_type in node_types
        ),
    )


def _plugin_id() -> PluginId:
    return PluginId(uuid4())


def test_bind_and_resolve_host() -> None:
    registry = CapabilityRegistry()
    plugin_id = _plugin_id()
    host = _FakeHost("h1")
    manifest = _manifest("acme", ("acme.search", "acme.rank"))

    registry.bind(plugin_id, manifest, host)

    assert registry.host_for("acme.search") is host
    assert registry.host_for("acme.rank") is host
    assert registry.binding_for("acme.search").plugin_id == plugin_id


def test_bind_duplicate_capability_raises() -> None:
    registry = CapabilityRegistry()
    host = _FakeHost("h1")
    registry.bind(_plugin_id(), _manifest("acme"), host)

    with pytest.raises(ValueError, match="already bound"):
        registry.bind(_plugin_id(), _manifest("acme"), host)


def test_bind_duplicate_node_type_raises() -> None:
    registry = CapabilityRegistry()
    registry.bind(_plugin_id(), _manifest("acme", ("shared.node",)), _FakeHost("h1"))

    with pytest.raises(ValueError, match=r"shared\.node"):
        registry.bind(_plugin_id(), _manifest("other", ("shared.node",)), _FakeHost("h2"))


def test_host_for_unknown_node_type_raises() -> None:
    registry = CapabilityRegistry()
    with pytest.raises(KeyError):
        registry.host_for("missing.node")


def test_unbind_removes_all_entries() -> None:
    registry = CapabilityRegistry()
    plugin_id = _plugin_id()
    registry.bind(plugin_id, _manifest("acme", ("acme.a", "acme.b")), _FakeHost("h1"))

    registry.unbind(plugin_id)

    with pytest.raises(KeyError):
        registry.host_for("acme.a")
    assert registry.capability("acme") is None
    assert registry.node_types() == ()


def test_unbind_ignores_unknown_plugin() -> None:
    registry = CapabilityRegistry()
    registry.bind(_plugin_id(), _manifest("acme"), _FakeHost("h1"))
    registry.unbind(_plugin_id())
    assert registry.node_types() == ("acme.a",)


def test_capability_returns_binding_or_none() -> None:
    registry = CapabilityRegistry()
    registry.bind(_plugin_id(), _manifest("acme"), _FakeHost("h1"))
    assert registry.capability("acme") is not None
    assert registry.capability("missing") is None


def test_node_types_and_bindings_are_sorted() -> None:
    registry = CapabilityRegistry()
    registry.bind(_plugin_id(), _manifest("zulu", ("zulu.a",)), _FakeHost("h1"))
    registry.bind(_plugin_id(), _manifest("alpha", ("alpha.a",)), _FakeHost("h2"))

    assert registry.node_types() == ("alpha.a", "zulu.a")
    assert [binding.manifest.id for binding in registry.bindings()] == ["alpha", "zulu"]
