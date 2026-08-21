"""Tests for capability-scoped plugin runtime loading.

These cover the mechanism that makes plugin isolation real: a runtime is
resolved from exactly one installed distribution and held to exactly the node
types its capability manifest declares.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest

from flowforge.infrastructure.plugins.isolation import (
    CapabilityNodeRegistry,
    PluginIsolationError,
    capability_distributions,
    coerce_manifest,
    load_capability_runtime,
    load_manifests,
)
from flowforge_contracts.capability import CapabilityManifest, NodeContract, RuntimeKind
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult

if TYPE_CHECKING:
    from pathlib import Path

DISTRIBUTION = "flowforge-isolation-fixture"

_MODULE = '''
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult, capability_manifest


class OwnedNode(BaseNode):
    manifest = NodeManifest(node_type="fixture.owned", display_name="Owned")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"owned": True})


class UndeclaredNode(BaseNode):
    """Implemented by the package but absent from the capability manifest."""

    manifest = NodeManifest(node_type="fixture.undeclared", display_name="Undeclared")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"undeclared": True})


CAPABILITY = capability_manifest(
    capability_id="fixture",
    display_name="Fixture",
    version="1.0.0",
    nodes=[OwnedNode.manifest],
)

GHOST = capability_manifest(
    capability_id="ghost",
    display_name="Ghost",
    version="1.0.0",
    nodes=[NodeManifest(node_type="ghost.missing", display_name="Missing")],
)

NOT_A_MANIFEST = "just a string"
'''

_ENTRY_POINTS = (
    "[flowforge.capabilities]\n"
    "fixture = fixturenodes:CAPABILITY\n"
    "ghost = fixturenodes:GHOST\n\n"
    "[flowforge.nodes]\n"
    "owned = fixturenodes:OwnedNode\n"
    "undeclared = fixturenodes:UndeclaredNode\n"
)


@pytest.fixture
def installed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Fabricate and install the fixture distribution for one test."""
    dist = tmp_path / "flowforge_isolation_fixture-1.0.0.dist-info"
    dist.mkdir()
    (dist / "METADATA").write_text(
        f"Metadata-Version: 2.1\nName: {DISTRIBUTION}\nVersion: 1.0.0\n", encoding="utf-8"
    )
    (dist / "entry_points.txt").write_text(_ENTRY_POINTS, encoding="utf-8")
    (tmp_path / "fixturenodes.py").write_text(_MODULE, encoding="utf-8")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv(
        "PYTHONPATH", os.pathsep.join([str(tmp_path), os.environ.get("PYTHONPATH", "")])
    )
    return tmp_path


class _SumNode(BaseNode):
    manifest = NodeManifest(node_type="acme.sum", display_name="Sum")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({})


def _manifest(*node_types: str, capability_id: str = "acme") -> CapabilityManifest:
    return CapabilityManifest(
        id=capability_id,
        namespace=capability_id,
        display_name="Acme",
        version="1.0.0",
        nodes=tuple(
            NodeContract(node_type=node_type, display_name=node_type) for node_type in node_types
        ),
    )


class TestCapabilityNodeRegistry:
    def test_serves_only_declared_node_types(self) -> None:
        registry = CapabilityNodeRegistry(_manifest("acme.sum"), {"acme.sum": _SumNode()})

        assert "acme.sum" in registry
        assert "acme.other" not in registry
        assert registry.get("acme.sum").manifest.node_type == "acme.sum"

    def test_get_names_the_owning_capability_in_its_error(self) -> None:
        registry = CapabilityNodeRegistry(_manifest("acme.sum"), {"acme.sum": _SumNode()})

        with pytest.raises(KeyError, match="acme"):
            registry.get("core.noop")

    def test_rejects_a_manifest_declaring_an_unimplemented_node(self) -> None:
        with pytest.raises(PluginIsolationError, match=r"acme\.ghost"):
            CapabilityNodeRegistry(_manifest("acme.sum", "acme.ghost"), {"acme.sum": _SumNode()})

    def test_list_is_sorted_and_scoped(self) -> None:
        registry = CapabilityNodeRegistry(_manifest("acme.sum"), {"acme.sum": _SumNode()})
        assert [item.node_type for item in registry.list()] == ["acme.sum"]


class TestCoerceManifest:
    def test_accepts_a_manifest_instance(self) -> None:
        manifest = _manifest("acme.sum")
        assert coerce_manifest(manifest, source="x") is manifest

    def test_accepts_a_mapping(self) -> None:
        assert coerce_manifest(_manifest("acme.sum").to_mapping(), source="x").id == "acme"

    def test_accepts_a_factory(self) -> None:
        assert coerce_manifest(lambda: _manifest("acme.sum"), source="x").id == "acme"

    def test_rejects_an_invalid_mapping(self) -> None:
        with pytest.raises(PluginIsolationError, match="invalid manifest"):
            coerce_manifest({"id": 7}, source="x")

    def test_rejects_an_unrelated_value(self) -> None:
        with pytest.raises(PluginIsolationError, match="did not resolve"):
            coerce_manifest(object(), source="x")

    def test_reports_a_failing_factory(self) -> None:
        def boom() -> object:
            raise RuntimeError("nope")

        with pytest.raises(PluginIsolationError, match="factory failed"):
            coerce_manifest(boom, source="x")


class TestLoadCapabilityRuntime:
    def test_loads_only_the_declared_nodes(self, installed: Path) -> None:
        runtime = load_capability_runtime(DISTRIBUTION, "fixture")

        assert runtime.manifest.id == "fixture"
        assert "fixture.owned" in runtime.registry
        assert "fixture.undeclared" not in runtime.registry

    def test_does_not_expose_other_installed_distributions(self, installed: Path) -> None:
        """``core.*`` nodes are installed here and must stay invisible."""
        runtime = load_capability_runtime(DISTRIBUTION, "fixture")

        assert "core.noop" not in runtime.registry
        assert [item.node_type for item in runtime.registry.list()] == ["fixture.owned"]

    def test_fails_when_the_manifest_declares_an_unimplemented_node(self, installed: Path) -> None:
        with pytest.raises(PluginIsolationError, match=r"ghost\.missing"):
            load_capability_runtime(DISTRIBUTION, "ghost")

    def test_fails_for_an_unknown_capability(self, installed: Path) -> None:
        with pytest.raises(PluginIsolationError, match="does not publish"):
            load_capability_runtime(DISTRIBUTION, "nope")

    def test_fails_for_an_uninstalled_distribution(self) -> None:
        with pytest.raises(PluginIsolationError, match="not installed"):
            load_capability_runtime("no-such-distribution-xyz", "nope")

    def test_load_manifests_returns_every_published_capability(self, installed: Path) -> None:
        ids = {manifest.id for manifest in load_manifests(DISTRIBUTION)}
        assert ids == {"fixture", "ghost"}


class TestCapabilityDistributions:
    def test_lists_the_workspace_plugins(self) -> None:
        """Read from packaging metadata only — no plugin module is imported."""
        names = capability_distributions()

        assert "flowos-demo-nodes" in names
        assert "flowos-notifly-nodes" in names
        assert "flowforge" not in names

    def test_an_unknown_group_finds_nothing(self) -> None:
        assert capability_distributions(capability_group="no.such.group") == frozenset()


def test_installed_example_plugins_load_in_isolation() -> None:
    """Every capability the workspace installs must actually be loadable."""
    for distribution, capability_id, kind in (
        # The reference plugin ships as a real process plugin so the
        # production spawn/handshake path is exercised by the product itself.
        ("flowos-demo-nodes", "flowos.demo", RuntimeKind.PROCESS),
        ("flowos-notifly-nodes", "notifly", RuntimeKind.IN_PROCESS),
        ("flowos-minigoogle-nodes", "mini.google", RuntimeKind.IN_PROCESS),
        ("flowos-pulse-nodes", "pulse", RuntimeKind.IN_PROCESS),
    ):
        runtime = load_capability_runtime(distribution, capability_id)

        assert runtime.manifest.id == capability_id
        assert runtime.manifest.supported_runtime is kind
        declared = {node.node_type for node in runtime.manifest.nodes}
        assert declared, capability_id
        assert all(node_type in runtime.registry for node_type in declared)
        assert "core.noop" not in runtime.registry


def test_notifly_capability_carries_its_credential_requirements() -> None:
    """Credential contracts survive the node manifest to capability crossing."""
    runtime = load_capability_runtime("flowos-notifly-nodes", "notifly")

    requirements = runtime.registry.requirements("notifly.send")

    assert [requirement.name for requirement in requirements] == ["notifly.api_key"]
    assert requirements[0].credential_type == "api_key"
    assert requirements[0].scopes == ("value",)
