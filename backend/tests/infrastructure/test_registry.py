"""Tests for the entry-point node registry."""

from __future__ import annotations

from uuid import uuid4

import pytest

from flowforge.domain.policies import NodeEffect
from flowforge.infrastructure import registry as registry_module
from flowforge.infrastructure.registry import EntryPointNodeRegistry
from flowforge_sdk import (
    BaseNode,
    CredentialRequirementSpec,
    NodeContext,
    NodeManifest,
    NodeResult,
)

_DEFAULT_GROUP = "flowforge.nodes"


class _FakeDistribution:
    def __init__(self, name: str) -> None:
        self.name = name


class _FakeEntryPoint:
    def __init__(
        self,
        name: str,
        node_cls: type[BaseNode],
        group: str = _DEFAULT_GROUP,
        distribution: str = "core-dist",
    ) -> None:
        self.name = name
        self.group = group
        self.dist = _FakeDistribution(distribution)
        self._node_cls = node_cls

    def load(self) -> type[BaseNode]:
        return self._node_cls


class _FakeEntryPoints:
    def __init__(self, entries: list[_FakeEntryPoint]) -> None:
        self._entries = entries

    def select(self, *, group: str) -> _FakeEntryPoints:
        return _FakeEntryPoints([entry for entry in self._entries if entry.group == group])

    def __iter__(self):
        return iter(self._entries)


class CountingNoop(BaseNode):
    manifest = NodeManifest(node_type="core.noop", display_name="No-op")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success(dict(context.inputs))


def _patch_entry_points(monkeypatch: pytest.MonkeyPatch, entries: list[_FakeEntryPoint]) -> None:
    def fake_entry_points() -> _FakeEntryPoints:
        return _FakeEntryPoints(entries)

    monkeypatch.setattr(registry_module, "entry_points", fake_entry_points)


async def test_discovers_runners_from_entry_points(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_entry_points(monkeypatch, [_FakeEntryPoint("noop", CountingNoop)])
    registry = EntryPointNodeRegistry()

    assert "core.noop" in registry
    runner = registry.get("core.noop")
    assert isinstance(runner, CountingNoop)
    result = await runner.run(_context())
    assert result.succeeded


async def test_get_unknown_type_raises_key_error(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_entry_points(monkeypatch, [_FakeEntryPoint("noop", CountingNoop)])
    registry = EntryPointNodeRegistry()

    with pytest.raises(KeyError):
        registry.get("does.not.exist")


def test_empty_registry_contains_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_entry_points(monkeypatch, [])
    registry = EntryPointNodeRegistry()
    assert "core.noop" not in registry


def test_duplicate_node_type_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_entry_points(
        monkeypatch,
        [_FakeEntryPoint("noop-a", CountingNoop), _FakeEntryPoint("noop-b", CountingNoop)],
    )
    registry = EntryPointNodeRegistry()
    with pytest.raises(ValueError, match="multiple plugins"):
        registry.get("core.noop")


def test_invalid_entry_point_without_manifest_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    class NotANode:
        pass

    _patch_entry_points(monkeypatch, [_FakeEntryPoint("broken", NotANode)])  # type: ignore[arg-type]
    registry = EntryPointNodeRegistry()
    with pytest.raises(TypeError, match="NodeManifest"):
        registry.get("anything")


def test_discovery_is_lazy_and_cached(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = 0

    def fake_entry_points() -> _FakeEntryPoints:
        nonlocal calls
        calls += 1
        return _FakeEntryPoints([_FakeEntryPoint("noop", CountingNoop)])

    monkeypatch.setattr(registry_module, "entry_points", fake_entry_points)
    registry = EntryPointNodeRegistry()

    assert calls == 0
    registry.get("core.noop")
    registry.get("core.noop")
    assert "core.noop" in registry
    assert calls == 1


def test_list_returns_manifests_sorted_by_type(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_entry_points(monkeypatch, [_FakeEntryPoint("noop", CountingNoop)])
    registry = EntryPointNodeRegistry()

    manifests = registry.list()

    assert [manifest.node_type for manifest in manifests] == ["core.noop"]
    assert manifests[0].display_name == "No-op"


def test_list_empty_registry_returns_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_entry_points(monkeypatch, [])
    registry = EntryPointNodeRegistry()

    assert registry.list() == []


def test_registry_only_uses_configured_group(monkeypatch: pytest.MonkeyPatch) -> None:
    entry = _FakeEntryPoint("noop", CountingNoop, group="custom.nodes")
    _patch_entry_points(monkeypatch, [entry])
    registry = EntryPointNodeRegistry(group="custom.nodes")

    assert registry.get("core.noop")
    assert "core.noop" not in EntryPointNodeRegistry()


class CredentialedNode(BaseNode):
    manifest = NodeManifest(
        node_type="core.needs_credential",
        display_name="Needs Credential",
        required_credentials=(
            CredentialRequirementSpec(
                name="credential", credential_type="bearer", purpose="auth", optional=False
            ),
        ),
        effect="read_only",
    )

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({})


def test_requirements_returns_declared_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_entry_points(monkeypatch, [_FakeEntryPoint("cred", CredentialedNode)])
    registry = EntryPointNodeRegistry()

    requirements = registry.requirements("core.needs_credential")

    assert len(requirements) == 1
    assert requirements[0].name == "credential"
    assert requirements[0].credential_type == "bearer"
    assert requirements[0].optional is False


def test_requirements_for_unknown_node_type_returns_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_entry_points(monkeypatch, [])
    registry = EntryPointNodeRegistry()

    assert registry.requirements("does.not.exist") == ()


def test_effect_returns_declared_effect(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_entry_points(monkeypatch, [_FakeEntryPoint("cred", CredentialedNode)])
    registry = EntryPointNodeRegistry()

    assert registry.effect("core.needs_credential") is NodeEffect.READ_ONLY


def test_effect_for_unknown_node_type_defaults_to_unsafe(monkeypatch: pytest.MonkeyPatch) -> None:
    _patch_entry_points(monkeypatch, [])
    registry = EntryPointNodeRegistry()

    assert registry.effect("does.not.exist") is NodeEffect.UNSAFE


def _context() -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="n1",
        node_name="noop",
        attempt=1,
    )
