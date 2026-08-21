"""Integration tests for wiring the plugin lifecycle into the application.

The composition root (:func:`~flowforge.presentation.main.create_app`) must
construct the plugin discovery/host/lifecycle services, discover and bind
plugins during the lifespan, and shut them down afterwards. The default
application uses the capability registry as its single execution authority:
built-in ``flowforge.nodes`` entry points are bound in-process at composition
time and discovered plugins bind during the lifespan, all through
``app.state.registry``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.ports import PluginPackage
from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.plugin import PluginStatus
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.plugins.registry import CapabilityRegistry
from flowforge.presentation.main import create_app
from flowforge_contracts.capability import CapabilityManifest, NodeContract
from flowforge_contracts.protocol import HandshakeResult, ProtocolCapabilities

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge.domain.ids import PluginId


def _manifest(capability_id: str, node_type: str) -> CapabilityManifest:
    return CapabilityManifest(
        id=capability_id,
        namespace=capability_id,
        display_name=capability_id,
        version="1.0.0",
        nodes=(NodeContract(node_type=node_type, display_name=node_type),),
    )


def _package(manifest: CapabilityManifest, distribution: str | None = None) -> PluginPackage:
    return PluginPackage(
        distribution=distribution or manifest.id.replace(".", "-"), manifest=manifest
    )


class _FakeDiscovery:
    def __init__(self, packages: Sequence[PluginPackage] = ()) -> None:
        self._packages = packages
        self.directories: list[Sequence[str]] = []

    async def discover(self, directories: Sequence[str]) -> Sequence[PluginPackage]:
        self.directories.append(directories)
        return self._packages


class _FakeHost:
    """A plugin host that records calls and can be told to fail specific plugins."""

    def __init__(
        self,
        *,
        fail_on_start: set[str] | None = None,
        fail_handshake: set[str] | None = None,
    ) -> None:
        self.fail_on_start = fail_on_start or set()
        self.fail_handshake = fail_handshake or set()
        self.started: list[str] = []
        self.initialized: list[str] = []
        self.shutdown_calls: list[str] = []
        self._capability_by_plugin: dict[PluginId, str] = {}

    async def start(self, plugin_id: PluginId, package: PluginPackage) -> None:
        if package.capability_id in self.fail_on_start:
            raise OSError(f"cannot start {package.capability_id}")
        self._capability_by_plugin[plugin_id] = package.capability_id
        self.started.append(package.capability_id)

    async def initialize(self, plugin_id: PluginId, package: PluginPackage) -> HandshakeResult:
        self.initialized.append(package.capability_id)
        if package.capability_id in self.fail_handshake:
            return HandshakeResult(error=f"unsupported {package.capability_id}")
        return HandshakeResult(capabilities=ProtocolCapabilities(), manifest=package.manifest)

    async def shutdown(self, plugin_id: PluginId) -> None:
        self.shutdown_calls.append(self._capability_by_plugin.get(plugin_id, "unknown"))


def _core_noop_workflow() -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="wf",
        nodes=[Node(id=NodeId("a"), node_type="core.noop", name="noop")],
        edges=[],
    )


@pytest.mark.asyncio
async def test_startup_discovers_starts_and_binds_plugins() -> None:
    discovery = _FakeDiscovery([_package(_manifest("acme.dummy", "acme.dummy.thing"))])
    host = _FakeHost()
    app = create_app(plugin_discovery=discovery, plugin_host=host)

    async with app.router.lifespan_context(app):
        assert discovery.directories == [()]
        assert isinstance(app.state.registry, CapabilityRegistry)
        plugins = app.state.plugins.plugins
        assert len(plugins) == 1
        assert plugins[0].status is PluginStatus.READY
        assert host.started == ["acme.dummy"]
        assert host.initialized == ["acme.dummy"]
        assert "acme.dummy.thing" in app.state.registry

    assert host.shutdown_calls == ["acme.dummy"]
    assert app.state.plugins.plugins[0].status is PluginStatus.STOPPED


@pytest.mark.asyncio
async def test_plugin_directories_parameter_is_passed_to_discovery() -> None:
    discovery = _FakeDiscovery()
    app = create_app(
        plugin_discovery=discovery,
        plugin_directories=["/custom/plugins", "/other/plugins"],
    )

    async with app.router.lifespan_context(app):
        assert discovery.directories == [["/custom/plugins", "/other/plugins"]]


@pytest.mark.asyncio
async def test_failed_plugin_does_not_block_healthy_ones() -> None:
    discovery = _FakeDiscovery(
        [
            _package(_manifest("acme.broken", "acme.broken.search")),
            _package(_manifest("acme.dummy", "acme.dummy.thing")),
        ]
    )
    host = _FakeHost(fail_on_start={"acme.broken"})
    app = create_app(plugin_discovery=discovery, plugin_host=host)

    async with app.router.lifespan_context(app):
        states = {state.capability_id: state.status for state in app.state.plugins.plugins}
        assert states["acme.broken"] is PluginStatus.FAILED
        assert states["acme.dummy"] is PluginStatus.READY
        assert "acme.broken.search" not in app.state.registry
        assert "acme.dummy.thing" in app.state.registry

    assert host.shutdown_calls == ["acme.dummy"]


@pytest.mark.asyncio
async def test_handshake_failure_leaves_plugin_unbound() -> None:
    discovery = _FakeDiscovery([_package(_manifest("acme.dummy", "acme.dummy.thing"))])
    host = _FakeHost(fail_handshake={"acme.dummy"})
    app = create_app(plugin_discovery=discovery, plugin_host=host)

    async with app.router.lifespan_context(app):
        assert app.state.plugins.plugins[0].status is PluginStatus.FAILED
        assert "acme.dummy.thing" not in app.state.registry

    assert host.shutdown_calls == []


@pytest.mark.asyncio
async def test_duplicate_node_type_marks_second_plugin_failed_and_stops_it() -> None:
    discovery = _FakeDiscovery(
        [
            # Distinct capabilities whose namespaces nest, so both manifests
            # validate yet both claim the same node type.
            _package(_manifest("acme", "acme.shared.a"), "acme-one"),
            _package(_manifest("acme.shared", "acme.shared.a"), "acme-two"),
        ]
    )
    host = _FakeHost()
    app = create_app(plugin_discovery=discovery, plugin_host=host)

    async with app.router.lifespan_context(app):
        statuses = {state.capability_id: state.status for state in app.state.plugins.plugins}
        assert statuses == {
            "acme": PluginStatus.READY,
            "acme.shared": PluginStatus.FAILED,
        }
        assert "acme.shared.a" in app.state.registry

    # The rejected plugin is shut down again rather than left running unbound.
    assert sorted(host.shutdown_calls) == ["acme", "acme.shared"]


@pytest.mark.asyncio
async def test_no_plugins_discovered_is_a_noop() -> None:
    app = create_app(plugin_discovery=_FakeDiscovery())

    async with app.router.lifespan_context(app):
        assert app.state.plugins.plugins == ()
        assert "acme.dummy.thing" not in app.state.registry
        assert "core.noop" in app.state.registry


@pytest.mark.asyncio
async def test_capability_registry_is_the_executor_authority() -> None:
    discovery = _FakeDiscovery([_package(_manifest("acme.dummy", "acme.dummy.thing"))])
    host = _FakeHost()
    app = create_app(plugin_discovery=discovery, plugin_host=host)

    async with app.router.lifespan_context(app):
        assert isinstance(app.state.registry, CapabilityRegistry)
        assert "acme.dummy.thing" in app.state.registry
        assert "core.noop" in app.state.registry

        workflow = _core_noop_workflow()
        await app.state.workflows.save(workflow)
        execution_id = ExecutionId(uuid4())
        await app.state.scheduler.submit(
            workflow_id=workflow.id,
            payload={},
            execution_id=execution_id,
        )
        assert await app.state.scheduler.run_one() is True
        state = await app.state.executions.get(execution_id)
        assert state.status is ExecutionStatus.SUCCEEDED
