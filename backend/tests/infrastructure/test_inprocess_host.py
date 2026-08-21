"""Tests for the in-process plugin host.

The host loads one capability-scoped runtime per started plugin, so these
tests exercise both the request/result translation and the isolation rule that
a plugin can only ever run its own node types.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, ClassVar
from uuid import uuid4

import pytest

from flowforge.application.ports import PluginPackage
from flowforge.domain.ids import PluginId
from flowforge.infrastructure.plugins.inprocess import InProcessPluginHost
from flowforge.infrastructure.plugins.isolation import (
    CapabilityNodeRegistry,
    CapabilityRuntime,
    PluginIsolationError,
)
from flowforge.infrastructure.protocol.client import RemoteError
from flowforge_contracts.capability import CapabilityManifest, NodeContract
from flowforge_contracts.protocol import (
    PROTOCOL_VERSION,
    ErrorCode,
    ExecuteRequest,
    ExecutionStatus,
)
from flowforge_sdk import NodeContext, NodeManifest, NodeResult

if TYPE_CHECKING:
    from collections.abc import Mapping


class _EchoNode:
    manifest: ClassVar[NodeManifest] = NodeManifest(node_type="acme.echo", display_name="Echo")

    def __init__(self, seen: list[NodeContext] | None = None) -> None:
        self.seen = seen if seen is not None else []

    async def run(self, context: NodeContext) -> NodeResult:
        self.seen.append(context)
        return NodeResult.success(dict(context.inputs))


class _FailingNode:
    manifest: ClassVar[NodeManifest] = NodeManifest(node_type="acme.fail", display_name="Fail")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.failure("boom")


def _manifest(
    *,
    capability_id: str = "acme",
    node_types: tuple[str, ...] = ("acme.echo",),
    min_protocol_version: str = "1.0",
) -> CapabilityManifest:
    return CapabilityManifest(
        id=capability_id,
        namespace=capability_id,
        display_name="Acme",
        version="1.0.0",
        min_protocol_version=min_protocol_version,
        nodes=tuple(
            NodeContract(node_type=node_type, display_name="X") for node_type in node_types
        ),
    )


def _package(manifest: CapabilityManifest, distribution: str = "acme-dist") -> PluginPackage:
    return PluginPackage(distribution=distribution, manifest=manifest)


def _host(
    manifest: CapabilityManifest,
    runners: Mapping[str, object] | None = None,
) -> InProcessPluginHost:
    """Build a host whose loader returns a runtime scoped to *manifest*."""
    resolved = dict(runners or {"acme.echo": _EchoNode()})

    def _load(distribution: str, capability_id: str) -> CapabilityRuntime:
        if capability_id != manifest.id:
            raise PluginIsolationError(
                f"distribution {distribution!r} does not publish {capability_id!r}"
            )
        return CapabilityRuntime(
            manifest=manifest,
            registry=CapabilityNodeRegistry(manifest, resolved),  # type: ignore[arg-type]
        )

    return InProcessPluginHost(_load)


def _plugin_id() -> PluginId:
    return PluginId(uuid4())


async def test_start_then_is_alive() -> None:
    manifest = _manifest()
    host = _host(manifest)
    plugin_id = _plugin_id()

    assert await host.is_alive(plugin_id) is False
    await host.start(plugin_id, _package(manifest))
    assert await host.is_alive(plugin_id) is True
    await host.shutdown(plugin_id)
    assert await host.is_alive(plugin_id) is False


async def test_start_twice_raises_os_error() -> None:
    manifest = _manifest()
    host = _host(manifest)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _package(manifest))

    with pytest.raises(OSError, match="already started"):
        await host.start(plugin_id, _package(manifest))


async def test_start_reports_isolation_failure_as_os_error() -> None:
    host = _host(_manifest())

    with pytest.raises(OSError, match="failed to load"):
        await host.start(_plugin_id(), _package(_manifest(capability_id="other")))


async def test_initialize_returns_ok_handshake_with_loaded_manifest() -> None:
    manifest = _manifest()
    host = _host(manifest)
    plugin_id = _plugin_id()
    package = _package(manifest)
    await host.start(plugin_id, package)

    handshake = await host.initialize(plugin_id, package)

    assert handshake.ok
    assert handshake.capabilities is not None
    assert handshake.capabilities.protocol_version == PROTOCOL_VERSION
    assert handshake.manifest is manifest


async def test_initialize_rejects_capability_requiring_a_newer_protocol() -> None:
    manifest = _manifest(min_protocol_version="2.0")
    host = _host(manifest)
    plugin_id = _plugin_id()
    package = _package(manifest)
    await host.start(plugin_id, package)

    handshake = await host.initialize(plugin_id, package)

    assert not handshake.ok
    assert handshake.error is not None
    assert "requires plugin protocol >= 2.0" in handshake.error


async def test_initialize_before_start_raises_key_error() -> None:
    manifest = _manifest()
    host = _host(manifest)
    with pytest.raises(KeyError):
        await host.initialize(_plugin_id(), _package(manifest))


async def test_execute_runs_node_and_returns_completed() -> None:
    manifest = _manifest()
    node = _EchoNode()
    host = _host(manifest, {"acme.echo": node})
    plugin_id = _plugin_id()
    await host.start(plugin_id, _package(manifest))

    result = await host.execute(plugin_id, ExecuteRequest(node_type="acme.echo", inputs={"v": 1}))

    assert result.status is ExecutionStatus.COMPLETED
    assert result.ok
    assert result.outputs == {"v": 1}
    assert result.sync
    assert node.seen[0].inputs == {"v": 1}


async def test_execute_forwards_full_execution_context() -> None:
    manifest = _manifest()
    node = _EchoNode()
    host = _host(manifest, {"acme.echo": node})
    plugin_id = _plugin_id()
    await host.start(plugin_id, _package(manifest))
    execution_id = str(uuid4())
    workflow_id = str(uuid4())

    result = await host.execute(
        plugin_id,
        ExecuteRequest(
            node_type="acme.echo",
            execution_id=execution_id,
            workflow_id=workflow_id,
            node_id="n1",
            node_name="First",
            attempt=3,
            config={"region": "us"},
            workflow_inputs={"payload": 1},
            trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
        ),
    )

    assert result.execution_id == execution_id
    context = node.seen[0]
    assert str(context.execution_id) == execution_id
    assert str(context.workflow_id) == workflow_id
    assert context.node_id == "n1"
    assert context.node_name == "First"
    assert context.attempt == 3
    assert context.config == {"region": "us"}
    assert context.workflow_inputs == {"payload": 1}
    assert context.trace_id == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert context.correlation_id == f"{execution_id}:n1"


async def test_execute_generates_execution_id_when_missing() -> None:
    manifest = _manifest()
    host = _host(manifest)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _package(manifest))

    result = await host.execute(plugin_id, ExecuteRequest(node_type="acme.echo"))

    assert result.execution_id
    assert result.status is ExecutionStatus.COMPLETED


async def test_execute_failed_node_returns_failed_result() -> None:
    manifest = _manifest(node_types=("acme.fail",))
    host = _host(manifest, {"acme.fail": _FailingNode()})
    plugin_id = _plugin_id()
    await host.start(plugin_id, _package(manifest))

    result = await host.execute(plugin_id, ExecuteRequest(node_type="acme.fail"))

    assert result.status is ExecutionStatus.FAILED
    assert not result.ok
    assert result.error == "boom"
    assert result.error_code is ErrorCode.INTERNAL


async def test_execute_rejects_node_type_the_capability_does_not_declare() -> None:
    manifest = _manifest()
    host = _host(manifest)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _package(manifest))

    with pytest.raises(RemoteError) as exc_info:
        await host.execute(plugin_id, ExecuteRequest(node_type="other.node"))

    assert exc_info.value.code == ErrorCode.CAPABILITY_NOT_FOUND.value
    assert "acme" in str(exc_info.value)


async def test_execute_before_start_raises_key_error() -> None:
    host = _host(_manifest())
    with pytest.raises(KeyError):
        await host.execute(_plugin_id(), ExecuteRequest(node_type="acme.echo"))


async def test_two_plugins_cannot_reach_each_others_nodes() -> None:
    """Each started plugin resolves only through its own scoped registry."""
    acme = _manifest(capability_id="acme", node_types=("acme.echo",))
    other = CapabilityManifest(
        id="other",
        namespace="other",
        display_name="Other",
        version="1.0.0",
        nodes=(NodeContract(node_type="other.echo", display_name="X"),),
    )

    class _OtherNode:
        manifest: ClassVar[NodeManifest] = NodeManifest(
            node_type="other.echo", display_name="Other"
        )

        async def run(self, context: NodeContext) -> NodeResult:
            return NodeResult.success({"who": "other"})

    runtimes = {
        "acme": CapabilityRuntime(
            manifest=acme,
            registry=CapabilityNodeRegistry(acme, {"acme.echo": _EchoNode()}),  # type: ignore[dict-item]
        ),
        "other": CapabilityRuntime(
            manifest=other,
            registry=CapabilityNodeRegistry(other, {"other.echo": _OtherNode()}),  # type: ignore[dict-item]
        ),
    }
    host = InProcessPluginHost(lambda _dist, capability_id: runtimes[capability_id])
    acme_id, other_id = _plugin_id(), _plugin_id()
    await host.start(acme_id, _package(acme, "acme-dist"))
    await host.start(other_id, _package(other, "other-dist"))

    assert (await host.execute(other_id, ExecuteRequest(node_type="other.echo"))).ok

    with pytest.raises(RemoteError) as exc_info:
        await host.execute(acme_id, ExecuteRequest(node_type="other.echo"))
    assert exc_info.value.code == ErrorCode.CAPABILITY_NOT_FOUND.value


async def test_cancel_is_noop() -> None:
    manifest = _manifest()
    host = _host(manifest)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _package(manifest))
    await host.cancel(plugin_id, "exec-1")
    assert await host.is_alive(plugin_id) is True
