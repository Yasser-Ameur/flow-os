"""Tests for the in-process plugin host."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar
from uuid import uuid4

import pytest

from flowforge.domain.ids import PluginId
from flowforge.infrastructure.plugins.inprocess import InProcessPluginHost
from flowforge.infrastructure.protocol.client import RemoteError
from flowforge_contracts.capability import CapabilityManifest, NodeContract
from flowforge_contracts.protocol import (
    ErrorCode,
    ExecuteRequest,
    ExecutionStatus,
)
from flowforge_sdk import NodeManifest, NodeResult

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence


class _FakeRegistry:
    def __init__(self, runners: Mapping[str, Any] | None = None) -> None:
        self._runners = dict(runners or {})

    def get(self, node_type: str) -> Any:
        if node_type not in self._runners:
            raise KeyError(node_type)
        return self._runners[node_type]

    def __contains__(self, node_type: object) -> bool:
        return node_type in self._runners

    def list(self) -> Sequence[NodeManifest]:
        return tuple(runner.manifest for runner in self._runners.values())


class _EchoNode:
    manifest: ClassVar[NodeManifest] = NodeManifest(node_type="acme.echo", display_name="Echo")

    def __init__(self, seen: list[object]) -> None:
        self._seen = seen

    async def run(self, context) -> NodeResult:
        self._seen.append(context)
        return NodeResult.success(dict(context.inputs))


class _FailingNode:
    manifest: ClassVar[NodeManifest] = NodeManifest(node_type="acme.fail", display_name="Fail")

    async def run(self, context) -> NodeResult:
        return NodeResult.failure("boom")


def _manifest(node_type: str = "acme.echo") -> CapabilityManifest:
    return CapabilityManifest(
        id="acme",
        namespace="acme",
        display_name="Acme",
        version="1.0.0",
        nodes=(NodeContract(node_type=node_type, display_name="X"),),
    )


def _plugin_id() -> PluginId:
    return PluginId(uuid4())


async def test_start_then_is_alive() -> None:
    host = InProcessPluginHost(_FakeRegistry())
    plugin_id = _plugin_id()

    assert await host.is_alive(plugin_id) is False
    await host.start(plugin_id, _manifest())
    assert await host.is_alive(plugin_id) is True
    await host.shutdown(plugin_id)
    assert await host.is_alive(plugin_id) is False


async def test_initialize_returns_ok_handshake_with_manifest() -> None:
    host = InProcessPluginHost(_FakeRegistry())
    plugin_id = _plugin_id()
    manifest = _manifest()
    await host.start(plugin_id, manifest)

    handshake = await host.initialize(plugin_id, manifest)

    assert handshake.ok
    assert handshake.capabilities is not None
    assert handshake.manifest is manifest


async def test_initialize_before_start_raises_key_error() -> None:
    host = InProcessPluginHost(_FakeRegistry())
    with pytest.raises(KeyError):
        await host.initialize(_plugin_id(), _manifest())


async def test_execute_runs_node_and_returns_completed() -> None:
    seen: list[object] = []
    registry = _FakeRegistry({"acme.echo": _EchoNode(seen)})
    host = InProcessPluginHost(registry)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())

    result = await host.execute(plugin_id, ExecuteRequest(node_type="acme.echo", inputs={"v": 1}))

    assert result.status is ExecutionStatus.COMPLETED
    assert result.ok
    assert result.outputs == {"v": 1}
    assert result.sync
    context = seen[0]
    assert context.inputs == {"v": 1}


async def test_execute_forwards_config_and_parses_execution_id() -> None:
    seen: list[object] = []
    registry = _FakeRegistry({"acme.echo": _EchoNode(seen)})
    host = InProcessPluginHost(registry)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())
    execution_id = str(uuid4())

    result = await host.execute(
        plugin_id,
        ExecuteRequest(
            node_type="acme.echo",
            inputs={},
            execution_id=execution_id,
            config={"region": "us"},
        ),
    )

    assert result.execution_id == execution_id
    context = seen[0]
    assert context.config == {"region": "us"}


async def test_execute_generates_execution_id_when_missing() -> None:
    registry = _FakeRegistry({"acme.echo": _EchoNode([])})
    host = InProcessPluginHost(registry)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())

    result = await host.execute(plugin_id, ExecuteRequest(node_type="acme.echo"))

    assert result.execution_id
    assert result.status is ExecutionStatus.COMPLETED


async def test_execute_failed_node_returns_failed_result() -> None:
    registry = _FakeRegistry({"acme.fail": _FailingNode()})
    host = InProcessPluginHost(registry)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest(node_type="acme.fail"))

    result = await host.execute(plugin_id, ExecuteRequest(node_type="acme.fail"))

    assert result.status is ExecutionStatus.FAILED
    assert not result.ok
    assert result.error == "boom"
    assert result.error_code is ErrorCode.INTERNAL


async def test_execute_unknown_node_type_raises_remote_error() -> None:
    host = InProcessPluginHost(_FakeRegistry())
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())

    with pytest.raises(RemoteError) as exc_info:
        await host.execute(plugin_id, ExecuteRequest(node_type="missing.node"))

    assert exc_info.value.code == ErrorCode.CAPABILITY_NOT_FOUND.value


async def test_execute_before_start_raises_key_error() -> None:
    host = InProcessPluginHost(_FakeRegistry())
    with pytest.raises(KeyError):
        await host.execute(_plugin_id(), ExecuteRequest(node_type="acme.echo"))


async def test_cancel_is_noop() -> None:
    host = InProcessPluginHost(_FakeRegistry())
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())
    await host.cancel(plugin_id, "exec-1")
    assert await host.is_alive(plugin_id) is True
