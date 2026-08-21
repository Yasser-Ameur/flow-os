"""Tests for the capability routing registry."""

from __future__ import annotations

import asyncio
from uuid import uuid4

import pytest

from flowforge.domain.ids import PluginId
from flowforge.infrastructure.plugins.registry import CapabilityRegistry
from flowforge_contracts.capability import CapabilityManifest, NodeContract
from flowforge_contracts.protocol import (
    ErrorCode,
    ExecuteRequest,
    ExecuteResult,
    ExecutionStatus,
)
from flowforge_sdk import NodeContext, NodeManifest, NodeResult


class _FakeHost:
    def __init__(self, name: str) -> None:
        self.name = name


class _EchoHost:
    def __init__(self, name: str) -> None:
        self.name = name
        self.calls: list[tuple[PluginId, ExecuteRequest]] = []
        self.result = ExecuteResult(
            execution_id="e1",
            status=ExecutionStatus.COMPLETED,
            sync=True,
            outputs={"out": 1},
        )

    async def execute(self, plugin_id: PluginId, request: ExecuteRequest) -> ExecuteResult:
        self.calls.append((plugin_id, request))
        return self.result


class _CancellableHost(_EchoHost):
    def __init__(self) -> None:
        super().__init__("cancellable")
        self.started = asyncio.Event()
        self.cancelled: list[tuple[PluginId, str, str | None]] = []

    async def execute(self, plugin_id: PluginId, request: ExecuteRequest) -> ExecuteResult:
        self.calls.append((plugin_id, request))
        self.started.set()
        await asyncio.Event().wait()
        return self.result

    async def cancel(
        self, plugin_id: PluginId, execution_id: str, correlation_id: str | None = None
    ) -> None:
        self.cancelled.append((plugin_id, execution_id, correlation_id))


class _Runner:
    def __init__(
        self,
        manifest: NodeManifest,
        *,
        outputs: dict[str, object] | None = None,
        error: str | None = None,
    ) -> None:
        self.manifest = manifest
        self.outputs = outputs or {}
        self.error = error
        self.contexts: list[NodeContext] = []

    async def run(self, context: NodeContext) -> NodeResult:
        self.contexts.append(context)
        if self.error is not None:
            return NodeResult.failure(self.error)
        return NodeResult.success(self.outputs)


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


def _runner(node_type: str) -> _Runner:
    return _Runner(NodeManifest(node_type=node_type, display_name=node_type))


def _plugin_id() -> PluginId:
    return PluginId(uuid4())


def _context() -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="n1",
        node_name="n1",
        attempt=1,
        config={"a": 1},
        inputs={"x": 2},
    )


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


def test_bind_runner_and_resolve_runner() -> None:
    registry = CapabilityRegistry()
    runner = _runner("acme.a")

    registry.bind(_plugin_id(), _manifest("acme", ("acme.a",)), runner=runner)

    assert registry.get("acme.a") is runner
    assert "acme.a" in registry
    assert registry.binding_for("acme.a").host is None


def test_get_unknown_node_type_raises() -> None:
    registry = CapabilityRegistry()
    with pytest.raises(KeyError, match="no plugin provides"):
        registry.get("missing.node")


def test_contains_reflects_bindings() -> None:
    registry = CapabilityRegistry()
    registry.bind(_plugin_id(), _manifest("acme", ("acme.a",)), runner=_runner("acme.a"))
    assert "acme.a" in registry
    assert "missing.node" not in registry
    assert "acme.a" not in CapabilityRegistry()


def test_bind_requires_exactly_one_of_host_or_runner() -> None:
    registry = CapabilityRegistry()
    with pytest.raises(ValueError, match="exactly one"):
        registry.bind(_plugin_id(), _manifest("acme", ("acme.a",)))
    with pytest.raises(ValueError, match="exactly one"):
        registry.bind(
            _plugin_id(), _manifest("acme", ("acme.a",)), _FakeHost("h1"), runner=_runner("acme.a")
        )


def test_bind_runner_rejects_multiple_nodes() -> None:
    registry = CapabilityRegistry()
    with pytest.raises(ValueError, match="exactly one node"):
        registry.bind(
            _plugin_id(), _manifest("acme", ("acme.a", "acme.b")), runner=_runner("acme.a")
        )


def test_bind_runner_rejects_node_type_mismatch() -> None:
    registry = CapabilityRegistry()
    with pytest.raises(ValueError, match="does not match"):
        registry.bind(_plugin_id(), _manifest("acme", ("acme.a",)), runner=_runner("acme.other"))


def test_list_returns_sorted_manifests() -> None:
    registry = CapabilityRegistry()
    registry.bind(_plugin_id(), _manifest("zulu", ("zulu.a",)), runner=_runner("zulu.a"))
    registry.bind(_plugin_id(), _manifest("alpha", ("alpha.a",)), runner=_runner("alpha.a"))

    assert [manifest.node_type for manifest in registry.list()] == ["alpha.a", "zulu.a"]


def test_list_converts_host_backed_contracts_to_manifests() -> None:
    registry = CapabilityRegistry()
    manifest = CapabilityManifest(
        id="acme",
        namespace="acme",
        display_name="acme",
        version="1.0.0",
        nodes=(
            NodeContract(
                node_type="acme.a",
                display_name="A",
                config_schema={"properties": {}},
                extra={"input_keys": ["q"], "output_keys": ["r"]},
            ),
        ),
    )
    registry.bind(_plugin_id(), manifest, _FakeHost("h1"))

    [resolved] = registry.list()
    assert resolved.node_type == "acme.a"
    assert resolved.input_keys == ("q",)
    assert resolved.output_keys == ("r",)
    assert resolved.config_schema == {"properties": {}}


async def test_host_backed_runner_dispatches_through_host() -> None:
    registry = CapabilityRegistry()
    plugin_id = _plugin_id()
    host = _EchoHost("h1")
    registry.bind(plugin_id, _manifest("acme", ("acme.a",)), host)
    runner = registry.get("acme.a")
    context = _context()

    result = await runner.run(context)

    assert result.succeeded
    assert result.outputs == {"out": 1}
    assert len(host.calls) == 1
    resolved_plugin_id, request = host.calls[0]
    assert resolved_plugin_id == plugin_id
    assert request.node_type == "acme.a"
    assert request.inputs == {"x": 2}
    assert request.config == {"a": 1}
    assert request.execution_id == str(context.execution_id)
    # A workflow id is not a trace id: they travel in their own fields.
    assert request.workflow_id == str(context.workflow_id)
    assert request.trace_id == context.trace_id
    assert request.node_id == context.node_id
    assert request.node_name == context.node_name
    assert request.attempt == context.attempt
    assert request.workflow_inputs == context.workflow_inputs
    assert request.correlation_id == f"{context.execution_id}:{context.node_id}"


async def test_host_backed_runner_maps_failure() -> None:
    registry = CapabilityRegistry()
    host = _EchoHost("h1")
    host.result = ExecuteResult(
        execution_id="e1",
        status=ExecutionStatus.FAILED,
        sync=True,
        error_code=ErrorCode.INTERNAL,
        error="boom",
    )
    registry.bind(_plugin_id(), _manifest("acme", ("acme.a",)), host)

    result = await registry.get("acme.a").run(_context())

    assert not result.succeeded
    assert result.error == "boom"


async def test_cancelling_host_backed_runner_forwards_remote_cancel() -> None:
    """A cancelled attempt cancels *that node operation* in the plugin.

    Dropping the local RPC waiter does not stop work already running there, so
    the cancellation has to be forwarded. What it names matters: an attempt is
    usually cancelled by its own timeout, and the siblings of a parallel batch
    are running in the same plugin under the same execution id. Naming the
    execution would take them down too.
    """
    registry = CapabilityRegistry()
    plugin_id = _plugin_id()
    host = _CancellableHost()
    registry.bind(plugin_id, _manifest("acme", ("acme.a",)), host)
    context = _context()
    task = asyncio.create_task(registry.get("acme.a").run(context))
    await asyncio.wait_for(host.started.wait(), timeout=1)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert host.cancelled == [(plugin_id, str(context.execution_id), context.correlation_id)]


async def test_execute_dispatches_request_to_host() -> None:
    registry = CapabilityRegistry()
    plugin_id = _plugin_id()
    host = _EchoHost("h1")
    registry.bind(plugin_id, _manifest("acme", ("acme.a",)), host)
    request = ExecuteRequest(node_type="acme.a", execution_id="run-1")

    result = await registry.execute("acme.a", request)

    assert result is host.result
    assert host.calls == [(plugin_id, request)]


async def test_execute_unknown_node_type_raises() -> None:
    registry = CapabilityRegistry()
    with pytest.raises(KeyError, match="no plugin provides"):
        await registry.execute("missing.node", ExecuteRequest(node_type="missing.node"))


async def test_execute_in_process_binding_raises() -> None:
    registry = CapabilityRegistry()
    registry.bind(_plugin_id(), _manifest("acme", ("acme.a",)), runner=_runner("acme.a"))

    with pytest.raises(ValueError, match="no plugin host"):
        await registry.execute("acme.a", ExecuteRequest(node_type="acme.a"))


def test_host_for_in_process_binding_raises() -> None:
    registry = CapabilityRegistry()
    registry.bind(_plugin_id(), _manifest("acme", ("acme.a",)), runner=_runner("acme.a"))

    with pytest.raises(KeyError, match="in-process"):
        registry.host_for("acme.a")


def test_unbind_clears_runners() -> None:
    registry = CapabilityRegistry()
    plugin_id = _plugin_id()
    registry.bind(plugin_id, _manifest("acme", ("acme.a",)), runner=_runner("acme.a"))

    registry.unbind(plugin_id)

    assert "acme.a" not in registry
    assert registry.node_types() == ()
    assert registry.list() == ()
