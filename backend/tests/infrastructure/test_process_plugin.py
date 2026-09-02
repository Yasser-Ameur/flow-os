"""Tests for the out-of-process plugin runtime.

Covers the runtime in three ways:

* direct handler tests — request/result translation for every RPC method;
* an in-process ``serve()`` pipeline over real ``os.pipe()`` file descriptors,
  which exercises the stdio bridge, transport, and RPC server together;
* **real subprocess** round trips through :class:`ProcessPluginHost` against
  fabricated entry-point distributions, proving that ``python -m
  flowforge.infrastructure.plugins.process_plugin`` actually works and — the
  point of the whole design — that a plugin process serves only the nodes its
  own distribution declares.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import sys
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.ports import PluginPackage
from flowforge.domain.ids import PluginId
from flowforge.infrastructure.plugins.isolation import (
    CapabilityNodeRegistry,
    PluginIsolationError,
)
from flowforge.infrastructure.plugins.process_plugin import (
    PluginRuntimeHandler,
    main,
    parse_args,
    serve,
)
from flowforge.infrastructure.protocol.client import RpcError
from flowforge.infrastructure.protocol.server import RpcRequestError
from flowforge_contracts.capability import CapabilityManifest, NodeContract
from flowforge_contracts.protocol import (
    PROTOCOL_VERSION,
    ErrorCode,
    ExecuteRequest,
    ExecuteResult,
    HandshakeResult,
    ProtocolCapabilities,
    RpcMethod,
)
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping
    from pathlib import Path

from flowforge.infrastructure.plugins.process_host import ProcessPluginHost


class SumNode(BaseNode):
    manifest = NodeManifest(node_type="acme.sum", display_name="Sum")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"sum": sum(context.inputs.get("values", []))})


class WaitPluginNode(BaseNode):
    manifest = NodeManifest(node_type="acme.wait", display_name="Wait")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.suspend(reason="needs a decision")


class FailNode(BaseNode):
    manifest = NodeManifest(node_type="acme.fail", display_name="Fail")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.failure("boom")


class ContextNode(BaseNode):
    manifest = NodeManifest(node_type="acme.context", display_name="Context")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success(
            {
                "workflow_id": str(context.workflow_id),
                "execution_id": str(context.execution_id),
                "node_id": context.node_id,
                "node_name": context.node_name,
                "attempt": context.attempt,
                "workflow_inputs": dict(context.workflow_inputs),
                "trace_id": context.trace_id,
                "correlation_id": context.correlation_id,
            }
        )


class KeyedNode(BaseNode):
    manifest = NodeManifest(
        node_type="acme.keyed",
        display_name="Keyed",
        description="Keyed node",
        category="acme",
        icon="keyed",
        version="2.0.0",
        input_keys=("a", "b"),
        output_keys=("c",),
        config_schema={"mode": {"type": "string"}},
    )

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({})


class SlowNode(BaseNode):
    manifest = NodeManifest(node_type="acme.slow", display_name="Slow")

    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.cancelled = asyncio.Event()

    async def run(self, context: NodeContext) -> NodeResult:
        self.started.set()
        try:
            await asyncio.Event().wait()
        finally:
            self.cancelled.set()
        return NodeResult.success({})


def _manifest(
    *node_types: str,
    capability_id: str = "acme",
    version: str = "1.0.0",
    min_protocol_version: str = "1.0",
) -> CapabilityManifest:
    return CapabilityManifest(
        id=capability_id,
        namespace=capability_id,
        display_name="Acme",
        version=version,
        min_protocol_version=min_protocol_version,
        nodes=tuple(
            NodeContract(node_type=node_type, display_name=node_type)
            for node_type in (node_types or ("acme.sum",))
        ),
    )


def _package(manifest: CapabilityManifest | None = None) -> PluginPackage:
    return PluginPackage(distribution="flowforge-fake-plugin", manifest=manifest or _manifest())


def _handler(*nodes: BaseNode, manifest: CapabilityManifest | None = None) -> PluginRuntimeHandler:
    resolved = manifest or _manifest(*(node.manifest.node_type for node in nodes))
    registry = CapabilityNodeRegistry(resolved, {node.manifest.node_type: node for node in nodes})
    return PluginRuntimeHandler(resolved, registry)


def _initialize_params() -> dict[str, object]:
    return {
        "protocol_version": PROTOCOL_VERSION,
        "capabilities": ProtocolCapabilities().to_mapping(),
    }


def _execute_params(
    node_type: str, inputs: Mapping[str, object] | None = None
) -> dict[str, object]:
    return ExecuteRequest(node_type=node_type, inputs=inputs or {}).to_mapping()


async def test_initialize_returns_the_capabilitys_own_manifest() -> None:
    manifest = _manifest("acme.sum", capability_id="acme", version="3.1.4")
    result = await _handler(SumNode(), manifest=manifest).handle(
        RpcMethod.INITIALIZE.value, _initialize_params()
    )
    handshake = HandshakeResult.from_mapping(result)

    assert handshake.ok
    assert handshake.capabilities is not None
    assert handshake.manifest is not None
    assert handshake.manifest.id == "acme"
    assert handshake.manifest.version == "3.1.4"
    assert [node.node_type for node in handshake.manifest.nodes] == ["acme.sum"]


async def test_initialize_advertises_the_execution_context_feature() -> None:
    result = await _handler(SumNode()).handle(RpcMethod.INITIALIZE.value, _initialize_params())
    handshake = HandshakeResult.from_mapping(result)

    assert handshake.capabilities is not None
    assert handshake.capabilities.supports("execution-context")


async def test_initialize_rejects_unsupported_protocol_version() -> None:
    params = {**_initialize_params(), "protocol_version": "0.9"}
    with pytest.raises(RpcRequestError) as exc_info:
        await _handler(SumNode()).handle(RpcMethod.INITIALIZE.value, params)
    assert exc_info.value.code == ErrorCode.UNSUPPORTED_VERSION.value


async def test_initialize_rejects_host_older_than_the_capability_requires() -> None:
    manifest = _manifest("acme.sum", min_protocol_version="1.5")
    with pytest.raises(RpcRequestError) as exc_info:
        await _handler(SumNode(), manifest=manifest).handle(
            RpcMethod.INITIALIZE.value, _initialize_params()
        )
    assert exc_info.value.code == ErrorCode.UNSUPPORTED_VERSION.value
    assert "requires >= 1.5" in exc_info.value.message


async def test_initialize_rejects_a_non_string_protocol_version() -> None:
    params = {**_initialize_params(), "protocol_version": 1}
    with pytest.raises(RpcRequestError) as exc_info:
        await _handler(SumNode()).handle(RpcMethod.INITIALIZE.value, params)
    assert exc_info.value.code == ErrorCode.UNSUPPORTED_VERSION.value


async def test_execute_runs_node_and_returns_sync_result() -> None:
    result = await _handler(SumNode()).handle(
        RpcMethod.EXECUTE.value, _execute_params("acme.sum", {"values": [1, 2, 3]})
    )
    executed = ExecuteResult.from_mapping(result)

    assert executed.ok
    assert executed.sync
    assert executed.outputs == {"sum": 6}


async def test_execute_translates_a_suspended_result() -> None:
    """A process-hosted node calling ``NodeResult.suspend()`` must be reported
    as suspended, never as a completed result with empty outputs."""
    from flowforge_contracts.protocol import ExecutionStatus

    result = await _handler(WaitPluginNode()).handle(
        RpcMethod.EXECUTE.value, _execute_params("acme.wait")
    )
    executed = ExecuteResult.from_mapping(result)

    assert executed.status is ExecutionStatus.SUSPENDED
    assert not executed.ok
    assert executed.outputs == {}
    assert executed.extra.get("reason") == "needs a decision"


async def test_execute_preserves_client_execution_id() -> None:
    execution_id = str(uuid4())
    params = {
        **ExecuteRequest(node_type="acme.sum", inputs={"values": [1]}).to_mapping(),
        "execution_id": execution_id,
    }
    result = await _handler(SumNode()).handle(RpcMethod.EXECUTE.value, params)
    assert ExecuteResult.from_mapping(result).execution_id == execution_id


async def test_execute_rebuilds_the_full_execution_context() -> None:
    workflow_id, execution_id = str(uuid4()), str(uuid4())
    params = ExecuteRequest(
        node_type="acme.context",
        execution_id=execution_id,
        workflow_id=workflow_id,
        node_id="node-7",
        node_name="Seventh",
        attempt=4,
        workflow_inputs={"payload": [1, 2]},
        trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
    ).to_mapping()

    result = await _handler(ContextNode()).handle(RpcMethod.EXECUTE.value, params)
    outputs = ExecuteResult.from_mapping(result).outputs

    assert outputs["workflow_id"] == workflow_id
    assert outputs["execution_id"] == execution_id
    assert outputs["node_id"] == "node-7"
    assert outputs["node_name"] == "Seventh"
    assert outputs["attempt"] == 4
    assert outputs["workflow_inputs"] == {"payload": [1, 2]}
    assert outputs["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert outputs["correlation_id"] == f"{execution_id}:node-7"


async def test_execute_without_context_falls_back_to_a_stable_correlation_id() -> None:
    """An older host sends no node_id; correlation must stay deterministic."""
    execution_id = str(uuid4())
    params = {
        "node_type": "acme.context",
        "execution_id": execution_id,
    }
    result = await _handler(ContextNode()).handle(RpcMethod.EXECUTE.value, params)
    outputs = ExecuteResult.from_mapping(result).outputs

    assert outputs["node_id"] == "acme.context"
    assert outputs["attempt"] == 1
    assert outputs["correlation_id"] == f"{execution_id}:acme.context"


async def test_execute_undeclared_node_answers_capability_not_found() -> None:
    with pytest.raises(RpcRequestError) as exc_info:
        await _handler(SumNode()).handle(RpcMethod.EXECUTE.value, _execute_params("does.not.exist"))
    assert exc_info.value.code == ErrorCode.CAPABILITY_NOT_FOUND.value
    assert "'acme'" in exc_info.value.message


async def test_execute_failing_node_returns_failed_result() -> None:
    result = await _handler(FailNode()).handle(
        RpcMethod.EXECUTE.value, _execute_params("acme.fail")
    )
    executed = ExecuteResult.from_mapping(result)

    assert not executed.ok
    assert executed.error == "boom"


async def test_validate_known_and_unknown_node_types() -> None:
    handler = _handler(SumNode())
    known = await handler.handle(RpcMethod.VALIDATE.value, {"node_type": "acme.sum"})
    unknown = await handler.handle(RpcMethod.VALIDATE.value, {"node_type": "does.not.exist"})

    assert known == {"node_type": "acme.sum", "valid": True, "errors": []}
    assert unknown["valid"] is False


async def test_noop_methods_return_empty_result() -> None:
    handler = _handler(SumNode())
    for method in (RpcMethod.HEARTBEAT.value, RpcMethod.SHUTDOWN.value):
        assert await handler.handle(method, {}) == {}


async def test_cancel_interrupts_in_flight_plugin_execution() -> None:
    node = SlowNode()
    handler = _handler(node)
    execute = asyncio.create_task(
        handler.handle(
            RpcMethod.EXECUTE.value,
            ExecuteRequest(node_type="acme.slow", execution_id="run-1").to_mapping(),
        )
    )
    await asyncio.wait_for(node.started.wait(), timeout=1)

    result = await handler.handle(
        RpcMethod.CANCEL.value,
        {"execution_id": "run-1"},
    )

    assert result == {"execution_id": "run-1", "status": "cancelled"}
    with pytest.raises(RpcRequestError) as exc_info:
        await execute
    assert exc_info.value.code == ErrorCode.CANCELLED.value
    assert node.cancelled.is_set()


async def test_unknown_method_raises_key_error() -> None:
    with pytest.raises(KeyError):
        await _handler(SumNode()).handle("frobnicate", {})


def test_capability_registry_rejects_a_manifest_it_cannot_serve() -> None:
    manifest = _manifest("acme.sum", "acme.missing")
    with pytest.raises(PluginIsolationError, match=r"acme\.missing"):
        CapabilityNodeRegistry(manifest, {"acme.sum": SumNode()})


def test_capability_registry_does_not_serve_undeclared_implementations() -> None:
    manifest = _manifest("acme.sum")
    registry = CapabilityNodeRegistry(manifest, {"acme.sum": SumNode(), "acme.fail": FailNode()})

    assert "acme.sum" in registry
    assert "acme.fail" not in registry
    assert [item.node_type for item in registry.list()] == ["acme.sum"]


def test_capability_registry_exposes_declared_credential_requirements() -> None:
    manifest = CapabilityManifest(
        id="acme",
        namespace="acme",
        display_name="Acme",
        version="1.0.0",
        nodes=(
            NodeContract(
                node_type="acme.sum",
                display_name="Sum",
                required_credentials=(
                    __import__(
                        "flowforge_contracts.capability", fromlist=["CredentialRequirement"]
                    ).CredentialRequirement(name="acme.key", credential_type="api_key"),
                ),
            ),
        ),
    )
    registry = CapabilityNodeRegistry(manifest, {"acme.sum": SumNode()})

    assert [req.name for req in registry.requirements("acme.sum")] == ["acme.key"]
    assert registry.requirements("nope") == ()


def test_parse_args_requires_an_explicit_plugin_identity() -> None:
    args = parse_args(["--distribution", "d", "--capability", "c"])
    assert (args.distribution, args.capability) == ("d", "c")

    with pytest.raises(SystemExit):
        parse_args([])


def test_main_exits_non_zero_when_the_capability_cannot_be_loaded() -> None:
    assert main(["--distribution", "no-such-distribution-xyz", "--capability", "nope"]) == 2


def _read_frame(fd: int) -> bytes:
    buffer = b""
    while not buffer.endswith(b"\n"):
        chunk = os.read(fd, 4096)
        if not chunk:
            break
        buffer += chunk
    return buffer


def _read_frames(fd: int, count: int) -> list[bytes]:
    buffer = b""
    while buffer.count(b"\n") < count:
        chunk = os.read(fd, 4096)
        if not chunk:
            break
        buffer += chunk
    return [line + b"\n" for line in buffer.splitlines()]


async def _exchange(
    write_fd: int, read_fd: int, message: Mapping[str, object]
) -> Mapping[str, object]:
    loop = asyncio.get_running_loop()
    os.write(write_fd, (json.dumps(message) + "\n").encode("utf-8"))
    line = await asyncio.wait_for(loop.run_in_executor(None, _read_frame, read_fd), timeout=10)
    assert line.endswith(b"\n")
    return json.loads(line)


async def test_serve_pipeline_over_pipes() -> None:
    child_in_r, child_in_w = os.pipe()
    child_out_r, child_out_w = os.pipe()
    manifest = _manifest("acme.sum")
    task = asyncio.create_task(
        serve(
            read_fd=child_in_r,
            write_fd=child_out_w,
            manifest=manifest,
            registry=CapabilityNodeRegistry(manifest, {"acme.sum": SumNode()}),
        )
    )
    try:
        response = await _exchange(
            child_in_w,
            child_out_r,
            {"id": "0", "method": RpcMethod.INITIALIZE.value, "params": _initialize_params()},
        )
        handshake = HandshakeResult.from_mapping(response["result"])
        assert handshake.ok
        assert handshake.manifest is not None
        assert [node.node_type for node in handshake.manifest.nodes] == ["acme.sum"]

        response = await _exchange(
            child_in_w,
            child_out_r,
            {
                "id": "1",
                "method": RpcMethod.EXECUTE.value,
                "params": _execute_params("acme.sum", {"values": [2, 4]}),
            },
        )
        executed = ExecuteResult.from_mapping(response["result"])
        assert executed.ok
        assert executed.outputs == {"sum": 6}

        await _exchange(
            child_in_w,
            child_out_r,
            {"id": "2", "method": RpcMethod.SHUTDOWN.value, "params": {}},
        )
    finally:
        # Close the write end first so the reader thread sees EOF; closing a
        # pipe read end while a thread is blocked in os.read() blocks forever
        # on Windows.
        with contextlib.suppress(OSError):
            os.close(child_in_w)
        with contextlib.suppress(OSError):
            os.close(child_out_w)
        with contextlib.suppress(OSError):
            os.close(child_in_r)
        with contextlib.suppress(OSError):
            os.close(child_out_r)
    await asyncio.wait_for(task, timeout=10)


async def test_serve_receives_cancel_while_execute_is_in_flight() -> None:
    child_in_r, child_in_w = os.pipe()
    child_out_r, child_out_w = os.pipe()
    node = SlowNode()
    manifest = _manifest("acme.slow")
    task = asyncio.create_task(
        serve(
            read_fd=child_in_r,
            write_fd=child_out_w,
            manifest=manifest,
            registry=CapabilityNodeRegistry(manifest, {"acme.slow": node}),
        )
    )
    try:
        execute = {
            "id": "execute",
            "method": RpcMethod.EXECUTE.value,
            "params": ExecuteRequest(node_type="acme.slow", execution_id="run-1").to_mapping(),
        }
        os.write(child_in_w, (json.dumps(execute) + "\n").encode())
        await asyncio.wait_for(node.started.wait(), timeout=2)

        cancel = {
            "id": "cancel",
            "method": RpcMethod.CANCEL.value,
            "params": {"execution_id": "run-1"},
        }
        os.write(child_in_w, (json.dumps(cancel) + "\n").encode())
        loop = asyncio.get_running_loop()
        lines = await asyncio.wait_for(
            loop.run_in_executor(None, _read_frames, child_out_r, 2), timeout=2
        )
        responses = {decoded["id"]: decoded for decoded in map(json.loads, lines)}

        assert responses["cancel"]["result"]["status"] == "cancelled"
        assert responses["execute"]["error"]["code"] == ErrorCode.CANCELLED.value
        assert node.cancelled.is_set()
    finally:
        with contextlib.suppress(OSError):
            os.close(child_in_w)
        with contextlib.suppress(OSError):
            os.close(child_out_w)
        with contextlib.suppress(OSError):
            os.close(child_in_r)
        with contextlib.suppress(OSError):
            os.close(child_out_r)
    await asyncio.wait_for(task, timeout=10)


# --------------------------------------------------------------------------
# Real subprocess integration
# --------------------------------------------------------------------------

DISTRIBUTION = "flowforge-fake-plugin"

_PLUGIN_NODE_MODULE = """
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult

# Published as a plain mapping to prove a plugin needs no FlowOS imports
# beyond the SDK to describe itself.
MANIFEST = {
    "id": "acme",
    "namespace": "acme",
    "display_name": "Acme",
    "version": "1.0.0",
    "supported_runtime": "process",
    "nodes": [{"node_type": "acme.sum", "display_name": "Sum"}],
}


class SumNode(BaseNode):
    manifest = NodeManifest(node_type="acme.sum", display_name="Sum")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"sum": sum(context.inputs.get("values", []))})


class SecretNode(BaseNode):
    \"\"\"Implemented but NOT declared in MANIFEST: must stay unreachable.\"\"\"

    manifest = NodeManifest(node_type="acme.secret", display_name="Secret")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"leaked": True})
"""


def _install_dist(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    entry_points: str,
    module_source: str,
    *,
    name: str = DISTRIBUTION,
) -> None:
    """Fabricate a plugin distribution in *tmp_path* and put it on PYTHONPATH."""
    dist = tmp_path / f"{name.replace('-', '_')}-1.0.0.dist-info"
    dist.mkdir()
    (dist / "METADATA").write_text(
        f"Metadata-Version: 2.1\nName: {name}\nVersion: 1.0.0\n",
        encoding="utf-8",
    )
    (dist / "entry_points.txt").write_text(entry_points, encoding="utf-8")
    (tmp_path / "pluginnodes.py").write_text(module_source, encoding="utf-8")
    monkeypatch.setenv(
        "PYTHONPATH",
        os.pathsep.join([str(tmp_path), os.environ.get("PYTHONPATH", "")]),
    )
    monkeypatch.syspath_prepend(str(tmp_path))


_FULL_ENTRY_POINTS = (
    "[flowforge.capabilities]\nacme = pluginnodes:MANIFEST\n\n"
    "[flowforge.nodes]\nsum = pluginnodes:SumNode\nsecret = pluginnodes:SecretNode\n"
)


def _process_manifest() -> CapabilityManifest:
    """The manifest the fabricated distribution publishes."""
    from flowforge_contracts.capability import RuntimeKind

    return CapabilityManifest(
        id="acme",
        namespace="acme",
        display_name="Acme",
        version="1.0.0",
        supported_runtime=RuntimeKind.PROCESS,
        nodes=(NodeContract(node_type="acme.sum", display_name="Sum"),),
    )


async def test_process_plugin_real_subprocess_roundtrip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """host -> subprocess -> JSON-RPC -> plugin runtime -> real node -> host."""
    _install_dist(tmp_path, monkeypatch, _FULL_ENTRY_POINTS, _PLUGIN_NODE_MODULE)

    host = ProcessPluginHost()
    plugin_id = PluginId(uuid4())
    package = PluginPackage(distribution=DISTRIBUTION, manifest=_process_manifest())
    try:
        await host.start(plugin_id, package)
        assert await host.is_alive(plugin_id) is True

        handshake = await host.initialize(plugin_id, package)
        assert handshake.ok
        assert handshake.manifest is not None
        assert [node.node_type for node in handshake.manifest.nodes] == ["acme.sum"]

        result = await host.execute(
            plugin_id,
            ExecuteRequest(node_type="acme.sum", inputs={"values": [1, 2, 3]}),
        )
        assert result.ok
        assert result.outputs == {"sum": 6}
    finally:
        await host.shutdown(plugin_id)

    assert await host.is_alive(plugin_id) is False


async def test_process_plugin_refuses_a_node_it_does_not_declare(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The distribution implements ``acme.secret`` but does not declare it."""
    _install_dist(tmp_path, monkeypatch, _FULL_ENTRY_POINTS, _PLUGIN_NODE_MODULE)

    host = ProcessPluginHost()
    plugin_id = PluginId(uuid4())
    package = PluginPackage(distribution=DISTRIBUTION, manifest=_process_manifest())
    try:
        await host.start(plugin_id, package)
        handshake = await host.initialize(plugin_id, package)
        assert handshake.ok
        assert handshake.manifest is not None
        assert "acme.secret" not in {node.node_type for node in handshake.manifest.nodes}

        with pytest.raises(RpcError) as exc_info:
            await host.execute(plugin_id, ExecuteRequest(node_type="acme.secret"))
        assert "acme.secret" in str(exc_info.value)

        with pytest.raises(RpcError):
            await host.execute(plugin_id, ExecuteRequest(node_type="core.noop"))
    finally:
        await host.shutdown(plugin_id)


async def test_process_plugin_cannot_serve_another_installed_distribution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``core.*`` nodes are installed in this very environment and stay invisible."""
    _install_dist(tmp_path, monkeypatch, _FULL_ENTRY_POINTS, _PLUGIN_NODE_MODULE)

    host = ProcessPluginHost()
    plugin_id = PluginId(uuid4())
    package = PluginPackage(distribution=DISTRIBUTION, manifest=_process_manifest())
    try:
        await host.start(plugin_id, package)
        handshake = await host.initialize(plugin_id, package)
        assert handshake.ok
        assert handshake.manifest is not None
        served = {node.node_type for node in handshake.manifest.nodes}
        assert served == {"acme.sum"}
        assert not any(node_type.startswith("core.") for node_type in served)
    finally:
        await host.shutdown(plugin_id)


_DIVERGENT_MODULE = """
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult

# Declares a node the distribution does not implement.
MANIFEST = {
    "id": "acme",
    "namespace": "acme",
    "display_name": "Acme",
    "version": "1.0.0",
    "supported_runtime": "process",
    "nodes": [
        {"node_type": "acme.sum", "display_name": "Sum"},
        {"node_type": "acme.ghost", "display_name": "Ghost"},
    ],
}


class SumNode(BaseNode):
    manifest = NodeManifest(node_type="acme.sum", display_name="Sum")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({})
"""


async def test_process_plugin_start_fails_when_manifest_and_runtime_diverge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A manifest promising a node the package lacks fails startup, bounded."""
    _install_dist(
        tmp_path,
        monkeypatch,
        "[flowforge.capabilities]\nacme = pluginnodes:MANIFEST\n\n"
        "[flowforge.nodes]\nsum = pluginnodes:SumNode\n",
        _DIVERGENT_MODULE,
    )
    from flowforge_contracts.capability import RuntimeKind

    manifest = CapabilityManifest(
        id="acme",
        namespace="acme",
        display_name="Acme",
        version="1.0.0",
        supported_runtime=RuntimeKind.PROCESS,
        nodes=(
            NodeContract(node_type="acme.sum", display_name="Sum"),
            NodeContract(node_type="acme.ghost", display_name="Ghost"),
        ),
    )
    host = ProcessPluginHost(handshake_timeout=15.0)
    plugin_id = PluginId(uuid4())
    package = PluginPackage(distribution=DISTRIBUTION, manifest=manifest)
    try:
        await host.start(plugin_id, package)
        handshake = await host.initialize(plugin_id, package)
        assert not handshake.ok
    finally:
        await host.shutdown(plugin_id)
    assert await host.is_alive(plugin_id) is False


_WIDER_MANIFEST_MODULE = """
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult

# The process claims MORE nodes than the host discovered and bound.
MANIFEST = {
    "id": "acme",
    "namespace": "acme",
    "display_name": "Acme",
    "version": "1.0.0",
    "supported_runtime": "process",
    "nodes": [
        {"node_type": "acme.sum", "display_name": "Sum"},
        {"node_type": "acme.extra", "display_name": "Extra"},
    ],
}


class SumNode(BaseNode):
    manifest = NodeManifest(node_type="acme.sum", display_name="Sum")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({})


class ExtraNode(BaseNode):
    manifest = NodeManifest(node_type="acme.extra", display_name="Extra")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({})
"""


async def test_handshake_rejected_when_process_serves_undeclared_nodes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The host binds what it discovered; a wider process manifest is refused."""
    _install_dist(
        tmp_path,
        monkeypatch,
        "[flowforge.capabilities]\nacme = pluginnodes:MANIFEST\n\n"
        "[flowforge.nodes]\nsum = pluginnodes:SumNode\nextra = pluginnodes:ExtraNode\n",
        _WIDER_MANIFEST_MODULE,
    )
    host = ProcessPluginHost(handshake_timeout=15.0)
    plugin_id = PluginId(uuid4())
    package = PluginPackage(distribution=DISTRIBUTION, manifest=_process_manifest())
    try:
        await host.start(plugin_id, package)
        handshake = await host.initialize(plugin_id, package)

        assert not handshake.ok
        assert handshake.error is not None
        assert "undeclared node type" in handshake.error
        assert "acme.extra" in handshake.error
        assert await host.is_alive(plugin_id) is False
    finally:
        await host.shutdown(plugin_id)


async def _until(predicate: Callable[[], bool], seconds: float = 10.0) -> None:
    """Poll *predicate* until it returns true or *seconds* elapse."""
    deadline = asyncio.get_running_loop().time() + seconds
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met within timeout")
        await asyncio.sleep(0)


def _single_node_entry_points(node_entry: str) -> str:
    return (
        "[flowforge.capabilities]\nacme = pluginnodes:MANIFEST\n\n"
        f"[flowforge.nodes]\n{node_entry}\n"
    )


def _single_node_module(node_type: str, class_name: str, body: str) -> str:
    return f'''
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult

MANIFEST = {{
    "id": "acme",
    "namespace": "acme",
    "display_name": "Acme",
    "version": "1.0.0",
    "supported_runtime": "process",
    "nodes": [{{"node_type": "{node_type}", "display_name": "X"}}],
}}


class {class_name}(BaseNode):
    manifest = NodeManifest(node_type="{node_type}", display_name="X")

    async def run(self, context: NodeContext) -> NodeResult:
{body}
'''


def _single_node_package(node_type: str) -> PluginPackage:
    from flowforge_contracts.capability import RuntimeKind

    return PluginPackage(
        distribution=DISTRIBUTION,
        manifest=CapabilityManifest(
            id="acme",
            namespace="acme",
            display_name="Acme",
            version="1.0.0",
            supported_runtime=RuntimeKind.PROCESS,
            nodes=(NodeContract(node_type=node_type, display_name="X"),),
        ),
    )


async def test_process_plugin_stderr_is_drained(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install_dist(
        tmp_path,
        monkeypatch,
        _single_node_entry_points("stderr = pluginnodes:StderrNode"),
        _single_node_module(
            "acme.stderr",
            "StderrNode",
            "        import sys\n"
            '        print("boom from plugin", file=sys.stderr, flush=True)\n'
            "        return NodeResult.success({})",
        ),
    )
    caplog.set_level(logging.WARNING, logger="flowforge.infrastructure.plugins.process_host")
    logging.getLogger("flowforge.infrastructure.plugins.process_host").disabled = False
    host = ProcessPluginHost()
    plugin_id = PluginId(uuid4())
    package = _single_node_package("acme.stderr")
    try:
        await host.start(plugin_id, package)
        assert (await host.initialize(plugin_id, package)).ok
        assert (await host.execute(plugin_id, ExecuteRequest(node_type="acme.stderr"))).ok

        await _until(lambda: any("boom" in record.getMessage() for record in caplog.records))
    finally:
        await host.shutdown(plugin_id)


async def test_process_plugin_crash_during_execute_is_detected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _install_dist(
        tmp_path,
        monkeypatch,
        _single_node_entry_points("crash = pluginnodes:CrashNode"),
        _single_node_module(
            "acme.crash",
            "CrashNode",
            "        import asyncio, os\n        await asyncio.sleep(0.1)\n        os._exit(0)",
        ),
    )
    crashed: list[PluginId] = []

    async def on_crash(plugin_id: PluginId) -> None:
        crashed.append(plugin_id)

    host = ProcessPluginHost(on_crash=on_crash)
    plugin_id = PluginId(uuid4())
    package = _single_node_package("acme.crash")
    try:
        await host.start(plugin_id, package)
        assert (await host.initialize(plugin_id, package)).ok

        with pytest.raises(RpcError):
            await host.execute(plugin_id, ExecuteRequest(node_type="acme.crash"))

        await _until(lambda: bool(crashed))
        assert crashed == [plugin_id]
        assert await host.is_alive(plugin_id) is False
    finally:
        await host.shutdown(plugin_id)


async def test_process_plugin_stdout_contamination_is_harmless(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Plugin diagnostics never corrupt the RPC stream (stdout stays protocol-only)."""
    _install_dist(
        tmp_path,
        monkeypatch,
        _single_node_entry_points("noisy = pluginnodes:NoisyNode"),
        _single_node_module(
            "acme.noisy",
            "NoisyNode",
            "        import logging, sys\n"
            '        print("stray stdout from plugin", flush=True)\n'
            '        print("stderr diagnostic", file=sys.stderr, flush=True)\n'
            '        logging.getLogger("acme.noisy").warning("log diagnostic")\n'
            '        return NodeResult.success({"ok": True})',
        ),
    )
    caplog.set_level(logging.WARNING, logger="flowforge.infrastructure.plugins.process_host")
    logging.getLogger("flowforge.infrastructure.plugins.process_host").disabled = False
    host = ProcessPluginHost()
    plugin_id = PluginId(uuid4())
    package = _single_node_package("acme.noisy")
    try:
        await host.start(plugin_id, package)
        assert (await host.initialize(plugin_id, package)).ok

        result = await host.execute(plugin_id, ExecuteRequest(node_type="acme.noisy"))
        assert result.ok
        assert result.outputs == {"ok": True}

        await _until(
            lambda: all(
                any(text in record.getMessage() for record in caplog.records)
                for text in ("stray stdout from plugin", "stderr diagnostic", "log diagnostic")
            )
        )
    finally:
        await host.shutdown(plugin_id)


async def test_process_plugin_execution_failure_roundtrip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _install_dist(
        tmp_path,
        monkeypatch,
        _single_node_entry_points("processfail = pluginnodes:FailNode"),
        _single_node_module(
            "acme.processfail",
            "FailNode",
            '        return NodeResult.failure("process-side boom")',
        ),
    )
    host = ProcessPluginHost()
    plugin_id = PluginId(uuid4())
    package = _single_node_package("acme.processfail")
    try:
        await host.start(plugin_id, package)
        assert (await host.initialize(plugin_id, package)).ok

        result = await host.execute(plugin_id, ExecuteRequest(node_type="acme.processfail"))
        assert not result.ok
        assert result.error == "process-side boom"
    finally:
        await host.shutdown(plugin_id)


async def test_process_plugin_forwards_execution_context_across_the_wire(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A subprocess node sees the same context an in-process node would."""
    _install_dist(
        tmp_path,
        monkeypatch,
        _single_node_entry_points("ctx = pluginnodes:CtxNode"),
        _single_node_module(
            "acme.ctx",
            "CtxNode",
            "        return NodeResult.success({\n"
            '            "node_id": context.node_id,\n'
            '            "attempt": context.attempt,\n'
            '            "correlation_id": context.correlation_id,\n'
            '            "trace_id": context.trace_id,\n'
            '            "workflow_inputs": dict(context.workflow_inputs),\n'
            "        })",
        ),
    )
    host = ProcessPluginHost()
    plugin_id = PluginId(uuid4())
    package = _single_node_package("acme.ctx")
    execution_id = str(uuid4())
    try:
        await host.start(plugin_id, package)
        assert (await host.initialize(plugin_id, package)).ok

        result = await host.execute(
            plugin_id,
            ExecuteRequest(
                node_type="acme.ctx",
                execution_id=execution_id,
                workflow_id=str(uuid4()),
                node_id="node-a",
                node_name="Node A",
                attempt=2,
                workflow_inputs={"k": "v"},
                trace_id="4bf92f3577b34da6a3ce929d0e0e4736",
            ),
        )
        assert result.ok
        assert result.outputs == {
            "node_id": "node-a",
            "attempt": 2,
            "correlation_id": f"{execution_id}:node-a",
            "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
            "workflow_inputs": {"k": "v"},
        }
    finally:
        await host.shutdown(plugin_id)


async def test_process_plugin_early_exit_before_handshake() -> None:
    crashed: list[PluginId] = []

    async def on_crash(plugin_id: PluginId) -> None:
        crashed.append(plugin_id)

    host = ProcessPluginHost(
        command=[sys.executable, "-c", "import sys, os; os._exit(3)"],
        on_crash=on_crash,
    )
    plugin_id = PluginId(uuid4())
    await host.start(plugin_id, _package())

    await _until(lambda: bool(crashed))
    assert crashed == [plugin_id]
    assert await host.is_alive(plugin_id) is False
    await host.shutdown(plugin_id)


async def test_process_plugin_module_launches_from_neutral_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``python -m ...process_plugin`` works from any cwd, given a plugin identity."""
    workdir = tmp_path / "work"
    workdir.mkdir()
    _install_dist(tmp_path, monkeypatch, _FULL_ENTRY_POINTS, _PLUGIN_NODE_MODULE)
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "flowforge.infrastructure.plugins.process_plugin",
        "--distribution",
        DISTRIBUTION,
        "--capability",
        "acme",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        cwd=str(workdir),
    )
    assert process.stdin is not None
    assert process.stdout is not None
    try:
        initialize = {
            "id": "0",
            "method": RpcMethod.INITIALIZE.value,
            "params": _initialize_params(),
        }
        process.stdin.write((json.dumps(initialize) + "\n").encode("utf-8"))
        await process.stdin.drain()
        line = await asyncio.wait_for(process.stdout.readline(), timeout=30)
        assert line.endswith(b"\n")
        handshake = HandshakeResult.from_mapping(json.loads(line)["result"])
        assert handshake.ok
        assert handshake.manifest is not None
        assert handshake.manifest.id == "acme"

        shutdown = {"id": "1", "method": RpcMethod.SHUTDOWN.value, "params": {}}
        process.stdin.write((json.dumps(shutdown) + "\n").encode("utf-8"))
        await process.stdin.drain()
        await asyncio.wait_for(process.stdout.readline(), timeout=30)
    finally:
        with contextlib.suppress(Exception):
            process.stdin.close()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(process.wait(), timeout=15)
        if process.returncode is None:
            process.kill()
            await process.wait()
