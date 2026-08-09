"""Tests for the out-of-process plugin runtime.

Covers the runtime in three ways:

* direct handler tests — request/result translation for every RPC method;
* an in-process ``serve()`` pipeline over real ``os.pipe()`` file descriptors,
  which exercises the stdio bridge, transport, and RPC server together;
* a real subprocess round trip through :class:`ProcessPluginHost` with a
  fabricated entry-point distribution, proving ``python -m
  flowforge.infrastructure.plugins.process_plugin`` actually works.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.domain.ids import PluginId
from flowforge.infrastructure.plugins.process_host import ProcessPluginHost
from flowforge.infrastructure.plugins.process_plugin import (
    PluginRuntimeHandler,
    _to_uuid,
    serve,
)
from flowforge.infrastructure.protocol.server import RpcRequestError
from flowforge_contracts.capability import CapabilityManifest, NodeContract
from flowforge_contracts.protocol import (
    ErrorCode,
    ExecuteRequest,
    ExecuteResult,
    HandshakeResult,
    ProtocolCapabilities,
    RpcMethod,
)
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path


class SumNode(BaseNode):
    manifest = NodeManifest(node_type="acme.sum", display_name="Sum")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"sum": sum(context.inputs.get("values", []))})


class FailNode(BaseNode):
    manifest = NodeManifest(node_type="acme.fail", display_name="Fail")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.failure("boom")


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


class _FakeRegistry:
    def __init__(self, *nodes: BaseNode) -> None:
        self._nodes = {node.manifest.node_type: node for node in nodes}

    def get(self, node_type: str) -> BaseNode:
        return self._nodes[node_type]

    def __contains__(self, node_type: object) -> bool:
        return node_type in self._nodes

    def list(self) -> list[NodeManifest]:
        return [node.manifest for node in self._nodes.values()]


def _handler(*nodes: BaseNode) -> PluginRuntimeHandler:
    return PluginRuntimeHandler(_FakeRegistry(*nodes))


def _initialize_params() -> dict[str, object]:
    return {
        "protocol_version": "1.0",
        "capabilities": ProtocolCapabilities().to_mapping(),
    }


def _execute_params(
    node_type: str, inputs: Mapping[str, object] | None = None
) -> dict[str, object]:
    return ExecuteRequest(node_type=node_type, inputs=inputs or {}).to_mapping()


async def test_initialize_returns_handshake_with_synthesized_manifest() -> None:
    result = await _handler(SumNode()).handle(RpcMethod.INITIALIZE.value, _initialize_params())
    handshake = HandshakeResult.from_mapping(result)

    assert handshake.ok
    assert handshake.capabilities is not None
    assert handshake.manifest is not None
    assert handshake.manifest.id == "flowforge.process"
    assert [node.node_type for node in handshake.manifest.nodes] == ["acme.sum"]


async def test_initialize_handshake_preserves_manifest_metadata() -> None:
    result = await _handler(KeyedNode()).handle(RpcMethod.INITIALIZE.value, _initialize_params())
    handshake = HandshakeResult.from_mapping(result)

    assert handshake.manifest is not None
    (node,) = handshake.manifest.nodes
    assert node.node_type == "acme.keyed"
    assert node.display_name == "Keyed"
    assert node.description == "Keyed node"
    assert node.category == "acme"
    assert node.icon == "keyed"
    assert node.version == "2.0.0"
    assert dict(node.config_schema or {}) == {"mode": {"type": "string"}}
    assert node.extra["input_keys"] == ["a", "b"]
    assert node.extra["output_keys"] == ["c"]


async def test_initialize_rejects_unsupported_protocol_version() -> None:
    params = {**_initialize_params(), "protocol_version": "0.9"}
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


async def test_execute_preserves_client_execution_id() -> None:
    execution_id = str(uuid4())
    params = {
        **ExecuteRequest(node_type="acme.sum", inputs={"values": [1]}).to_mapping(),
        "execution_id": execution_id,
    }
    result = await _handler(SumNode()).handle(RpcMethod.EXECUTE.value, params)
    assert ExecuteResult.from_mapping(result).execution_id == execution_id


async def test_execute_unknown_node_answers_capability_not_found() -> None:
    with pytest.raises(RpcRequestError) as exc_info:
        await _handler(SumNode()).handle(RpcMethod.EXECUTE.value, _execute_params("does.not.exist"))
    assert exc_info.value.code == ErrorCode.CAPABILITY_NOT_FOUND.value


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
    for method in (RpcMethod.CANCEL.value, RpcMethod.HEARTBEAT.value, RpcMethod.SHUTDOWN.value):
        assert await handler.handle(method, {}) == {}


async def test_unknown_method_raises_key_error() -> None:
    with pytest.raises(KeyError):
        await _handler(SumNode()).handle("frobnicate", {})


def test_to_uuid_handles_none_invalid_and_valid() -> None:
    assert _to_uuid(None) is None
    assert _to_uuid("not-a-uuid") is None
    value = str(uuid4())
    assert str(_to_uuid(value)) == value


def _read_frame(fd: int) -> bytes:
    buffer = b""
    while not buffer.endswith(b"\n"):
        chunk = os.read(fd, 4096)
        if not chunk:
            break
        buffer += chunk
    return buffer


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
    task = asyncio.create_task(
        serve(read_fd=child_in_r, write_fd=child_out_w, registry=_FakeRegistry(SumNode()))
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


_PLUGIN_NODE_MODULE = """
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult


class SumNode(BaseNode):
    manifest = NodeManifest(node_type="acme.sum", display_name="Sum")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"sum": sum(context.inputs.get("values", []))})
"""


def _manifest(node_type: str = "acme.sum") -> CapabilityManifest:
    return CapabilityManifest(
        id="acme",
        namespace="acme",
        display_name="Acme",
        version="1.0.0",
        nodes=(NodeContract(node_type=node_type, display_name="Sum"),),
    )


async def test_process_plugin_real_subprocess_roundtrip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dist = tmp_path / "flowforge_fake_plugin-1.0.0.dist-info"
    dist.mkdir()
    (dist / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: flowforge-fake-plugin\nVersion: 1.0.0\n",
        encoding="utf-8",
    )
    (dist / "entry_points.txt").write_text(
        "[flowforge.nodes]\nsum = pluginnodes:SumNode\n", encoding="utf-8"
    )
    (tmp_path / "pluginnodes.py").write_text(_PLUGIN_NODE_MODULE, encoding="utf-8")
    monkeypatch.setenv(
        "PYTHONPATH",
        os.pathsep.join([str(tmp_path), os.environ.get("PYTHONPATH", "")]),
    )

    host = ProcessPluginHost()
    plugin_id = PluginId(uuid4())
    manifest = _manifest()
    try:
        await host.start(plugin_id, manifest)
        assert await host.is_alive(plugin_id) is True

        handshake = await host.initialize(plugin_id, manifest)
        assert handshake.ok
        assert handshake.manifest is not None
        assert any(node.node_type == "acme.sum" for node in handshake.manifest.nodes)

        result = await host.execute(
            plugin_id,
            ExecuteRequest(node_type="acme.sum", inputs={"values": [1, 2, 3]}),
        )
        assert result.ok
        assert result.outputs == {"sum": 6}
    finally:
        await host.shutdown(plugin_id)

    assert await host.is_alive(plugin_id) is False
