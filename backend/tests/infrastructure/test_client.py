"""Tests for the host-side JSON-RPC client."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING

import pytest
from protocol_helpers import connect_pair

from flowforge.infrastructure.protocol.client import (
    RemoteError,
    ResponseTimeoutError,
    RpcClient,
    RpcError,
)
from flowforge_contracts.protocol import (
    ExecuteRequest,
    ExecuteResult,
    ExecutionStatus,
    ProtocolCapabilities,
    ValidateRequest,
    ValidateResult,
)

if TYPE_CHECKING:
    from flowforge.infrastructure.protocol.transport import MessageTransport


class _ScriptedResponder:
    """Reads requests and answers each with the next mapping from *script*."""

    def __init__(self, transport: MessageTransport, script: list[Mapping[str, object]]) -> None:
        self.transport = transport
        self.script = list(script)
        self.requests: list[dict[str, object]] = []
        self.task: asyncio.Task[None] | None = None

    async def run(self) -> None:
        while True:
            message = await self.transport.recv()
            if message is None:
                return
            assert isinstance(message, Mapping)
            request_id = str(message.get("id") or "")
            self.requests.append(dict(message))
            response = self.script.pop(0) if self.script else {}
            await self.transport.send({"id": request_id, **response})

    def start(self) -> None:
        self.task = asyncio.create_task(self.run())


def _ok_response(result: Mapping[str, object]) -> Mapping[str, object]:
    return {"result": dict(result)}


async def _until(predicate: Callable[[], bool], seconds: float = 1.0) -> None:
    """Poll *predicate* until it returns true or *seconds* elapse."""
    deadline = asyncio.get_running_loop().time() + seconds
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met within timeout")
        await asyncio.sleep(0)


async def test_request_returns_result() -> None:
    host, peer = connect_pair()
    responder = _ScriptedResponder(peer, [_ok_response({"value": 42})])
    responder.start()
    client = RpcClient(host)
    await client.start()

    result = await client.request("echo", {"x": 1})

    assert result == {"value": 42}
    sent = responder.requests[0]
    assert sent["method"] == "echo"
    assert sent["params"] == {"x": 1}
    assert isinstance(sent["id"], str)
    assert sent["id"]
    await client.close()


async def test_request_defaults_params_to_empty() -> None:
    host, peer = connect_pair()
    responder = _ScriptedResponder(peer, [_ok_response({})])
    responder.start()
    client = RpcClient(host)
    await client.start()

    await client.request("heartbeat")

    assert responder.requests[0]["params"] == {}
    await client.close()


async def test_request_raises_remote_error() -> None:
    host, peer = connect_pair()
    responder = _ScriptedResponder(
        peer, [{"error": {"code": -32601, "message": "unknown method", "data": {"m": "x"}}}]
    )
    responder.start()
    client = RpcClient(host)
    await client.start()

    with pytest.raises(RemoteError) as exc_info:
        await client.request("bogus")
    assert exc_info.value.code == -32601
    assert exc_info.value.data == {"m": "x"}
    await client.close()


async def test_request_times_out() -> None:
    host, peer = connect_pair()
    client = RpcClient(host, request_timeout=0.05)
    await client.start()

    with pytest.raises(ResponseTimeoutError):
        await client.request("slow", {})
    await peer.aclose()
    await client.close()


async def test_request_after_close_raises() -> None:
    host, _peer = connect_pair()
    client = RpcClient(host)
    await client.start()
    await client.close()

    with pytest.raises(RpcError):
        await client.request("echo", {})


async def test_initialize_success() -> None:
    host, peer = connect_pair()
    result = {
        "capabilities": {
            "protocol_version": "1.0",
            "features": ["logs"],
            "max_message_size_bytes": 1048576,
        },
        "manifest": {"id": "x", "namespace": "acme", "display_name": "X", "version": "1.0.0"},
    }
    responder = _ScriptedResponder(peer, [_ok_response(result)])
    responder.start()
    client = RpcClient(host)
    await client.start()

    handshake = await client.initialize(
        protocol_version="1.0",
        capabilities=ProtocolCapabilities(),
    )

    assert handshake.ok
    assert handshake.capabilities is not None
    assert handshake.capabilities.protocol_version == "1.0"
    assert handshake.manifest is not None
    assert responder.requests[0]["method"] == "initialize"
    await client.close()


async def test_initialize_rejected_version() -> None:
    host, peer = connect_pair()
    responder = _ScriptedResponder(
        peer, [{"error": {"code": -32094, "message": "unsupported version"}}]
    )
    responder.start()
    client = RpcClient(host)
    await client.start()

    handshake = await client.initialize(
        protocol_version="9.9",
        capabilities=ProtocolCapabilities(protocol_version="9.9"),
    )

    assert not handshake.ok
    assert handshake.error == "unsupported version"
    await client.close()


async def test_initialize_malformed_result() -> None:
    host, peer = connect_pair()
    responder = _ScriptedResponder(peer, [_ok_response({"capabilities": 7})])
    responder.start()
    client = RpcClient(host)
    await client.start()

    handshake = await client.initialize(
        protocol_version="1.0",
        capabilities=ProtocolCapabilities(),
    )

    assert not handshake.ok
    assert handshake.error is not None
    await client.close()


async def test_execute_parses_result() -> None:
    host, peer = connect_pair()
    response = {
        "execution_id": "e1",
        "status": "completed",
        "sync": True,
        "outputs": {"answer": 42},
    }
    responder = _ScriptedResponder(peer, [_ok_response(response)])
    responder.start()
    client = RpcClient(host)
    await client.start()

    request = ExecuteRequest(node_type="acme.magic", inputs={"n": 2})
    result = await client.execute(request)

    assert isinstance(result, ExecuteResult)
    assert result.execution_id == "e1"
    assert result.status is ExecutionStatus.COMPLETED
    assert result.outputs == {"answer": 42}
    sent = responder.requests[0]
    assert sent["method"] == "execute"
    assert sent["params"]["node_type"] == "acme.magic"
    await client.close()


async def test_execute_raises_remote_error() -> None:
    host, peer = connect_pair()
    responder = _ScriptedResponder(
        peer, [{"error": {"code": -32098, "message": "capability not found"}}]
    )
    responder.start()
    client = RpcClient(host)
    await client.start()

    with pytest.raises(RemoteError) as exc_info:
        await client.execute(ExecuteRequest(node_type="missing.cap"))

    assert exc_info.value.code == -32098
    await client.close()


async def test_execute_non_object_result_raises_remote_error() -> None:
    host, peer = connect_pair()
    responder = _ScriptedResponder(peer, [{"result": [1, 2, 3]}])
    responder.start()
    client = RpcClient(host)
    await client.start()

    with pytest.raises(RemoteError) as exc_info:
        await client.execute(ExecuteRequest(node_type="acme.magic"))

    assert exc_info.value.code == -1
    assert "non-object" in str(exc_info.value)
    await client.close()


async def test_validate_parses_result() -> None:
    host, peer = connect_pair()
    response = {"node_type": "acme.magic", "valid": False, "errors": [{"path": "n"}]}
    responder = _ScriptedResponder(peer, [_ok_response(response)])
    responder.start()
    client = RpcClient(host)
    await client.start()

    result = await client.validate(ValidateRequest(node_type="acme.magic"))

    assert isinstance(result, ValidateResult)
    assert result.valid is False
    assert result.errors == ({"path": "n"},)
    await client.close()


async def test_cancel_sends_execution_id() -> None:
    host, peer = connect_pair()
    responder = _ScriptedResponder(peer, [_ok_response({"execution_id": "e1"})])
    responder.start()
    client = RpcClient(host)
    await client.start()

    await client.cancel("e1")

    assert responder.requests[0]["params"] == {"execution_id": "e1"}
    await client.close()


async def test_heartbeat_sends_timestamp() -> None:
    host, peer = connect_pair()
    responder = _ScriptedResponder(peer, [_ok_response({})])
    responder.start()
    client = RpcClient(host)
    await client.start()

    await client.heartbeat()

    assert "timestamp" in responder.requests[0]["params"]
    await client.close()


async def test_shutdown_sends_request_and_ignores_errors() -> None:
    host, peer = connect_pair()
    responder = _ScriptedResponder(
        peer, [{"error": {"code": -32603, "message": "already shutting down"}}]
    )
    responder.start()
    client = RpcClient(host)
    await client.start()

    await client.shutdown()

    assert responder.requests[0]["method"] == "shutdown"
    await client.close()


async def test_notifications_dispatched_to_handler() -> None:
    received: list[tuple[str, Mapping[str, object]]] = []

    async def handler(type_: str, params: Mapping[str, object]) -> None:
        received.append((type_, params))

    host, peer = connect_pair()
    client = RpcClient(host, notification_handler=handler)
    await client.start()
    await peer.send({"type": "progress", "params": {"pct": 50}})

    await _until(lambda: bool(received))

    assert received == [("progress", {"pct": 50})]
    await client.close()


async def test_unknown_response_routed_as_notification() -> None:
    received: list[tuple[str, Mapping[str, object]]] = []

    async def handler(type_: str, params: Mapping[str, object]) -> None:
        received.append((type_, params))

    host, peer = connect_pair()
    client = RpcClient(host, notification_handler=handler)
    await client.start()
    await peer.send({"id": "never-requested", "result": {}})

    await _until(lambda: bool(received))

    assert received[0][0] == "unknown_message"
    await client.close()


async def test_reader_eof_fails_pending_request() -> None:
    host, peer = connect_pair()
    client = RpcClient(host, request_timeout=5)
    await client.start()

    await peer.aclose()
    with pytest.raises(RpcError):
        await client.request("echo", {})
    assert client.is_closed
    await client.close()


async def test_reader_cancelled_on_close() -> None:
    host, _peer = connect_pair()
    client = RpcClient(host)
    await client.start()
    reader = client._reader_task
    assert reader is not None

    await client.close()

    assert reader.done()
    assert client.is_closed


async def test_start_twice_raises() -> None:
    host, _peer = connect_pair()
    client = RpcClient(host)
    await client.start()
    with pytest.raises(RuntimeError):
        await client.start()
    await client.close()


async def test_close_is_idempotent() -> None:
    host, _peer = connect_pair()
    client = RpcClient(host)
    await client.start()
    await client.close()
    await client.close()
    assert client.is_closed


async def test_constructor_rejects_non_positive_timeout() -> None:
    host, _peer = connect_pair()
    with pytest.raises(ValueError, match="request_timeout"):
        RpcClient(host, request_timeout=0)


async def test_concurrent_requests_correlate_out_of_order_responses() -> None:
    host, peer = connect_pair()

    async def serve() -> None:
        first = await peer.recv()
        second = await peer.recv()
        assert first is not None
        assert second is not None
        first_id = str(first["id"])
        second_id = str(second["id"])
        await peer.send({"id": second_id, "result": {"which": "second"}})
        await peer.send({"id": first_id, "result": {"which": "first"}})

    server = asyncio.create_task(serve())
    client = RpcClient(host, request_timeout=5)
    await client.start()

    first = asyncio.create_task(client.request("alpha", {"n": 1}))
    await asyncio.sleep(0)
    second = asyncio.create_task(client.request("beta", {"n": 2}))

    assert await second == {"which": "second"}
    assert await first == {"which": "first"}
    await client.close()
    await server


async def test_response_to_unknown_id_does_not_crash_reader() -> None:
    host, peer = connect_pair()
    client = RpcClient(host, request_timeout=1)
    await client.start()

    request_task = asyncio.create_task(client.request("echo", {}))
    request = await peer.recv()
    assert isinstance(request, Mapping)
    request_id = str(request["id"])
    await peer.send({"id": "stale", "result": {}})
    await asyncio.sleep(0)
    await peer.send({"id": request_id, "result": {"ok": True}})

    assert await request_task == {"ok": True}
    await client.close()


async def test_close_fails_inflight_request() -> None:
    host, _peer = connect_pair()
    client = RpcClient(host, request_timeout=30)
    await client.start()

    task = asyncio.create_task(client.request("forever", {}))
    await asyncio.sleep(0)
    await client.close()

    with pytest.raises(RpcError):
        await task
