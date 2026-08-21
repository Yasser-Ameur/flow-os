"""Tests for the plugin-side JSON-RPC server."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest
from protocol_helpers import connect_pair

from flowforge.infrastructure.protocol.server import RpcRequestError, RpcServer
from flowforge_contracts.protocol import ErrorCode

if TYPE_CHECKING:
    from collections.abc import Mapping

    from flowforge.infrastructure.protocol.transport import MessageTransport


class _Handler:
    """Configurable handler used to exercise server error mapping."""

    def __init__(
        self,
        results: Mapping[str, Mapping[str, object]] | None = None,
        *,
        raise_value_error: bool = False,
        raise_key_error: bool = False,
        raise_internal: bool = False,
    ) -> None:
        self.results = dict(results or {})
        self.raise_value_error = raise_value_error
        self.raise_key_error = raise_key_error
        self.raise_internal = raise_internal
        self.calls: list[tuple[str, Mapping[str, object]]] = []

    async def handle(self, method: str, params: Mapping[str, object]) -> Mapping[str, object]:
        self.calls.append((method, dict(params)))
        if self.raise_value_error:
            raise ValueError("bad input")
        if self.raise_key_error:
            raise KeyError(method)
        if self.raise_internal:
            raise RuntimeError("boom")
        if method == "initialize":
            raise RpcRequestError(
                ErrorCode.UNSUPPORTED_VERSION, "version not supported", {"got": "9.9"}
            )
        if method == "raise-custom":
            raise RpcRequestError(-32099, "contract violation", {"detail": "x"})
        if method not in self.results:
            raise KeyError(method)
        return self.results[method]


def connect_pair_with(handler: _Handler) -> tuple[RpcServer, MessageTransport, MessageTransport]:
    host, peer = connect_pair()
    server = RpcServer(peer, handler, name="test-plugin")
    return server, host, peer


async def test_serves_successful_request() -> None:
    handler = _Handler(results={"echo": {"value": 7}})
    server, host, peer = connect_pair_with(handler)
    task = asyncio.create_task(server.serve())

    await host.send({"method": "echo", "id": "r1", "params": {"x": 1}})
    response = await host.recv()

    assert response == {"id": "r1", "result": {"value": 7}}
    assert handler.calls == [("echo", {"x": 1})]
    await _shutdown(task, host, peer)


async def test_returns_error_code_for_value_error() -> None:
    handler = _Handler(raise_value_error=True)
    server, host, peer = connect_pair_with(handler)
    task = asyncio.create_task(server.serve())

    await host.send({"method": "execute", "id": "r1", "params": {}})
    response = await host.recv()

    assert response["id"] == "r1"
    assert response["error"]["code"] == ErrorCode.INVALID_PARAMS.value
    await _shutdown(task, host, peer)


async def test_returns_method_not_found_for_unknown_method() -> None:
    handler = _Handler(results={})
    server, host, peer = connect_pair_with(handler)
    task = asyncio.create_task(server.serve())

    await host.send({"method": "bogus", "id": "r1", "params": {}})
    response = await host.recv()

    assert response["error"]["code"] == ErrorCode.METHOD_NOT_FOUND.value
    await _shutdown(task, host, peer)


async def test_returns_custom_error_code() -> None:
    handler = _Handler()
    server, host, peer = connect_pair_with(handler)
    task = asyncio.create_task(server.serve())

    await host.send({"method": "raise-custom", "id": "r1", "params": {}})
    response = await host.recv()

    assert response["error"]["code"] == -32099
    assert response["error"]["data"] == {"detail": "x"}
    await _shutdown(task, host, peer)


async def test_returns_internal_error_for_unexpected_exception() -> None:
    handler = _Handler(raise_internal=True)
    server, host, peer = connect_pair_with(handler)
    task = asyncio.create_task(server.serve())

    await host.send({"method": "execute", "id": "r1", "params": {}})
    response = await host.recv()

    assert response["error"]["code"] == ErrorCode.INTERNAL.value
    assert "boom" in response["error"]["message"]
    await _shutdown(task, host, peer)


async def test_ignores_non_request_messages() -> None:
    handler = _Handler(results={"ping": {"ok": True}})
    server, host, peer = connect_pair_with(handler)
    task = asyncio.create_task(server.serve())

    await host.send({"type": "progress", "params": {"pct": 10}})
    await host.send({"method": "ping", "id": "r1", "params": {}})
    response = await host.recv()

    assert response == {"id": "r1", "result": {"ok": True}}
    assert handler.calls == [("ping", {})]
    await _shutdown(task, host, peer)


async def test_serve_returns_on_eof() -> None:
    handler = _Handler(results={})
    server, host, _peer = connect_pair_with(handler)
    task = asyncio.create_task(server.serve())

    await host.aclose()

    await asyncio.wait_for(task, timeout=1)
    assert task.done()


async def test_cancel_is_dispatched_while_execute_is_in_flight() -> None:
    class ControlHandler:
        def __init__(self) -> None:
            self.started = asyncio.Event()
            self.execute_task: asyncio.Task[object] | None = None

        async def handle(self, method: str, params: Mapping[str, object]) -> Mapping[str, object]:
            if method == "execute":
                self.execute_task = asyncio.current_task()
                self.started.set()
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    raise RpcRequestError(ErrorCode.CANCELLED, "cancelled") from None
            if method == "cancel":
                assert self.execute_task is not None
                self.execute_task.cancel()
                return {"status": "cancelled"}
            raise KeyError(method)

    handler = ControlHandler()
    host, peer = connect_pair()
    server = RpcServer(peer, handler, name="concurrent")
    task = asyncio.create_task(server.serve())

    await host.send({"method": "execute", "id": "execute-1", "params": {}})
    await asyncio.wait_for(handler.started.wait(), timeout=1)
    await host.send({"method": "cancel", "id": "cancel-1", "params": {}})
    responses = [await host.recv(), await host.recv()]

    by_id = {response["id"]: response for response in responses}
    assert by_id["cancel-1"]["result"] == {"status": "cancelled"}
    assert by_id["execute-1"]["error"]["code"] == ErrorCode.CANCELLED.value
    await _shutdown(task, host, peer)


async def test_eof_cancels_and_joins_in_flight_request_tasks() -> None:
    started = asyncio.Event()
    stopped = asyncio.Event()

    class BlockingHandler:
        async def handle(self, method: str, params: Mapping[str, object]) -> Mapping[str, object]:
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()
            return {}

    host, peer = connect_pair()
    server = RpcServer(peer, BlockingHandler(), name="leak-check")
    task = asyncio.create_task(server.serve())
    await host.send({"method": "execute", "id": "blocked", "params": {}})
    await asyncio.wait_for(started.wait(), timeout=1)

    await host.aclose()
    await asyncio.wait_for(task, timeout=1)

    assert stopped.is_set()
    assert not any(
        "leak-check-execute-blocked" in pending.get_name() for pending in asyncio.all_tasks()
    )
    await peer.aclose()


async def _shutdown(
    task: asyncio.Task[None],
    host: MessageTransport,
    peer: MessageTransport,
) -> None:
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await host.aclose()
    await peer.aclose()
