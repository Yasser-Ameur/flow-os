"""Tests for the out-of-process plugin host."""

from __future__ import annotations

import asyncio
import sys
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from protocol_helpers import connect_pair

from flowforge.domain.ids import PluginId
from flowforge.infrastructure.plugins.process_host import (
    PluginSession,
    ProcessPluginHost,
    SessionFactory,
)
from flowforge.infrastructure.protocol.client import RemoteError, RpcClient
from flowforge_contracts.capability import CapabilityManifest, NodeContract
from flowforge_contracts.protocol import (
    ErrorCode,
    ExecuteRequest,
    ExecuteResult,
    ProtocolCapabilities,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

    from flowforge.infrastructure.protocol.transport import MessageTransport


class _Responder:
    """A scripted in-memory plugin that answers the host's requests."""

    def __init__(self, transport: MessageTransport, manifest: CapabilityManifest) -> None:
        self._transport = transport
        self._manifest = manifest
        self.requests: list[Mapping[str, object]] = []
        self.fail_execute = False

    async def run(self) -> None:
        while True:
            request = await self._transport.recv()
            if request is None:
                break
            self.requests.append(request)
            if "id" not in request:
                continue
            result = self._handle(request)
            if isinstance(result, tuple):
                code, message = result
                response: Mapping[str, object] = {
                    "id": request["id"],
                    "error": {"code": code, "message": message},
                }
            else:
                response = {"id": request["id"], "result": result}
            await self._transport.send(response)

    def _handle(self, request: Mapping[str, object]) -> object:
        method = str(request["method"])
        if method == "initialize":
            return {
                "capabilities": ProtocolCapabilities().to_mapping(),
                "manifest": self._manifest.to_mapping(),
            }
        if method == "execute":
            if self.fail_execute:
                return (ErrorCode.INTERNAL.value, "boom")
            return ExecuteResult(
                execution_id="exec-1",
                outputs={"answer": 42},
                sync=True,
            ).to_mapping()
        if method == "cancel":
            return {}
        if method == "heartbeat":
            return {}
        if method == "shutdown":
            return {}
        raise KeyError(method)


class _FakePlugin:
    """A fake plugin factory producing in-memory plugin sessions."""

    def __init__(self) -> None:
        self.sessions: list[PluginSession] = []
        self.responders: list[_Responder] = []
        self._tasks: list[asyncio.Task[None]] = []

    def factory(self) -> SessionFactory:
        async def create(plugin_id: PluginId, manifest: CapabilityManifest) -> PluginSession:
            return await self._spawn(manifest)

        return create

    @property
    def requests(self) -> list[Mapping[str, object]]:
        return [request for responder in self.responders for request in responder.requests]

    async def _spawn(self, manifest: CapabilityManifest) -> PluginSession:
        host_transport, plugin_transport = connect_pair()
        client = RpcClient(host_transport, request_timeout=5.0)
        responder = _Responder(plugin_transport, manifest)
        task = asyncio.create_task(responder.run())
        await client.start()
        session = PluginSession(client)
        self.sessions.append(session)
        self.responders.append(responder)
        self._tasks.append(task)
        return session

    async def wait_closed(self) -> None:
        await asyncio.gather(*self._tasks)


def _manifest(node_type: str = "acme.echo") -> CapabilityManifest:
    return CapabilityManifest(
        id="acme",
        namespace="acme",
        display_name="Acme",
        version="1.0.0",
        nodes=(NodeContract(node_type=node_type, display_name="Echo"),),
    )


def _plugin_id() -> PluginId:
    return PluginId(uuid4())


def _make_host(fake: _FakePlugin) -> ProcessPluginHost:
    return ProcessPluginHost(session_factory=fake.factory())


async def test_default_command_runs_process_plugin_module() -> None:
    host = ProcessPluginHost()
    assert host._command == (
        sys.executable,
        "-m",
        "flowforge.infrastructure.plugins.process_plugin",
    )


async def test_start_and_initialize_return_ok_handshake() -> None:
    fake = _FakePlugin()
    host = _make_host(fake)
    plugin_id = _plugin_id()
    manifest = _manifest()

    await host.start(plugin_id, manifest)
    assert await host.is_alive(plugin_id) is True

    handshake = await host.initialize(plugin_id, manifest)

    assert handshake.ok
    assert handshake.manifest is not None
    assert handshake.manifest.id == "acme"


async def test_initialize_before_start_raises_key_error() -> None:
    host = _make_host(_FakePlugin())
    with pytest.raises(KeyError):
        await host.initialize(_plugin_id(), _manifest())


async def test_execute_returns_result_and_forwards_request() -> None:
    fake = _FakePlugin()
    host = _make_host(fake)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())

    result = await host.execute(plugin_id, ExecuteRequest(node_type="acme.echo", inputs={"v": 1}))

    assert result.execution_id == "exec-1"
    assert result.ok
    assert result.outputs == {"answer": 42}
    request = fake.requests[0]
    assert request["method"] == "execute"
    assert request["params"] == {
        "node_type": "acme.echo",
        "inputs": {"v": 1},
        "config": {},
        "credentials": {},
    }


async def test_execute_before_start_raises_key_error() -> None:
    host = _make_host(_FakePlugin())
    with pytest.raises(KeyError):
        await host.execute(_plugin_id(), ExecuteRequest(node_type="acme.echo"))


async def test_cancel_sends_cancel_request() -> None:
    fake = _FakePlugin()
    host = _make_host(fake)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())

    await host.cancel(plugin_id, "exec-9")

    request = fake.requests[0]
    assert request["method"] == "cancel"
    assert request["params"] == {"execution_id": "exec-9"}


async def test_execute_remote_error_propagates() -> None:
    fake = _FakePlugin()
    host = _make_host(fake)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())
    fake.responders[0].fail_execute = True

    with pytest.raises(RemoteError) as exc_info:
        await host.execute(plugin_id, ExecuteRequest(node_type="acme.echo"))

    assert exc_info.value.code == ErrorCode.INTERNAL.value


async def test_shutdown_stops_session_and_clears_plugin() -> None:
    fake = _FakePlugin()
    host = _make_host(fake)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())

    await host.shutdown(plugin_id)

    assert await host.is_alive(plugin_id) is False
    assert fake.sessions[0].client.is_closed
    await fake.wait_closed()


async def test_shutdown_ignores_unknown_plugin() -> None:
    host = _make_host(_FakePlugin())
    await host.shutdown(_plugin_id())


async def test_start_duplicate_raises_os_error() -> None:
    host = _make_host(_FakePlugin())
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())

    with pytest.raises(OSError, match="already started"):
        await host.start(plugin_id, _manifest())


async def test_restart_after_shutdown() -> None:
    fake = _FakePlugin()
    host = _make_host(fake)
    plugin_id = _plugin_id()

    await host.start(plugin_id, _manifest())
    await host.shutdown(plugin_id)
    await host.start(plugin_id, _manifest())

    assert await host.is_alive(plugin_id) is True
    assert len(fake.sessions) == 2
