"""Tests for the out-of-process plugin host."""

from __future__ import annotations

import asyncio
import logging
import sys
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from protocol_helpers import connect_pair

from flowforge.domain.ids import PluginId
from flowforge.domain.plugin import PluginStatus
from flowforge.infrastructure.plugins.process_host import (
    PluginSession,
    ProcessPluginHost,
    SessionFactory,
)
from flowforge.infrastructure.protocol.client import (
    RemoteError,
    ResponseTimeoutError,
    RpcClient,
)
from flowforge.presentation.main import create_app
from flowforge_contracts.capability import CapabilityManifest, NodeContract
from flowforge_contracts.protocol import (
    ErrorCode,
    ExecuteRequest,
    ExecuteResult,
    ProtocolCapabilities,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from flowforge.infrastructure.protocol.transport import MessageTransport


class _Responder:
    """A scripted in-memory plugin that answers the host's requests."""

    def __init__(self, transport: MessageTransport, manifest: CapabilityManifest) -> None:
        self._transport = transport
        self._manifest = manifest
        self.requests: list[Mapping[str, object]] = []
        self.fail_execute = False
        self.fail_handshake = False
        self.silent_methods: set[str] = set()
        self.close_methods: set[str] = set()
        self.delays: dict[str, float] = {}

    async def run(self) -> None:
        while True:
            request = await self._transport.recv()
            if request is None:
                break
            self.requests.append(request)
            if "id" not in request:
                continue
            method = str(request["method"])
            if method in self.silent_methods:
                continue
            if method in self.close_methods:
                break
            delay = self.delays.get(method)
            if delay:
                await asyncio.sleep(delay)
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
            if self.fail_handshake:
                return (ErrorCode.INTERNAL.value, "handshake refused")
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


async def _until(predicate: Callable[[], bool], seconds: float = 2.0) -> None:
    """Poll *predicate* until it returns true or *seconds* elapse."""
    deadline = asyncio.get_running_loop().time() + seconds
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError("condition not met within timeout")
        await asyncio.sleep(0)


class _FakeProcess:
    """Minimal stand-in for ``asyncio.subprocess.Process`` used by the watch task."""

    def __init__(self) -> None:
        self.returncode: int | None = None
        self._exited = asyncio.Event()

    async def wait(self) -> int:
        await self._exited.wait()
        return self.returncode

    def terminate(self) -> None:
        self.returncode = 0
        self._exited.set()

    def kill(self) -> None:
        self.returncode = -9
        self._exited.set()


async def test_response_timeout_does_not_leak_pending_requests() -> None:
    fake = _FakePlugin()
    host = ProcessPluginHost(session_factory=fake.factory(), request_timeout=0.1)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())
    fake.responders[0].silent_methods.add("execute")

    with pytest.raises(ResponseTimeoutError):
        await host.execute(plugin_id, ExecuteRequest(node_type="acme.echo"))

    assert fake.sessions[0].client._pending == {}
    await host.shutdown(plugin_id)
    await fake.wait_closed()


async def test_cancelled_request_does_not_leak_pending_requests() -> None:
    fake = _FakePlugin()
    host = ProcessPluginHost(session_factory=fake.factory(), request_timeout=5.0)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())
    fake.responders[0].silent_methods.add("execute")

    task = asyncio.create_task(host.execute(plugin_id, ExecuteRequest(node_type="acme.echo")))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert fake.sessions[0].client._pending == {}
    await host.shutdown(plugin_id)
    await fake.wait_closed()


async def test_failed_handshake_tears_down_session() -> None:
    fake = _FakePlugin()
    host = _make_host(fake)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())
    fake.responders[0].fail_handshake = True

    handshake = await host.initialize(plugin_id, _manifest())

    assert not handshake.ok
    assert handshake.error == "handshake refused"
    assert await host.is_alive(plugin_id) is False
    assert fake.sessions[0].client.is_closed
    await fake.wait_closed()


async def test_handshake_timeout_tears_down_session() -> None:
    fake = _FakePlugin()
    host = ProcessPluginHost(session_factory=fake.factory(), handshake_timeout=0.1)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())
    fake.responders[0].silent_methods.add("initialize")

    handshake = await host.initialize(plugin_id, _manifest())

    assert not handshake.ok
    assert handshake.error == "initialize timed out after 0.1s"
    assert await host.is_alive(plugin_id) is False
    assert fake.sessions[0].client._pending == {}
    await fake.wait_closed()


async def test_shutdown_is_bounded_when_plugin_hangs() -> None:
    host_transport, plugin_transport = connect_pair()
    client = RpcClient(host_transport, request_timeout=5.0)
    responder = _Responder(plugin_transport, _manifest())
    responder.silent_methods.add("shutdown")
    responder_task = asyncio.create_task(responder.run())
    await client.start()

    async def factory(plugin_id: PluginId, manifest: CapabilityManifest) -> PluginSession:
        return PluginSession(client, shutdown_timeout=0.1)

    host = ProcessPluginHost(session_factory=factory)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())

    start = asyncio.get_running_loop().time()
    await host.shutdown(plugin_id)
    elapsed = asyncio.get_running_loop().time() - start

    assert client.is_closed
    assert elapsed < 3.0
    await asyncio.wait_for(responder_task, timeout=5)


async def test_unexpected_process_death_invokes_crash_handler() -> None:
    crashed: list[PluginId] = []
    process = _FakeProcess()
    tasks: list[asyncio.Task[None]] = []

    async def factory(plugin_id: PluginId, manifest: CapabilityManifest) -> PluginSession:
        host_transport, plugin_transport = connect_pair()
        client = RpcClient(host_transport, request_timeout=5.0)
        responder = _Responder(plugin_transport, manifest)
        task = asyncio.create_task(responder.run())
        tasks.append(task)
        await client.start()
        return PluginSession(client, process=process)

    async def on_crash(plugin_id: PluginId) -> None:
        crashed.append(plugin_id)

    host = ProcessPluginHost(session_factory=factory, on_crash=on_crash)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())
    assert await host.is_alive(plugin_id) is True

    process.returncode = 1
    process._exited.set()

    await _until(lambda: bool(crashed))
    assert crashed == [plugin_id]
    assert await host.is_alive(plugin_id) is False
    await asyncio.gather(*tasks)


async def test_create_app_crash_handler_unbinds_and_marks_failed() -> None:
    process = _FakeProcess()
    tasks: list[asyncio.Task[None]] = []

    async def factory(plugin_id: PluginId, manifest: CapabilityManifest) -> PluginSession:
        host_transport, plugin_transport = connect_pair()
        client = RpcClient(host_transport, request_timeout=5.0)
        responder = _Responder(plugin_transport, manifest)
        task = asyncio.create_task(responder.run())
        tasks.append(task)
        await client.start()
        return PluginSession(client, process=process)

    class _WiringDiscovery:
        def __init__(self, manifest: CapabilityManifest) -> None:
            self._manifest = manifest

        async def discover(self, directories: Sequence[str]) -> Sequence[CapabilityManifest]:
            return [self._manifest]

    host = ProcessPluginHost(session_factory=factory)
    app = create_app(plugin_host=host, plugin_discovery=_WiringDiscovery(_manifest()))

    async with app.router.lifespan_context(app):
        states = app.state.plugins.plugins
        assert len(states) == 1
        assert states[0].status is PluginStatus.READY
        assert "acme.echo" in app.state.registry

        process.returncode = 1
        process._exited.set()

        await _until(
            lambda: (
                app.state.plugins.plugins
                and app.state.plugins.plugins[0].status is PluginStatus.FAILED
            )
        )
        assert "acme.echo" not in app.state.registry

    await asyncio.gather(*tasks)


async def test_start_spawn_failure_raises() -> None:
    host = ProcessPluginHost(command=["definitely-no-such-executable-flowforge-xyz"])
    with pytest.raises(OSError, match=r"WinError 2|cannot find|No such file|definitely"):
        await host.start(_plugin_id(), _manifest())


async def test_handshake_eof_returns_error_and_tears_down() -> None:
    fake = _FakePlugin()
    host = _make_host(fake)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())
    fake.responders[0].close_methods.add("initialize")

    handshake = await host.initialize(plugin_id, _manifest())

    assert not handshake.ok
    assert await host.is_alive(plugin_id) is False
    assert fake.sessions[0].client.is_closed
    await fake.wait_closed()


class _StubbornProcess(_FakeProcess):
    """A process that ignores ``terminate`` and only yields to ``kill``."""

    def terminate(self) -> None:
        return None


async def test_force_stop_kills_stubborn_process() -> None:
    host_transport, plugin_transport = connect_pair()
    client = RpcClient(host_transport, request_timeout=5.0)
    responder = _Responder(plugin_transport, _manifest())
    responder_task = asyncio.create_task(responder.run())
    await client.start()
    process = _StubbornProcess()
    session = PluginSession(client, process=process, shutdown_timeout=0.05)

    await session.force_stop()

    assert process.returncode == -9
    assert client.is_closed
    await asyncio.wait_for(responder_task, timeout=5)


async def test_shutdown_is_idempotent() -> None:
    fake = _FakePlugin()
    host = _make_host(fake)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())

    await host.shutdown(plugin_id)
    await host.shutdown(plugin_id)

    assert await host.is_alive(plugin_id) is False
    assert fake.sessions[0].client.is_closed
    await fake.wait_closed()


class _TaggedResponder:
    """Answers executes echoing the request's ``tag`` input, with a first-request delay."""

    def __init__(self, transport: MessageTransport, manifest: CapabilityManifest) -> None:
        self._transport = transport
        self._manifest = manifest
        self._count = 0

    async def run(self) -> None:
        while True:
            request = await self._transport.recv()
            if request is None:
                break
            method = str(request["method"])
            if method == "initialize":
                await self._transport.send(
                    {
                        "id": request["id"],
                        "result": {
                            "capabilities": ProtocolCapabilities().to_mapping(),
                            "manifest": self._manifest.to_mapping(),
                        },
                    }
                )
            elif method == "execute":
                self._count += 1
                tag = request["params"]["inputs"]["tag"]
                if self._count == 1:
                    await asyncio.sleep(0.05)
                await self._transport.send(
                    {
                        "id": request["id"],
                        "result": ExecuteResult(
                            execution_id=f"exec-{self._count}",
                            outputs={"got": tag},
                            sync=True,
                        ).to_mapping(),
                    }
                )
            else:
                await self._transport.send({"id": request["id"], "result": {}})


async def test_concurrent_executes_correlate_responses() -> None:
    host_transport, plugin_transport = connect_pair()
    responder = _TaggedResponder(plugin_transport, _manifest())
    responder_task = asyncio.create_task(responder.run())
    client = RpcClient(host_transport, request_timeout=5.0)
    await client.start()
    session = PluginSession(client)

    async def factory(plugin_id: PluginId, manifest: CapabilityManifest) -> PluginSession:
        return session

    host = ProcessPluginHost(session_factory=factory)
    plugin_id = _plugin_id()
    await host.start(plugin_id, _manifest())

    first = asyncio.create_task(
        host.execute(plugin_id, ExecuteRequest(node_type="acme.echo", inputs={"tag": "A"}))
    )
    await asyncio.sleep(0)
    second = asyncio.create_task(
        host.execute(plugin_id, ExecuteRequest(node_type="acme.echo", inputs={"tag": "B"}))
    )

    assert (await first).outputs == {"got": "A"}
    assert (await second).outputs == {"got": "B"}
    await host.shutdown(plugin_id)
    await asyncio.wait_for(responder_task, timeout=5)


async def test_lifecycle_logs_cover_startup_ready_and_shutdown(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="flowforge.infrastructure.plugins.process_host")
    logging.getLogger("flowforge.infrastructure.plugins.process_host").disabled = False
    fake = _FakePlugin()
    host = _make_host(fake)
    plugin_id = _plugin_id()

    await host.start(plugin_id, _manifest())
    await host.initialize(plugin_id, _manifest())
    fake.responders[0].fail_execute = True
    with pytest.raises(RemoteError):
        await host.execute(plugin_id, ExecuteRequest(node_type="acme.echo"))
    await host.shutdown(plugin_id)

    messages = [record.getMessage() for record in caplog.records]
    assert any("starting process" in message for message in messages)
    assert any(message.endswith(": ready") for message in messages)
    assert any("execution failed" in message for message in messages)
    assert any(message.endswith(": stopping") for message in messages)
    assert any(message.endswith(": stopped") for message in messages)
    await fake.wait_closed()
