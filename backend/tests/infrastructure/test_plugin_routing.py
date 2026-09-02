"""Tests for ``RuntimeRoutingPluginHost``, the runtime-kind dispatch host."""

from __future__ import annotations

from uuid import uuid4

import pytest

from flowforge.application.ports import PluginPackage
from flowforge.domain.ids import PluginId
from flowforge.infrastructure.plugins.routing import RuntimeRoutingPluginHost
from flowforge_contracts.capability import CapabilityManifest, RuntimeKind


class _RecordingHost:
    def __init__(self) -> None:
        self.started: list[PluginId] = []
        self.shutdown_calls: list[PluginId] = []
        self.cancel_calls: list[tuple[PluginId, str, str | None]] = []
        self.alive: dict[PluginId, bool] = {}
        self.fail_start = False

    async def start(self, plugin_id: PluginId, package: PluginPackage) -> None:
        if self.fail_start:
            raise OSError("boom")
        self.started.append(plugin_id)

    async def initialize(self, plugin_id: PluginId, package: PluginPackage) -> str:
        return "handshake-ok"

    async def execute(self, plugin_id: PluginId, request: object) -> str:
        return "executed"

    async def cancel(
        self, plugin_id: PluginId, execution_id: str, correlation_id: str | None = None
    ) -> None:
        self.cancel_calls.append((plugin_id, execution_id, correlation_id))

    async def shutdown(self, plugin_id: PluginId) -> None:
        self.shutdown_calls.append(plugin_id)

    async def is_alive(self, plugin_id: PluginId) -> bool:
        return self.alive.get(plugin_id, True)


def _package(runtime: RuntimeKind) -> PluginPackage:
    manifest = CapabilityManifest(
        id="acme.thing",
        namespace="acme",
        display_name="Thing",
        version="1.0.0",
        supported_runtime=runtime,
    )
    return PluginPackage(distribution="acme-thing", manifest=manifest)


def test_requires_at_least_one_host() -> None:
    with pytest.raises(ValueError, match="at least one runtime host"):
        RuntimeRoutingPluginHost({})


async def test_start_refuses_a_runtime_with_no_delegate() -> None:
    host = RuntimeRoutingPluginHost({RuntimeKind.IN_PROCESS: _RecordingHost()})
    plugin_id = PluginId(uuid4())

    with pytest.raises(OSError, match="does not provide"):
        await host.start(plugin_id, _package(RuntimeKind.PROCESS))


async def test_start_forgets_the_route_when_the_delegate_start_fails() -> None:
    process_host = _RecordingHost()
    process_host.fail_start = True
    host = RuntimeRoutingPluginHost({RuntimeKind.PROCESS: process_host})
    plugin_id = PluginId(uuid4())

    with pytest.raises(OSError, match="boom"):
        await host.start(plugin_id, _package(RuntimeKind.PROCESS))

    # The route was never committed, so a later call for this plugin fails
    # cleanly instead of silently reaching the failed delegate.
    with pytest.raises(KeyError):
        await host.execute(plugin_id, object())


async def test_cancel_dispatches_through_the_started_delegate() -> None:
    process_host = _RecordingHost()
    host = RuntimeRoutingPluginHost({RuntimeKind.PROCESS: process_host})
    plugin_id = PluginId(uuid4())
    await host.start(plugin_id, _package(RuntimeKind.PROCESS))

    await host.cancel(plugin_id, "exec-1", "corr-1")

    assert process_host.cancel_calls == [(plugin_id, "exec-1", "corr-1")]


async def test_shutdown_of_an_unstarted_plugin_is_a_noop() -> None:
    process_host = _RecordingHost()
    host = RuntimeRoutingPluginHost({RuntimeKind.PROCESS: process_host})

    await host.shutdown(PluginId(uuid4()))

    assert process_host.shutdown_calls == []


async def test_shutdown_forgets_the_route() -> None:
    process_host = _RecordingHost()
    host = RuntimeRoutingPluginHost({RuntimeKind.PROCESS: process_host})
    plugin_id = PluginId(uuid4())
    await host.start(plugin_id, _package(RuntimeKind.PROCESS))

    await host.shutdown(plugin_id)

    assert process_host.shutdown_calls == [plugin_id]
    with pytest.raises(KeyError):
        await host.execute(plugin_id, object())


async def test_execute_on_an_unstarted_plugin_raises_key_error() -> None:
    host = RuntimeRoutingPluginHost({RuntimeKind.PROCESS: _RecordingHost()})

    with pytest.raises(KeyError, match="has not been started"):
        await host.execute(PluginId(uuid4()), object())


async def test_is_alive_is_false_for_an_unstarted_plugin() -> None:
    host = RuntimeRoutingPluginHost({RuntimeKind.PROCESS: _RecordingHost()})

    assert await host.is_alive(PluginId(uuid4())) is False


async def test_is_alive_delegates_once_started() -> None:
    process_host = _RecordingHost()
    host = RuntimeRoutingPluginHost({RuntimeKind.PROCESS: process_host})
    plugin_id = PluginId(uuid4())
    await host.start(plugin_id, _package(RuntimeKind.PROCESS))
    process_host.alive[plugin_id] = False

    assert await host.is_alive(plugin_id) is False


def test_host_for_returns_none_for_unsupported_runtime() -> None:
    host = RuntimeRoutingPluginHost({RuntimeKind.PROCESS: _RecordingHost()})

    assert host.host_for(RuntimeKind.REMOTE) is None
