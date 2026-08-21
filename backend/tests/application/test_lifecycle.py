"""Tests for the plugin lifecycle service."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.lifecycle import LifecycleError, PluginLifecycleService
from flowforge.application.ports import PluginPackage
from flowforge.domain.ids import PluginId
from flowforge.domain.plugin import PluginStatus

if TYPE_CHECKING:
    from collections.abc import Sequence
from flowforge_contracts.capability import CapabilityManifest, NodeContract
from flowforge_contracts.protocol import HandshakeResult, ProtocolCapabilities


def _manifest() -> CapabilityManifest:
    return CapabilityManifest(
        id="mini.google",
        namespace="mini.google",
        display_name="Google",
        version="1.2.0",
        nodes=(NodeContract(node_type="mini.google.search", display_name="Search"),),
    )


def _other_manifest() -> CapabilityManifest:
    return CapabilityManifest(
        id="mini.slack",
        namespace="mini.slack",
        display_name="Slack",
        version="1.0.0",
        nodes=(NodeContract(node_type="mini.slack.post", display_name="Post"),),
    )


def _invalid_manifest() -> CapabilityManifest:
    return CapabilityManifest(
        id="mini.broken",
        namespace="mini.broken",
        display_name="Broken",
        version="1.0.0",
        nodes=(NodeContract(node_type="other.prefix.search", display_name="Search"),),
    )


class _FakeBindings:
    def __init__(self, fail_for: str | None = None) -> None:
        self.fail_for = fail_for
        self.bound: list[CapabilityManifest] = []

    def bind(self, plugin_id: PluginId, manifest: CapabilityManifest, host: object) -> None:
        if manifest.id == self.fail_for:
            raise ValueError(f"capability {manifest.id!r} is already bound")
        self.bound.append(manifest)


def _package(manifest: CapabilityManifest) -> PluginPackage:
    """Wrap *manifest* as the package a distribution would publish it from."""
    return PluginPackage(distribution=manifest.id.replace(".", "-"), manifest=manifest)


class _FakeDiscovery:
    def __init__(self, manifests: Sequence[CapabilityManifest] = ()) -> None:
        self._packages = [_package(manifest) for manifest in manifests]
        self.directories: list[Sequence[str]] = []

    async def discover(self, directories: Sequence[str]) -> Sequence[PluginPackage]:
        self.directories.append(list(directories))
        return self._packages


class _FakeHost:
    def __init__(
        self,
        *,
        initialize_result: HandshakeResult | None = None,
        start_error: Exception | None = None,
        shutdown_error: Exception | None = None,
    ) -> None:
        self.initialize_result = initialize_result or HandshakeResult(
            capabilities=ProtocolCapabilities(), manifest=_manifest()
        )
        self.start_error = start_error
        self.shutdown_error = shutdown_error
        self.started: list[PluginId] = []
        self.initialized: list[PluginId] = []
        self.shutdown_calls: list[PluginId] = []

    async def start(self, plugin_id: PluginId, package: PluginPackage) -> None:
        if self.start_error is not None:
            raise self.start_error
        self.started.append(plugin_id)

    async def initialize(self, plugin_id: PluginId, package: PluginPackage) -> HandshakeResult:
        self.initialized.append(plugin_id)
        return self.initialize_result

    async def shutdown(self, plugin_id: PluginId) -> None:
        self.shutdown_calls.append(plugin_id)
        if self.shutdown_error is not None:
            raise self.shutdown_error


async def _service(
    *, manifests: Sequence[CapabilityManifest] = (), host: _FakeHost | None = None
) -> tuple[PluginLifecycleService, _FakeHost]:
    discovery = _FakeDiscovery(manifests)
    fake_host = host or _FakeHost()
    return PluginLifecycleService(discovery=discovery, host=fake_host), fake_host


def _plugin_id(service: PluginLifecycleService) -> PluginId:
    return service.plugins[0].plugin_id


class TestDiscover:
    async def test_registers_plugins_in_discovered_status(self) -> None:
        service, _ = await _service(manifests=[_manifest()])
        identities = await service.discover([])
        assert len(identities) == 1
        assert identities[0].node_types == frozenset({"mini.google.search"})
        plugin = service.plugins[0]
        assert plugin.status is PluginStatus.DISCOVERED
        assert plugin.capability_id == "mini.google"

    async def test_passes_directories_to_discovery(self) -> None:
        discovery = _FakeDiscovery([_manifest()])
        service = PluginLifecycleService(discovery=discovery, host=_FakeHost())
        await service.discover(["a", "b"])
        assert discovery.directories == [["a", "b"]]

    async def test_empty_discovery_registers_nothing(self) -> None:
        service, _ = await _service()
        identities = await service.discover([])
        assert identities == []
        assert service.plugins == ()

    async def test_invalid_manifest_is_skipped(self, caplog: pytest.LogCaptureFixture) -> None:
        service, _ = await _service(manifests=[_manifest(), _invalid_manifest()])
        with caplog.at_level("WARNING", logger="flowforge.application.lifecycle"):
            identities = await service.discover([])
        assert [identity.id for identity in identities] == ["mini.google"]
        assert len(service.plugins) == 1
        assert "Skipping plugin" in caplog.text


class TestInitialize:
    async def test_initializes_to_ready(self) -> None:
        service, host = await _service(manifests=[_manifest()])
        await service.discover([])
        plugin_id = _plugin_id(service)
        await service.initialize(plugin_id)
        assert service.get(plugin_id).status is PluginStatus.READY
        assert service.get(plugin_id).ready_at is not None
        assert host.initialized == [plugin_id]

    async def test_unknown_plugin_raises_key_error(self) -> None:
        service, _ = await _service()
        with pytest.raises(KeyError, match="unknown plugin"):
            await service.initialize(PluginId(uuid4()))

    async def test_not_discovered_status_raises_lifecycle_error(self) -> None:
        service, _ = await _service(manifests=[_manifest()])
        await service.discover([])
        plugin_id = _plugin_id(service)
        await service.initialize(plugin_id)
        with pytest.raises(LifecycleError, match="cannot initialize"):
            await service.initialize(plugin_id)

    async def test_host_exception_marks_failed(self) -> None:
        host = _FakeHost()
        host.initialize_result = None

        async def boom(*args: object, **kwargs: object) -> HandshakeResult:
            raise RuntimeError("transport died")

        host.initialize = boom  # type: ignore[method-assign]
        service, _ = await _service(manifests=[_manifest()], host=host)
        await service.discover([])
        plugin_id = _plugin_id(service)
        await service.initialize(plugin_id)
        state = service.get(plugin_id)
        assert state.status is PluginStatus.FAILED
        assert "transport died" in (state.error or "")

    async def test_host_error_result_marks_failed(self) -> None:
        host = _FakeHost(initialize_result=HandshakeResult(error="unsupported version"))
        service, _ = await _service(manifests=[_manifest()], host=host)
        await service.discover([])
        plugin_id = _plugin_id(service)
        await service.initialize(plugin_id)
        state = service.get(plugin_id)
        assert state.status is PluginStatus.FAILED
        assert state.error == "unsupported version"


class TestStartPlugin:
    async def test_start_then_initialize(self) -> None:
        service, host = await _service(manifests=[_manifest()])
        await service.discover([])
        plugin_id = _plugin_id(service)
        await service.start_plugin(plugin_id)
        assert host.started == [plugin_id]
        assert service.get(plugin_id).status is PluginStatus.READY

    async def test_unknown_plugin_raises_key_error(self) -> None:
        service, _ = await _service()
        with pytest.raises(KeyError, match="unknown plugin"):
            await service.start_plugin(PluginId(uuid4()))

    async def test_start_error_marks_failed(self) -> None:
        host = _FakeHost(start_error=OSError("no such transport"))
        service, _ = await _service(manifests=[_manifest()], host=host)
        await service.discover([])
        plugin_id = _plugin_id(service)
        await service.start_plugin(plugin_id)
        state = service.get(plugin_id)
        assert state.status is PluginStatus.FAILED
        assert "no such transport" in (state.error or "")

    async def test_empty_start_error_marks_failed_without_crashing(self) -> None:
        host = _FakeHost(start_error=NotImplementedError())
        service, _ = await _service(manifests=[_manifest()], host=host)
        await service.discover([])
        plugin_id = _plugin_id(service)

        await service.start_plugin(plugin_id)

        state = service.get(plugin_id)
        assert state.status is PluginStatus.FAILED
        assert state.error == "NotImplementedError"


class TestStartAll:
    async def test_starts_and_binds_every_ready_plugin(self) -> None:
        service, host = await _service(manifests=[_manifest(), _other_manifest()])
        bindings = _FakeBindings()
        await service.discover([])
        await service.start_all(bindings)
        assert host.started == [plugin.plugin_id for plugin in service.plugins]
        assert all(state.status is PluginStatus.READY for state in service.plugins)
        assert [binding.id for binding in bindings.bound] == ["mini.google", "mini.slack"]

    async def test_start_failure_is_isolated(self) -> None:
        host = _FakeHost(start_error=OSError("boom"))
        service, _ = await _service(manifests=[_manifest(), _other_manifest()], host=host)
        bindings = _FakeBindings()
        await service.discover([])
        await service.start_all(bindings)
        assert all(state.status is PluginStatus.FAILED for state in service.plugins)
        assert bindings.bound == []

    async def test_bind_failure_marks_failed_but_keeps_others_ready(self) -> None:
        service, _ = await _service(manifests=[_manifest(), _other_manifest()])
        bindings = _FakeBindings(fail_for="mini.slack")
        await service.discover([])
        await service.start_all(bindings)
        states = {state.capability_id: state.status for state in service.plugins}
        assert states["mini.google"] is PluginStatus.READY
        assert states["mini.slack"] is PluginStatus.FAILED
        assert [binding.id for binding in bindings.bound] == ["mini.google"]

    async def test_nothing_loaded_is_idle(self) -> None:
        service, host = await _service()
        await service.discover([])
        await service.start_all(_FakeBindings())
        assert host.started == []
        assert host.initialized == []

    async def test_second_start_all_raises_lifecycle_error(self) -> None:
        service, _ = await _service(manifests=[_manifest()])
        await service.discover([])
        await service.start_all(_FakeBindings())
        with pytest.raises(LifecycleError, match="cannot start"):
            await service.start_all(_FakeBindings())


class TestShutdown:
    async def test_graceful_shutdown(self) -> None:
        service, host = await _service(manifests=[_manifest()])
        await service.discover([])
        plugin_id = _plugin_id(service)
        await service.initialize(plugin_id)
        await service.shutdown(plugin_id)
        assert host.shutdown_calls == [plugin_id]
        state = service.get(plugin_id)
        assert state.status is PluginStatus.STOPPED
        assert state.is_terminal

    async def test_unknown_plugin_raises_key_error(self) -> None:
        service, _ = await _service()
        with pytest.raises(KeyError, match="unknown plugin"):
            await service.shutdown(PluginId(uuid4()))

    async def test_terminal_plugin_is_noop(self) -> None:
        service, host = await _service(manifests=[_manifest()])
        await service.discover([])
        plugin_id = _plugin_id(service)
        await service.initialize(plugin_id)
        await service.shutdown(plugin_id)
        assert service.get(plugin_id).status is PluginStatus.STOPPED
        assert host.shutdown_calls == [plugin_id]
        await service.shutdown(plugin_id)
        assert host.shutdown_calls == [plugin_id]

    async def test_discovered_plugin_stops_without_host_call(self) -> None:
        service, host = await _service(manifests=[_manifest()])
        await service.discover([])
        plugin_id = _plugin_id(service)
        await service.shutdown(plugin_id)
        assert service.get(plugin_id).status is PluginStatus.STOPPED
        assert host.shutdown_calls == []

    async def test_shutdown_error_marks_failed(self) -> None:
        host = _FakeHost(shutdown_error=RuntimeError("kill failed"))
        service, _ = await _service(manifests=[_manifest()], host=host)
        await service.discover([])
        plugin_id = _plugin_id(service)
        await service.initialize(plugin_id)
        await service.shutdown(plugin_id)
        state = service.get(plugin_id)
        assert state.status is PluginStatus.FAILED
        assert "kill failed" in (state.error or "")


class TestShutdownAll:
    async def test_shuts_down_initialized_plugins(self) -> None:
        service, host = await _service(manifests=[_manifest(), _other_manifest()])
        await service.discover([])
        for plugin in service.plugins:
            await service.initialize(plugin.plugin_id)
        await service.shutdown_all()
        assert len(host.shutdown_calls) == 2
        assert all(state.is_terminal for state in service.plugins)

    async def test_discovered_plugins_are_stopped_directly(self) -> None:
        service, host = await _service(manifests=[_manifest()])
        await service.discover([])
        await service.shutdown_all()
        assert host.shutdown_calls == []
        assert service.plugins[0].status is PluginStatus.STOPPED

    async def test_idle_when_nothing_loaded(self) -> None:
        service, host = await _service()
        await service.shutdown_all()
        assert host.shutdown_calls == []


class TestDuplicateCapabilities:
    async def test_second_distribution_publishing_the_same_capability_is_skipped(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Two packages claiming one capability id is ambiguous; the first wins."""
        service, _ = await _service(manifests=[_manifest(), _manifest()])
        with caplog.at_level("WARNING"):
            identities = await service.discover([])

        assert [identity.id for identity in identities] == ["mini.google"]
        assert len(service.plugins) == 1
        assert "already published by" in caplog.text


class TestRegistryQueries:
    async def test_get_unknown_plugin_raises_key_error(self) -> None:
        service, _ = await _service()
        with pytest.raises(KeyError, match="unknown plugin"):
            service.get(PluginId(uuid4()))

    async def test_get_by_capability(self) -> None:
        service, _ = await _service(manifests=[_manifest()])
        await service.discover([])
        record = service.get_by_capability("mini.google")
        assert record is not None
        assert record.identity.display_name == "Google"
        assert service.get_by_capability("missing.capability") is None

    async def test_plugins_returns_all_states(self) -> None:
        service, _ = await _service(manifests=[_manifest(), _other_manifest()])
        await service.discover([])
        assert len(service.plugins) == 2


class TestUnregister:
    async def test_removes_terminal_plugin(self) -> None:
        service, _ = await _service(manifests=[_manifest()])
        await service.discover([])
        plugin_id = _plugin_id(service)
        await service.shutdown(plugin_id)
        service.unregister(plugin_id)
        assert service.plugins == ()

    async def test_unknown_plugin_raises_key_error(self) -> None:
        service, _ = await _service()
        with pytest.raises(KeyError, match="unknown plugin"):
            service.unregister(PluginId(uuid4()))

    async def test_non_terminal_plugin_raises(self) -> None:
        service, _ = await _service(manifests=[_manifest()])
        await service.discover([])
        plugin_id = _plugin_id(service)
        with pytest.raises(LifecycleError, match="cannot unregister"):
            service.unregister(plugin_id)
