"""Tests for supervised plugin lifecycle: restart, backoff, and crash loops.

A plugin crash is a normal operational event, not a permanent verdict. These
tests cover the recovery path and — more importantly — the races around it,
because a supervisor that corrupts registry state under concurrency is worse
than no supervisor at all.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest

from flowforge.application.lifecycle import PluginLifecycleService
from flowforge.application.ports import PluginPackage
from flowforge.domain.plugin import PluginStatus
from flowforge.domain.policies import RestartPolicy
from flowforge_contracts.capability import CapabilityManifest, NodeContract
from flowforge_contracts.protocol import HandshakeResult, ProtocolCapabilities

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge.domain.ids import PluginId

#: Fast policy so tests exercise the logic, not the clock.
FAST = RestartPolicy(
    max_consecutive_failures=3,
    base_delay_seconds=0.01,
    max_delay_seconds=0.05,
    jitter=0.0,
    stable_after_seconds=0.05,
)


def _manifest(capability_id: str = "acme", node_type: str = "acme.echo") -> CapabilityManifest:
    return CapabilityManifest(
        id=capability_id,
        namespace=capability_id,
        display_name="Acme",
        version="1.0.0",
        nodes=(NodeContract(node_type=node_type, display_name="Echo"),),
    )


def _package(manifest: CapabilityManifest | None = None) -> PluginPackage:
    return PluginPackage(distribution="acme-dist", manifest=manifest or _manifest())


class _Discovery:
    def __init__(self, packages: Sequence[PluginPackage]) -> None:
        self._packages = packages

    async def discover(self, directories: Sequence[str]) -> Sequence[PluginPackage]:
        return self._packages


class _Host:
    """A plugin host whose start/handshake behaviour is scriptable."""

    def __init__(
        self,
        *,
        fail_starts: int = 0,
        fail_handshakes: int = 0,
        start_delay: float = 0.0,
    ) -> None:
        self.fail_starts = fail_starts
        self.fail_handshakes = fail_handshakes
        self.start_delay = start_delay
        self.starts: list[PluginId] = []
        self.shutdowns: list[PluginId] = []
        self.live: set[PluginId] = set()
        self.max_concurrently_live = 0

    async def start(self, plugin_id: PluginId, package: PluginPackage) -> None:
        if self.start_delay:
            await asyncio.sleep(self.start_delay)
        if self.fail_starts > 0:
            self.fail_starts -= 1
            raise OSError("cannot spawn plugin process")
        self.starts.append(plugin_id)
        self.live.add(plugin_id)
        self.max_concurrently_live = max(self.max_concurrently_live, len(self.live))

    async def initialize(self, plugin_id: PluginId, package: PluginPackage) -> HandshakeResult:
        if self.fail_handshakes > 0:
            self.fail_handshakes -= 1
            return HandshakeResult(error="handshake refused")
        return HandshakeResult(capabilities=ProtocolCapabilities(), manifest=package.manifest)

    async def shutdown(self, plugin_id: PluginId) -> None:
        self.shutdowns.append(plugin_id)
        self.live.discard(plugin_id)


class _Bindings:
    def __init__(self, *, fail_after: int | None = None) -> None:
        self.bound: list[str] = []
        self.unbound: list[PluginId] = []
        self._fail_after = fail_after

    def bind(self, plugin_id: PluginId, manifest: CapabilityManifest, host: object) -> None:
        if self._fail_after is not None and len(self.bound) >= self._fail_after:
            raise ValueError(f"capability {manifest.id!r} is already bound")
        self.bound.append(manifest.id)

    def unbind(self, plugin_id: PluginId) -> None:
        self.unbound.append(plugin_id)


async def _service(
    *,
    host: _Host | None = None,
    bindings: _Bindings | None = None,
    policy: RestartPolicy = FAST,
    packages: Sequence[PluginPackage] | None = None,
) -> tuple[PluginLifecycleService, _Host, _Bindings]:
    resolved_host = host or _Host()
    resolved_bindings = bindings or _Bindings()
    service = PluginLifecycleService(
        discovery=_Discovery(packages or [_package()]),
        host=resolved_host,
        restart_policy=policy,
        bindings=resolved_bindings,
    )
    await service.discover([])
    await service.start_all(resolved_bindings)
    return service, resolved_host, resolved_bindings


async def _until(predicate: object, seconds: float = 3.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + seconds
    while not predicate():  # type: ignore[operator]
        if loop.time() > deadline:
            raise AssertionError("condition not met within timeout")
        await asyncio.sleep(0.005)


def _only(service: PluginLifecycleService) -> PluginId:
    return service.plugins[0].plugin_id


class TestRestart:
    async def test_a_crash_enters_backoff_then_recovers(self) -> None:
        service, host, bindings = await _service()
        plugin_id = _only(service)

        await service.handle_crash(plugin_id, "process died")

        # BACKOFF, not FAILED: the runtime has not given up.
        assert service.get(plugin_id).status is PluginStatus.BACKOFF
        assert service.get(plugin_id).restart_at is not None

        await _until(lambda: service.get(plugin_id).status is PluginStatus.READY)
        assert service.get(plugin_id).restart_count == 1
        # Re-bound, otherwise it would be READY but unreachable.
        assert bindings.bound == ["acme", "acme"]
        assert len(host.starts) == 2

        await service.shutdown_all()

    async def test_backoff_grows_with_the_failure_streak(self) -> None:
        policy = RestartPolicy(base_delay_seconds=1.0, max_delay_seconds=100.0, jitter=0.0)

        assert policy.delay_for(1) == 1.0
        assert policy.delay_for(2) == 2.0
        assert policy.delay_for(3) == 4.0
        # Clamped, so a long-broken plugin settles rather than spinning.
        assert policy.delay_for(50) == 100.0

    async def test_jitter_spreads_restarts_without_exceeding_the_ceiling(self) -> None:
        from random import Random

        policy = RestartPolicy(base_delay_seconds=10.0, max_delay_seconds=10.0, jitter=0.5)
        delays = {policy.delay_for(1, randomness=Random(seed)) for seed in range(20)}

        assert len(delays) > 1
        assert all(0.0 <= delay <= 10.0 for delay in delays)

    async def test_a_stable_run_clears_the_failure_streak(self) -> None:
        """A plugin that hiccups must not slowly exhaust its budget."""
        service, _, _ = await _service()
        plugin_id = _only(service)

        await service.handle_crash(plugin_id, "boom")
        await _until(lambda: service.get(plugin_id).status is PluginStatus.READY)
        assert service.get(plugin_id).consecutive_failures == 1

        await _until(lambda: service.get(plugin_id).consecutive_failures == 0)
        assert service.get(plugin_id).restart_count == 1

        await service.shutdown_all()


class TestCrashLoop:
    async def test_repeated_crashes_exhaust_the_budget_and_fail(self) -> None:
        policy = RestartPolicy(
            max_consecutive_failures=2,
            base_delay_seconds=0.0,
            max_delay_seconds=0.0,
            jitter=0.0,
            # Never "stable", so the streak accumulates.
            stable_after_seconds=1000.0,
        )
        service, host, _ = await _service(policy=policy)
        plugin_id = _only(service)

        for _ in range(4):
            await service.handle_crash(plugin_id, "boom")
            await asyncio.sleep(0.02)
            if service.get(plugin_id).status is PluginStatus.FAILED:
                break

        state = service.get(plugin_id)
        assert state.status is PluginStatus.FAILED
        assert state.error is not None
        assert "crash loop" in state.error
        # Stopped spawning rather than looping forever.
        assert len(host.starts) <= policy.max_consecutive_failures + 1

        await service.shutdown_all()

    async def test_a_plugin_that_never_starts_is_given_up_on(self) -> None:
        """Crashing before the handshake must consume the budget too."""
        host = _Host(fail_starts=99)
        service, _, _ = await _service(
            host=host,
            policy=RestartPolicy(
                max_consecutive_failures=2,
                base_delay_seconds=0.0,
                max_delay_seconds=0.0,
                jitter=0.0,
                stable_after_seconds=1000.0,
            ),
        )
        plugin_id = _only(service)

        await service.handle_crash(plugin_id, "boom")
        await _until(lambda: service.get(plugin_id).status is PluginStatus.FAILED, seconds=5.0)

        assert service.get(plugin_id).status is PluginStatus.FAILED

        await service.shutdown_all()

    async def test_a_failed_handshake_during_restart_counts_as_a_failure(self) -> None:
        host = _Host(fail_handshakes=99)
        service, _, _ = await _service(
            host=host,
            policy=RestartPolicy(
                max_consecutive_failures=1,
                base_delay_seconds=0.0,
                max_delay_seconds=0.0,
                jitter=0.0,
                stable_after_seconds=1000.0,
            ),
        )
        plugin_id = _only(service)

        await service.handle_crash(plugin_id, "boom")
        await _until(lambda: service.get(plugin_id).status is PluginStatus.FAILED, seconds=5.0)

        assert service.get(plugin_id).status is PluginStatus.FAILED

        await service.shutdown_all()

    async def test_recovery_can_be_disabled_entirely(self) -> None:
        """Deployments with an external supervisor want a crash to be terminal."""
        service, host, _ = await _service(policy=RestartPolicy(enabled=False))
        plugin_id = _only(service)

        await service.handle_crash(plugin_id, "process died")
        await asyncio.sleep(0.05)

        assert service.get(plugin_id).status is PluginStatus.FAILED
        assert len(host.starts) == 1

        await service.shutdown_all()


class TestLifecycleRaces:
    async def test_two_crash_reports_produce_one_restart(self) -> None:
        """A duplicate crash notification must not double-spawn the plugin."""
        service, host, _ = await _service()
        plugin_id = _only(service)

        await asyncio.gather(
            service.handle_crash(plugin_id, "died"),
            service.handle_crash(plugin_id, "died again"),
        )
        await _until(lambda: service.get(plugin_id).status is PluginStatus.READY)
        await asyncio.sleep(0.05)

        assert service.get(plugin_id).restart_count == 1
        assert len(host.starts) == 2

        await service.shutdown_all()

    async def test_only_one_instance_is_ever_live(self) -> None:
        """The old process must be gone before a new one starts."""
        service, host, _ = await _service(host=_Host(start_delay=0.01))
        plugin_id = _only(service)

        for _ in range(3):
            await service.handle_crash(plugin_id, "died")
            await _until(lambda: service.get(plugin_id).status is PluginStatus.READY, seconds=5.0)

        assert host.max_concurrently_live == 1

        await service.shutdown_all()

    async def test_shutdown_during_backoff_cancels_the_restart(self) -> None:
        service, host, _ = await _service(
            policy=RestartPolicy(base_delay_seconds=5.0, max_delay_seconds=5.0, jitter=0.0)
        )
        plugin_id = _only(service)

        await service.handle_crash(plugin_id, "died")
        assert service.get(plugin_id).status is PluginStatus.BACKOFF

        await service.shutdown_all()
        await asyncio.sleep(0.05)

        assert service.get(plugin_id).status is PluginStatus.STOPPED
        # No resurrection after the host went away.
        assert len(host.starts) == 1

    async def test_a_crash_during_shutdown_is_ignored(self) -> None:
        service, host, _ = await _service()
        plugin_id = _only(service)

        await service.shutdown_all()
        await service.handle_crash(plugin_id, "died on the way out")
        await asyncio.sleep(0.05)

        assert service.get(plugin_id).status is PluginStatus.STOPPED
        assert len(host.starts) == 1

    async def test_a_restart_that_cannot_rebind_is_stopped_not_leaked(self) -> None:
        """A READY-but-unbound plugin is a live process nothing can reach."""
        bindings = _Bindings(fail_after=1)
        service, host, _ = await _service(bindings=bindings)
        plugin_id = _only(service)

        await service.handle_crash(plugin_id, "died")
        await _until(lambda: service.get(plugin_id).status is PluginStatus.FAILED, seconds=5.0)
        await asyncio.sleep(0.05)

        assert service.get(plugin_id).status is PluginStatus.FAILED
        # Started again, then stopped again rather than left running.
        assert len(host.starts) == 2
        assert plugin_id in host.shutdowns

        await service.shutdown_all()

    async def test_shutdown_is_idempotent_under_concurrency(self) -> None:
        service, _, _ = await _service()
        plugin_id = _only(service)

        await asyncio.gather(
            service.shutdown(plugin_id),
            service.shutdown(plugin_id),
            service.shutdown(plugin_id),
        )

        assert service.get(plugin_id).status is PluginStatus.STOPPED


class TestRestartPolicyValidation:
    @pytest.mark.parametrize(
        ("kwargs", "message"),
        [
            ({"max_consecutive_failures": -1}, "max_consecutive_failures"),
            ({"base_delay_seconds": -1.0}, "base_delay_seconds"),
            ({"base_delay_seconds": 10.0, "max_delay_seconds": 1.0}, "max_delay_seconds"),
            ({"jitter": 1.5}, "jitter"),
            ({"stable_after_seconds": -1.0}, "stable_after_seconds"),
        ],
    )
    def test_invalid_policies_are_rejected(self, kwargs: dict[str, float], message: str) -> None:
        with pytest.raises(ValueError, match=message):
            RestartPolicy(**kwargs)  # type: ignore[arg-type]

    def test_a_disabled_policy_never_restarts(self) -> None:
        assert RestartPolicy(enabled=False).should_restart(1) is False

    def test_the_budget_is_inclusive_of_its_limit(self) -> None:
        policy = RestartPolicy(max_consecutive_failures=2)

        assert policy.should_restart(1) is True
        assert policy.should_restart(2) is True
        assert policy.should_restart(3) is False

    def test_the_first_delay_is_the_base_delay(self) -> None:
        assert RestartPolicy(base_delay_seconds=2.0).delay_for(1) == 2.0
        assert RestartPolicy().delay_for(0) == 0.0
