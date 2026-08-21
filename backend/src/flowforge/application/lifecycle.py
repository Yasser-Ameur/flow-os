"""Plugin lifecycle orchestration.

:class:`PluginLifecycleService` is the single orchestration point for the
plugin subsystem. It owns the full lifecycle: discovery, registration,
startup, initialization, health monitoring, shutdown, and failure recovery.

The service drives the :class:`~flowforge.domain.plugin.PluginState` state
machine using the :class:`PluginHost` and :class:`PluginDiscovery` ports.
It never touches transport details — those live in the infrastructure layer
behind the ports.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from random import Random
from typing import TYPE_CHECKING

from flowforge.application.contracts import ManifestValidationError, manifest_to_identity
from flowforge.domain.plugin import PluginState, PluginStatus
from flowforge.domain.policies import RestartPolicy

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge.application.ports import (
        PluginBindings,
        PluginDiscovery,
        PluginHost,
        PluginLifecycleObserver,
        PluginPackage,
    )
    from flowforge.domain.capability import CapabilityIdentity
    from flowforge.domain.ids import PluginId
    from flowforge_contracts.capability import CapabilityManifest

logger = logging.getLogger(__name__)


class LifecycleError(Exception):
    """Raised when a lifecycle operation cannot be performed."""


@dataclass(frozen=True, slots=True)
class PluginRecord:
    """Internal bookkeeping record for a loaded plugin.

    Attributes:
        state: Current lifecycle snapshot.
        identity: The domain capability this plugin implements.
        package: The installed distribution and validated manifest the plugin
            was discovered as.
    """

    state: PluginState
    identity: CapabilityIdentity
    package: PluginPackage

    @property
    def manifest(self) -> CapabilityManifest:
        """Return the capability manifest the plugin was discovered with."""
        return self.package.manifest


def _with_state(record: PluginRecord, state: PluginState) -> PluginRecord:
    """Return *record* with a new lifecycle snapshot, keeping identity/package."""
    return PluginRecord(state=state, identity=record.identity, package=record.package)


def _exception_message(exc: BaseException) -> str:
    """Return a non-empty failure description for lifecycle state transitions.

    Some platform exceptions, notably ``NotImplementedError`` raised by
    Windows' selector event loop for subprocess operations, have an empty
    string representation. Plugin failures must still be isolated and
    recorded instead of raising a second validation error.
    """
    return str(exc).strip() or type(exc).__name__


class PluginLifecycleService:
    """Orchestrates plugin discovery, registration, startup, supervision, and shutdown.

    The service maintains an in-memory registry of loaded plugins indexed by
    :class:`PluginId`. It drives the domain state machine through the
    :class:`PluginHost` and :class:`PluginDiscovery` ports, never importing
    infrastructure directly.

    Supervision
    -----------

    This service is also the plugin supervisor. Keeping the two together is
    deliberate: a separate supervisor would have to mutate the same lifecycle
    state through some second channel, and the two owners would race. There is
    exactly one owner of a plugin's state, and every transition goes through
    the per-plugin lock below.

    The lock is what makes the interesting races safe:

    * a crash arriving while a shutdown is in progress waits, then sees a
      terminal state and does nothing;
    * a restart cannot begin until the previous instance has been fully
      stopped, so a plugin never has two live sessions;
    * a shutdown during backoff cancels the pending restart rather than racing
      it;
    * a restart that starts but cannot be re-bound is stopped again instead of
      being left running and unreachable.

    Args:
        discovery: Finds installed plugin packages.
        host: Starts, initializes, and stops plugin runtimes.
        restart_policy: How crashes are recovered. The default restarts with
            bounded exponential backoff; pass a disabled policy to make a
            crash terminal.
        bindings: Registry to rebind a plugin into after a successful restart.
            Without it a restarted plugin would come back READY but with none
            of its node types dispatchable.
    """

    def __init__(
        self,
        discovery: PluginDiscovery,
        host: PluginHost,
        *,
        restart_policy: RestartPolicy | None = None,
        bindings: PluginBindings | None = None,
        observer: PluginLifecycleObserver | None = None,
    ) -> None:
        self._discovery = discovery
        self._host = host
        self._plugins: dict[PluginId, PluginRecord] = {}
        self._next_seq: int = 1
        self._restart_policy = restart_policy or RestartPolicy()
        self._bindings = bindings
        self._observer = observer
        self._locks: dict[PluginId, asyncio.Lock] = {}
        self._restart_tasks: dict[PluginId, asyncio.Task[None]] = {}
        self._stability_tasks: set[asyncio.Task[None]] = set()
        self._cleanup_tasks: set[asyncio.Task[None]] = set()
        self._random = Random()
        self._closing = False

    def _lock_for(self, plugin_id: PluginId) -> asyncio.Lock:
        """Return the single lock serializing this plugin's transitions."""
        lock = self._locks.get(plugin_id)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[plugin_id] = lock
        return lock

    def attach_bindings(self, bindings: PluginBindings) -> None:
        """Register the binding registry used when re-binding after a restart."""
        self._bindings = bindings

    def _report_ready(self, record: PluginRecord, *, restarted: bool) -> None:
        """Tell the observer a plugin can accept work again."""
        if self._observer is None:
            return
        try:
            self._observer.plugin_ready(
                capability=str(record.state.capability_id), restarted=restarted
            )
        except Exception:  # pragma: no cover - telemetry must not break supervision
            logger.exception("plugin lifecycle observer failed")

    def _report_unavailable(self, record: PluginRecord) -> None:
        """Tell the observer a plugin can no longer accept work."""
        if self._observer is None:
            return
        try:
            self._observer.plugin_unavailable(capability=str(record.state.capability_id))
        except Exception:  # pragma: no cover - telemetry must not break supervision
            logger.exception("plugin lifecycle observer failed")

    @property
    def restart_policy(self) -> RestartPolicy:
        """The policy governing crash recovery for every supervised plugin."""
        return self._restart_policy

    def _generate_plugin_id(self) -> PluginId:
        from uuid import uuid4

        from flowforge.domain.ids import PluginId

        return PluginId(uuid4())

    @property
    def plugins(self) -> Sequence[PluginState]:
        """Return the current state of every loaded plugin."""
        return tuple(record.state for record in self._plugins.values())

    def get(self, plugin_id: PluginId) -> PluginState:
        """Return the state of the given plugin.

        Raises:
            KeyError: If the plugin is not registered.
        """
        if plugin_id not in self._plugins:
            raise KeyError(f"unknown plugin {plugin_id}")
        return self._plugins[plugin_id].state

    def get_by_capability(self, capability_id: str) -> PluginRecord | None:
        """Return the record for the plugin implementing *capability_id*, or ``None``."""
        for record in self._plugins.values():
            if record.state.capability_id == capability_id:
                return record
        return None

    async def discover(self, directories: Sequence[str]) -> Sequence[CapabilityIdentity]:
        """Scan *directories* for plugins and register them.

        Discovered plugins are registered in ``DISCOVERED`` status. The caller
        must subsequently call :meth:`start_all` or :meth:`initialize` to start
        them. Manifests that fail validation are skipped and logged; one
        invalid plugin never blocks the remaining plugins.

        Returns:
            The identity of every newly registered capability.
        """
        packages = await self._discovery.discover(directories)
        identities: list[CapabilityIdentity] = []
        bound: dict[str, str] = {}
        for package in packages:
            manifest = package.manifest
            try:
                identity = manifest_to_identity(manifest)
            except ManifestValidationError as exc:
                logger.warning("Skipping plugin %r: %s", manifest.id, exc)
                continue
            if (owner := bound.get(manifest.id)) is not None:
                logger.warning(
                    "Skipping plugin %r from %r: capability already published by %r",
                    manifest.id,
                    package.distribution,
                    owner,
                )
                continue
            bound[manifest.id] = package.distribution
            plugin_id = self._generate_plugin_id()
            state = PluginState(
                plugin_id=plugin_id,
                capability_id=identity.id,
                display_name=identity.display_name,
            )
            self._plugins[plugin_id] = PluginRecord(state=state, identity=identity, package=package)
            identities.append(identity)
        return identities

    async def initialize(self, plugin_id: PluginId) -> None:
        """Send the ``initialize`` handshake to the given plugin.

        Transitions the plugin from ``DISCOVERED`` → ``INITIALIZING`` → ``READY``
        on success, or to ``FAILED`` on error.

        Raises:
            KeyError: If the plugin is not registered.
            LifecycleError: If the plugin is not in ``DISCOVERED`` status.
        """
        if plugin_id not in self._plugins:
            raise KeyError(f"unknown plugin {plugin_id}")
        record = self._plugins[plugin_id]
        state = record.state

        if state.status.value != "discovered":
            raise LifecycleError(
                f"cannot initialize plugin {plugin_id} in status {state.status.value}"
            )

        state = state.transition(PluginStatus.INITIALIZING)
        self._plugins[plugin_id] = _with_state(record, state)

        try:
            result = await self._host.initialize(plugin_id, record.package)
        except Exception as exc:
            state = state.transition(PluginStatus.FAILED, error=_exception_message(exc))
            self._plugins[plugin_id] = _with_state(record, state)
            return

        # ``ok`` — not just the absence of an error — is the readiness test:
        # a handshake missing its capabilities or manifest is incomplete, and
        # treating it as READY would bind a plugin that never identified
        # itself.
        if result.ok:
            state = state.transition(PluginStatus.READY)
        else:
            error = result.error or "plugin returned an incomplete handshake"
            logger.warning("plugin %s failed to initialize: %s", plugin_id, error)
            state = state.transition(PluginStatus.FAILED, error=error)
        updated = _with_state(record, state)
        self._plugins[plugin_id] = updated
        if state.status is PluginStatus.READY:
            self._report_ready(updated, restarted=False)
        else:
            self._report_unavailable(updated)

    async def start_plugin(self, plugin_id: PluginId) -> None:
        """Start the plugin transport and send the ``initialize`` handshake.

        This is a convenience method that combines :meth:`PluginHost.start`
        and :meth:`initialize`. For fine-grained control, call them
        separately.

        Raises:
            KeyError: If the plugin is not registered.
            LifecycleError: If the plugin is not in ``DISCOVERED`` status.
        """
        if plugin_id not in self._plugins:
            raise KeyError(f"unknown plugin {plugin_id}")
        record = self._plugins[plugin_id]

        try:
            await self._host.start(plugin_id, record.package)
        except Exception as exc:
            state = record.state.transition(PluginStatus.FAILED, error=_exception_message(exc))
            updated = _with_state(record, state)
            self._plugins[plugin_id] = updated
            # Report explicitly: a capability with no readiness series at all
            # is indistinguishable from one nobody has looked at yet.
            self._report_unavailable(updated)
            return

        await self.initialize(plugin_id)

    async def start_all(self, bindings: PluginBindings) -> None:
        """Start every discovered plugin and bind the READY ones.

        Each plugin is handled independently: a failure to start, initialize,
        or bind one plugin never prevents the remaining plugins from starting.
        Plugins that fail are marked ``FAILED`` and left unbound; only the
        capability registry's ``bind`` is invoked for plugins that reach
        ``READY``.

        A plugin that starts but cannot be bound (a duplicate capability id or
        node type) is shut down again, so a rejected plugin never leaves a
        live process or an unreachable session behind.

        Raises:
            LifecycleError: If a plugin is not in ``DISCOVERED`` status.
        """
        self._bindings = bindings
        for plugin_id in list(self._plugins):
            record = self._plugins[plugin_id]
            if record.state.status is not PluginStatus.DISCOVERED:
                raise LifecycleError(
                    f"cannot start plugin {plugin_id} in status {record.state.status.value}"
                )
            await self.start_plugin(plugin_id)
            record = self._plugins[plugin_id]
            if record.state.status is not PluginStatus.READY:
                continue
            try:
                bindings.bind(plugin_id, record.manifest, self._host)
            except Exception as exc:
                logger.error("plugin %s could not be bound: %s", plugin_id, exc)
                await self._stop_host(plugin_id)
                state = record.state.transition(PluginStatus.FAILED, error=_exception_message(exc))
                self._plugins[plugin_id] = _with_state(record, state)

    async def _stop_host(self, plugin_id: PluginId) -> None:
        """Best-effort host shutdown used when a started plugin must be abandoned."""
        try:
            await self._host.shutdown(plugin_id)
        except Exception as exc:
            logger.warning("failed to stop plugin %s after bind failure: %s", plugin_id, exc)

    async def mark_failed(self, plugin_id: PluginId, error: str) -> None:
        """Force a plugin into ``FAILED`` status, bypassing supervision.

        For failures the runtime knows are not worth retrying. Crash recovery
        goes through :meth:`handle_crash` instead. Unknown or already-terminal
        plugins are left untouched.
        """
        async with self._lock_for(plugin_id):
            record = self._plugins.get(plugin_id)
            if record is None or record.state.is_terminal:
                return
            state = record.state.transition(PluginStatus.FAILED, error=error)
            self._plugins[plugin_id] = _with_state(record, state)

    async def handle_crash(self, plugin_id: PluginId, error: str) -> None:
        """Record an unexpected plugin death and decide what happens next.

        Either the plugin enters ``BACKOFF`` for a later restart, or its
        restart budget is spent and it becomes ``FAILED``. Both outcomes leave
        the plugin unbound, so nothing is dispatched to a dead process either
        way.

        Safe to call concurrently with shutdown: the lock serializes them, and
        a plugin that already reached a terminal status is left alone.
        """
        async with self._lock_for(plugin_id):
            record = self._plugins.get(plugin_id)
            if record is None or record.state.is_terminal or self._closing:
                return
            if record.state.status is PluginStatus.BACKOFF:
                # A second crash report for an instance already being
                # supervised; the first report owns the restart.
                return

            crashed = record.state.record_crash()
            streak = crashed.consecutive_failures
            if not self._restart_policy.should_restart(streak):
                logger.error(
                    "plugin %s crashed %d time(s) without a stable run; giving up: %s",
                    plugin_id,
                    streak,
                    error,
                )
                state = crashed.transition(
                    PluginStatus.FAILED,
                    error=f"crash loop after {streak} consecutive failures: {error}",
                )
                updated = _with_state(record, state)
                self._plugins[plugin_id] = updated
                self._report_unavailable(updated)
                return

            delay = self._restart_policy.delay_for(streak, randomness=self._random)
            state = crashed.enter_backoff(
                restart_at=datetime.now(UTC) + timedelta(seconds=delay),
                error=error,
            )
            updated = _with_state(record, state)
            self._plugins[plugin_id] = updated
            self._report_unavailable(updated)
            logger.warning(
                "plugin %s crashed (failure %d/%d); restarting in %.2fs: %s",
                plugin_id,
                streak,
                self._restart_policy.max_consecutive_failures,
                delay,
                error,
            )
            self._schedule_restart(plugin_id, delay)

    def _schedule_restart(self, plugin_id: PluginId, delay: float) -> None:
        """Arm the single restart task for *plugin_id*.

        Replacing a live task would let two restarts race for one plugin, so an
        already-armed restart is left alone.
        """
        existing = self._restart_tasks.get(plugin_id)
        if existing is not None and not existing.done():
            return
        task = asyncio.create_task(
            self._restart_after(plugin_id, delay), name=f"plugin-restart-{plugin_id}"
        )
        self._restart_tasks[plugin_id] = task
        task.add_done_callback(lambda finished: self._forget_restart(plugin_id, finished))

    def _forget_restart(self, plugin_id: PluginId, task: asyncio.Task[None]) -> None:
        if self._restart_tasks.get(plugin_id) is task:
            del self._restart_tasks[plugin_id]
        if not task.cancelled() and task.exception() is not None:
            logger.error("plugin %s restart task failed: %s", plugin_id, task.exception())

    async def _restart_after(self, plugin_id: PluginId, delay: float) -> None:
        """Wait out the backoff, then bring the plugin back."""
        if delay > 0:
            await asyncio.sleep(delay)
        async with self._lock_for(plugin_id):
            record = self._plugins.get(plugin_id)
            if record is None or self._closing:
                return
            if record.state.status is not PluginStatus.BACKOFF:
                # Shut down, or already recovered, while we waited.
                return

            # The dead instance may still hold host-side bookkeeping. Clearing
            # it before starting is what prevents both an "already started"
            # error and the two-live-sessions race.
            await self._stop_host(plugin_id)

            record = self._plugins[plugin_id]
            state = record.state.record_restart().transition(PluginStatus.INITIALIZING)
            self._plugins[plugin_id] = _with_state(record, state)
            logger.info("plugin %s: restarting (attempt %d)", plugin_id, state.restart_count)

            if not await self._start_instance(plugin_id):
                return
            record = self._plugins[plugin_id]
            if not self._rebind(plugin_id, record):
                return
            self._schedule_stability_check(plugin_id, record.state.restart_count)

    async def _start_instance(self, plugin_id: PluginId) -> bool:
        """Start and initialize a plugin already moved to ``INITIALIZING``.

        Returns whether the plugin reached ``READY``. A failure here is routed
        back through the crash path so the restart budget applies to plugins
        that die *during* startup exactly as it does to ones that die later —
        otherwise a plugin that crashes before its handshake would be retried
        forever.
        """
        record = self._plugins[plugin_id]
        try:
            await self._host.start(plugin_id, record.package)
            result = await self._host.initialize(plugin_id, record.package)
        except Exception as exc:
            await self._fail_restart(plugin_id, _exception_message(exc))
            return False
        if not result.ok:
            await self._fail_restart(
                plugin_id, result.error or "plugin returned an incomplete handshake"
            )
            return False
        record = self._plugins[plugin_id]
        self._plugins[plugin_id] = _with_state(record, record.state.transition(PluginStatus.READY))
        logger.info("plugin %s: ready again after restart", plugin_id)
        return True

    async def _fail_restart(self, plugin_id: PluginId, error: str) -> None:
        """Handle a restart attempt that did not reach READY."""
        record = self._plugins[plugin_id]
        crashed = record.state.record_crash()
        streak = crashed.consecutive_failures
        await self._stop_host(plugin_id)
        if not self._restart_policy.should_restart(streak):
            state = crashed.transition(
                PluginStatus.FAILED,
                error=f"restart failed {streak} time(s) in a row: {error}",
            )
            self._plugins[plugin_id] = _with_state(record, state)
            logger.error("plugin %s: giving up after failed restarts: %s", plugin_id, error)
            return
        delay = self._restart_policy.delay_for(streak, randomness=self._random)
        state = crashed.enter_backoff(
            restart_at=datetime.now(UTC) + timedelta(seconds=delay), error=error
        )
        self._plugins[plugin_id] = _with_state(record, state)
        logger.warning("plugin %s: restart failed, retrying in %.2fs: %s", plugin_id, delay, error)
        self._schedule_restart(plugin_id, delay)

    def _rebind(self, plugin_id: PluginId, record: PluginRecord) -> bool:
        """Re-register a restarted plugin, stopping it again if that fails."""
        if self._bindings is None:
            return True
        try:
            self._bindings.bind(plugin_id, record.manifest, self._host)
        except Exception as exc:
            logger.error("plugin %s restarted but could not be re-bound: %s", plugin_id, exc)
            state = record.state.transition(PluginStatus.FAILED, error=_exception_message(exc))
            self._plugins[plugin_id] = _with_state(record, state)
            # A READY-but-unbound plugin is a live process nothing can reach;
            # stop it rather than leak it.
            self._spawn_cleanup(plugin_id)
            return False
        return True

    def _spawn_cleanup(self, plugin_id: PluginId) -> None:
        task = asyncio.create_task(self._stop_host(plugin_id), name=f"plugin-abandon-{plugin_id}")
        self._cleanup_tasks.add(task)
        task.add_done_callback(self._cleanup_tasks.discard)

    def _schedule_stability_check(self, plugin_id: PluginId, restart_count: int) -> None:
        """Clear the failure streak once this instance has run long enough."""
        window = self._restart_policy.stable_after_seconds
        if window <= 0:
            self._mark_stable(plugin_id, restart_count)
            return

        async def _check() -> None:
            await asyncio.sleep(window)
            async with self._lock_for(plugin_id):
                self._mark_stable(plugin_id, restart_count)

        task = asyncio.create_task(_check(), name=f"plugin-stability-{plugin_id}")
        self._stability_tasks.add(task)
        task.add_done_callback(self._stability_tasks.discard)

    def _mark_stable(self, plugin_id: PluginId, restart_count: int) -> None:
        record = self._plugins.get(plugin_id)
        if record is None or record.state.restart_count != restart_count:
            # A later restart superseded this instance, so its stability says
            # nothing about the one running now.
            return
        if record.state.status not in (PluginStatus.READY, PluginStatus.RUNNING):
            return
        if record.state.consecutive_failures == 0:
            return
        logger.info("plugin %s has run stably; clearing its failure streak", plugin_id)
        self._plugins[plugin_id] = _with_state(record, record.state.record_stable())

    async def shutdown(self, plugin_id: PluginId) -> None:
        """Gracefully shut down the given plugin.

        Transitions through ``STOPPING`` → ``STOPPED`` on success, or to
        ``FAILED`` on error.

        Raises:
            KeyError: If the plugin is not registered.
        """
        if plugin_id not in self._plugins:
            raise KeyError(f"unknown plugin {plugin_id}")
        pending = self._restart_tasks.pop(plugin_id, None)
        if pending is not None:
            # Cancel before taking the lock: a restart already holding it would
            # otherwise deadlock against this shutdown.
            pending.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await pending

        async with self._lock_for(plugin_id):
            return await self._shutdown_locked(plugin_id)

    async def _shutdown_locked(self, plugin_id: PluginId) -> None:
        record = self._plugins[plugin_id]
        state = record.state

        if state.is_terminal:
            return

        if state.status in (PluginStatus.DISCOVERED, PluginStatus.BACKOFF):
            # Nothing is running: a discovered plugin never started, and a
            # backed-off one was already stopped when it crashed.
            state = state.transition(PluginStatus.STOPPED)
            stopped = _with_state(record, state)
            self._plugins[plugin_id] = stopped
            self._report_unavailable(stopped)
            return

        state = state.transition(PluginStatus.STOPPING)
        self._plugins[plugin_id] = _with_state(record, state)

        try:
            await self._host.shutdown(plugin_id)
        except Exception as exc:
            state = state.transition(PluginStatus.FAILED, error=_exception_message(exc))
            failed = _with_state(record, state)
            self._plugins[plugin_id] = failed
            self._report_unavailable(failed)
            return

        state = state.transition(PluginStatus.STOPPED)
        stopped = _with_state(record, state)
        self._plugins[plugin_id] = stopped
        self._report_unavailable(stopped)

    async def shutdown_all(self) -> None:
        """Stop supervision, then shut down every non-terminal plugin.

        Supervision is disarmed *first*. Otherwise a plugin crashing during
        shutdown would schedule a restart against a host that is going away,
        and the restart would either resurrect a plugin nobody wants or fail
        noisily on the way out.
        """
        self._closing = True
        await self._cancel_supervision()
        for plugin_id in list(self._plugins):
            record = self._plugins[plugin_id]
            if not record.state.is_terminal:
                await self.shutdown(plugin_id)

    async def _cancel_supervision(self) -> None:
        """Cancel every pending restart, stability check, and cleanup task."""
        tasks = [
            *self._restart_tasks.values(),
            *self._stability_tasks,
            *self._cleanup_tasks,
        ]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._restart_tasks.clear()
        self._stability_tasks.clear()
        self._cleanup_tasks.clear()

    def unregister(self, plugin_id: PluginId) -> None:
        """Remove a terminal plugin from the registry.

        Raises:
            LifecycleError: If the plugin is not in a terminal status.
        """
        if plugin_id not in self._plugins:
            raise KeyError(f"unknown plugin {plugin_id}")
        record = self._plugins[plugin_id]
        if not record.state.is_terminal:
            raise LifecycleError(
                f"cannot unregister plugin {plugin_id} in status {record.state.status.value}"
            )
        del self._plugins[plugin_id]
