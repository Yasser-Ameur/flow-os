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

from dataclasses import dataclass
from typing import TYPE_CHECKING

from flowforge.application.contracts import manifest_to_identity
from flowforge.domain.plugin import PluginState, PluginStatus

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge.application.ports import PluginDiscovery, PluginHost
    from flowforge.domain.capability import CapabilityIdentity
    from flowforge.domain.ids import PluginId


class LifecycleError(Exception):
    """Raised when a lifecycle operation cannot be performed."""


@dataclass(frozen=True, slots=True)
class PluginRecord:
    """Internal bookkeeping record for a loaded plugin.

    Attributes:
        state: Current lifecycle snapshot.
        identity: The domain capability this plugin implements.
    """

    state: PluginState
    identity: CapabilityIdentity


class PluginLifecycleService:
    """Orchestrates plugin discovery, registration, startup, and shutdown.

    The service maintains an in-memory registry of loaded plugins indexed by
    :class:`PluginId`. It drives the domain state machine through the
    :class:`PluginHost` and :class:`PluginDiscovery` ports, never importing
    infrastructure directly.

    The application layer creates this service and injects the ports; the
    infrastructure layer supplies concrete implementations in Phase 5D.
    """

    def __init__(
        self,
        discovery: PluginDiscovery,
        host: PluginHost,
    ) -> None:
        self._discovery = discovery
        self._host = host
        self._plugins: dict[PluginId, PluginRecord] = {}
        self._next_seq: int = 1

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
        must subsequently call :meth:`initialize` to start them.

        Returns:
            The identity of every newly registered capability.
        """
        manifests = await self._discovery.discover(directories)
        identities: list[CapabilityIdentity] = []
        for manifest in manifests:
            identity = manifest_to_identity(manifest)
            plugin_id = self._generate_plugin_id()
            state = PluginState(
                plugin_id=plugin_id,
                capability_id=identity.id,
                display_name=identity.display_name,
            )
            self._plugins[plugin_id] = PluginRecord(state=state, identity=identity)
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
        self._plugins[plugin_id] = PluginRecord(state=state, identity=record.identity)

        # Reconstruct a manifest-like object for the host from the identity.
        # In Phase 5D the host will receive the real manifest; here we
        # reconstruct the minimal shape needed for the handshake.
        from flowforge_contracts.capability import CapabilityManifest

        manifest = CapabilityManifest(
            id=state.capability_id,
            namespace=record.identity.namespace,
            display_name=record.identity.display_name,
            version=record.identity.version,
            description=record.identity.description,
            author=record.identity.author,
            tags=tuple(record.identity.tags),
            categories=tuple(record.identity.categories),
            min_protocol_version=record.identity.min_protocol_version,
        )

        try:
            result = await self._host.initialize(plugin_id, manifest)
        except Exception as exc:
            state = state.transition(PluginStatus.FAILED, error=str(exc))
            self._plugins[plugin_id] = PluginRecord(state=state, identity=record.identity)
            return

        if not result.error:
            state = state.transition(PluginStatus.READY)
        else:
            state = state.transition(PluginStatus.FAILED, error=result.error)
        self._plugins[plugin_id] = PluginRecord(state=state, identity=record.identity)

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

        from flowforge_contracts.capability import CapabilityManifest

        manifest = CapabilityManifest(
            id=record.state.capability_id,
            namespace=record.identity.namespace,
            display_name=record.identity.display_name,
            version=record.identity.version,
            description=record.identity.description,
            author=record.identity.author,
            tags=tuple(record.identity.tags),
            categories=tuple(record.identity.categories),
            min_protocol_version=record.identity.min_protocol_version,
        )

        try:
            await self._host.start(plugin_id, manifest)
        except Exception as exc:
            state = record.state.transition(PluginStatus.FAILED, error=str(exc))
            self._plugins[plugin_id] = PluginRecord(state=state, identity=record.identity)
            return

        await self.initialize(plugin_id)

    async def shutdown(self, plugin_id: PluginId) -> None:
        """Gracefully shut down the given plugin.

        Transitions through ``STOPPING`` → ``STOPPED`` on success, or to
        ``FAILED`` on error.

        Raises:
            KeyError: If the plugin is not registered.
        """
        if plugin_id not in self._plugins:
            raise KeyError(f"unknown plugin {plugin_id}")
        record = self._plugins[plugin_id]
        state = record.state

        if state.is_terminal:
            return

        if state.status is PluginStatus.DISCOVERED:
            state = state.transition(PluginStatus.STOPPED)
            self._plugins[plugin_id] = PluginRecord(state=state, identity=record.identity)
            return

        state = state.transition(PluginStatus.STOPPING)
        self._plugins[plugin_id] = PluginRecord(state=state, identity=record.identity)

        try:
            await self._host.shutdown(plugin_id)
        except Exception as exc:
            state = state.transition(PluginStatus.FAILED, error=str(exc))
            self._plugins[plugin_id] = PluginRecord(state=state, identity=record.identity)
            return

        state = state.transition(PluginStatus.STOPPED)
        self._plugins[plugin_id] = PluginRecord(state=state, identity=record.identity)

    async def shutdown_all(self) -> None:
        """Shut down every loaded plugin that is not already terminal."""
        for plugin_id in list(self._plugins):
            record = self._plugins[plugin_id]
            if not record.state.is_terminal:
                await self.shutdown(plugin_id)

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
