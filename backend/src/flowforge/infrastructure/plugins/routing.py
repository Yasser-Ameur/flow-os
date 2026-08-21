"""Routes each plugin to the host its manifest asks for.

``supported_runtime`` was previously advisory: a manifest could declare
``process`` and still be loaded into the host's own interpreter, because
whichever host the composition root happened to wire got every plugin. A
declaration nothing honours is worse than no declaration — an operator reading
the manifest would believe a third-party plugin was isolated when it was not.

:class:`RuntimeRoutingPluginHost` closes that gap. It owns one delegate per
:class:`~flowforge_contracts.capability.RuntimeKind` and dispatches every
lifecycle call for a plugin to the delegate chosen when it started, so a
plugin cannot drift between hosts mid-life.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from flowforge.application.ports import PluginHost, PluginPackage
    from flowforge.domain.ids import PluginId
    from flowforge_contracts.capability import RuntimeKind
    from flowforge_contracts.protocol import ExecuteRequest, ExecuteResult, HandshakeResult

logger = logging.getLogger(__name__)


class RuntimeRoutingPluginHost:
    """A :class:`PluginHost` that delegates by declared runtime kind.

    Args:
        hosts: Delegate per runtime kind. A kind with no delegate is refused
            at start rather than silently downgraded — quietly running a
            plugin that asked for process isolation inside the host process
            would be exactly the false assurance this class exists to prevent.
    """

    def __init__(self, hosts: dict[RuntimeKind, PluginHost]) -> None:
        if not hosts:
            raise ValueError("at least one runtime host is required")
        self._hosts = dict(hosts)
        self._routes: dict[PluginId, PluginHost] = {}

    def host_for(self, runtime: RuntimeKind) -> PluginHost | None:
        """Return the delegate serving *runtime*, or ``None`` if unsupported."""
        return self._hosts.get(runtime)

    async def start(self, plugin_id: PluginId, package: PluginPackage) -> None:
        """Start *package* on the host its manifest asks for.

        Raises:
            OSError: If this deployment has no host for the declared runtime.
        """
        runtime = package.manifest.supported_runtime
        host = self._hosts.get(runtime)
        if host is None:
            raise OSError(
                f"capability {package.capability_id!r} requires runtime "
                f"{runtime.value!r}, which this deployment does not provide"
            )
        # Remember the route before starting: every later call for this plugin
        # must reach the same delegate even if the routing table changes.
        self._routes[plugin_id] = host
        try:
            await host.start(plugin_id, package)
        except Exception:
            del self._routes[plugin_id]
            raise
        logger.debug("plugin %s routed to the %s runtime", plugin_id, runtime.value)

    async def initialize(self, plugin_id: PluginId, package: PluginPackage) -> HandshakeResult:
        """Send the handshake through the delegate this plugin started on."""
        return await self._route(plugin_id).initialize(plugin_id, package)

    async def execute(self, plugin_id: PluginId, request: ExecuteRequest) -> ExecuteResult:
        """Dispatch an execution through this plugin's delegate."""
        return await self._route(plugin_id).execute(plugin_id, request)

    async def cancel(
        self, plugin_id: PluginId, execution_id: str, correlation_id: str | None = None
    ) -> None:
        """Cancel work through this plugin's delegate."""
        await self._route(plugin_id).cancel(plugin_id, execution_id, correlation_id)

    async def shutdown(self, plugin_id: PluginId) -> None:
        """Shut the plugin down and forget its route."""
        host = self._routes.pop(plugin_id, None)
        if host is None:
            return
        await host.shutdown(plugin_id)

    async def is_alive(self, plugin_id: PluginId) -> bool:
        """Return whether this plugin is running on its delegate."""
        host = self._routes.get(plugin_id)
        return await host.is_alive(plugin_id) if host is not None else False

    def _route(self, plugin_id: PluginId) -> PluginHost:
        host = self._routes.get(plugin_id)
        if host is None:
            raise KeyError(f"plugin {plugin_id} has not been started")
        return host
