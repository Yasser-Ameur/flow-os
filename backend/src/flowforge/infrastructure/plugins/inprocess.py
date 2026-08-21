"""In-process plugin host.

Plugins whose :class:`~flowforge_contracts.capability.CapabilityManifest`
declares ``supported_runtime: in_process`` run inside the host process. Their
nodes are plain :class:`~flowforge_sdk.BaseNode` implementations.

Isolation
---------

In-process hosting shares an interpreter with the host, so it can never be a
security boundary — but it *is* still a correctness boundary, and it is
enforced by exactly the same rule as the out-of-process runtime: each started
plugin gets its own
:class:`~flowforge.infrastructure.plugins.isolation.CapabilityNodeRegistry`,
scoped to the node types its own distribution declares in its own manifest. A
plugin therefore cannot execute another plugin's nodes here either, and the
two hosting modes stay behaviourally identical.

Untrusted plugin code must be hosted out of process (``supported_runtime:
process``) or in a separate deployment; see ``docs/plugins.md``.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING

from flowforge.infrastructure.plugins.isolation import (
    PluginIsolationError,
    load_capability_runtime,
)
from flowforge.infrastructure.plugins.node_context import build_node_context, to_execute_result
from flowforge.infrastructure.protocol.client import RemoteError
from flowforge_contracts.protocol import (
    PROTOCOL_VERSION,
    RUNTIME_FEATURES,
    ErrorCode,
    HandshakeResult,
    ProtocolCapabilities,
    is_protocol_compatible,
)

if TYPE_CHECKING:
    from flowforge.application.ports import PluginPackage
    from flowforge.domain.ids import PluginId
    from flowforge.infrastructure.plugins.isolation import CapabilityRuntime
    from flowforge_contracts.protocol import ExecuteRequest, ExecuteResult

logger = logging.getLogger(__name__)

#: Signature of the injectable capability runtime loader ``(distribution, capability_id)``.
RuntimeLoader = Callable[[str, str], "CapabilityRuntime"]


class InProcessPluginHost:
    """Hosts plugins in-process, one scoped registry per plugin.

    Args:
        runtime_loader: Resolves ``(distribution, capability_id)`` to the
            capability runtime that serves it. Defaults to
            :func:`~flowforge.infrastructure.plugins.isolation.load_capability_runtime`;
            tests inject a loader that returns pre-built runtimes.
    """

    def __init__(self, runtime_loader: RuntimeLoader | None = None) -> None:
        self._load = runtime_loader or load_capability_runtime
        self._sessions: dict[PluginId, CapabilityRuntime] = {}

    async def start(self, plugin_id: PluginId, package: PluginPackage) -> None:
        """Load the plugin's scoped runtime into this process.

        Raises:
            OSError: If the plugin is already started, or its capability
                cannot be loaded from the named distribution. Reported as
                ``OSError`` so both hosts signal start failure the same way.
        """
        if plugin_id in self._sessions:
            raise OSError(f"plugin {plugin_id} is already started")
        try:
            runtime = self._load(package.distribution, package.capability_id)
        except PluginIsolationError as exc:
            raise OSError(f"plugin {plugin_id} failed to load: {exc}") from None
        self._sessions[plugin_id] = runtime
        logger.info(
            "plugin %s: capability %s loaded in-process (%d node type(s))",
            plugin_id,
            runtime.manifest.id,
            len(runtime.manifest.nodes),
        )

    async def initialize(self, plugin_id: PluginId, package: PluginPackage) -> HandshakeResult:
        """Return a handshake carrying the manifest the runtime actually loaded.

        The manifest comes from the loaded runtime rather than from *package*,
        so the caller's reconciliation check is meaningful here too.
        """
        runtime = self._require(plugin_id)
        if not is_protocol_compatible(
            PROTOCOL_VERSION, minimum=runtime.manifest.min_protocol_version
        ):
            return HandshakeResult(
                error=(
                    f"capability {runtime.manifest.id!r} requires plugin protocol >= "
                    f"{runtime.manifest.min_protocol_version}; host speaks {PROTOCOL_VERSION}"
                )
            )
        return HandshakeResult(
            capabilities=ProtocolCapabilities(
                protocol_version=PROTOCOL_VERSION, features=RUNTIME_FEATURES
            ),
            manifest=runtime.manifest,
        )

    async def execute(self, plugin_id: PluginId, request: ExecuteRequest) -> ExecuteResult:
        """Run *request* against this plugin's own node runner.

        Raises:
            KeyError: If the plugin is not started.
            RemoteError: If this plugin does not provide the requested node
                type.
        """
        runtime = self._require(plugin_id)
        try:
            runner = runtime.registry.get(request.node_type)
        except KeyError:
            raise RemoteError(
                ErrorCode.CAPABILITY_NOT_FOUND.value,
                f"node type {request.node_type!r} is not provided by capability "
                f"{runtime.manifest.id!r}",
            ) from None
        context = build_node_context(request)
        result = await runner.run(context)
        return to_execute_result(request, context, result)

    async def cancel(
        self, plugin_id: PluginId, execution_id: str, correlation_id: str | None = None
    ) -> None:
        """In-process runs are awaited directly, so cancellation is a no-op.

        The executor cancels the awaiting task, which propagates
        :class:`asyncio.CancelledError` into the node itself; there is no
        second channel to signal.
        """

    async def shutdown(self, plugin_id: PluginId) -> None:
        """Stop hosting the plugin in this process."""
        self._sessions.pop(plugin_id, None)

    async def is_alive(self, plugin_id: PluginId) -> bool:
        """Return whether the plugin has been started and not yet shut down."""
        return plugin_id in self._sessions

    def _require(self, plugin_id: PluginId) -> CapabilityRuntime:
        runtime = self._sessions.get(plugin_id)
        if runtime is None:
            raise KeyError(f"plugin {plugin_id} has not been started")
        return runtime
