"""In-process plugin host.

Plugins whose :class:`~flowforge_contracts.capability.CapabilityManifest`
declares ``supported_runtime: in_process`` run inside the host process. Their
nodes are plain :class:`~flowforge_sdk.BaseNode` implementations resolved
through a :class:`~flowforge.application.ports.NodeRegistry`; the host is pure
bookkeeping plus a translation from protocol request/result objects to SDK
contexts and back.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from flowforge.infrastructure.protocol.client import RemoteError
from flowforge_contracts.protocol import (
    ErrorCode,
    ExecuteResult,
    ExecutionStatus,
    HandshakeResult,
    ProtocolCapabilities,
)

if TYPE_CHECKING:
    from flowforge.application.ports import NodeRegistry
    from flowforge.domain.ids import PluginId
    from flowforge_contracts.capability import CapabilityManifest
    from flowforge_contracts.protocol import ExecuteRequest
    from flowforge_sdk import NodeContext

logger = logging.getLogger(__name__)


class InProcessPluginHost:
    """Hosts plugins in-process, dispatching to SDK node runners.

    Args:
        registry: Resolves node types to SDK runners, typically an
            :class:`~flowforge.infrastructure.registry.EntryPointNodeRegistry`.
    """

    def __init__(self, registry: NodeRegistry) -> None:
        self._registry = registry
        self._sessions: set[PluginId] = set()

    async def start(self, plugin_id: PluginId, manifest: CapabilityManifest) -> None:
        """Register the plugin as running in this process."""
        self._sessions.add(plugin_id)

    async def initialize(
        self, plugin_id: PluginId, manifest: CapabilityManifest
    ) -> HandshakeResult:
        """Return a successful handshake with the plugin's own manifest."""
        if plugin_id not in self._sessions:
            raise KeyError(f"plugin {plugin_id} has not been started")
        return HandshakeResult(capabilities=ProtocolCapabilities(), manifest=manifest)

    async def execute(self, plugin_id: PluginId, request: ExecuteRequest) -> ExecuteResult:
        """Run *request* against the in-process node runner for its node type.

        Raises:
            KeyError: If the plugin is not started.
            RemoteError: If no runner provides the requested node type.
        """
        if plugin_id not in self._sessions:
            raise KeyError(f"plugin {plugin_id} has not been started")
        try:
            runner = self._registry.get(request.node_type)
        except KeyError:
            raise RemoteError(
                ErrorCode.CAPABILITY_NOT_FOUND.value,
                f"capability {request.node_type!r} is not provided by this plugin",
            ) from None
        context = self._build_context(request)
        result = await runner.run(context)
        execution_id = request.execution_id or str(context.execution_id)
        if result.succeeded:
            return ExecuteResult(
                execution_id=execution_id,
                status=ExecutionStatus.COMPLETED,
                sync=True,
                outputs=result.outputs,
            )
        return ExecuteResult(
            execution_id=execution_id,
            status=ExecutionStatus.FAILED,
            sync=True,
            outputs={},
            error_code=ErrorCode.INTERNAL,
            error=result.error,
        )

    async def cancel(self, plugin_id: PluginId, execution_id: str) -> None:
        """In-process runs are synchronous, so cancellation is a no-op."""

    async def shutdown(self, plugin_id: PluginId) -> None:
        """Stop hosting the plugin in this process."""
        self._sessions.discard(plugin_id)

    async def is_alive(self, plugin_id: PluginId) -> bool:
        """Return whether the plugin has been started and not yet shut down."""
        return plugin_id in self._sessions

    @staticmethod
    def _build_context(request: ExecuteRequest) -> NodeContext:
        from flowforge_sdk import NodeContext

        return NodeContext(
            workflow_id=InProcessPluginHost._to_uuid(request.trace_id) or uuid4(),
            execution_id=InProcessPluginHost._to_uuid(request.execution_id) or uuid4(),
            node_id=request.node_type,
            node_name=request.node_type,
            attempt=1,
            config=request.config,
            inputs=request.inputs,
            credentials=request.credentials,
        )

    @staticmethod
    def _to_uuid(value: str | None) -> UUID | None:
        if value is None:
            return None
        try:
            return UUID(value)
        except ValueError:
            return None
