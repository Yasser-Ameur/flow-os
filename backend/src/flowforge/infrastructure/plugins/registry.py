"""Capability routing registry.

:class:`CapabilityRegistry` maps capability ids and node types to the plugin
sessions that provide them, so the executor can route an ``execute`` request
for a node type to the right plugin host. It is the infrastructure counterpart
of the application layer's lifecycle registry: the application layer decides
*which* plugins to start and their lifecycle state; this registry remembers
*where* a node type lives for dispatch.

The registry satisfies the application layer's :class:`NodeRegistry` port:
:meth:`get`, ``__contains__``, and :meth:`list` resolve node types to
:class:`NodeRunner` implementations whether the node runs in-process (an SDK
runner bound directly) or out-of-process (a host-backed adapter). It also
replaces the former ``CapabilityExecutor`` port with :meth:`execute`, which
dispatches an :class:`ExecuteRequest` to the plugin that owns a node type.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from flowforge_contracts.protocol import ExecuteRequest, ExecuteResult

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge.application.ports import NodeRunner, PluginHost
    from flowforge.domain.ids import PluginId
    from flowforge_contracts.capability import CapabilityManifest, CredentialRequirement
    from flowforge_sdk import NodeContext, NodeManifest, NodeResult


@dataclass(frozen=True, slots=True)
class PluginBinding:
    """A live plugin binding usable for dispatch.

    Attributes:
        plugin_id: The plugin that owns the binding.
        manifest: The capability the plugin exposes.
        host: The host hosting the plugin, or ``None`` for in-process
            bindings that dispatch to an SDK runner directly.
    """

    plugin_id: PluginId
    manifest: CapabilityManifest
    host: PluginHost | None


class _HostRunner:
    """Host-backed :class:`NodeRunner` adapter.

    Lets the registry satisfy the ``NodeRunner`` port for bindings hosted
    behind a :class:`PluginHost` (typically out-of-process): :meth:`run`
    translates the SDK :class:`NodeContext` into an
    :class:`~flowforge_contracts.protocol.ExecuteRequest`, forwards it to the
    host, and maps the returned
    :class:`~flowforge_contracts.protocol.ExecuteResult` back into an SDK
    :class:`NodeResult`.
    """

    def __init__(
        self,
        *,
        plugin_id: PluginId,
        host: PluginHost,
        node_type: str,
        manifest: NodeManifest,
    ) -> None:
        self._plugin_id = plugin_id
        self._host = host
        self._node_type = node_type
        self.manifest = manifest

    async def run(self, context: NodeContext) -> NodeResult:
        from flowforge_sdk import NodeResult

        request = ExecuteRequest(
            node_type=self._node_type,
            inputs=context.inputs,
            execution_id=str(context.execution_id),
            config=context.config,
            credentials=context.credentials,
            trace_id=str(context.workflow_id),
        )
        result = await self._host.execute(self._plugin_id, request)
        if result.ok:
            return NodeResult.success(result.outputs)
        detail = result.error or (
            f"{result.error_code.value} execution failed" if result.error_code else "node failed"
        )
        return NodeResult.failure(detail)


class CapabilityRegistry:
    """Maps capability ids and node types to :class:`PluginBinding` objects.

    A capability may be bound once per id, and each of its node types must be
    globally unique across all bound plugins. Every bound node type resolves
    to a :class:`NodeRunner`: the SDK runner itself for in-process bindings,
    or a host-backed adapter for bindings hosted behind a plugin host.
    """

    def __init__(self) -> None:
        self._by_id: dict[str, PluginBinding] = {}
        self._by_node_type: dict[str, PluginBinding] = {}
        self._runners: dict[str, NodeRunner] = {}

    def bind(
        self,
        plugin_id: PluginId,
        manifest: CapabilityManifest,
        host: PluginHost | None = None,
        *,
        runner: NodeRunner | None = None,
    ) -> None:
        """Bind *manifest* so its nodes become dispatchable.

        Pass exactly one of *host* or *runner*:

        * ``host``: the capability lives behind a :class:`PluginHost`
          (typically out-of-process). Each node type resolves to a
          host-backed adapter that dispatches through the host.
        * ``runner``: the capability runs in-process as an SDK
          :class:`NodeRunner`. *manifest* must declare exactly one node whose
          ``node_type`` matches ``runner.manifest.node_type``.

        Raises:
            ValueError: If neither or both of *host*/*runner* are given, the
                capability id or any node type is already bound, or a runner
                binding does not match the manifest's single node.

        Validation happens before any registry state changes: if this raises,
        the registry is left exactly as it was.
        """
        if (host is None) == (runner is None):
            raise ValueError("bind() requires exactly one of host or runner")
        if manifest.id in self._by_id:
            raise ValueError(f"capability {manifest.id!r} is already bound")
        if runner is not None:
            if len(manifest.nodes) != 1:
                raise ValueError(
                    "runner bindings require a manifest with exactly one node, "
                    f"got {len(manifest.nodes)}"
                )
            node = manifest.nodes[0]
            if node.node_type != runner.manifest.node_type:
                raise ValueError(
                    f"runner node type {runner.manifest.node_type!r} does not match "
                    f"manifest node {node.node_type!r}"
                )
        for node in manifest.nodes:
            if node.node_type in self._by_node_type:
                raise ValueError(
                    f"node type {node.node_type!r} is already provided by "
                    f"{self._by_node_type[node.node_type].manifest.id!r}"
                )
        binding = PluginBinding(plugin_id=plugin_id, manifest=manifest, host=host)
        for node in manifest.nodes:
            self._by_node_type[node.node_type] = binding
            if runner is not None:
                dispatch = runner
            else:
                assert host is not None
                from flowforge_sdk import NodeManifest

                dispatch = _HostRunner(
                    plugin_id=plugin_id,
                    host=host,
                    node_type=node.node_type,
                    manifest=NodeManifest.from_mapping(node.to_mapping()),
                )
            self._runners[node.node_type] = dispatch
        self._by_id[manifest.id] = binding

    def unbind(self, plugin_id: PluginId) -> None:
        """Remove every binding owned by *plugin_id*."""
        for capability_id, binding in list(self._by_id.items()):
            if binding.plugin_id == plugin_id:
                del self._by_id[capability_id]
                for node in binding.manifest.nodes:
                    self._by_node_type.pop(node.node_type, None)
                    self._runners.pop(node.node_type, None)

    def get(self, node_type: str) -> NodeRunner:
        """Return the runner registered for *node_type*.

        Raises:
            KeyError: If no bound plugin provides *node_type*.
        """
        try:
            return self._runners[node_type]
        except KeyError:
            raise KeyError(f"no plugin provides node type {node_type!r}") from None

    def __contains__(self, node_type: object) -> bool:
        """Return whether a runner is registered for *node_type*."""
        return node_type in self._runners

    def list(self) -> Sequence[NodeManifest]:
        """Return the manifest of every bound node type, in sorted order."""
        return tuple(
            self._runners[node_type].manifest for node_type in sorted(self._runners, key=str)
        )

    def requirements(self, node_type: str) -> Sequence[CredentialRequirement]:
        """Return the credential requirements declared for *node_type*.

        Delegates to the binding's :class:`NodeContract`; an unbound node type
        returns an empty sequence so credential resolution stays lenient.
        """
        binding = self._by_node_type.get(node_type)
        if binding is None:
            return ()
        for node in binding.manifest.nodes:
            if node.node_type == node_type:
                return node.required_credentials
        return ()

    async def execute(self, node_type: str, request: ExecuteRequest) -> ExecuteResult:
        """Dispatch *request* to the plugin that provides *node_type*.

        This is the thin ``CapabilityExecutor`` adapter over the registry: it
        resolves the binding and forwards the request to its plugin host.

        Raises:
            KeyError: If no bound plugin provides *node_type*.
            ValueError: If the node type is bound in-process (no plugin host).
        """
        binding = self.binding_for(node_type)
        if binding.host is None:
            raise ValueError(f"node type {node_type!r} is bound in-process and has no plugin host")
        return await binding.host.execute(binding.plugin_id, request)

    def host_for(self, node_type: str) -> PluginHost:
        """Return the host of the plugin providing *node_type*.

        Raises:
            KeyError: If no bound plugin provides *node_type*, or the binding
                is in-process without a plugin host.
        """
        binding = self.binding_for(node_type)
        if binding.host is None:
            raise KeyError(f"node type {node_type!r} is bound in-process without a plugin host")
        return binding.host

    def binding_for(self, node_type: str) -> PluginBinding:
        """Return the binding of the plugin providing *node_type*.

        Raises:
            KeyError: If no bound plugin provides *node_type*.
        """
        try:
            return self._by_node_type[node_type]
        except KeyError:
            raise KeyError(f"no plugin provides node type {node_type!r}") from None

    def capability(self, capability_id: str) -> PluginBinding | None:
        """Return the binding for *capability_id*, or ``None`` if unbound."""
        return self._by_id.get(capability_id)

    def bindings(self) -> Sequence[PluginBinding]:
        """Return every binding, ordered by capability id."""
        return tuple(self._by_id[key] for key in sorted(self._by_id, key=str))

    def node_types(self) -> Sequence[str]:
        """Return every dispatchable node type, in sorted order."""
        return tuple(sorted(self._by_node_type, key=str))
