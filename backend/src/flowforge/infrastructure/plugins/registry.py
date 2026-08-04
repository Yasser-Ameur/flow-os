"""Capability routing registry.

:class:`CapabilityRegistry` maps capability ids and node types to the plugin
sessions that provide them, so the executor can route an ``execute`` request
for a node type to the right plugin host. It is the infrastructure counterpart
of the application layer's lifecycle registry: the application layer decides
*which* plugins to start and their lifecycle state; this registry remembers
*where* a node type lives for dispatch.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge.application.ports import PluginHost
    from flowforge.domain.ids import PluginId
    from flowforge_contracts.capability import CapabilityManifest


@dataclass(frozen=True, slots=True)
class PluginBinding:
    """A live plugin binding usable for dispatch."""

    plugin_id: PluginId
    manifest: CapabilityManifest
    host: PluginHost


class CapabilityRegistry:
    """Maps capability ids and node types to :class:`PluginBinding` objects.

    A capability may be bound once per id, and each of its node types must be
    globally unique across all bound plugins.
    """

    def __init__(self) -> None:
        self._by_id: dict[str, PluginBinding] = {}
        self._by_node_type: dict[str, PluginBinding] = {}

    def bind(self, plugin_id: PluginId, manifest: CapabilityManifest, host: PluginHost) -> None:
        """Bind *manifest* (hosted by *host*) so its nodes become dispatchable.

        Raises:
            ValueError: If the capability id or any node type is already bound.
        """
        if manifest.id in self._by_id:
            raise ValueError(f"capability {manifest.id!r} is already bound")
        binding = PluginBinding(plugin_id=plugin_id, manifest=manifest, host=host)
        for node in manifest.nodes:
            if node.node_type in self._by_node_type:
                raise ValueError(
                    f"node type {node.node_type!r} is already provided by "
                    f"{self._by_node_type[node.node_type].manifest.id!r}"
                )
            self._by_node_type[node.node_type] = binding
        self._by_id[manifest.id] = binding

    def unbind(self, plugin_id: PluginId) -> None:
        """Remove every binding owned by *plugin_id*."""
        for capability_id, binding in list(self._by_id.items()):
            if binding.plugin_id == plugin_id:
                del self._by_id[capability_id]
                for node in binding.manifest.nodes:
                    self._by_node_type.pop(node.node_type, None)

    def host_for(self, node_type: str) -> PluginHost:
        """Return the host of the plugin providing *node_type*.

        Raises:
            KeyError: If no bound plugin provides *node_type*.
        """
        try:
            return self._by_node_type[node_type].host
        except KeyError:
            raise KeyError(f"no plugin provides node type {node_type!r}") from None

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
