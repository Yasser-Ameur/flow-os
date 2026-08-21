"""Bridge built-in nodes into the capability registry.

:class:`~flowforge.infrastructure.registry.EntryPointNodeRegistry` keeps a
single lazy loader for the ``flowforge.nodes`` entry points (the built-in/core
node ecosystem). This module adapts those SDK node runners into the
authoritative :class:`CapabilityRegistry` as in-process bindings, so the
executor resolves built-in nodes through the same registry that plugin nodes
land in. Registration happens once, at composition time; the entry-point
registry itself remains a discovery source, never a second execution
authority.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING
from uuid import NAMESPACE_OID, uuid5

from flowforge.domain.ids import PluginId
from flowforge_contracts.capability import CapabilityManifest, NodeContract

if TYPE_CHECKING:
    from flowforge.application.ports import NodeRegistry
    from flowforge.infrastructure.plugins.registry import CapabilityRegistry
    from flowforge_sdk import NodeManifest

logger = logging.getLogger(__name__)


class NodeBindingError(Exception):
    """Raised when an entry-point node type cannot be registered.

    Deliberately fatal: an ambiguous or unadaptable node registration means
    the deployment does not provide what its installed packages claim, and
    starting anyway would hide that from the operator.
    """


def bind_entry_point_nodes(target: CapabilityRegistry, source: NodeRegistry) -> int:
    """Bind every node discovered through *source* into *target*.

    Each entry-point node becomes a single-node in-process capability derived
    from its SDK :class:`~flowforge_sdk.NodeManifest` via
    :meth:`NodeContract.from_manifest`.

    Binding **fails closed**: a node type that cannot be bound — because
    another installed distribution already claims it, or because its manifest
    cannot be adapted — aborts the whole pass. A silently dropped node type
    would mean the running service quietly disagrees with what is installed,
    and every workflow using that node would fail at execution time with a
    confusing "unknown node type" instead of at startup with the real reason.

    Args:
        target: The capability registry to populate.
        source: A node registry exposing the entry-point runners (typically an
            :class:`~flowforge.infrastructure.registry.EntryPointNodeRegistry`).

    Returns:
        The number of node types bound.

    Raises:
        NodeBindingError: If any node type cannot be bound.
    """
    bound = 0
    for manifest in source.list():
        runner = source.get(manifest.node_type)
        try:
            target.bind(
                plugin_id=PluginId(uuid5(NAMESPACE_OID, f"entry:{manifest.node_type}")),
                manifest=_capability_for(runner.manifest),
                runner=runner,
            )
        except ValueError as exc:
            raise NodeBindingError(
                f"cannot register built-in node type {manifest.node_type!r}: {exc}"
            ) from None
        bound += 1
    logger.info("Bound %d entry-point node type(s)", bound)
    return bound


def _capability_for(manifest: NodeManifest) -> CapabilityManifest:
    """Derive a single-node in-process capability from an SDK node manifest."""
    namespace = manifest.node_type.partition(".")[0]
    if not namespace:
        namespace = manifest.node_type
    return CapabilityManifest(
        id=manifest.node_type,
        namespace=namespace,
        display_name=manifest.display_name,
        version=manifest.version,
        description=manifest.description,
        nodes=(NodeContract.from_manifest(manifest),),
    )
