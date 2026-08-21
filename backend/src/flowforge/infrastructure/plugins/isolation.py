"""Capability-scoped plugin runtimes.

This module is the mechanism that makes plugin isolation *real* rather than
"a subprocess exists". A plugin runtime is always scoped to exactly one
installed distribution and exactly one capability that distribution publishes:

* the **distribution** is the identity boundary — only entry points published
  by that distribution are ever loaded, so an unrelated plugin installed in
  the same environment is never imported, never registered, and never
  reachable;
* the **capability manifest** is the contract — only node types the manifest
  declares are served, so the manifest a host validated and the nodes the
  runtime actually exposes cannot diverge.

Both halves are reconciled at load time by :func:`load_capability_runtime`:
a manifest that declares a node the distribution does not implement fails
closed with :class:`PluginIsolationError`, and an implemented node the
manifest does not declare is simply not served. The result is a
:class:`CapabilityNodeRegistry` — a
:class:`~flowforge.application.ports.NodeRegistry` that can only ever resolve
that one capability's nodes.

The same loader backs both hosting modes, so an in-process plugin and an
out-of-process plugin are isolated by identical rules.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from importlib.metadata import Distribution, EntryPoint, PackageNotFoundError, distribution
from typing import TYPE_CHECKING

from flowforge.domain.policies import NodeEffect, node_effect_from_wire
from flowforge_contracts.capability import CapabilityManifest

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge.application.ports import NodeRunner
    from flowforge_contracts.capability import CredentialRequirement
    from flowforge_sdk import NodeManifest

logger = logging.getLogger(__name__)

#: Entry point group a distribution publishes its capability manifests under.
CAPABILITY_GROUP = "flowforge.capabilities"

#: Entry point group a distribution publishes its node implementations under.
NODE_GROUP = "flowforge.nodes"


class PluginIsolationError(Exception):
    """Raised when a plugin's declared capability and its runtime disagree.

    Raised at load time — before any node can execute — so a plugin whose
    manifest promises nodes it cannot serve fails the deployment instead of
    failing an execution later.
    """


class CapabilityNodeRegistry:
    """A :class:`NodeRegistry` scoped to a single capability's node types.

    The registry is built from a validated
    :class:`~flowforge_contracts.capability.CapabilityManifest` and the
    runners its own distribution provides. Node types outside the manifest are
    not resolvable, so a plugin runtime backed by this registry cannot execute
    a node it does not own.

    Args:
        manifest: The capability whose nodes this registry serves.
        runners: Runner per node type; must cover every node the manifest
            declares.
    """

    def __init__(
        self,
        manifest: CapabilityManifest,
        runners: Mapping[str, NodeRunner],
    ) -> None:
        missing = sorted(node.node_type for node in manifest.nodes if node.node_type not in runners)
        if missing:
            raise PluginIsolationError(
                f"capability {manifest.id!r} declares node type(s) {missing} "
                "that its distribution does not implement"
            )
        self._manifest = manifest
        self._runners = {node.node_type: runners[node.node_type] for node in manifest.nodes}
        self._contracts = {node.node_type: node for node in manifest.nodes}

    @property
    def manifest(self) -> CapabilityManifest:
        """Return the capability manifest this registry is scoped to."""
        return self._manifest

    def get(self, node_type: str) -> NodeRunner:
        """Return the runner for *node_type*.

        Raises:
            KeyError: If this capability does not declare *node_type*.
        """
        try:
            return self._runners[node_type]
        except KeyError:
            raise KeyError(
                f"node type {node_type!r} is not provided by capability {self._manifest.id!r}"
            ) from None

    def __contains__(self, node_type: object) -> bool:
        """Return whether this capability declares *node_type*."""
        return node_type in self._runners

    def list(self) -> Sequence[NodeManifest]:
        """Return the SDK manifest of every node this capability serves."""
        return tuple(self._runners[node_type].manifest for node_type in sorted(self._runners))

    def requirements(self, node_type: str) -> Sequence[CredentialRequirement]:
        """Return the credential requirements declared for *node_type*."""
        contract = self._contracts.get(node_type)
        return contract.required_credentials if contract is not None else ()

    def effect(self, node_type: str) -> NodeEffect:
        """Return the effect declared for *node_type*, or ``UNSAFE`` if unknown."""
        contract = self._contracts.get(node_type)
        if contract is None:
            return NodeEffect.UNSAFE
        return node_effect_from_wire(contract.effect)


@dataclass(frozen=True, slots=True)
class CapabilityRuntime:
    """A capability manifest paired with the registry that serves it."""

    manifest: CapabilityManifest
    registry: CapabilityNodeRegistry


def coerce_manifest(value: object, *, source: str) -> CapabilityManifest:
    """Turn an entry-point value into a manifest.

    Plugins may publish a :class:`CapabilityManifest`, a JSON-like mapping, or
    a zero-argument callable returning either.

    Raises:
        PluginIsolationError: If *value* is not a capability manifest.
    """
    if isinstance(value, CapabilityManifest):
        return value
    if isinstance(value, Mapping):
        try:
            return CapabilityManifest.from_mapping(value)
        except ValueError as exc:
            raise PluginIsolationError(f"{source} published an invalid manifest: {exc}") from None
    if callable(value):
        try:
            produced = value()
        except Exception as exc:
            raise PluginIsolationError(f"{source} manifest factory failed: {exc}") from None
        return coerce_manifest(produced, source=source)
    to_mapping = getattr(value, "to_mapping", None)
    if callable(to_mapping):
        try:
            produced = to_mapping()
        except Exception as exc:
            raise PluginIsolationError(f"{source} manifest serialization failed: {exc}") from None
        return coerce_manifest(produced, source=source)
    raise PluginIsolationError(f"{source} did not resolve to a capability manifest")


def _resolve_distribution(name: str) -> Distribution:
    try:
        return distribution(name)
    except PackageNotFoundError:
        raise PluginIsolationError(f"plugin distribution {name!r} is not installed") from None


def _select(dist: Distribution, group: str) -> tuple[EntryPoint, ...]:
    return tuple(dist.entry_points.select(group=group))


def load_manifests(
    distribution_name: str,
    *,
    capability_group: str = CAPABILITY_GROUP,
) -> tuple[CapabilityManifest, ...]:
    """Return every capability manifest published by one installed distribution.

    Only entry points belonging to *distribution_name* are loaded, so no other
    installed plugin is imported as a side effect.

    Raises:
        PluginIsolationError: If the distribution is not installed or an entry
            point does not resolve to a capability manifest.
    """
    dist = _resolve_distribution(distribution_name)
    manifests: list[CapabilityManifest] = []
    for entry_point in _select(dist, capability_group):
        source = f"plugin {distribution_name!r} entry point {entry_point.name!r}"
        try:
            value = entry_point.load()
        except Exception as exc:
            raise PluginIsolationError(f"{source} failed to load: {exc}") from None
        manifests.append(coerce_manifest(value, source=source))
    return tuple(manifests)


def load_capability_runtime(
    distribution_name: str,
    capability_id: str,
    *,
    capability_group: str = CAPABILITY_GROUP,
    node_group: str = NODE_GROUP,
) -> CapabilityRuntime:
    """Load the runtime for one capability of one installed distribution.

    The distribution's own ``flowforge.capabilities`` entry points are resolved
    to find *capability_id*, then its own ``flowforge.nodes`` entry points are
    loaded and filtered down to the node types that capability declares. Entry
    points from every other installed distribution are ignored entirely.

    Args:
        distribution_name: Name of the installed distribution that publishes
            the capability.
        capability_id: Dotted id of the capability to serve.
        capability_group: Entry point group carrying capability manifests.
        node_group: Entry point group carrying node implementations.

    Returns:
        The manifest and a registry scoped to exactly its node types.

    Raises:
        PluginIsolationError: If the distribution is not installed, does not
            publish *capability_id*, publishes it more than once, or declares a
            node type it does not implement.
    """
    dist = _resolve_distribution(distribution_name)
    matches = [
        manifest
        for manifest in load_manifests(distribution_name, capability_group=capability_group)
        if manifest.id == capability_id
    ]
    if not matches:
        raise PluginIsolationError(
            f"plugin distribution {distribution_name!r} does not publish "
            f"capability {capability_id!r}"
        )
    if len(matches) > 1:
        raise PluginIsolationError(
            f"plugin distribution {distribution_name!r} publishes capability "
            f"{capability_id!r} more than once"
        )
    manifest = matches[0]
    declared = {node.node_type for node in manifest.nodes}
    runners = _load_runners(dist, node_group, declared, capability_id=capability_id)
    return CapabilityRuntime(manifest=manifest, registry=CapabilityNodeRegistry(manifest, runners))


def _load_runners(
    dist: Distribution,
    node_group: str,
    declared: frozenset[str] | set[str],
    *,
    capability_id: str,
) -> dict[str, NodeRunner]:
    """Instantiate the distribution's node runners for the declared node types."""
    runners: dict[str, NodeRunner] = {}
    for entry_point in _select(dist, node_group):
        source = f"capability {capability_id!r} entry point {entry_point.name!r}"
        try:
            node_cls = entry_point.load()
        except Exception as exc:
            raise PluginIsolationError(f"{source} failed to load: {exc}") from None
        manifest = getattr(node_cls, "manifest", None)
        node_type = getattr(manifest, "node_type", None)
        if not isinstance(node_type, str) or not node_type:
            raise PluginIsolationError(f"{source} does not expose a NodeManifest")
        if node_type not in declared:
            logger.debug(
                "capability %s: node type %s is implemented but not declared; not served",
                capability_id,
                node_type,
            )
            continue
        if node_type in runners:
            raise PluginIsolationError(
                f"capability {capability_id!r} implements node type {node_type!r} twice"
            )
        try:
            runners[node_type] = node_cls()
        except Exception as exc:
            raise PluginIsolationError(f"{source} could not be instantiated: {exc}") from None
    return runners


def capability_distributions(*, capability_group: str = CAPABILITY_GROUP) -> frozenset[str]:
    """Return the names of installed distributions that publish a capability.

    Reads packaging metadata only — no plugin module is imported — so the
    composition root can cheaply decide which ``flowforge.nodes`` entry points
    belong to a lifecycle-managed capability plugin and which are plain
    built-in nodes.
    """
    from importlib.metadata import entry_points

    names: set[str] = set()
    for entry_point in entry_points().select(group=capability_group):
        dist = entry_point.dist
        if dist is not None and dist.name:
            names.add(dist.name)
    return frozenset(names)
