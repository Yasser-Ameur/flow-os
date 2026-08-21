"""Entry-point based :class:`NodeRegistry` implementation.

Distributions register a ``flowforge.nodes`` entry point whose value is a
dotted path to a :class:`flowforge_sdk.BaseNode` subclass. The registry loads
every entry point once, keys runners by the manifest's ``node_type``, and
caches a single instance per type. Discovery is lazy: nothing is imported until
the registry is first queried.

This is the *simple* node path — the one built-in core nodes use and the one a
small third-party package can use without publishing a capability manifest. It
is a discovery source only: the authoritative execution registry is
:class:`~flowforge.infrastructure.plugins.registry.CapabilityRegistry`, which
these runners are bound into at composition time.

A distribution that publishes a ``flowforge.capabilities`` manifest is managed
by the plugin lifecycle instead — discovered, validated, started, isolated, and
bound as a capability. Such distributions are excluded here (see
``exclude_distributions``) so the two mechanisms compose rather than race to
claim the same node types.
"""

from __future__ import annotations

from importlib.metadata import entry_points
from typing import TYPE_CHECKING

from flowforge.domain.policies import NodeEffect, node_effect_from_wire

if TYPE_CHECKING:
    from collections.abc import Collection, Sequence

    from flowforge.application.ports import NodeRunner
    from flowforge_contracts.capability import CredentialRequirement
    from flowforge_sdk import NodeManifest

_ENTRY_POINT_GROUP = "flowforge.nodes"


class EntryPointNodeRegistry:
    """Resolve node types to runners discovered via Python entry points.

    Args:
        group: Entry point group used for node discovery. Overridable so a
            deployment can use a custom plugin set.
        exclude_distributions: Names of installed distributions to skip,
            typically those managed as capability plugins. Skipping is decided
            from packaging metadata alone, so an excluded distribution is never
            imported.
    """

    def __init__(
        self,
        *,
        group: str = _ENTRY_POINT_GROUP,
        exclude_distributions: Collection[str] = (),
    ) -> None:
        self._group = group
        self._excluded = frozenset(exclude_distributions)
        self._runners: dict[str, NodeRunner] = {}
        self._loaded = False

    def get(self, node_type: str) -> NodeRunner:
        """Return the runner registered for ``node_type``.

        Raises:
            KeyError: If no plugin registers ``node_type``.
            TypeError: If an entry point does not resolve to a node class with
                a :class:`~flowforge_sdk.NodeManifest`.
            ValueError: If two entry points register the same ``node_type``.
        """
        self._ensure_loaded()
        return self._runners[node_type]

    def __contains__(self, node_type: object) -> bool:
        self._ensure_loaded()
        return node_type in self._runners

    def list(self) -> list[NodeManifest]:
        """Return the manifest of every registered node type, sorted by type."""
        self._ensure_loaded()
        return [
            runner.manifest
            for runner in sorted(
                self._runners.values(),
                key=lambda runner: runner.manifest.node_type,
            )
        ]

    def requirements(self, node_type: str) -> Sequence[CredentialRequirement]:
        """Return the credential requirements declared for ``node_type``.

        Adapted from the node's own :class:`~flowforge_sdk.NodeManifest`, which
        carries ``required_credentials``. Returning an empty sequence for a
        node that actually declares credentials would silently disable
        credential injection and push nodes onto their plaintext fallbacks, so
        the requirements are read here rather than assumed absent.

        An unknown node type returns an empty sequence so discovery stays
        lenient.
        """
        from flowforge_contracts.capability import CredentialRequirement

        self._ensure_loaded()
        runner = self._runners.get(node_type)
        if runner is None:
            return ()
        return tuple(
            CredentialRequirement(
                name=spec.name,
                credential_type=spec.credential_type,
                purpose=spec.purpose,
                scopes=spec.scopes,
                optional=spec.optional,
            )
            for spec in runner.manifest.required_credentials
        )

    def effect(self, node_type: str) -> NodeEffect:
        """Return the effect declared on the node's own manifest.

        An unknown node type reports ``UNSAFE``: not knowing what a node does
        must never be read as "safe to run twice".
        """
        self._ensure_loaded()
        runner = self._runners.get(node_type)
        if runner is None:
            return NodeEffect.UNSAFE
        return node_effect_from_wire(getattr(runner.manifest, "effect", None))

    def _ensure_loaded(self) -> None:
        if self._loaded:
            return
        for entry_point in entry_points().select(group=self._group):
            dist = entry_point.dist
            if dist is not None and dist.name in self._excluded:
                continue
            node_cls = entry_point.load()
            manifest = getattr(node_cls, "manifest", None)
            if manifest is None:
                raise TypeError(f"entry point {entry_point.name!r} does not expose a NodeManifest")
            node_type = manifest.node_type
            if node_type in self._runners:
                raise ValueError(f"node type {node_type!r} registered by multiple plugins")
            self._runners[node_type] = node_cls()
        self._loaded = True
