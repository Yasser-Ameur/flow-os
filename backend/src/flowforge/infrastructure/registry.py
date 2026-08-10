"""Entry-point based :class:`NodeRegistry` implementation.

Plugins register a ``flowforge.nodes`` entry point whose value is a dotted path
to a :class:`flowforge_sdk.BaseNode` subclass. The registry loads every entry
point once, keys runners by the manifest's ``node_type``, and caches a single
instance per type. Discovery is lazy: nothing is imported until the registry is
first queried.
"""

from __future__ import annotations

from importlib.metadata import entry_points
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from flowforge.application.ports import NodeRunner
    from flowforge_sdk import NodeManifest

_ENTRY_POINT_GROUP = "flowforge.nodes"


class EntryPointNodeRegistry:
    """Resolve node types to runners discovered via Python entry points.

    Args:
        group: Entry point group used for node discovery. Overridable so a
            deployment can use a custom plugin set.
    """

    def __init__(self, *, group: str = _ENTRY_POINT_GROUP) -> None:
        self._group = group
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

    def requirements(self, node_type: str) -> tuple[()]:
        """Return an empty credential requirement list.

        SDK ``NodeManifest`` values carry no ``required_credentials``, so
        entry-point nodes never declare credentials; the authoritative
        capability registry supplies requirements for hosted plugins.
        """
        return ()

    def _ensure_loaded(self) -> None:
        if self._loaded:
            return
        for entry_point in entry_points().select(group=self._group):
            node_cls = entry_point.load()
            manifest = getattr(node_cls, "manifest", None)
            if manifest is None:
                raise TypeError(f"entry point {entry_point.name!r} does not expose a NodeManifest")
            node_type = manifest.node_type
            if node_type in self._runners:
                raise ValueError(f"node type {node_type!r} registered by multiple plugins")
            self._runners[node_type] = node_cls()
        self._loaded = True
