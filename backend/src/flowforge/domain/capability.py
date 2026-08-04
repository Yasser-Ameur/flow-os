"""Capability identity — the domain's view of a loaded capability.

A capability is a named, versioned bundle of node types that the platform can
route work to. This module defines the **identity model** the domain uses to
reason about capabilities: what they are, which node types they provide, and
which protocol they speak.

:func:`CapabilityIdentity` is created by the application layer from a
:class:`~flowforge_contracts.capability.CapabilityManifest` at plugin load
time. The domain never imports the contracts package — it describes
capabilities in its own terms and trusts the application layer to translate.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

    from flowforge.domain.ids import CapabilityId


@dataclass(frozen=True, slots=True)
class CapabilityIdentity:
    """The platform's domain representation of a loaded capability.

    A capability is a named, versioned bundle of node types that the platform
    routes work to. ``CapabilityIdentity`` is a lightweight read-only snapshot
    of the identity the platform needs to resolve, dispatch, and discover
    capabilities. The application layer constructs it from the richer
    :class:`~flowforge_contracts.capability.CapabilityManifest` at load time.

    Attributes:
        id: Globally unique dotted identifier (for example ``"mini.google"``).
        namespace: Top-level namespace the capability owns.
        display_name: Human-readable name shown in editors and dashboards.
        version: Semver-ish version of this capability.
        description: One-line summary.
        author: Publisher of the capability.
        node_types: The node type keys this capability provides. Every key
            must be in ``"{namespace}.{name}"`` format.
        tags: Free-form tags for discovery and search.
        categories: Editor palette groupings.
        min_protocol_version: Oldest plugin protocol version this capability
            accepts.
        extra: Forward-compat fields from newer manifest versions that the
            domain does not yet know about.
    """

    id: CapabilityId
    namespace: str
    display_name: str
    version: str
    description: str = ""
    author: str = ""
    node_types: frozenset[str] = field(default_factory=frozenset)
    tags: frozenset[str] = field(default_factory=frozenset)
    categories: frozenset[str] = field(default_factory=frozenset)
    min_protocol_version: str = "1.0"
    extra: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.id.strip():
            raise ValueError("id must not be blank")
        if not self.namespace.strip():
            raise ValueError("namespace must not be blank")
        if not self.display_name.strip():
            raise ValueError("display_name must not be blank")
        if not self.version.strip():
            raise ValueError("version must not be blank")
        if not self.min_protocol_version.strip():
            raise ValueError("min_protocol_version must not be blank")
        object.__setattr__(self, "node_types", frozenset(self.node_types))
        object.__setattr__(self, "tags", frozenset(self.tags))
        object.__setattr__(self, "categories", frozenset(self.categories))
        object.__setattr__(self, "extra", MappingProxyType(dict(self.extra)))

    def provides_node(self, node_type: str) -> bool:
        """Return ``True`` if this capability provides *node_type*."""
        return node_type in self.node_types
