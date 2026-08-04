"""FlowForge Contracts — language-neutral execution contracts for the platform.

Every public type in this package is stable and versioned: the JSON
representation of a type is its public contract, and backwards-compatible
changes are guaranteed within a schema version. The types are:

* :mod:`~flowforge_contracts.capability` — manifests and node contracts.
* :mod:`~flowforge_contracts.artifact` — artifact descriptors.
* :mod:`~flowforge_contracts.events` — structured plugin events.
* :mod:`~flowforge_contracts.protocol` — the wire protocol.
* :mod:`~flowforge_contracts.schemas` — JSON Schema definitions.
* :mod:`~flowforge_contracts._wire` — JSON encoding helpers.
"""

from __future__ import annotations

from flowforge_contracts.artifact import Artifact, ArtifactKind
from flowforge_contracts.capability import (
    CapabilityManifest,
    CredentialRequirement,
    NodeContract,
    RuntimeKind,
)
from flowforge_contracts.events import (
    EventKind,
    EventSeverity,
    PluginEvent,
    Progress,
)
from flowforge_contracts.protocol import (
    PROTOCOL_VERSION,
    ErrorCode,
    ExecutionStatus,
    HandshakeResult,
    Heartbeat,
    NotificationType,
    ProtocolCapabilities,
    RpcMethod,
)

__all__ = [
    "PROTOCOL_VERSION",
    "Artifact",
    "ArtifactKind",
    "CapabilityManifest",
    "CredentialRequirement",
    "ErrorCode",
    "EventKind",
    "EventSeverity",
    "ExecutionStatus",
    "HandshakeResult",
    "Heartbeat",
    "NodeContract",
    "NotificationType",
    "PluginEvent",
    "Progress",
    "ProtocolCapabilities",
    "RpcMethod",
    "RuntimeKind",
]
