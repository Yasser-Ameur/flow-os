"""FlowOS plugin SDK package.

Third-party plugins implement :class:`BaseNode` and are discovered by the core
via ``importlib.metadata`` entry points. This package has no runtime
dependencies and never imports core modules.

The distribution name (``flowforge-sdk``) and import path (``flowforge_sdk``)
are retained for backwards compatibility with existing plugins; the product
itself is branded FlowOS.
"""

from __future__ import annotations

from flowforge_sdk.node import (
    ALLOWED_URL_SCHEMES,
    RUNTIME_IN_PROCESS,
    RUNTIME_PROCESS,
    RUNTIME_REMOTE,
    BaseNode,
    CredentialRequirementSpec,
    NodeContext,
    NodeEffect,
    NodeManifest,
    NodeOutcome,
    NodeResult,
    PluginPermission,
    capability_manifest,
    resolve_endpoint,
)

__all__ = [
    "ALLOWED_URL_SCHEMES",
    "RUNTIME_IN_PROCESS",
    "RUNTIME_PROCESS",
    "RUNTIME_REMOTE",
    "BaseNode",
    "CredentialRequirementSpec",
    "NodeContext",
    "NodeEffect",
    "NodeManifest",
    "NodeOutcome",
    "NodeResult",
    "PluginPermission",
    "capability_manifest",
    "resolve_endpoint",
]

__version__ = "0.1.0"
