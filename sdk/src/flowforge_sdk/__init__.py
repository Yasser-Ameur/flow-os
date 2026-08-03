"""FlowForge plugin SDK package.

Third-party plugins implement :class:`BaseNode` and are discovered by the core
via ``importlib.metadata`` entry points. This package has no runtime
dependencies and never imports core modules.
"""

from __future__ import annotations

from flowforge_sdk.node import BaseNode, NodeContext, NodeManifest, NodeOutcome, NodeResult

__all__ = [
    "BaseNode",
    "NodeContext",
    "NodeManifest",
    "NodeOutcome",
    "NodeResult",
]

__version__ = "0.1.0"
