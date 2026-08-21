"""The ``core.noop`` node: echoes its inputs without performing work.

Useful as a pass-through for pipeline wiring, a placeholder during workflow
authoring, and as the reference implementation for plugin authors.
"""

from __future__ import annotations

from flowforge_sdk import BaseNode, NodeContext, NodeEffect, NodeManifest, NodeResult


class NoopNode(BaseNode):
    """Passes all received inputs through unchanged."""

    manifest = NodeManifest(
        node_type="core.noop",
        display_name="No-op",
        description="Passes inputs through without performing any work.",
        category="core",
        icon="noop",
        version="1.0.0",
        effect=NodeEffect.PURE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success(dict(context.inputs))
