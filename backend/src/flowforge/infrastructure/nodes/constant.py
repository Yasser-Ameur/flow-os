"""The ``core.constant`` node: emits a fixed value configured on the node.

Useful for seeding pipelines with static data, feeding defaults into branches,
and keeping graphs deterministic while authoring. When the configured value is
an object, its fields are emitted directly as the node's outputs; any other
value is emitted under the ``value`` output key.
"""

from __future__ import annotations

from collections.abc import Mapping

from flowforge_sdk import BaseNode, NodeContext, NodeEffect, NodeManifest, NodeResult


class ConstantNode(BaseNode):
    """Emits the configured ``value`` as the node's output."""

    manifest = NodeManifest(
        node_type="core.constant",
        display_name="Constant",
        description="Emits a fixed value configured on the node.",
        category="core",
        icon="constant",
        version="1.0.0",
        output_keys=("value",),
        config_schema={
            "value": {
                "type": "object",
                "description": "The value to emit as the node's output.",
            }
        },
        effect=NodeEffect.PURE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        value = context.config.get("value")
        if isinstance(value, Mapping):
            return NodeResult.success({str(key): item for key, item in value.items()})
        return NodeResult.success({"value": value})
