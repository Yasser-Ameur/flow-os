"""The ``core.fail`` node: always fails with a configured message.

Mostly a tool for authoring: it lets you exercise retry, error, and timeout
handling, and gives you a place to deliberately terminate a workflow.
"""

from __future__ import annotations

from flowforge_sdk import BaseNode, NodeContext, NodeEffect, NodeManifest, NodeResult


class FailNode(BaseNode):
    """Fails the node (and, without retries, the execution) with ``message``."""

    manifest = NodeManifest(
        node_type="core.fail",
        display_name="Fail",
        description="Always fails the node with a configured message.",
        category="core",
        icon="fail",
        version="1.0.0",
        config_schema={
            "message": {
                "type": "string",
                "description": "Error message surfaced on the failure.",
            }
        },
        effect=NodeEffect.PURE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        message = context.config.get("message")
        if not isinstance(message, str) or not message.strip():
            message = "node failed"
        return NodeResult.failure(message)
