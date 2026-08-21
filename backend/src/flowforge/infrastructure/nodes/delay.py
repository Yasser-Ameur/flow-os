"""The ``core.delay`` node: waits a configured number of seconds.

Passes all received inputs through unchanged after the delay (merged with the
workflow payload, so downstream nodes see the same field names they would if
the delay node were absent), making it safe to insert anywhere to pace a
pipeline or to exercise timeout handling.
"""

from __future__ import annotations

import asyncio

from flowforge.infrastructure.nodes._common import merge_inputs
from flowforge_sdk import BaseNode, NodeContext, NodeEffect, NodeManifest, NodeResult


class DelayNode(BaseNode):
    """Sleeps for ``seconds`` (default zero) and then passes inputs through."""

    manifest = NodeManifest(
        node_type="core.delay",
        display_name="Delay",
        description="Waits a configured number of seconds, then passes inputs through.",
        category="core",
        icon="delay",
        version="1.0.0",
        output_keys=("*",),
        config_schema={
            "seconds": {
                "type": "number",
                "minimum": 0,
                "description": "How many seconds to wait before continuing.",
            }
        },
        effect=NodeEffect.PURE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        seconds = context.config.get("seconds", 0)
        if isinstance(seconds, bool) or not isinstance(seconds, (int, float)):
            return NodeResult.failure("config key 'seconds' must be a number")
        delay = max(0, seconds)
        if delay > 0:
            await asyncio.sleep(delay)
        return NodeResult.success(merge_inputs(context.inputs, context.workflow_inputs))
