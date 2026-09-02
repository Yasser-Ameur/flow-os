"""Reference FlowOS node plugins.

These two nodes demonstrate the patterns every plugin follows: a frozen
``NodeManifest``, config/input validation that returns ``NodeResult.failure``
on bad input, and a stateless async ``run``.

Install this package into the backend environment, restart the API, and the
nodes appear under ``GET /nodes`` as ``flowos.demo.sum`` and
``flowos.demo.uppercase``. See ``docs/sdk.md`` for the full guide.
"""

from __future__ import annotations

from collections.abc import Mapping

from flowforge_sdk import BaseNode, NodeContext, NodeEffect, NodeManifest, NodeResult


class SumNode(BaseNode):
    """Sums a list of numbers from the run payload."""

    manifest = NodeManifest(
        node_type="flowos.demo.sum",
        display_name="Sum",
        description="Sums a list of numbers from the run payload.",
        category="demo",
        icon="sum",
        version="1.0.0",
        input_keys=("numbers",),
        output_keys=("total",),
        config_schema={
            "input_key": {
                "type": "string",
                "description": "Payload key holding the list of numbers.",
            }
        },
        # Arithmetic over the run payload.
        effect=NodeEffect.PURE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        key = context.config.get("input_key")
        if not isinstance(key, str) or not key.strip():
            return NodeResult.failure("config key 'input_key' must be a non-empty string")
        values = context.workflow_inputs.get(key)
        if not isinstance(values, list) or not values:
            return NodeResult.failure(f"payload key {key!r} must be a non-empty list")
        for value in values:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                return NodeResult.failure(f"payload list must contain only numbers, got {value!r}")
        return NodeResult.success({"total": sum(values)})


class WaitNode(BaseNode):
    """Pauses the run until resumed with an external payload.

    Demonstrates that ``NodeResult.suspend()`` behaves identically whether a
    node runs in-process or, as this reference plugin does, in a separate OS
    process: the host must report the pause as a pause, not as a completed
    result with empty outputs.
    """

    manifest = NodeManifest(
        node_type="flowos.demo.wait",
        display_name="Wait",
        description="Pauses the run here until resumed with a payload.",
        category="demo",
        icon="wait",
        version="1.0.0",
        effect=NodeEffect.PURE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.suspend(reason="demo pause")


class UppercaseNode(BaseNode):
    """Uppercases a string delivered through an upstream output."""

    manifest = NodeManifest(
        node_type="flowos.demo.uppercase",
        display_name="Uppercase",
        description="Uppercases a string from the merged upstream inputs.",
        category="demo",
        icon="uppercase",
        version="1.0.0",
        input_keys=("text",),
        output_keys=("text",),
        config_schema={
            "input_key": {
                "type": "string",
                "description": "Input field to uppercase; defaults to 'text'.",
            }
        },
        # String transformation of its inputs.
        effect=NodeEffect.PURE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        key = context.config.get("input_key", "text")
        if not isinstance(key, str) or not key.strip():
            return NodeResult.failure("config key 'input_key' must be a non-empty string")
        text = _find_text(context.inputs, key)
        if text is None:
            return NodeResult.failure(f"no string input found under key {key!r}")
        return NodeResult.success({"text": text.upper()})


def _find_text(inputs: Mapping[str, object], key: str) -> str | None:
    """Return the first string value found for *key* across upstream outputs."""
    for value in inputs.values():
        if isinstance(value, Mapping):
            nested = value.get(key)
            if isinstance(nested, str):
                return nested
        elif isinstance(value, str) and key == "text":
            return value
    return None
