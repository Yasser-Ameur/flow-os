"""The ``core.set`` node: assembles a mapping of fields from run data.

This is n8n's Edit Fields (Set) node: config ``fields`` names the keys to
produce. Each string value (recursively, inside nested objects and arrays) is
rendered with the same ``$name`` / ``$path.to.value`` template syntax as
``core.template``, against the merged upstream inputs plus the workflow
payload — the engine's own ``{{ workflow.key }}`` config interpolation only
ever sees the run payload, so it cannot reach upstream node output, which is
the whole point of an Edit Fields node. Non-string values (numbers, booleans,
``null``) pass through unchanged. ``keep_inputs`` (default ``true``) merges
the upstream inputs and workflow payload underneath the configured fields, so
a workflow can add or override a few keys without re-declaring the rest.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from flowforge.application.expressions import ExpressionError
from flowforge.infrastructure.nodes._common import merge_inputs
from flowforge.infrastructure.nodes.template import render_template
from flowforge_sdk import BaseNode, NodeContext, NodeEffect, NodeManifest, NodeResult


class SetNode(BaseNode):
    """Emits the configured, rendered ``fields``, optionally layered over inputs."""

    manifest = NodeManifest(
        node_type="core.set",
        display_name="Set",
        description="Assembles a mapping of fields from configuration and upstream inputs, "
        "rendering $name / $path.to.value references the same way core.template does.",
        category="core",
        icon="set",
        version="1.0.0",
        output_keys=(),
        config_schema={
            "fields": {
                "type": "object",
                "description": "Keys to produce; each string value (including inside nested "
                "objects/arrays) may reference upstream data with $name or "
                "$path.to.value, escaping a literal $ as $$. Numbers, booleans, "
                "and null pass through unchanged.",
            },
            "keep_inputs": {
                "type": "boolean",
                "description": "Merge upstream inputs and the workflow payload "
                "underneath 'fields' (default true).",
            },
        },
        effect=NodeEffect.PURE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        raw_fields = context.config.get("fields", {})
        if not isinstance(raw_fields, Mapping):
            return NodeResult.failure("config key 'fields' must be an object")

        raw_keep_inputs = context.config.get("keep_inputs", True)
        if not isinstance(raw_keep_inputs, bool):
            return NodeResult.failure("config key 'keep_inputs' must be a boolean")

        merged = merge_inputs(context.inputs, context.workflow_inputs)
        scope: dict[str, object] = {
            **merged,
            "workflow": dict(context.workflow_inputs),
            "input": merged,
        }
        try:
            fields = {key: _render_value(item, scope) for key, item in raw_fields.items()}
        except (ValueError, ExpressionError) as exc:
            return NodeResult.failure(f"invalid field value: {exc}")

        result: dict[str, object] = {}
        if raw_keep_inputs:
            result.update(merged)
        result.update(fields)
        return NodeResult.success(result)


def _render_value(value: object, scope: Mapping[str, object]) -> object:
    """Recursively render every string in *value* against *scope*.

    Mirrors the shape the engine's own config interpolation already applies
    to whole-config values (see ``executor.py``'s ``_interpolate_value``), but
    using ``core.template``'s ``$name`` syntax and upstream-inputs scope
    instead of the engine's ``{{ }}`` payload-only interpolation.
    """
    if isinstance(value, str):
        return render_template(value, scope)
    if isinstance(value, Mapping):
        return {key: _render_value(item, scope) for key, item in value.items()}
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        return [_render_value(item, scope) for item in value]
    return value
