"""The ``core.template`` node: renders a string template from run data.

The template is a plain string using ``$name`` substitutions resolved against
the merged node inputs and the workflow payload. Dotted paths are supported
(for example ``$order.total``); ``$$`` renders a literal dollar sign. Missing
variables are an error, so a typo fails the node instead of producing
surprising output.

Use ``core.template`` for output formatting, request body assembly, or any
"build a string from data" step.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping

from flowforge.application.expressions import ExpressionError
from flowforge.infrastructure.nodes._common import merge_inputs
from flowforge_sdk import BaseNode, NodeContext, NodeEffect, NodeManifest, NodeResult

_VARIABLE = re.compile(r"\$(?P<dollar>\$)|\$(?P<path>[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z0-9_]+)*)")


class TemplateNode(BaseNode):
    """Renders the configured ``template`` against merged inputs and payload."""

    manifest = NodeManifest(
        node_type="core.template",
        display_name="Template",
        description="Renders a string template from node inputs and the run payload.",
        category="core",
        icon="template",
        version="1.0.0",
        output_keys=("text",),
        config_schema={
            "template": {
                "type": "string",
                "description": (
                    "Text to render; reference data with $name or $path.to.value "
                    "and escape a literal $ as $$."
                ),
            }
        },
        effect=NodeEffect.PURE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        template = context.config.get("template")
        if not isinstance(template, str) or not template.strip():
            return NodeResult.failure("config key 'template' must be a non-empty string")
        merged = merge_inputs(context.inputs, context.workflow_inputs)
        scope: dict[str, object] = {
            **merged,
            "workflow": dict(context.workflow_inputs),
            "input": merged,
        }
        try:
            text = render_template(template, scope)
        except (ValueError, ExpressionError) as exc:
            return NodeResult.failure(f"invalid template: {exc}")
        return NodeResult.success({"text": text})


def render_template(template: str, context: Mapping[str, object]) -> str:
    """Render a ``$name`` / ``$path.to.value`` template against *context*.

    Shared with :mod:`flowforge.infrastructure.nodes.set`, so both nodes
    resolve the same substitution syntax the same way. ``$$`` renders a
    literal dollar sign; any other ``$name`` not found in *context* (walking
    dotted paths through nested mappings) raises :class:`ValueError`.
    """

    def replace(match: re.Match[str]) -> str:
        if match.group("dollar") is not None:
            return "$"
        raw_path = match.group("path")
        assert raw_path is not None
        return _stringify(resolve_variable_path(raw_path, context))

    return _VARIABLE.sub(replace, template)


def resolve_variable_path(path: str, context: Mapping[str, object]) -> object:
    """Walk a dotted ``path`` (as matched by :data:`_VARIABLE`) through *context*.

    Shared by :func:`render_template` and the connector template renderer
    (:mod:`flowforge.infrastructure.connectors`), so both resolve ``$name`` /
    ``$path.to.value`` variables identically.

    Raises:
        ValueError: If any path segment is missing from *context*.
    """
    current: object = context
    for part in path.split("."):
        if not isinstance(current, Mapping) or part not in current:
            raise ValueError(f"unknown template variable ${path}")
        current = current[part]
    return current


def _stringify(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
