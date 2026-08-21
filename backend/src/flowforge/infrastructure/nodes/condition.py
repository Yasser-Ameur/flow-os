"""The ``core.condition`` node: evaluates an expression and exposes the result.

The configured ``expression`` is evaluated against a context exposing
``workflow`` (the run payload) and ``input`` (the merged upstream inputs).
It uses the same expression engine as conditional edges
(:mod:`flowforge.application.expressions`), so literals, arithmetic,
comparisons, boolean logic, and dotted references all work.

The node emits ``result`` (a boolean) and passes the merged input through as
``value``, so downstream nodes can branch on ``result`` via edge conditions or
use ``value`` as their payload.
"""

from __future__ import annotations

from flowforge.application.expressions import ExpressionError, evaluate
from flowforge.infrastructure.nodes._common import merge_inputs
from flowforge_sdk import BaseNode, NodeContext, NodeEffect, NodeManifest, NodeResult


class ConditionNode(BaseNode):
    """Evaluates the configured ``expression`` and emits its boolean result."""

    manifest = NodeManifest(
        node_type="core.condition",
        display_name="Condition",
        description="Evaluates an expression and exposes a true/false result.",
        category="core",
        icon="condition",
        version="1.0.0",
        input_keys=("value",),
        output_keys=("result", "value"),
        config_schema={
            "expression": {
                "type": "string",
                "description": (
                    "Expression evaluated against workflow and input, for "
                    "example 'input.amount >= 100'."
                ),
            }
        },
        effect=NodeEffect.PURE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        expression = context.config.get("expression")
        if not isinstance(expression, str) or not expression.strip():
            return NodeResult.failure("config key 'expression' must be a non-empty string")
        text = _strip_braces(expression)
        scope = {
            "workflow": dict(context.workflow_inputs),
            "input": merge_inputs(context.inputs, context.workflow_inputs),
        }
        try:
            outcome = evaluate(text, scope)
        except ExpressionError as exc:
            return NodeResult.failure(f"invalid expression: {exc}")
        value = merge_inputs(context.inputs, {})
        return NodeResult.success({"result": bool(outcome), "value": value})


def _strip_braces(expression: str) -> str:
    text = expression.strip()
    if text.startswith("{{") and text.endswith("}}"):
        return text[2:-2].strip()
    return text
