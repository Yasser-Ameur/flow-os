"""The ``core.wait`` node: pauses the run for an external decision.

This is FlowOS's equivalent of n8n's Wait node or Windmill's approval step.
Unlike other core nodes it does not compute an output on its first run: it
suspends the execution instead. The executor records the node as ``waiting``,
checkpoints the run, and the execution transitions to ``paused``. The run
continues in one of three ways:

* a caller posts a payload to ``POST /executions/{execution_id}/resume`` --
  the executor delivers that payload as this node's output directly, so
  ``run`` is never invoked again for the same decision;
* ``timeout_seconds`` elapses with no resume, and
  ``WaitDeadlineSweeper`` (see
  :mod:`flowforge.application.wait_deadlines`) resolves it per
  ``on_timeout``: ``"continue"`` succeeds the node with an empty output,
  ``"fail"`` (the default) ends the run failed with
  ``ErrorKind.TIMEOUT`` on this node;
* ``POST /executions/{execution_id}/cancel`` cancels the paused run outright.

The deadline and the resume token a caller without a platform login can use
instead of a JWT are both computed by the scheduler at pause time, not by
this node -- see ``Scheduler._prepare_pause``.
"""

from __future__ import annotations

from flowforge_sdk import BaseNode, NodeContext, NodeEffect, NodeManifest, NodeResult


class WaitNode(BaseNode):
    """Suspends the run until it is resumed with an external payload."""

    manifest = NodeManifest(
        node_type="core.wait",
        display_name="Wait",
        description=(
            "Pauses the run here until a caller resumes it with "
            "POST /executions/{execution_id}/resume."
        ),
        category="core",
        icon="wait",
        version="1.0.0",
        config_schema={
            "reason": {
                "type": "string",
                "description": "Optional note explaining what the run is waiting for.",
            },
            "timeout_seconds": {
                "type": ["number", "null"],
                "description": (
                    "Seconds to wait for a resume before the deadline sweeper acts on "
                    "on_timeout. null (the default) waits indefinitely."
                ),
                "default": None,
            },
            "on_timeout": {
                "type": "string",
                "enum": ["fail", "continue"],
                "description": (
                    "What happens when timeout_seconds elapses with no resume: 'fail' "
                    "(default) ends the run failed with a timeout error on this node; "
                    "'continue' succeeds this node with an empty output."
                ),
                "default": "fail",
            },
        },
        effect=NodeEffect.PURE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        reason = context.config.get("reason")
        return NodeResult.suspend(reason=reason if isinstance(reason, str) else None)
