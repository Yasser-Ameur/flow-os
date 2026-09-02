"""The ``core.workflow.call`` node: runs another workflow as a sub-workflow.

FlowOS's equivalent of n8n's Execute Sub-workflow node
(https://docs.n8n.io/integrations/builtin/core-nodes/n8n-nodes-base.executeworkflow/).
The referenced workflow is submitted as an ordinary job through
:class:`~flowforge.application.workflow_calls.SchedulerWorkflowInvoker`
(``trigger="workflow"``), so it gets the same at-least-once delivery,
checkpointing, and durable cancellation as any other run.

With ``wait: true`` (the default) this node invokes the child and then
suspends -- ``NodeResult.suspend(reason=...)`` -- exactly like ``core.wait``:
the run pauses durably, holding no worker slot for the wait. Waking back up
is not this node's job:
:class:`~flowforge.application.workflow_call_completion.WorkflowCallCompletion`
subscribes to the child's terminal event and resumes the parent when it
fires; a stalled resume (the subscriber's own submission failing) is bounded
by the same wait-deadline machinery that already resolves an abandoned
``core.wait`` -- see that module's docstring for the exact contract, and
``docs/engine.md`` for why an earlier polling design was rejected (it
deadlocks a single-worker deployment: one worker cannot run the parent's
poll loop and claim the child's job at the same time).

With ``wait: false`` the node returns immediately after submitting the child
("fire and forget"), reporting its execution id without waiting to learn how
it turns out -- unchanged from the polling design.

Node injection: the registry constructs nodes with no arguments (see
``application/credentials.py`` for the same problem solved for a node's
*declared* credentials, resolved by the executor and delivered through
``NodeContext`` -- not available here, since ``NodeContext`` carries no
platform-service hook). This node instead exposes a class-level attribute the
composition root sets once at startup:
``WorkflowCallNode.invoker = SchedulerWorkflowInvoker(app_scheduler)`` in
``main.py``. Left unset, every attempt fails with ``CONFIGURATION`` /
"sub-workflow calls are not enabled" rather than raising an unhandled
``AttributeError``.

A class attribute is process-wide state, which is only safe because one
process hosts exactly one composition root: ``main.py`` builds one
``Scheduler`` and wires this attribute to it once, and every node instance
the registry ever constructs in that process shares the same class, hence
the same attribute. A second, independent app built in the same process
(every test that calls ``create_app`` more than once) would otherwise leave
this pointing at the *first* app's scheduler after that app's own workers
have stopped -- ``create_app``'s lifespan resets it to ``None`` in its
``finally`` block for exactly this reason, so the attribute's lifetime never
outlives the app that set it.

Error kind fidelity on the depth/enablement checks: the executor maps a
node's raised :class:`~flowforge.application.credentials.CredentialResolutionError`
to ``ErrorKind.CONFIGURATION``, which is the seam this node uses for both. A
child failure surfacing on the *parent*, once resumed, is
:class:`~flowforge.application.workflow_call_completion.WorkflowCallCompletion`'s
concern, not this node's -- see that module for how the child's actual error
kind is preserved there instead of collapsing to ``RUNTIME``.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, ClassVar
from uuid import UUID

from flowforge.application.credentials import CredentialResolutionError
from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.ids import ExecutionId, WorkflowId
from flowforge_sdk import BaseNode, NodeContext, NodeEffect, NodeManifest, NodeResult

if TYPE_CHECKING:
    from flowforge.application.ports import WorkflowInvoker

#: Default for the ``timeout_seconds`` config field.
DEFAULT_TIMEOUT_SECONDS = 600

#: Maximum sub-workflow nesting depth. A workflow running at this depth
#: refuses to call a grandchild; see ``SchedulerWorkflowInvoker`` and
#: ``docs/engine.md``.
MAX_DEPTH = 8

#: Job-payload key this node reads its own nesting depth back from -- see
#: ``flowforge.application.workflow_calls.DEPTH_KEY``. Duplicated here rather
#: than imported so this infrastructure module does not need a hard runtime
#: dependency on the application-layer invoker module, only on the
#: ``WorkflowInvoker`` port it is typed against.
DEPTH_KEY = "__flowos_depth"


def _own_depth(context: NodeContext) -> int:
    """Return this run's own nesting depth, ``0`` for a run with no parent."""
    raw = context.workflow_inputs.get(DEPTH_KEY, 0)
    if isinstance(raw, bool) or not isinstance(raw, int) or raw < 0:
        return 0
    return raw


class WorkflowCallNode(BaseNode):
    """Runs another workflow as a sub-workflow, waiting for it or firing and forgetting."""

    #: Set once by the composition root after the scheduler is built --
    #: see the module docstring. ``None`` means sub-workflow calls are
    #: disabled (e.g. a deployment that has not wired a scheduler here).
    invoker: ClassVar[WorkflowInvoker | None] = None

    manifest = NodeManifest(
        node_type="core.workflow.call",
        display_name="Execute Sub-workflow",
        description=("Runs another workflow, waiting for its result or firing and forgetting."),
        category="core",
        icon="workflow",
        version="1.0.0",
        config_schema={
            "workflow_id": {
                "type": "string",
                "description": "Id (uuid) of the workflow to run as a sub-workflow.",
            },
            "payload": {
                "type": "object",
                "default": {},
                "description": "Payload delivered to the child workflow as its run inputs.",
            },
            "wait": {
                "type": "boolean",
                "default": True,
                "description": (
                    "Suspend this run until the child reaches a terminal status. false "
                    "submits the child and returns immediately."
                ),
            },
            "timeout_seconds": {
                "type": ["number", "null"],
                "default": DEFAULT_TIMEOUT_SECONDS,
                "description": (
                    "Only applies when wait is true. Seconds to wait for the child "
                    "before failing this node and cancelling the child, mirroring "
                    "core.wait's timeout_seconds. null waits indefinitely."
                ),
            },
            "fail_on_child_failure": {
                "type": "boolean",
                "default": True,
                "description": (
                    "Only applies when wait is true. true (default) fails this node "
                    "with the child's error when the child fails or is cancelled; "
                    "false resumes this node successfully instead, with the child's "
                    "status and error visible in its output for the workflow to "
                    "branch on."
                ),
            },
        },
        output_keys=("execution_id", "status", "outputs", "error"),
        effect=NodeEffect.UNSAFE,
    )

    async def run(self, context: NodeContext) -> NodeResult:
        invoker = WorkflowCallNode.invoker
        if invoker is None:
            raise CredentialResolutionError("sub-workflow calls are not enabled")

        workflow_id = _parse_workflow_id(context.config.get("workflow_id"))
        if isinstance(workflow_id, NodeResult):
            return workflow_id

        raw_payload = context.config.get("payload")
        if raw_payload is None:
            raw_payload = {}
        if not isinstance(raw_payload, Mapping):
            return NodeResult.failure("config 'payload' must be an object")

        wait = context.config.get("wait", True)
        if not isinstance(wait, bool):
            return NodeResult.failure("config 'wait' must be a boolean")

        fail_on_child_failure = context.config.get("fail_on_child_failure", True)
        if not isinstance(fail_on_child_failure, bool):
            return NodeResult.failure("config 'fail_on_child_failure' must be a boolean")

        timeout_result = _parse_timeout(
            context.config.get("timeout_seconds", DEFAULT_TIMEOUT_SECONDS)
        )
        if isinstance(timeout_result, NodeResult):
            return timeout_result

        own_depth = _own_depth(context)
        if own_depth >= MAX_DEPTH:
            raise CredentialResolutionError("sub-workflow depth exceeded")

        execution_id = await invoker.invoke(
            workflow_id=workflow_id,
            payload=dict(raw_payload),
            parent_execution_id=ExecutionId(context.execution_id),
            depth=own_depth,
        )

        if not wait:
            return NodeResult.success(
                {
                    "execution_id": str(execution_id),
                    "status": ExecutionStatus.PENDING.value,
                    "outputs": None,
                    "error": None,
                }
            )

        # No polling, no timer here: the run pauses durably at this node
        # (like core.wait) and something else wakes it up --
        # WorkflowCallCompletion on the child's terminal event, or the
        # wait-deadline sweeper if that event is ever missed. `run` is never
        # invoked again for this decision.
        return NodeResult.suspend(reason=f"waiting for sub-workflow execution {execution_id}")


def _parse_workflow_id(raw: object) -> WorkflowId | NodeResult:
    if not isinstance(raw, str) or not raw.strip():
        return NodeResult.failure("config 'workflow_id' must be a non-empty string")
    try:
        return WorkflowId(UUID(raw.strip()))
    except ValueError:
        return NodeResult.failure(f"config 'workflow_id' {raw!r} is not a valid uuid")


def _parse_timeout(raw: object) -> float | NodeResult | None:
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return NodeResult.failure("config 'timeout_seconds' must be a number or null")
    if raw <= 0:
        return NodeResult.failure("config 'timeout_seconds' must be positive")
    return float(raw)
