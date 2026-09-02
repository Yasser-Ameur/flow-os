"""Wakes a paused ``core.workflow.call`` parent when its child finishes.

The executor only ever publishes events; everything downstream of a run's
outcome is a subscriber, not executor code (see ``docs/engine.md``).
``core.workflow.call`` (``wait: true``) suspends the parent exactly like
``core.wait`` -- see ``infrastructure/nodes/workflow_call.py`` -- so nothing
polls for the child to finish. :class:`WorkflowCallCompletion` is the
subscriber that resumes the parent instead.

Registered on ``job.succeeded`` and ``job.failed``, not on
``execution.succeeded``/``execution.failed``/``execution.cancelled`` as the
names might suggest. The two look like they should be interchangeable and
are not: the executor publishes the ``execution.*`` kind *while it is still
running*, before returning its final state to ``Scheduler._run_job``, which
only then calls ``executions.save(...)``. A handler reacting to
``execution.succeeded`` reads the child's row before that save has happened
-- observed directly as the child still showing ``pending`` inside this
handler when it was wired to that kind during development. ``job.succeeded``
and ``job.failed`` are published by the scheduler itself, strictly after
``save``, for every terminal outcome including a cancelled run (which ends
in ``job.failed`` alongside a real failure -- this handler tells them apart
by re-reading the row's actual ``status``, not by which kind fired). Each
subscribed event only ever names the run that reached that job's own
outcome, so this still fires once per finished child, exactly as often as
the more tempting ``execution.*`` kinds would have.

It looks up the finished execution's ``parent_execution_id`` and, when the
parent is durably ``paused`` at a ``core.workflow.call`` node waiting on
exactly this child, resumes it -- through the same ``PAUSED`` -> ``PENDING``
compare-and-swap the resume route itself uses, so a resume racing a cancel or
another delivery of this same event loses the CAS and is a silent no-op
rather than a double resume.

Restart safety: the event that triggers this fires synchronously, inline,
on whatever worker just finished running the child (``Scheduler._run_job``
publishes it after saving, before returning) -- there is always a live
worker at that exact moment, because it is the one doing the publishing. The
one gap this
does not close is the resume submission itself failing after the child's
terminal status is already recorded (a transient queue or database error):
the parent then sits ``PAUSED`` with no automatic retry from this path. That
gap is bounded, not eliminated, by the wait-deadline machinery the parent's
pause already carries: ``Scheduler._prepare_pause`` stamped a
``resume_deadline`` from the node's own ``timeout_seconds`` (default 600s,
see ``workflow_call.py``), and ``WaitDeadlineSweeper`` -- generic over which
node type is waiting -- eventually times the parent out and cancels the
still-running child. A parent configured with ``timeout_seconds: null`` has
no such backstop and would wait forever; this is the same tradeoff
``core.wait`` already makes for an indefinite wait, not a new one.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import TYPE_CHECKING

from flowforge.domain.execution import ErrorKind, ExecutionError, ExecutionStatus, NodeStatus
from flowforge.domain.execution import workflow_snapshot_data as _snapshot_data

if TYPE_CHECKING:
    from flowforge.application.events import ExecutionEvent
    from flowforge.application.ports import ExecutionRepository
    from flowforge.application.scheduler import Scheduler
    from flowforge.domain.execution import ExecutionState
    from flowforge.domain.ids import NodeId

logger = logging.getLogger(__name__)

#: A finished child in any of these statuses ends its participation in a
#: parent's wait -- the same set ``ExecutionRepository.list_expired_waits``
#: and the executor's own terminal-status handling use.
_TERMINAL = frozenset(
    {ExecutionStatus.SUCCEEDED, ExecutionStatus.FAILED, ExecutionStatus.CANCELLED}
)

#: Node type this subscriber wakes; nothing else pauses with a
#: ``parent_execution_id`` link for it to find.
_NODE_TYPE = "core.workflow.call"


def _waiting_node(
    parent: ExecutionState,
) -> tuple[NodeId, Mapping[str, object]] | None:
    """Return the paused node's id and config, if it is a ``core.workflow.call``.

    Read from ``parent``'s own ``workflow_snapshot`` -- the exact compiled
    definition that run executed against -- rather than the live workflow
    definition, mirroring ``wait_deadlines._on_timeout_policy`` and the
    resume route's own ``_waiting_node_config``.
    """
    waiting_node_id = parent.waiting_node_id
    if waiting_node_id is None:
        return None
    nodes = _snapshot_data(parent.workflow_snapshot).get("nodes")
    if not isinstance(nodes, list):
        return None
    for node in nodes:
        if not isinstance(node, Mapping) or node.get("id") != str(waiting_node_id):
            continue
        if node.get("node_type") != _NODE_TYPE:
            return None
        config = node.get("config")
        return waiting_node_id, (config if isinstance(config, Mapping) else {})
    return None


def _terminal_outputs(state: ExecutionState) -> dict[str, object]:
    """Return ``{node_id: output}`` for every succeeded sink node of ``state``.

    A sink node is one with no outgoing edge in the run's own
    ``workflow_snapshot`` -- the same safe, frozen definition
    ``GET /executions`` renders through :func:`workflow_snapshot_data`.
    """
    snapshot = _snapshot_data(state.workflow_snapshot)
    edges = snapshot.get("edges")
    sources: set[str] = set()
    if isinstance(edges, list):
        sources = {
            str(edge["source"]) for edge in edges if isinstance(edge, Mapping) and "source" in edge
        }
    outputs: dict[str, object] = {}
    for node_id, node_exec in state.nodes.items():
        if str(node_id) in sources:
            continue
        if node_exec.status is NodeStatus.SUCCEEDED:
            outputs[str(node_id)] = node_exec.output
    return outputs


def _child_error(child: ExecutionState) -> ExecutionError:
    """Return the child's own error, or a synthesized one for a bare cancel.

    A cancelled child does not always carry an ``ExecutionError`` (a paused
    child cancelled through the checkpoint path, for instance, may not set
    one) -- synthesizing a minimal one here keeps this subscriber's failure
    payload well-formed either way.
    """
    if child.error is not None:
        return child.error
    kind = ErrorKind.CANCELLED if child.status is ExecutionStatus.CANCELLED else ErrorKind.RUNTIME
    message = f"sub-workflow execution {child.execution_id} ended {child.status.value}"
    return ExecutionError(kind, message)


class WorkflowCallCompletion:
    """Resumes a ``core.workflow.call`` parent when its child reaches a terminal status.

    Args:
        executions: Reads the finished child and its parent, and performs the
            ``PAUSED`` -> ``PENDING`` compare-and-swap that fences this
            resume against a concurrent one.
        scheduler: Submits the parent's resume job, mirroring
            ``POST /executions/{id}/resume``'s own call shape.
    """

    def __init__(self, executions: ExecutionRepository, scheduler: Scheduler) -> None:
        self._executions = executions
        self._scheduler = scheduler

    async def handle(self, event: ExecutionEvent) -> None:
        """React to a child execution reaching a terminal status.

        A no-op for every event that is not the terminal event of some
        ``core.workflow.call`` child: no ``parent_execution_id``, a parent
        that is not (or no longer) ``paused``, or a parent paused at a
        different kind of node entirely.
        """
        try:
            child = await self._executions.get(event.execution_id)
        except KeyError:
            return
        if child.status not in _TERMINAL:
            return
        parent_id = child.parent_execution_id
        if parent_id is None:
            return
        try:
            parent = await self._executions.get(parent_id)
        except KeyError:
            return
        if parent.status is not ExecutionStatus.PAUSED:
            return
        waiting = _waiting_node(parent)
        if waiting is None:
            return
        _waiting_node_id, config = waiting

        # The same fence the resume route uses: only the caller whose CAS
        # matches actually gets to submit a resume. A concurrent cancel, or
        # this same event redelivered, loses it and does nothing further.
        if not await self._executions.transition(
            parent_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.PENDING
        ):
            return

        if child.status is ExecutionStatus.SUCCEEDED:
            await self._scheduler.submit(
                workflow_id=parent.workflow_id,
                trigger=_NODE_TYPE,
                resume_from=parent_id,
                payload={
                    "execution_id": str(child.execution_id),
                    "status": child.status.value,
                    "outputs": _terminal_outputs(child),
                    "error": None,
                },
            )
            return

        error = _child_error(child)
        fail_on_child_failure = config.get("fail_on_child_failure", True)
        if fail_on_child_failure is not False:
            # Concludes the waiting node FAILED directly with the child's own
            # error, the same "no executor run, the outcome is already known"
            # shape the wait-deadline sweeper's timeout uses -- see
            # `Scheduler._finish_resume_failure`.
            await self._scheduler.submit(
                workflow_id=parent.workflow_id,
                trigger=_NODE_TYPE,
                resume_from=parent_id,
                fail_error=error,
            )
            return

        # fail_on_child_failure: false -- resume the node successfully, with
        # the child's status and error visible in its output for the
        # workflow to branch on instead of failing the run.
        await self._scheduler.submit(
            workflow_id=parent.workflow_id,
            trigger=_NODE_TYPE,
            resume_from=parent_id,
            payload={
                "execution_id": str(child.execution_id),
                "status": child.status.value,
                "outputs": None,
                "error": {"kind": error.kind.value, "message": error.message},
            },
        )
