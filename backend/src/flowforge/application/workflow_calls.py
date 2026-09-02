"""Runs a workflow as a sub-workflow, submitted through the existing scheduler.

:class:`SchedulerWorkflowInvoker` is the sole implementation of
:class:`~flowforge.application.ports.WorkflowInvoker`, consumed by
``core.workflow.call`` (see
:mod:`flowforge.infrastructure.nodes.workflow_call`). A child run is
deliberately just another job -- ``trigger="workflow"`` -- so it gets the
same at-least-once delivery, checkpointing, and durable cancellation as every
other run. Waking the parent back up when the child finishes is
:mod:`flowforge.application.workflow_call_completion`'s job, not this
module's or the scheduler's; the one piece of genuinely sub-workflow-aware
logic the scheduler carries is cancelling a timed-out wait's children
generically (``Scheduler._cancel_children``), which needs nothing from this
module to do it.

Ancestry (``parent_execution_id``) and nesting depth (``depth``) are
first-class keyword arguments on :meth:`Scheduler.submit`, recorded on the
child's very first snapshot *before* the job is even enqueued. That ordering
used to be the other way around here: this class generated the child's
execution id, called ``submit`` with a bare payload, and only afterwards
made a second call to stamp ``parent_execution_id`` -- which lost a real
race for a child fast enough to finish and publish its terminal event
before that second call ran, orphaning the parent forever. Depth rode a
dunder key this class stuffed into the payload for the same second-step
reason. Both now happen inside ``submit`` itself, atomically with the one
snapshot write; see that method's own docstring.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.domain.ids import ExecutionId

if TYPE_CHECKING:
    from collections.abc import Mapping

    from flowforge.application.scheduler import Scheduler
    from flowforge.domain.ids import WorkflowId


class SchedulerWorkflowInvoker:
    """Submits sub-workflow runs through a :class:`Scheduler`.

    Args:
        scheduler: Submits the child job; owns compilation, execution,
            checkpointing, and -- via ``submit``'s ``parent_execution_id``/
            ``depth`` keywords -- recording the child's ancestry.
    """

    def __init__(self, scheduler: Scheduler) -> None:
        self._scheduler = scheduler

    async def invoke(
        self,
        *,
        workflow_id: WorkflowId,
        payload: Mapping[str, object],
        parent_execution_id: ExecutionId,
        depth: int,
    ) -> ExecutionId:
        """Submit ``workflow_id`` as a child run and return its execution id.

        ``depth`` is the caller's own nesting depth; the child is recorded at
        ``depth + 1``. The depth *limit* is enforced by the caller
        (``core.workflow.call``) before this is ever invoked -- this method
        only records the value it is given.
        """
        execution_id = ExecutionId(uuid4())
        await self._scheduler.submit(
            workflow_id=workflow_id,
            payload=dict(payload),
            trigger="workflow",
            execution_id=execution_id,
            parent_execution_id=parent_execution_id,
            depth=depth + 1,
        )
        return execution_id
