"""Automatic error-workflow dispatch on execution failure.

The executor only publishes events; every other concern is a subscriber (see
``docs/engine.md``). :class:`ErrorWorkflowTrigger` is one such subscriber: it
listens for ``execution.failed`` and, when the failed workflow names an
``error_workflow_id``, submits that workflow as a fresh job carrying the
details of the failure -- the same mechanism n8n calls an error workflow
(https://docs.n8n.io/flow-logic/error-handling/).

A failure of a run whose own trigger was ``"error"`` never triggers another
error workflow: without that guard, an error workflow that itself fails (or
points back at the workflow it was triggered for) would fire forever.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from flowforge.application.events import ExecutionEvent
    from flowforge.application.ports import ExecutionRepository, WorkflowProvider
    from flowforge.application.scheduler import Scheduler

logger = logging.getLogger(__name__)

#: A run started to handle another run's failure. Excluded from triggering a
#: further error workflow so a failing error workflow cannot loop forever.
_ERROR_TRIGGER = "error"


class ErrorWorkflowTrigger:
    """Submits a workflow's ``error_workflow_id`` when one of its runs fails.

    Args:
        workflows: Resolves the failed workflow's definition (and the error
            workflow's existence is checked implicitly by the scheduler at
            claim time; this trigger only needs the failed workflow here).
        scheduler: Submits the error workflow as a new job.
        executions: Resolves the failed execution's own trigger, to enforce
            the recursion guard, when the event itself does not carry it.
    """

    def __init__(
        self,
        workflows: WorkflowProvider,
        scheduler: Scheduler,
        executions: ExecutionRepository | None = None,
    ) -> None:
        self._workflows = workflows
        self._scheduler = scheduler
        self._executions = executions

    async def handle(self, event: ExecutionEvent) -> None:
        """React to an ``execution.failed`` event, submitting an error workflow.

        Silently returns when the workflow has no ``error_workflow_id``, when
        the failed run was itself an error-workflow run, or when the
        configured error workflow no longer exists (logged at warning).
        """
        if await self._is_error_trigger(event):
            return
        try:
            workflow = await self._workflows.get(event.workflow_id)
        except KeyError:
            return
        error_workflow_id = workflow.error_workflow_id
        if error_workflow_id is None:
            return
        try:
            await self._workflows.get(error_workflow_id)
        except KeyError:
            logger.warning(
                "workflow %s names error workflow %s, which no longer exists",
                event.workflow_id,
                error_workflow_id,
            )
            return
        error = event.error
        await self._scheduler.submit(
            workflow_id=error_workflow_id,
            trigger=_ERROR_TRIGGER,
            payload={
                "failed_execution_id": str(event.execution_id),
                "failed_workflow_id": str(event.workflow_id),
                "failed_workflow_name": workflow.name,
                "node_id": str(event.node_id) if event.node_id is not None else None,
                "error": {
                    "kind": error.kind.value if error is not None else "unknown",
                    "message": error.message if error is not None else "",
                },
            },
        )

    async def _is_error_trigger(self, event: ExecutionEvent) -> bool:
        """Return whether the failed run itself was an error-workflow run."""
        if self._executions is None:
            return False
        try:
            state = await self._executions.get(event.execution_id)
        except KeyError:
            return False
        return state.trigger == _ERROR_TRIGGER


__all__ = ["ErrorWorkflowTrigger"]
