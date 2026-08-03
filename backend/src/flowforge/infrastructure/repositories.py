"""In-memory repository adapters for the application ports.

These adapters satisfy the :class:`WorkflowRepository` and
:class:`ExecutionRepository` protocols with dict-backed stores. They are
process-local and non-durable by design: they give tests and small
deployments a working persistence seam until a SQL-backed adapter replaces
them (same port, different implementation).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge.domain.execution import ExecutionState
    from flowforge.domain.ids import ExecutionId, WorkflowId
    from flowforge.domain.workflow import Workflow


class InMemoryWorkflowRepository:
    """A dict-backed store of workflow definitions.

    Implements both :class:`WorkflowProvider` (read-only lookups used by the
    scheduler) and :class:`WorkflowRepository` (full CRUD). ``list`` returns
    workflows in insertion order; ``get`` and ``delete`` raise ``KeyError``
    for unknown ids.
    """

    def __init__(self) -> None:
        self._workflows: dict[WorkflowId, Workflow] = {}

    async def save(self, workflow: Workflow) -> None:
        """Upsert ``workflow``; later versions replace earlier ones."""
        self._workflows[workflow.id] = workflow

    async def get(self, workflow_id: WorkflowId) -> Workflow:
        """Return the workflow with the given id, or raise ``KeyError``."""
        return self._workflows[workflow_id]

    async def list(self) -> Sequence[Workflow]:
        """Return every stored workflow, in insertion order."""
        return tuple(self._workflows.values())

    async def delete(self, workflow_id: WorkflowId) -> None:
        """Remove the workflow with the given id, or raise ``KeyError``."""
        del self._workflows[workflow_id]


class InMemoryExecutionRepository:
    """A dict-backed store of execution snapshots.

    Implements :class:`ExecutionRepository`. ``save`` keeps the latest
    checkpoint per execution; ``list`` returns snapshots newest-first,
    optionally filtered by workflow.
    """

    def __init__(self) -> None:
        self._states: dict[ExecutionId, ExecutionState] = {}

    async def save(self, state: ExecutionState) -> None:
        """Upsert ``state`` as the latest snapshot for its execution."""
        self._states[state.execution_id] = state

    async def get(self, execution_id: ExecutionId) -> ExecutionState:
        """Return the latest snapshot for ``execution_id``, or raise ``KeyError``."""
        return self._states[execution_id]

    async def list(self, *, workflow_id: WorkflowId | None = None) -> Sequence[ExecutionState]:
        """Return snapshots, newest first, optionally filtered by workflow."""
        if workflow_id is not None:
            return tuple(
                sorted(
                    (state for state in self._states.values() if state.workflow_id == workflow_id),
                    key=lambda state: state.started_at,
                    reverse=True,
                )
            )
        return tuple(
            sorted(self._states.values(), key=lambda state: state.started_at, reverse=True)
        )
