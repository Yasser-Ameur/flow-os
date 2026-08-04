"""Execution history endpoints."""

from fastapi import APIRouter, Depends, HTTPException

from flowforge.application.ports import ExecutionRepository
from flowforge.domain.execution import ExecutionState
from flowforge.domain.identity import Permission, User
from flowforge.domain.ids import ExecutionId, WorkflowId
from flowforge.presentation.api.dependencies import (
    get_execution_repository,
    require_permission,
)
from flowforge.presentation.api.schemas import ErrorRead, ExecutionRead

router = APIRouter(prefix="/executions", tags=["executions"])


@router.get("", response_model=list[ExecutionRead])
async def list_executions(
    workflow_id: WorkflowId | None = None,
    _: User = Depends(require_permission(Permission.EXECUTION_READ)),
    repo: ExecutionRepository = Depends(get_execution_repository),
) -> list[ExecutionRead]:
    """List execution snapshots, optionally filtered by workflow."""
    states = await repo.list(workflow_id=workflow_id)
    return [_read(state) for state in states]


@router.get("/{execution_id}", response_model=ExecutionRead)
async def get_execution(
    execution_id: ExecutionId,
    _: User = Depends(require_permission(Permission.EXECUTION_READ)),
    repo: ExecutionRepository = Depends(get_execution_repository),
) -> ExecutionRead:
    """Return the latest snapshot for the given execution."""
    try:
        state = await repo.get(execution_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="execution not found") from None
    return _read(state)


def _read(state: ExecutionState) -> ExecutionRead:
    error = None
    if state.error is not None:
        error = ErrorRead(
            kind=state.error.kind.value,
            message=state.error.message,
            node_id=state.error.node_id,
            attempt=state.error.attempt,
        )
    return ExecutionRead(
        execution_id=state.execution_id,
        workflow_id=state.workflow_id,
        status=state.status.value,
        started_at=state.started_at,
        finished_at=state.finished_at,
        error=error,
    )
