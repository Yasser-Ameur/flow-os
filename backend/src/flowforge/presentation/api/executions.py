"""Execution history endpoints."""

from fastapi import APIRouter, Depends, HTTPException, Response, status

from flowforge.application.ports import ExecutionRepository
from flowforge.application.scheduler import Scheduler
from flowforge.domain.execution import (
    ExecutionState,
    ExecutionStatus,
    workflow_snapshot_data,
)
from flowforge.domain.identity import Permission, User
from flowforge.domain.ids import ExecutionId, WorkflowId
from flowforge.presentation.api.dependencies import (
    get_execution_repository,
    get_scheduler,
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


@router.post("/{execution_id}/cancel", status_code=status.HTTP_202_ACCEPTED)
async def cancel_execution(
    execution_id: ExecutionId,
    _: User = Depends(require_permission(Permission.WORKFLOW_EXECUTE)),
    repo: ExecutionRepository = Depends(get_execution_repository),
    scheduler: Scheduler = Depends(get_scheduler),
) -> Response:
    """Request cooperative cancellation of a currently running execution."""
    try:
        state = await repo.get(execution_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="execution not found") from None
    if state.status in {
        ExecutionStatus.SUCCEEDED,
        ExecutionStatus.FAILED,
        ExecutionStatus.CANCELLED,
    }:
        raise HTTPException(status_code=409, detail="execution is already finished")
    if not await scheduler.cancel(execution_id):
        raise HTTPException(status_code=409, detail="execution is not running on this worker")
    return Response(status_code=status.HTTP_202_ACCEPTED)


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
        workflow_version=state.workflow_version,
        workflow_snapshot=workflow_snapshot_data(state.workflow_snapshot),
        status=state.status.value,
        started_at=state.started_at,
        finished_at=state.finished_at,
        error=error,
    )
