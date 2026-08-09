"""Workflow run trigger endpoints."""

from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, status

from flowforge.application.ports import WorkflowRepository
from flowforge.application.scheduler import Scheduler
from flowforge.domain.identity import Permission, User
from flowforge.domain.ids import ExecutionId, WorkflowId
from flowforge.presentation.api.dependencies import (
    get_scheduler,
    get_workflow_repository,
    require_permission,
)
from flowforge.presentation.api.schemas import RunRead, RunRequest

router = APIRouter(prefix="/workflows/{workflow_id}/runs", tags=["runs"])


@router.post("", response_model=RunRead, status_code=status.HTTP_202_ACCEPTED)
async def trigger_workflow(
    workflow_id: WorkflowId,
    body: RunRequest | None = None,
    _: User = Depends(require_permission(Permission.WORKFLOW_EXECUTE)),
    workflows: WorkflowRepository = Depends(get_workflow_repository),
    scheduler: Scheduler = Depends(get_scheduler),
) -> RunRead:
    """Queue a manual run of the workflow and return its job id.

    When ``body.resume_from`` is given, the run continues that execution from
    its latest checkpoint instead of starting fresh. The payload is ignored
    and the response's ``execution_id`` is the resumed execution.
    """
    try:
        await workflows.get(workflow_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="workflow not found") from None
    resume_from = (
        ExecutionId(body.resume_from) if body is not None and body.resume_from is not None else None
    )
    execution_id = resume_from or ExecutionId(uuid4())
    job_id = await scheduler.submit(
        workflow_id=workflow_id,
        payload=body.payload if body is not None else {},
        trigger="manual",
        execution_id=None if resume_from is not None else execution_id,
        resume_from=resume_from,
    )
    return RunRead(job_id=job_id, workflow_id=workflow_id, execution_id=execution_id)
