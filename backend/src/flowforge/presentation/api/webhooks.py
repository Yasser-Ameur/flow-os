"""Public webhook trigger endpoints.

Webhooks let external systems start a workflow without bearer credentials. A
workflow is webhook-enabled only when it has a configured
``webhook_secret``; callers must present the matching value in the
``X-FlowOS-Webhook-Secret`` header. The legacy ``X-FlowForge-Webhook-Secret``
header remains accepted for backwards compatibility. Secrets are compared in
constant time and never exposed by any endpoint.
"""

import hmac
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Depends, Header, HTTPException, status

from flowforge.application.audit import AuditService
from flowforge.application.ports import WorkflowRepository
from flowforge.application.scheduler import Scheduler
from flowforge.domain.audit import AuditAction, AuditOutcome
from flowforge.domain.ids import ExecutionId, WorkflowId
from flowforge.presentation.api.dependencies import (
    get_audit_service,
    get_scheduler,
    get_workflow_repository,
    rate_limited,
)
from flowforge.presentation.api.schemas import RunRead

router = APIRouter(prefix="/webhooks", tags=["webhooks"])

WEBHOOK_SECRET_HEADER = "X-FlowOS-Webhook-Secret"
LEGACY_WEBHOOK_SECRET_HEADER = "X-FlowForge-Webhook-Secret"

WEBHOOK_RATE_LIMIT = 10
WEBHOOK_RATE_WINDOW_SECONDS = 60


@router.post("/{workflow_id}", response_model=RunRead, status_code=status.HTTP_202_ACCEPTED)
async def trigger_webhook(
    workflow_id: WorkflowId,
    _: None = Depends(
        rate_limited(limit=WEBHOOK_RATE_LIMIT, window_seconds=WEBHOOK_RATE_WINDOW_SECONDS)
    ),
    workflows: WorkflowRepository = Depends(get_workflow_repository),
    scheduler: Scheduler = Depends(get_scheduler),
    audit: AuditService = Depends(get_audit_service),
    webhook_secret: str | None = Header(default=None, alias=WEBHOOK_SECRET_HEADER),
    legacy_webhook_secret: str | None = Header(default=None, alias=LEGACY_WEBHOOK_SECRET_HEADER),
    body: dict[str, Any] | None = None,
) -> RunRead:
    """Start the webhook-enabled workflow and return its job id.

    Unknown workflows and workflows without a webhook secret both answer 404
    so the endpoint does not leak which ids exist.
    """
    try:
        workflow = await workflows.get(workflow_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="workflow not found") from None
    if workflow.webhook_secret is None:
        raise HTTPException(status_code=404, detail="workflow not found") from None
    provided = webhook_secret if webhook_secret is not None else legacy_webhook_secret
    if provided is None or not hmac.compare_digest(provided, workflow.webhook_secret):
        await audit.record(
            action=AuditAction.WEBHOOK_TRIGGER,
            resource_type="workflow",
            actor_id=None,
            resource_id=str(workflow_id),
            outcome=AuditOutcome.DENIED,
            detail={"reason": "invalid webhook secret"},
        )
        raise HTTPException(status_code=401, detail="invalid webhook secret")
    execution_id = ExecutionId(uuid4())
    job_id = await scheduler.submit(
        workflow_id=workflow_id,
        payload=body or {},
        trigger="webhook",
        execution_id=execution_id,
    )
    await audit.record(
        action=AuditAction.WEBHOOK_TRIGGER,
        resource_type="workflow",
        actor_id=None,
        resource_id=str(workflow_id),
        outcome=AuditOutcome.SUCCESS,
    )
    return RunRead(job_id=job_id, workflow_id=workflow_id, execution_id=execution_id)
