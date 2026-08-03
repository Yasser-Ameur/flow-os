"""Audit log query endpoints."""

from fastapi import APIRouter, Depends, Query

from flowforge.application.audit import AuditService
from flowforge.domain.audit import AuditAction, AuditEvent
from flowforge.domain.identity import Permission, User
from flowforge.domain.ids import UserId
from flowforge.presentation.api.dependencies import get_audit_service, require_permission
from flowforge.presentation.api.schemas import AuditEventRead

router = APIRouter(prefix="/audit", tags=["audit"])


@router.get("", response_model=list[AuditEventRead])
async def list_audit_events(
    _: User = Depends(require_permission(Permission.AUDIT_READ)),
    audit: AuditService = Depends(get_audit_service),
    action: AuditAction | None = None,
    actor_id: UserId | None = None,
    resource_type: str | None = None,
    limit: int = Query(default=100, ge=1, le=500),
) -> list[AuditEventRead]:
    """List audit entries, newest first, optionally filtered.

    Requires the ``audit.read`` permission.
    """
    events = await audit.search(
        action=action,
        actor_id=actor_id,
        resource_type=resource_type,
        limit=limit,
    )
    return [_read(event) for event in events]


def _read(event: AuditEvent) -> AuditEventRead:
    return AuditEventRead(
        audit_id=event.audit_id,
        actor_id=event.actor_id,
        action=event.action.value,
        resource_type=event.resource_type,
        resource_id=event.resource_id,
        outcome=event.outcome.value,
        detail=dict(event.detail),
        created_at=event.created_at,
    )
