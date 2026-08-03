"""Tests for the audit service."""

from __future__ import annotations

from uuid import UUID, uuid4

from flowforge.application.audit import AuditService
from flowforge.domain.audit import AuditAction, AuditOutcome
from flowforge.domain.ids import UserId
from flowforge.infrastructure.repositories import InMemoryAuditLogRepository


async def test_record_returns_appended_event() -> None:
    service = AuditService(log=InMemoryAuditLogRepository())

    event = await service.record(
        action=AuditAction.WORKFLOW_CREATE,
        resource_type="workflow",
        actor_id=UserId(uuid4()),
        resource_id="wf-1",
        outcome=AuditOutcome.SUCCESS,
        detail={"version": 1},
    )

    assert isinstance(event.audit_id, UUID)
    assert event.action is AuditAction.WORKFLOW_CREATE
    assert event.detail == {"version": 1}
    assert await service.search() == (event,)


async def test_record_defaults_are_success() -> None:
    service = AuditService(log=InMemoryAuditLogRepository())

    event = await service.record(
        action=AuditAction.RUN_TRIGGER,
        resource_type="workflow",
        actor_id=None,
    )

    assert event.outcome is AuditOutcome.SUCCESS
    assert event.resource_id is None
    assert event.detail == {}


async def test_search_delegates_filters() -> None:
    service = AuditService(log=InMemoryAuditLogRepository())
    actor = UserId(uuid4())
    await service.record(
        action=AuditAction.LOGIN,
        resource_type="auth",
        actor_id=actor,
    )
    await service.record(
        action=AuditAction.WORKFLOW_DELETE,
        resource_type="workflow",
        actor_id=UserId(uuid4()),
    )

    found = await service.search(action=AuditAction.LOGIN, actor_id=actor)

    assert len(found) == 1
    assert found[0].action is AuditAction.LOGIN
