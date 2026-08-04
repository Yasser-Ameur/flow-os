"""Tests for the SQLAlchemy-backed audit log repository.

The port contract mirrors ``test_repositories.py`` while asserting value
equality. Entries carry explicit, distinct timestamps so the newest-first
ordering is deterministic under SQL ordering.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.domain.audit import AuditAction, AuditEvent, AuditOutcome
from flowforge.domain.ids import AuditId, UserId
from flowforge.infrastructure.persistence import SqlAuditLogRepository

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

BASE = datetime(2026, 1, 1, tzinfo=UTC)


def _audit_event(
    *,
    action: AuditAction = AuditAction.LOGIN,
    created_at: datetime = BASE,
    actor_id: UserId | None = None,
    resource_type: str = "auth",
) -> AuditEvent:
    return AuditEvent(
        audit_id=AuditId(uuid4()),
        actor_id=actor_id or UserId(uuid4()),
        action=action,
        resource_type=resource_type,
        outcome=AuditOutcome.SUCCESS,
        created_at=created_at,
    )


async def test_audit_list_is_newest_first(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlAuditLogRepository(session_factory)
    first = _audit_event(created_at=BASE)
    second = _audit_event(created_at=BASE + timedelta(minutes=1))

    await repo.record(first)
    await repo.record(second)

    assert await repo.list() == (second, first)


async def test_audit_list_filters_by_action_actor_and_resource(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlAuditLogRepository(session_factory)
    actor = UserId(uuid4())
    login = _audit_event(created_at=BASE)
    denied = _audit_event(
        action=AuditAction.ACCESS_DENIED,
        actor_id=actor,
        created_at=BASE + timedelta(minutes=1),
    )
    other_actor = _audit_event(created_at=BASE + timedelta(minutes=2))
    workflow_denied = _audit_event(
        action=AuditAction.ACCESS_DENIED,
        actor_id=actor,
        resource_type="workflow",
        created_at=BASE + timedelta(minutes=3),
    )
    await repo.record(login)
    await repo.record(denied)
    await repo.record(other_actor)
    await repo.record(workflow_denied)

    by_action = await repo.list(action=AuditAction.ACCESS_DENIED)
    assert by_action == (workflow_denied, denied)

    by_actor = await repo.list(actor_id=actor)
    assert by_actor == (workflow_denied, denied)

    by_resource = await repo.list(resource_type="auth", action=AuditAction.ACCESS_DENIED)
    assert by_resource == (denied,)


async def test_audit_list_applies_limit_after_filtering(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    repo = SqlAuditLogRepository(session_factory)
    actor = UserId(uuid4())
    events = [
        _audit_event(actor_id=actor, created_at=BASE + timedelta(minutes=minute))
        for minute in range(3)
    ]
    foreign = _audit_event(created_at=BASE + timedelta(minutes=3))
    for event in events:
        await repo.record(event)
    await repo.record(foreign)

    limited = await repo.list(actor_id=actor, limit=2)

    assert limited == (events[2], events[1])
