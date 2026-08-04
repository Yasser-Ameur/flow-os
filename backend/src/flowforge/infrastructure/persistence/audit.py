"""SQLAlchemy-backed :class:`AuditLogRepository` adapter.

An append-only log of immutable entries: ``record`` only ever inserts, and
there is no update or delete path. ``list`` filters on action, actor, and
resource type, then returns the newest matching entries first.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from sqlalchemy import select

from flowforge.domain.audit import AuditAction, AuditEvent, AuditOutcome
from flowforge.domain.ids import AuditId, UserId
from flowforge.infrastructure.db import ensure_utc
from flowforge.infrastructure.models import AuditEventRow

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _deserialize_event(row: AuditEventRow) -> AuditEvent:
    return AuditEvent(
        audit_id=AuditId(row.audit_id),
        actor_id=UserId(row.actor_id) if row.actor_id is not None else None,
        action=AuditAction(row.action),
        resource_type=row.resource_type,
        resource_id=row.resource_id,
        outcome=AuditOutcome(row.outcome),
        detail=dict(row.detail),
        created_at=ensure_utc(row.created_at),
    )


class SqlAuditLogRepository:
    """A SQLAlchemy-backed, append-only audit log.

    Implements :class:`AuditLogRepository`. Entries are never removed; ``list``
    returns the newest matching entries first, capped at ``limit``.
    """

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def record(self, event: AuditEvent) -> None:
        """Append ``event`` to the log."""
        async with self._session_factory() as session:
            session.add(
                AuditEventRow(
                    audit_id=event.audit_id,
                    actor_id=event.actor_id,
                    action=event.action.value,
                    resource_type=event.resource_type,
                    resource_id=event.resource_id,
                    outcome=event.outcome.value,
                    detail=dict(event.detail),
                    created_at=event.created_at,
                )
            )
            await session.commit()

    async def list(
        self,
        *,
        action: AuditAction | None = None,
        actor_id: UserId | None = None,
        resource_type: str | None = None,
        limit: int = 100,
    ) -> Sequence[AuditEvent]:
        """Return matching entries, newest first, capped at ``limit``."""
        query = select(AuditEventRow)
        if action is not None:
            query = query.where(AuditEventRow.action == action.value)
        if actor_id is not None:
            query = query.where(AuditEventRow.actor_id == actor_id)
        if resource_type is not None:
            query = query.where(AuditEventRow.resource_type == resource_type)
        query = query.order_by(
            AuditEventRow.created_at.desc(), AuditEventRow.audit_id.desc()
        ).limit(limit)
        async with self._session_factory() as session:
            rows = (await session.execute(query)).scalars()
            return tuple(_deserialize_event(row) for row in rows)
