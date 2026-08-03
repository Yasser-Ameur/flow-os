"""Audit service recording and querying the security trail.

The service is thin application glue over the :class:`AuditLogRepository` port:
it constructs immutable :class:`AuditEvent` entries for the presentation layer
so handlers never assemble domain value objects themselves.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.domain.audit import AuditAction, AuditEvent, AuditOutcome
from flowforge.domain.ids import AuditId

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from flowforge.application.ports import AuditLogRepository
    from flowforge.domain.ids import UserId


class AuditService:
    """Records and searches audit entries.

    Args:
        log: Backing audit log.
    """

    def __init__(self, *, log: AuditLogRepository) -> None:
        self._log = log

    async def record(
        self,
        *,
        action: AuditAction,
        resource_type: str,
        actor_id: UserId | None = None,
        resource_id: str | None = None,
        outcome: AuditOutcome = AuditOutcome.SUCCESS,
        detail: Mapping[str, object] | None = None,
    ) -> AuditEvent:
        """Append an entry and return it."""
        event = AuditEvent(
            audit_id=AuditId(uuid4()),
            actor_id=actor_id,
            action=action,
            resource_type=resource_type,
            resource_id=resource_id,
            outcome=outcome,
            detail=detail or {},
        )
        await self._log.record(event)
        return event

    async def search(
        self,
        *,
        action: AuditAction | None = None,
        actor_id: UserId | None = None,
        resource_type: str | None = None,
        limit: int = 100,
    ) -> Sequence[AuditEvent]:
        """Return matching entries, newest first, capped at ``limit``."""
        return await self._log.list(
            action=action,
            actor_id=actor_id,
            resource_type=resource_type,
            limit=limit,
        )
