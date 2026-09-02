"""Audit log value objects.

Audit entries are immutable records of actions taken through the API: who did
what, to which resource, with what outcome, and when. Actors are ``None`` for
events that happen without an authenticated principal (for example a failed
login where the identity could not be established).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

    from flowforge.domain.ids import AuditId, UserId


class AuditAction(StrEnum):
    """Actions that produce audit entries."""

    LOGIN = "auth.login"
    ACCESS_DENIED = "access.denied"
    WORKFLOW_CREATE = "workflow.create"
    WORKFLOW_DELETE = "workflow.delete"
    RUN_TRIGGER = "run.trigger"
    WEBHOOK_TRIGGER = "webhook.trigger"
    CREDENTIAL_CREATE = "credential.create"
    CREDENTIAL_DELETE = "credential.delete"
    CREDENTIAL_CONNECT = "credential.connect"
    RATE_LIMITED = "rate.limited"


class AuditOutcome(StrEnum):
    """Outcome of an audited action."""

    SUCCESS = "success"
    DENIED = "denied"
    FAILURE = "failure"


@dataclass(frozen=True, slots=True)
class AuditEvent:
    """An immutable record of a single audited action.

    Attributes:
        audit_id: Stable entry identifier.
        actor_id: User performing the action, or ``None`` when anonymous.
        action: What was attempted.
        resource_type: Kind of resource acted upon (for example ``workflow``).
        resource_id: Identifier of the affected resource, when applicable.
        outcome: How the attempt resolved.
        detail: Free-form machine-readable context (for example the attempted
            email on a failed login).
        created_at: When the entry was recorded.
    """

    audit_id: AuditId
    actor_id: UserId | None
    action: AuditAction
    resource_type: str
    resource_id: str | None = None
    outcome: AuditOutcome = AuditOutcome.SUCCESS
    detail: Mapping[str, object] = field(default_factory=dict)
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    def __post_init__(self) -> None:
        object.__setattr__(self, "detail", MappingProxyType(dict(self.detail)))
