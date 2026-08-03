"""Tests for the audit log value objects."""

from __future__ import annotations

import dataclasses
from datetime import UTC, datetime
from types import MappingProxyType
from uuid import uuid4

import pytest

from flowforge.domain.audit import AuditAction, AuditEvent, AuditOutcome
from flowforge.domain.ids import AuditId, UserId


def test_event_defaults() -> None:
    event = AuditEvent(
        audit_id=AuditId(uuid4()),
        actor_id=UserId(uuid4()),
        action=AuditAction.WORKFLOW_CREATE,
        resource_type="workflow",
    )

    assert event.outcome is AuditOutcome.SUCCESS
    assert event.detail == {}
    assert event.resource_id is None
    assert isinstance(event.detail, MappingProxyType)
    assert event.created_at <= datetime.now(UTC)


def test_event_is_frozen() -> None:
    event = AuditEvent(
        audit_id=AuditId(uuid4()),
        actor_id=None,
        action=AuditAction.LOGIN,
        resource_type="auth",
    )

    with pytest.raises(dataclasses.FrozenInstanceError):
        event.action = AuditAction.ACCESS_DENIED


def test_event_detail_is_immutable_snapshot() -> None:
    mutable = {"email": "alice@example.com"}
    event = AuditEvent(
        audit_id=AuditId(uuid4()),
        actor_id=None,
        action=AuditAction.LOGIN,
        resource_type="auth",
        outcome=AuditOutcome.FAILURE,
        detail=mutable,
    )

    mutable["email"] = "mutated@example.com"

    assert event.detail == {"email": "alice@example.com"}
    with pytest.raises(TypeError):
        event.detail["email"] = "nope"


def test_actions_and_outcomes_are_strings() -> None:
    assert AuditAction.RUN_TRIGGER.value == "run.trigger"
    assert AuditOutcome.DENIED.value == "denied"
