"""SQLAlchemy ORM models for FlowOS persistence.

Tables mirror the domain aggregates (workflows, executions, users,
credentials, audit events). Rows are dumb storage: every value that reaches a
database column is JSON-safe or a primitive, and mapping to and from the
immutable domain objects happens in the repository adapters, never here.

Datetimes are stored in UTC. SQLite does not persist the timezone offset, so
repositories must normalize naive values back to aware ones (see
:func:`flowforge.infrastructure.db.ensure_utc`).
"""

from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    Index,
    Integer,
    String,
    Text,
    Uuid,
)
from sqlalchemy.orm import Mapped, mapped_column

from flowforge.infrastructure.db import Base


class WorkflowRow(Base):
    """A stored workflow definition and its serialized graph."""

    __tablename__ = "workflows"

    seq: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    id: Mapped[UUID] = mapped_column(Uuid, unique=True, nullable=False)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    version: Mapped[int] = mapped_column(nullable=False)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    webhook_secret: Mapped[str | None] = mapped_column(Text, nullable=True)
    error_workflow_id: Mapped[UUID | None] = mapped_column(Uuid, nullable=True)
    graph: Mapped[dict[str, object]] = mapped_column(JSON, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class ExecutionRow(Base):
    """A stored execution snapshot plus its latest checkpoint envelope."""

    __tablename__ = "executions"

    execution_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    workflow_id: Mapped[UUID] = mapped_column(Uuid, nullable=False, index=True)
    workflow_version: Mapped[int | None] = mapped_column(Integer, nullable=True)
    workflow_snapshot: Mapped[dict[str, object] | None] = mapped_column(JSON, nullable=True)
    schedule_sequence: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    error: Mapped[dict[str, object] | None] = mapped_column(JSON, nullable=True)
    checkpoint: Mapped[dict[str, object] | None] = mapped_column(JSON, nullable=True)
    trigger: Mapped[str] = mapped_column(String(32), nullable=False, server_default="manual")
    inputs: Mapped[dict[str, object] | None] = mapped_column(JSON, nullable=True)
    resume_deadline: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    resume_token: Mapped[str | None] = mapped_column(String(128), nullable=True)
    cancel_requested_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    parent_execution_id: Mapped[UUID | None] = mapped_column(Uuid, nullable=True, index=True)


class ExecutionEventHistoryRow(Base):
    """A bounded, safely serialized event replay for one execution."""

    __tablename__ = "execution_event_history"

    execution_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    events: Mapped[list[dict[str, object]]] = mapped_column(JSON, nullable=False)
    dropped: Mapped[int] = mapped_column(Integer, nullable=False, default=0)


class UserRow(Base):
    """A stored account together with its encoded password hash."""

    __tablename__ = "users"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    email: Mapped[str] = mapped_column(String(320), unique=True, nullable=False, index=True)
    password_hash: Mapped[str] = mapped_column(Text, nullable=False)
    roles: Mapped[list[str]] = mapped_column(JSON, nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False)


class CredentialRow(Base):
    """A stored credential; the payload is an encrypted envelope at rest."""

    __tablename__ = "credentials"

    credential_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    credential_type: Mapped[str] = mapped_column(String(32), nullable=False)
    payload: Mapped[dict[str, str]] = mapped_column(JSON, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class ScheduleRow(Base):
    """A stored cron schedule bound to a workflow."""

    __tablename__ = "schedules"
    __table_args__ = (Index("ix_schedules_enabled_next_run_at", "enabled", "next_run_at"),)

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    workflow_id: Mapped[UUID] = mapped_column(Uuid, nullable=False, index=True)
    cron: Mapped[str] = mapped_column(String(255), nullable=False)
    timezone: Mapped[str] = mapped_column(String(64), nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False)
    payload: Mapped[dict[str, object]] = mapped_column(JSON, nullable=False)
    next_run_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_run_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(String(500), nullable=True)
    last_failure_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class AuditEventRow(Base):
    """An immutable audit log entry."""

    __tablename__ = "audit_events"

    audit_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    actor_id: Mapped[UUID | None] = mapped_column(Uuid, nullable=True, index=True)
    action: Mapped[str] = mapped_column(String(64), nullable=False)
    resource_type: Mapped[str] = mapped_column(String(64), nullable=False)
    resource_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    outcome: Mapped[str] = mapped_column(String(32), nullable=False)
    detail: Mapped[dict[str, object]] = mapped_column(JSON, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
