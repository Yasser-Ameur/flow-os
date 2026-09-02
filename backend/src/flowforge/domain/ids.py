"""Typed identifiers for FlowOS domain entities.

NewType-based identifiers give the type checker a precise view of which
identifier a value represents while adding zero runtime overhead. They live in
their own module so that every domain module can reference them without
creating import cycles.
"""

from __future__ import annotations

from typing import NewType
from uuid import UUID

WorkflowId = NewType("WorkflowId", UUID)
"""Identifier of a :class:`~flowforge.domain.workflow.Workflow`."""

NodeId = NewType("NodeId", str)
"""Identifier of a node within a workflow."""

EdgeId = NewType("EdgeId", str)
"""Identifier of an edge within a workflow."""

ExecutionId = NewType("ExecutionId", UUID)
"""Identifier of a workflow execution."""

UserId = NewType("UserId", UUID)
"""Identifier of a :class:`~flowforge.domain.identity.User`."""

AuditId = NewType("AuditId", UUID)
"""Identifier of an audit log entry."""

CredentialId = NewType("CredentialId", UUID)
"""Identifier of a stored credential."""

CapabilityId = NewType("CapabilityId", str)
"""Dotted identifier of a loaded capability (for example ``"mini.google"``)."""

PluginId = NewType("PluginId", UUID)
"""Unique identifier of a loaded plugin instance."""

ScheduleId = NewType("ScheduleId", UUID)
"""Identifier of a :class:`~flowforge.domain.schedule.Schedule`."""
