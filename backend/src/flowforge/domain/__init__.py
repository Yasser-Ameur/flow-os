"""FlowForge domain layer.

Pure business entities and rules implemented with the Python standard library
only — no frameworks. The dependency rule guarantees this package never imports
from ``application``, ``infrastructure``, or ``presentation``.
"""

from __future__ import annotations

from flowforge.domain.audit import AuditAction, AuditEvent, AuditOutcome
from flowforge.domain.credentials import Credential, CredentialType, mask
from flowforge.domain.errors import (
    DomainError,
    InvalidTransitionError,
    IssueCode,
    IssueSeverity,
    ValidationIssue,
    WorkflowValidationError,
)
from flowforge.domain.execution import (
    ErrorKind,
    ExecutionError,
    ExecutionState,
    ExecutionStatus,
    NodeAttempt,
    NodeExecution,
    NodeStatus,
)
from flowforge.domain.graph import (
    entry_points,
    find_cycles,
    is_acyclic,
    parallel_batches,
    reachable_from,
    topological_order,
)
from flowforge.domain.identity import ROLE_PERMISSIONS, Permission, Role, User, can
from flowforge.domain.ids import (
    AuditId,
    CredentialId,
    EdgeId,
    ExecutionId,
    NodeId,
    UserId,
    WorkflowId,
)
from flowforge.domain.policies import BackoffStrategy, RetryPolicy, TimeoutPolicy
from flowforge.domain.workflow import Edge, Node, Workflow

__all__ = [
    "ROLE_PERMISSIONS",
    "AuditAction",
    "AuditEvent",
    "AuditId",
    "AuditOutcome",
    "BackoffStrategy",
    "Credential",
    "CredentialId",
    "CredentialType",
    "DomainError",
    "Edge",
    "EdgeId",
    "ErrorKind",
    "ExecutionError",
    "ExecutionId",
    "ExecutionState",
    "ExecutionStatus",
    "InvalidTransitionError",
    "IssueCode",
    "IssueSeverity",
    "Node",
    "NodeAttempt",
    "NodeExecution",
    "NodeId",
    "NodeStatus",
    "Permission",
    "RetryPolicy",
    "Role",
    "TimeoutPolicy",
    "User",
    "UserId",
    "ValidationIssue",
    "Workflow",
    "WorkflowId",
    "WorkflowValidationError",
    "can",
    "entry_points",
    "find_cycles",
    "is_acyclic",
    "mask",
    "parallel_batches",
    "reachable_from",
    "topological_order",
]
