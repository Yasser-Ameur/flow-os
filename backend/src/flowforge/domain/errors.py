"""Domain-level errors and validation issue reporting.

The domain layer reports invalid aggregates through value objects
(:class:`ValidationIssue`) and raises :class:`DomainError` subclasses when an
operation cannot be performed. This module has no dependencies on other domain
modules so it can be imported freely.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable

    from flowforge.domain.ids import EdgeId, NodeId


class DomainError(Exception):
    """Base class for every error raised by the domain layer."""


class WorkflowValidationError(DomainError):
    """Raised when a workflow violates one or more structural invariants.

    Attributes:
        issues: Every validation issue found, in stable order.
    """

    def __init__(self, issues: Iterable[ValidationIssue]) -> None:
        self.issues: tuple[ValidationIssue, ...] = tuple(issues)
        detail = "; ".join(f"[{issue.severity.value}] {issue.message}" for issue in self.issues)
        super().__init__(f"workflow validation failed: {detail}")


class InvalidTransitionError(DomainError):
    """Raised when execution state cannot move from one status to another."""


class IssueSeverity(StrEnum):
    """Severity of a validation issue."""

    ERROR = "error"
    WARNING = "warning"


class IssueCode(StrEnum):
    """Stable machine-readable codes for validation issues."""

    EMPTY_WORKFLOW = "empty_workflow"
    EMPTY_WORKFLOW_NAME = "empty_workflow_name"
    INVALID_VERSION = "invalid_version"
    DUPLICATE_NODE = "duplicate_node"
    INVALID_NODE_TYPE = "invalid_node_type"
    EMPTY_NODE_NAME = "empty_node_name"
    DUPLICATE_EDGE = "duplicate_edge"
    DUPLICATE_EDGE_ID = "duplicate_edge_id"
    UNKNOWN_NODE = "unknown_node"
    SELF_LOOP = "self_loop"
    CYCLE = "cycle"
    NO_ENTRY_POINT = "no_entry_point"
    DETACHED_NODE = "detached_node"


@dataclass(frozen=True, slots=True)
class ValidationIssue:
    """A single problem found while validating a workflow.

    Attributes:
        severity: Whether the problem blocks the workflow or is advisory.
        code: Machine-readable issue identifier.
        message: Human-readable description.
        node_id: Node the issue refers to, if any.
        edge_id: Edge the issue refers to, if any.
    """

    severity: IssueSeverity
    code: IssueCode
    message: str
    node_id: NodeId | None = None
    edge_id: EdgeId | None = None
