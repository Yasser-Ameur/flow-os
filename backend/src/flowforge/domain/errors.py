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


class WorkflowVersionMismatchError(DomainError):
    """Raised when a workflow compare-and-swap observes another revision."""

    def __init__(self, *, expected_version: int, actual_version: int) -> None:
        self.expected_version = expected_version
        self.actual_version = actual_version
        super().__init__(
            f"workflow version mismatch: expected {expected_version}, got {actual_version}"
        )


class InvalidTransitionError(DomainError):
    """Raised when execution state cannot move from one status to another."""


class IndeterminateOutcomeError(DomainError):
    """Raised when a node's outcome was lost rather than reported.

    The distinction this carries is the whole point: an ordinary exception from
    a node means "the node ran and blew up", and retrying it is normal. This
    error means "we asked, and never learned the answer" — the plugin process
    died, the transport closed, or the request timed out with no response. The
    work may have completed, partly completed, or never started.

    A runner raises this instead of a generic exception so the executor can
    consult the node's declared
    :class:`~flowforge.domain.policies.NodeEffect` before retrying, rather than
    silently repeating a side effect that may already have happened.

    Attributes:
        reason: Human-readable description of how the answer was lost.
    """

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


class IssueSeverity(StrEnum):
    """Severity of a validation issue."""

    ERROR = "error"
    WARNING = "warning"


class IssueCode(StrEnum):
    """Stable machine-readable codes for validation issues."""

    EMPTY_WORKFLOW = "empty_workflow"
    EMPTY_WORKFLOW_NAME = "empty_workflow_name"
    INVALID_VERSION = "invalid_version"
    INVALID_DURATION = "invalid_duration"
    DUPLICATE_NODE = "duplicate_node"
    INVALID_NODE_TYPE = "invalid_node_type"
    EMPTY_NODE_NAME = "empty_node_name"
    DUPLICATE_EDGE = "duplicate_edge"
    DUPLICATE_EDGE_ID = "duplicate_edge_id"
    UNKNOWN_NODE = "unknown_node"
    SELF_LOOP = "self_loop"
    CYCLE = "cycle"
    INVALID_LOOP = "invalid_loop"
    LOOP_NOT_CONVERGED = "loop_not_converged"
    OVERLAPPING_LOOP = "overlapping_loop"
    INVALID_JOIN = "invalid_join"
    DUPLICATE_INPUT = "duplicate_input"
    UNKNOWN_NODE_TYPE = "unknown_node_type"
    INVALID_NODE_CONFIG = "invalid_node_config"
    INVALID_CONDITION = "invalid_condition"
    INVALID_INPUT_KEY = "invalid_input_key"
    INVALID_DATA_KEY = "invalid_data_key"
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
