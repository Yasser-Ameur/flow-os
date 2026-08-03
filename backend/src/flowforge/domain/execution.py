"""Execution state value objects.

These types model the observable state of a workflow run. They are immutable
snapshots: the engine advances them with functional updates (``start``,
``finish``, ``transition``) that return new instances instead of mutating in
place. Every status change is validated against an explicit transition table
so invalid flows are rejected at the point of transition rather than surfacing
as confusing runtime failures.
"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING

from flowforge.domain.errors import InvalidTransitionError

if TYPE_CHECKING:
    from collections.abc import Mapping

    from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId


class NodeStatus(StrEnum):
    """Lifecycle status of a single node within an execution."""

    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"


class ExecutionStatus(StrEnum):
    """Lifecycle status of an entire workflow execution."""

    PENDING = "pending"
    RUNNING = "running"
    PAUSED = "paused"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


class ErrorKind(StrEnum):
    """Categorization of an execution error for stable machine handling."""

    CONFIGURATION = "configuration"
    TIMEOUT = "timeout"
    RETRY_EXHAUSTED = "retry_exhausted"
    RUNTIME = "runtime"
    CANCELLED = "cancelled"


_NODE_TRANSITIONS: dict[NodeStatus, frozenset[NodeStatus]] = {
    NodeStatus.PENDING: frozenset({NodeStatus.RUNNING, NodeStatus.SKIPPED, NodeStatus.CANCELLED}),
    NodeStatus.RUNNING: frozenset(
        {NodeStatus.SUCCEEDED, NodeStatus.FAILED, NodeStatus.TIMED_OUT, NodeStatus.CANCELLED}
    ),
}

_EXECUTION_TRANSITIONS: dict[ExecutionStatus, frozenset[ExecutionStatus]] = {
    ExecutionStatus.PENDING: frozenset({ExecutionStatus.RUNNING, ExecutionStatus.CANCELLED}),
    ExecutionStatus.RUNNING: frozenset(
        {
            ExecutionStatus.PAUSED,
            ExecutionStatus.SUCCEEDED,
            ExecutionStatus.FAILED,
            ExecutionStatus.CANCELLED,
        }
    ),
    ExecutionStatus.PAUSED: frozenset({ExecutionStatus.RUNNING, ExecutionStatus.CANCELLED}),
}


def _require_transition[S: StrEnum](
    current: str, next_status: S, allowed: frozenset[S], *, of: str
) -> None:
    if next_status not in allowed:
        raise InvalidTransitionError(
            f"cannot transition {of} from {current} to {next_status.value}"
        )


@dataclass(frozen=True, slots=True)
class ExecutionError:
    """A single failure recorded during an execution.

    Attributes:
        kind: Machine-readable category of the failure.
        message: Human-readable description.
        node_id: Node that failed, when applicable.
        attempt: One-based attempt number that failed, when applicable.
    """

    kind: ErrorKind
    message: str
    node_id: NodeId | None = None
    attempt: int | None = None


@dataclass(frozen=True, slots=True)
class NodeAttempt:
    """A single execution attempt of a node.

    Attributes:
        number: One-based attempt number within the node's execution.
        status: Status of this attempt.
        started_at: When the attempt started.
        finished_at: When the attempt finished.
        error: Failure recorded on this attempt, if any.
    """

    number: int
    status: NodeStatus
    started_at: datetime | None = None
    finished_at: datetime | None = None
    error: ExecutionError | None = None

    def __post_init__(self) -> None:
        if self.number < 1:
            raise ValueError(f"attempt number must be >= 1, got {self.number}")


@dataclass(frozen=True, slots=True)
class NodeExecution:
    """Immutable execution state of a single node.

    Attempts form an append-only history; the node status mirrors the most
    recent attempt, or ``PENDING`` before the first attempt starts.
    """

    node_id: NodeId
    status: NodeStatus = NodeStatus.PENDING
    attempts: tuple[NodeAttempt, ...] = ()
    output: object | None = None

    def start(self, number: int, *, at: datetime | None = None) -> NodeExecution:
        """Begin a new attempt of this node.

        A node may start from ``PENDING`` (first attempt) or from a retryable
        terminal status (``FAILED`` or ``TIMED_OUT``), which appends a new
        attempt and returns the node to ``RUNNING``.

        Args:
            number: One-based attempt number; must be one greater than the
                number of attempts recorded so far.
            at: Timestamp of the transition; defaults to the current UTC time.

        Raises:
            InvalidTransitionError: If the node is not in a startable status.
        """
        if number != len(self.attempts) + 1:
            raise ValueError(f"expected attempt {len(self.attempts) + 1}, got {number}")
        if self.status not in (NodeStatus.PENDING, NodeStatus.FAILED, NodeStatus.TIMED_OUT):
            raise InvalidTransitionError(f"cannot start node from status {self.status.value}")
        attempt = NodeAttempt(
            number=number, status=NodeStatus.RUNNING, started_at=at or datetime.now(UTC)
        )
        return replace(self, status=NodeStatus.RUNNING, attempts=(*self.attempts, attempt))

    def finish(
        self,
        status: NodeStatus,
        *,
        error: ExecutionError | None = None,
        at: datetime | None = None,
    ) -> NodeExecution:
        """Complete the running attempt with the given terminal status.

        Args:
            status: One of ``SUCCEEDED``, ``FAILED``, ``TIMED_OUT``, or
                ``CANCELLED``.
            error: Failure to record on the finished attempt, if any.
            at: Timestamp of the transition; defaults to the current UTC time.

        Raises:
            InvalidTransitionError: If the node is not currently ``RUNNING``
                or the requested status is not a valid terminal status.
        """
        if self.status is not NodeStatus.RUNNING:
            raise InvalidTransitionError(f"cannot finish node from status {self.status.value}")
        _require_transition(
            self.status.value,
            status,
            _NODE_TRANSITIONS[NodeStatus.RUNNING],
            of="node",
        )
        current = self.attempts[-1]
        finished = replace(
            current,
            status=status,
            finished_at=at or datetime.now(UTC),
            error=error,
        )
        return replace(self, status=status, attempts=(*self.attempts[:-1], finished))

    def skip(self) -> NodeExecution:
        """Mark a node that will not run (branch not taken, etc.).

        Only a ``PENDING`` node can be skipped.

        Raises:
            InvalidTransitionError: If the node is not currently ``PENDING``.
        """
        if self.status is not NodeStatus.PENDING:
            raise InvalidTransitionError(f"cannot skip node from status {self.status.value}")
        return replace(self, status=NodeStatus.SKIPPED)

    def cancel(self, *, at: datetime | None = None) -> NodeExecution:
        """Cancel a node that never started or is still running."""
        allowed = _NODE_TRANSITIONS.get(self.status, frozenset())
        _require_transition(self.status.value, NodeStatus.CANCELLED, allowed, of="node")
        if self.status is NodeStatus.PENDING:
            return replace(self, status=NodeStatus.CANCELLED)
        current = self.attempts[-1]
        finished = replace(
            current,
            status=NodeStatus.CANCELLED,
            finished_at=at or datetime.now(UTC),
        )
        return replace(self, status=NodeStatus.CANCELLED, attempts=(*self.attempts[:-1], finished))

    @property
    def last_attempt(self) -> NodeAttempt | None:
        """Return the most recent attempt, or ``None`` if none have run."""
        return self.attempts[-1] if self.attempts else None


@dataclass(frozen=True, slots=True)
class ExecutionState:
    """Immutable snapshot of a workflow execution.

    Attributes:
        execution_id: Unique identifier of this run.
        workflow_id: Workflow being executed.
        status: Overall execution status.
        started_at: When the execution began.
        finished_at: When the execution reached a terminal status.
        nodes: Read-only mapping of node id to node execution state.
        error: Terminal failure recorded on the execution, if any.
    """

    execution_id: ExecutionId
    workflow_id: WorkflowId
    status: ExecutionStatus
    started_at: datetime
    finished_at: datetime | None = None
    nodes: Mapping[NodeId, NodeExecution] = field(default_factory=dict)
    error: ExecutionError | None = None

    def __post_init__(self) -> None:
        for node_id, node in self.nodes.items():
            if node.node_id != node_id:
                raise ValueError(f"node key {node_id} does not match node.node_id {node.node_id}")
        object.__setattr__(self, "nodes", MappingProxyType(dict(self.nodes)))

    def transition(self, status: ExecutionStatus, *, at: datetime | None = None) -> ExecutionState:
        """Return a copy of this execution with the given status.

        Raises:
            InvalidTransitionError: If the target status is not reachable from
                the current one.
        """
        _require_transition(
            self.status.value,
            status,
            _EXECUTION_TRANSITIONS.get(self.status, frozenset()),
            of="execution",
        )
        finished_at = self.finished_at
        if (
            status is ExecutionStatus.SUCCEEDED
            or status is ExecutionStatus.FAILED
            or status is ExecutionStatus.CANCELLED
        ):
            finished_at = at or datetime.now(UTC)
        return replace(self, status=status, finished_at=finished_at)

    def with_node(self, node: NodeExecution) -> ExecutionState:
        """Return a copy of this execution with ``node`` recorded.

        The node must belong to this workflow's topology; callers are expected
        to enforce membership through the compiled plan.
        """
        nodes = dict(self.nodes)
        nodes[node.node_id] = node
        return replace(self, nodes=nodes)
