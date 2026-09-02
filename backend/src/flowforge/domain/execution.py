"""Execution state value objects.

These types model the observable state of a workflow run. They are immutable
snapshots: the engine advances them with functional updates (``start``,
``finish``, ``transition``) that return new instances instead of mutating in
place. Every status change is validated against an explicit transition table
so invalid flows are rejected at the point of transition rather than surfacing
as confusing runtime failures.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING

from flowforge.domain.errors import InvalidTransitionError

if TYPE_CHECKING:
    from collections.abc import ItemsView, Iterator, KeysView, ValuesView

    from flowforge.domain.ids import EdgeId, ExecutionId, NodeId, WorkflowId


_SNAPSHOT_SCALARS = (str, int, float, bool)


class _FrozenSnapshot(Mapping[str, object]):
    """Workflow identity data that :func:`_freeze_snapshot` has already walked.

    The type is the receipt. Only :func:`_freeze_snapshot` builds one, and only
    around values it has just frozen, so meeting one again means there is
    nothing left to do. Recognising that is the point of the type existing:
    ``dataclasses.replace`` re-runs ``__post_init__``, an execution replaces
    its state once per emitted event, and re-deriving an identical tree every
    time made a run cost time quadratic in the size of the workflow it ran.
    """

    __slots__ = ("_data",)

    def __init__(self, data: dict[str, object]) -> None:
        self._data = MappingProxyType(data)

    def __getitem__(self, key: str) -> object:
        return self._data[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    # Delegated rather than inherited: the JSON projections walk the whole
    # snapshot every time one is written, and the ``Mapping`` defaults would
    # route each of those reads back through ``__getitem__`` one key at a time.
    def keys(self) -> KeysView[str]:
        return self._data.keys()

    def items(self) -> ItemsView[str, object]:
        return self._data.items()

    def values(self) -> ValuesView[object]:
        return self._data.values()

    def __repr__(self) -> str:
        return f"{type(self).__name__}({dict(self._data)!r})"


def _freeze_snapshot(value: object) -> object:
    """Return an immutable, JSON-safe copy of workflow identity data."""
    if value is None or isinstance(value, _SNAPSHOT_SCALARS):
        return value
    if isinstance(value, _FrozenSnapshot):
        return value
    if isinstance(value, Mapping):
        return _FrozenSnapshot({str(key): _freeze_snapshot(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze_snapshot(item) for item in value)
    return str(value)


def workflow_snapshot_data(snapshot: Mapping[str, object]) -> dict[str, object]:
    """Return a mutable JSON-native projection of a frozen snapshot."""

    def thaw(value: object) -> object:
        if isinstance(value, Mapping):
            return {str(key): thaw(item) for key, item in value.items()}
        if isinstance(value, tuple):
            return [thaw(item) for item in value]
        return value

    return {str(key): thaw(value) for key, value in snapshot.items()}


class NodeStatus(StrEnum):
    """Lifecycle status of a single node within an execution."""

    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"

    WAITING = "waiting"
    """The node suspended itself, pausing the run for an external decision.

    Reached when a node returns ``NodeResult.suspend(...)`` (see
    ``core.wait``). Unlike every other non-terminal status this one does not
    resolve by the executor running more attempts: it resolves when a caller
    posts a payload to ``POST /executions/{execution_id}/resume``, which the
    executor delivers as this node's output, transitioning it straight to
    ``SUCCEEDED`` -- or when ``POST /executions/{execution_id}/cancel`` is
    called on the paused execution, transitioning it to ``CANCELLED`` instead,
    since there is no active worker to ask for a cooperative cancel.
    Deliberately not in :data:`TERMINAL_NODE_STATUSES` — the node has not
    finished, it is waiting to be told how to.
    """

    UNKNOWN = "unknown"
    """The attempt's outcome is not knowable.

    Distinct from ``FAILED`` on purpose. ``FAILED`` means the node ran and
    reported failure — the node itself asserts what happened. ``UNKNOWN`` means
    the answer was lost in transit: the plugin process died, the transport
    closed, or the request timed out without a response. The work may have
    completed, may have half-completed, or may never have started, and the
    runtime cannot tell which.

    Collapsing the two would be actively dangerous: retrying a lost answer for
    a node that already performed a payment, sent a notification, or published
    a message duplicates that side effect. ``UNKNOWN`` is therefore terminal —
    the runtime stops and surfaces the ambiguity to a human rather than
    guessing. A node whose declared effect makes repetition safe never reaches
    this status; it is retried instead (see
    :class:`~flowforge.domain.policies.NodeEffect`).
    """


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

    INDETERMINATE = "indeterminate"
    """The outcome was lost in transit and may or may not have taken effect.

    Pairs with :attr:`NodeStatus.UNKNOWN`. An operator seeing this kind must
    treat the node's external side effect as *possibly applied* and reconcile
    manually; the runtime deliberately refuses to guess.
    """


#: Node statuses that end a node's participation in a run.
#:
#: ``UNKNOWN`` is final for the same reason it exists: re-running a node whose
#: outcome was lost is exactly the duplicate side effect the status is there to
#: prevent. A resume must not quietly retry it either.
TERMINAL_NODE_STATUSES: frozenset[NodeStatus] = frozenset(
    {
        NodeStatus.SUCCEEDED,
        NodeStatus.FAILED,
        NodeStatus.SKIPPED,
        NodeStatus.TIMED_OUT,
        NodeStatus.CANCELLED,
        NodeStatus.UNKNOWN,
    }
)

_NODE_TRANSITIONS: dict[NodeStatus, frozenset[NodeStatus]] = {
    NodeStatus.PENDING: frozenset(
        {NodeStatus.RUNNING, NodeStatus.SKIPPED, NodeStatus.CANCELLED, NodeStatus.WAITING}
    ),
    NodeStatus.RUNNING: frozenset(
        {
            NodeStatus.SUCCEEDED,
            NodeStatus.FAILED,
            NodeStatus.TIMED_OUT,
            NodeStatus.CANCELLED,
            NodeStatus.UNKNOWN,
            NodeStatus.WAITING,
        }
    ),
    NodeStatus.WAITING: frozenset({NodeStatus.SUCCEEDED, NodeStatus.CANCELLED, NodeStatus.FAILED}),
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
            status: One of ``SUCCEEDED``, ``FAILED``, ``TIMED_OUT``,
                ``CANCELLED``, or ``UNKNOWN``.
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

    def suspend(self, *, at: datetime | None = None) -> NodeExecution:
        """Suspend the running attempt, pausing the run for a decision.

        The attempt is left open (no ``finished_at``, no terminal attempt
        status) because it has not concluded — it is waiting on
        :meth:`resume_with_output` to conclude it. Only a ``RUNNING`` node can
        suspend, mirroring :meth:`finish`.

        Raises:
            InvalidTransitionError: If the node is not currently ``RUNNING``.
        """
        if self.status is not NodeStatus.RUNNING:
            raise InvalidTransitionError(f"cannot suspend node from status {self.status.value}")
        current = self.attempts[-1]
        waiting = replace(current, status=NodeStatus.WAITING)
        return replace(self, status=NodeStatus.WAITING, attempts=(*self.attempts[:-1], waiting))

    def resume_with_output(self, output: object, *, at: datetime | None = None) -> NodeExecution:
        """Complete a waiting node with the payload supplied to resume it.

        The executor, not the node, supplies ``output`` here: a resume posts a
        decision to ``POST /executions/{execution_id}/resume``, and that
        payload becomes this node's output as though the node itself had
        returned it.

        Raises:
            InvalidTransitionError: If the node is not currently ``WAITING``.
        """
        if self.status is not NodeStatus.WAITING:
            raise InvalidTransitionError(f"cannot resume node from status {self.status.value}")
        current = self.attempts[-1]
        finished = replace(
            current, status=NodeStatus.SUCCEEDED, finished_at=at or datetime.now(UTC)
        )
        return replace(
            self,
            status=NodeStatus.SUCCEEDED,
            attempts=(*self.attempts[:-1], finished),
            output=output,
        )

    def fail_waiting(self, error: ExecutionError, *, at: datetime | None = None) -> NodeExecution:
        """Fail a waiting node whose wait deadline passed with ``on_timeout: "fail"``.

        Mirrors :meth:`resume_with_output`, but concludes the open attempt as
        ``FAILED`` instead of delivering an external payload as success --
        the timeout sweeper's answer to a decision that never arrived.

        Raises:
            InvalidTransitionError: If the node is not currently ``WAITING``.
        """
        if self.status is not NodeStatus.WAITING:
            raise InvalidTransitionError(
                f"cannot fail waiting node from status {self.status.value}"
            )
        current = self.attempts[-1]
        finished = replace(
            current, status=NodeStatus.FAILED, finished_at=at or datetime.now(UTC), error=error
        )
        return replace(self, status=NodeStatus.FAILED, attempts=(*self.attempts[:-1], finished))

    def skip(self) -> NodeExecution:
        """Mark a node that will not run (branch not taken, etc.).

        Only a ``PENDING`` node can be skipped.

        Raises:
            InvalidTransitionError: If the node is not currently ``PENDING``.
        """
        if self.status is not NodeStatus.PENDING:
            raise InvalidTransitionError(f"cannot skip node from status {self.status.value}")
        return replace(self, status=NodeStatus.SKIPPED)

    def requeue(self) -> NodeExecution:
        """Prepare a completed loop-body node for its next iteration.

        The recorded attempts are cleared along with the output, because an
        attempt answers "is this a retry of work I already tried?" and a new
        iteration is not. Carrying them forward makes a node that has never
        failed report a rising :attr:`NodeAttempt.number` — three clean passes
        recorded as "three attempts, all succeeded", which is not a coherent
        retry record, and which a node reading ``context.attempt > 1`` or an
        operator reading "attempt 3" in the UI both misread as failure.

        Nothing is lost: ``attempts`` is a projection of the node's *current*
        state, while the cross-iteration history lives in the event stream,
        where every ``node.*`` event carries both ``attempt`` and
        ``iteration``. The retry budget already reset per iteration, so this
        makes the recorded state agree with the behaviour rather than changing
        it.
        """
        if self.status not in (NodeStatus.SUCCEEDED, NodeStatus.SKIPPED):
            raise InvalidTransitionError(f"cannot requeue node from status {self.status.value}")
        return replace(self, status=NodeStatus.PENDING, output=None, attempts=())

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
        workflow_version: Immutable revision of the workflow that was
            compiled for this run. ``None`` exists only for legacy snapshots
            and pre-resolution pending jobs.
        workflow_snapshot: Full safe definition used by the run. It excludes
            webhook secrets and is recursively frozen so later workflow edits
            cannot mutate execution history by aliasing nested config values.
        schedule_sequence: Durable high-water mark of emitted execution event
            ordering. A resumed executor starts after this value.
        trigger: How the run that produced this snapshot was started
            (``"manual"``, ``"cron"``, ``"webhook"``, ``"resume"``,
            ``"workflow"`` for a sub-workflow started by
            ``core.workflow.call``). Defaults to ``"manual"`` for legacy
            snapshots that predate this field.
        inputs: The run's payload -- what ``workflow.*`` expressions were
            evaluated against. A resume keeps the *original* run's inputs
            here; the payload posted to resume a waiting node is that node's
            output, not the execution's inputs. Frozen like ``nodes`` and
            ``loop_iterations``.
        resume_deadline: UTC deadline past which a ``PAUSED`` execution's wait
            is swept by :class:`~flowforge.application.wait_deadlines.WaitDeadlineSweeper`,
            derived from the waiting ``core.wait`` node's ``timeout_seconds``
            config. ``None`` means the wait never expires on its own. Set only
            while pausing; cleared whenever the execution leaves ``PAUSED``.
        resume_token: Single-use bearer credential minted when the execution
            pauses, letting a caller without a platform login resume it via
            ``X-FlowOS-Resume-Token`` instead of a JWT. Cleared whenever the
            execution leaves ``PAUSED`` (resumed, timed out, or cancelled), so
            a stale token never resumes anything.
        cancel_requested_at: UTC instant a cancel was durably recorded via
            :meth:`~flowforge.application.ports.ExecutionRepository.request_cancel`,
            or ``None`` when no cancel is outstanding. Set only while the
            stored status is ``PENDING`` or ``RUNNING`` -- a ``PAUSED``
            execution has no worker to notice the flag and is cancelled
            directly instead -- and cleared the moment the execution reaches
            a terminal status. Lets a cancel outlive the worker that was
            running the job: a claim, or a running executor, can see this set
            and stop without needing to be the same process that received the
            request.
        parent_execution_id: The execution that invoked this one as a
            sub-workflow via ``core.workflow.call``, or ``None`` for a
            top-level run. Stamped by
            :class:`~flowforge.application.workflow_calls.SchedulerWorkflowInvoker`
            after submission, never by the executor -- see
            :meth:`~flowforge.application.ports.ExecutionRepository.set_parent_execution_id`.
    """

    execution_id: ExecutionId
    workflow_id: WorkflowId
    status: ExecutionStatus
    started_at: datetime
    finished_at: datetime | None = None
    nodes: Mapping[NodeId, NodeExecution] = field(default_factory=dict)
    error: ExecutionError | None = None
    loop_iterations: Mapping[EdgeId, int] = field(default_factory=dict)
    workflow_version: int | None = None
    workflow_snapshot: Mapping[str, object] = field(default_factory=dict)
    schedule_sequence: int = 0
    trigger: str = "manual"
    inputs: Mapping[str, object] = field(default_factory=dict)
    resume_deadline: datetime | None = None
    resume_token: str | None = None
    cancel_requested_at: datetime | None = None
    parent_execution_id: ExecutionId | None = None

    def __post_init__(self) -> None:
        if self.workflow_version is not None and self.workflow_version < 1:
            raise ValueError(f"workflow_version must be >= 1 when set, got {self.workflow_version}")
        if self.schedule_sequence < 0:
            raise ValueError(f"schedule_sequence must be >= 0, got {self.schedule_sequence}")
        for node_id, node in self.nodes.items():
            if node.node_id != node_id:
                raise ValueError(f"node key {node_id} does not match node.node_id {node.node_id}")
        object.__setattr__(self, "nodes", MappingProxyType(dict(self.nodes)))
        object.__setattr__(self, "loop_iterations", MappingProxyType(dict(self.loop_iterations)))
        object.__setattr__(self, "inputs", MappingProxyType(dict(self.inputs)))
        frozen_snapshot = _freeze_snapshot(self.workflow_snapshot)
        if not isinstance(frozen_snapshot, Mapping):  # pragma: no cover - field typing guards this
            raise ValueError("workflow_snapshot must be a mapping")
        object.__setattr__(self, "workflow_snapshot", frozen_snapshot)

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

    @property
    def waiting_node_id(self) -> NodeId | None:
        """Return the id of the node currently ``WAITING``, if any.

        Derived from node status rather than stored separately, so it needs no
        extra field to round-trip through a checkpoint or the executions
        store: ``NodeStatus.WAITING`` already does, like every other status.

        Only one ``core.wait`` node is supported at a pause point. Two nodes
        suspending in the same batch is possible in principle but a resume
        payload can only answer one decision, so this returns the first found
        in (arbitrary) mapping order; workflows should not rely on more than
        one concurrently waiting node.
        """
        for node_id, node in self.nodes.items():
            if node.status is NodeStatus.WAITING:
                return node_id
        return None

    def with_loop_iteration(self, edge_id: EdgeId, iteration: int) -> ExecutionState:
        """Record the durable one-based completed iteration for a loop."""
        if iteration < 1:
            raise ValueError(f"loop iteration must be >= 1, got {iteration}")
        iterations = dict(self.loop_iterations)
        previous = iterations.get(edge_id, 0)
        if iteration < previous:
            raise ValueError(
                f"loop {edge_id} iteration cannot move backwards from {previous} to {iteration}"
            )
        iterations[edge_id] = iteration
        return replace(self, loop_iterations=iterations)
