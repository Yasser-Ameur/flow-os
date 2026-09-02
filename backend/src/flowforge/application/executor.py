"""Asynchronous DAG executor for compiled workflow plans.

The executor walks the plan's parallel batches, runs every ready node
concurrently, and folds the results into an immutable :class:`ExecutionState`.
It implements retries, per-attempt and hard timeouts, conditional edges,
cancellation, and checkpoint-based resume.

Node outcomes are applied through the domain transition tables, so every
status change is validated. A terminal node failure (after retries are
exhausted) fails the whole execution; a cancellation request aborts the
remaining work and marks the execution cancelled.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from contextlib import AsyncExitStack, asynccontextmanager, contextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from random import Random
from typing import TYPE_CHECKING, cast
from uuid import UUID, uuid4

from flowforge.application.credentials import (
    CredentialResolutionError,
    resolve_credentials_for_config,
)
from flowforge.application.events import (
    KIND_EXECUTION_CANCELLED,
    KIND_EXECUTION_FAILED,
    KIND_EXECUTION_PAUSED,
    KIND_EXECUTION_RESUMED,
    KIND_EXECUTION_STARTED,
    KIND_EXECUTION_SUCCEEDED,
    KIND_LOOP_EXHAUSTED,
    KIND_LOOP_EXITED,
    KIND_LOOP_ITERATION_COMPLETED,
    KIND_LOOP_ITERATION_STARTED,
    KIND_NODE_CANCELLED,
    KIND_NODE_FAILED,
    KIND_NODE_SKIPPED,
    KIND_NODE_STARTED,
    KIND_NODE_SUCCEEDED,
    KIND_NODE_TIMED_OUT,
    KIND_NODE_UNKNOWN,
    KIND_NODE_WAITING,
    KIND_ROUTE_EVALUATED,
    EventBus,
    ExecutionEvent,
)
from flowforge.application.expressions import ExpressionError, interpolate, satisfies
from flowforge.domain.errors import IndeterminateOutcomeError
from flowforge.domain.execution import (
    ErrorKind,
    ExecutionError,
    ExecutionState,
    ExecutionStatus,
    NodeExecution,
    NodeStatus,
)
from flowforge.domain.ids import ExecutionId
from flowforge.domain.policies import NodeEffect, node_effect_from_wire
from flowforge.domain.resources import ConcurrencyLimits
from flowforge.domain.workflow import LoopExhaustion
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
    from contextlib import AbstractContextManager

    from flowforge.application.compiler import (
        CompiledEdge,
        CompiledExecutionPlan,
        CompiledLoop,
        CompiledNode,
    )
    from flowforge.application.ports import CredentialProvider, NodeRegistry, NodeTracer
    from flowforge.domain.ids import EdgeId, NodeId
    from flowforge.domain.policies import RetryPolicy, TimeoutPolicy

#: Node statuses a resume must not re-run.
#:
#: ``UNKNOWN`` belongs here for the same reason it exists: re-running a node
#: whose outcome was lost is exactly the duplicate side effect the status
#: prevents. ``FAILED``/``TIMED_OUT`` stay absent because those are definite
#: outcomes and remain retryable.
_FINAL_NODE_STATUSES = frozenset(
    {NodeStatus.SUCCEEDED, NodeStatus.SKIPPED, NodeStatus.CANCELLED, NodeStatus.UNKNOWN}
)
#: Node statuses that fail the enclosing execution.
_FAILING_NODE_STATUSES = frozenset({NodeStatus.FAILED, NodeStatus.TIMED_OUT, NodeStatus.UNKNOWN})
_TERMINAL_EXECUTION_STATUSES = frozenset(
    {ExecutionStatus.SUCCEEDED, ExecutionStatus.FAILED, ExecutionStatus.CANCELLED}
)


class _InputResolutionError(Exception):
    """Raised when an incoming edge cannot deliver the requested data."""


@asynccontextmanager
async def _sync[T](manager: AbstractContextManager[T]) -> AsyncIterator[T]:
    """Use a synchronous context manager inside an ``async with``.

    The tracer port is deliberately synchronous — a span is not I/O — but it
    has to compose with the asynchronous admission gate. Adapting here keeps
    the port simple rather than making every tracer implementation async.
    """
    with manager as value:
        yield value


class _Dispatch:
    """Tracks whether an attempt actually reached the node implementation.

    A per-attempt timeout means very different things either side of that line.
    Before dispatch — while credentials resolve or a concurrency slot is
    awaited — nothing has touched the outside world, so a timeout is a clean
    failure and always safe to retry. After dispatch the request is in the
    node's (or a remote service's) hands, so a timeout is *indeterminate* for a
    node whose effects are not repeatable.

    Without this distinction the runtime would have to treat every timeout as
    indeterminate and would strand runs that never started work.
    """

    __slots__ = ("started",)

    def __init__(self) -> None:
        self.started = False


@dataclass(frozen=True, slots=True)
class _AttemptOutcome:
    """Result of racing a single node attempt against timeouts and cancels.

    ``kind`` is one of ``succeeded``, ``failed``, ``cancelled``, ``timed_out``,
    or ``indeterminate`` — the last meaning the answer was lost rather than
    reported.
    """

    kind: str
    result: NodeResult | None = None
    error: ExecutionError | None = None
    dispatched: bool = False


@dataclass(frozen=True, slots=True)
class _RouteDecision:
    """The deterministic evaluation result for one incoming edge."""

    edge: CompiledEdge
    taken: bool
    reason: str


class WorkflowExecutor:
    """Runs a :class:`CompiledExecutionPlan` against a node registry.

    Args:
        plan: Compiled plan to execute.
        registry: Resolves node type keys to runners.
        bus: Optional event bus; events are published to a fresh bus by
            default.
        credential_provider: Optional provider that resolves each node's
            declared credentials before it runs. When unset (or when a node
            declares none), nodes receive an empty credential mapping.
        tracer: Optional tracer wrapping each node attempt in a span. When
            unset, nodes receive ``trace_id=None`` and nothing is exported.
        concurrency: Bounds on how many node attempts run at once. A batch is
            still *scheduled* in full — the plan is unchanged — but admission
            into the runner is gated, so a thousand-way fan-out becomes a
            thousand queued coroutines rather than a thousand simultaneous
            plugin requests. ``None`` uses the default bound.
        admission: Optional shared semaphore bounding node attempts across
            *every* execution on this worker. The scheduler passes one so
            concurrent workflows compete for a single budget instead of each
            getting its own.
        delivery_id: Identity of the run this executor is performing, stamped
            on every event it publishes. Duplicate delivery puts two live
            executors on one ``execution_id``, each numbering its own events
            from its own counter, so the ordering ids only address an event
            within one of them. The scheduler passes the id of the claim; a
            direct caller gets a fresh one.
    """

    def __init__(
        self,
        *,
        plan: CompiledExecutionPlan,
        registry: NodeRegistry,
        bus: EventBus | None = None,
        credential_provider: CredentialProvider | None = None,
        tracer: NodeTracer | None = None,
        concurrency: ConcurrencyLimits | None = None,
        admission: asyncio.Semaphore | None = None,
        workflow_snapshot: Mapping[str, object] | None = None,
        delivery_id: UUID | None = None,
    ) -> None:
        self._plan = plan
        self._registry = registry
        self._bus = bus if bus is not None else EventBus()
        self._credential_provider = credential_provider
        self._tracer = tracer
        self._concurrency = concurrency or ConcurrencyLimits()
        self._global_gate = admission
        per_workflow = self._concurrency.max_concurrent_nodes_per_workflow
        self._workflow_gate = asyncio.Semaphore(per_workflow) if per_workflow is not None else None
        self._delivery_id = delivery_id if delivery_id is not None else uuid4()
        self._cancel_event = asyncio.Event()
        self._publish_lock = asyncio.Lock()
        self._random = Random()
        self._execution_id: ExecutionId
        self._schedule_sequence = 0
        self._workflow_snapshot = (
            dict(workflow_snapshot)
            if workflow_snapshot is not None
            else _compiled_plan_snapshot(plan)
        )
        self._sequence_checkpoint: Callable[[ExecutionState], Awaitable[object]] | None = None
        self._cancel_check: Callable[[], Awaitable[bool]] | None = None
        self._durable_state: ExecutionState
        self._deadline: datetime | None = None

    async def execute(
        self,
        *,
        execution_id: ExecutionId | None = None,
        inputs: Mapping[str, object] | None = None,
        resume_from: ExecutionState | None = None,
        on_checkpoint: Callable[[ExecutionState], Awaitable[object]] | None = None,
        on_sequence_checkpoint: Callable[[ExecutionState], Awaitable[object]] | None = None,
        sequence_floor: int = 0,
        cancel_check: Callable[[], Awaitable[bool]] | None = None,
    ) -> ExecutionState:
        """Execute (or resume) the plan and return the final execution state.

        Args:
            execution_id: Identifier for the run; generated when omitted.
            inputs: Workflow inputs exposed to expressions as ``workflow``.
            resume_from: Prior snapshot to continue from. Nodes already in a
                final status are not re-run; a failed node continues from its
                next attempt.
            on_checkpoint: Optional coroutine accepting the current
                :class:`ExecutionState`; awaited after every batch that
                completes without failure so callers can durably capture a
                clean progress frontier for resume.
            on_sequence_checkpoint: Optional durable high-watermark writer.
                It is awaited before each event is published, preventing a
                resumed worker from reusing an ordering id even when the prior
                worker crashed inside an event subscriber between batches.
            sequence_floor: Ordering ids already recorded as emitted for this
                execution. A run that restarts rather than resumes -- which is
                what a redelivered job does -- would otherwise number from zero
                over ids the previous delivery already used.
            cancel_check: Optional coroutine reporting whether a *durable*
                cancel has been recorded for this execution (see
                ``ExecutionRepository.request_cancel``), independent of
                whether this worker's own :meth:`cancel` was ever called.
                Awaited at the same batch and loop-iteration boundaries as
                :meth:`_expired`, so a cancel requested against a run another
                replica is executing still takes effect here -- within one
                node attempt, the same bound ``max_duration_seconds`` gives.

        Returns:
            The final :class:`ExecutionState`.

        Raises:
            InvalidTransitionError: If ``resume_from`` is in an invalid state.
        """
        if resume_from is not None and resume_from.status in _TERMINAL_EXECUTION_STATUSES:
            return resume_from
        self._execution_id = execution_id or ExecutionId(uuid4())
        self._schedule_sequence = max(
            resume_from.schedule_sequence if resume_from is not None else 0,
            sequence_floor,
        )
        self._sequence_checkpoint = on_sequence_checkpoint
        self._cancel_check = cancel_check
        workflow_inputs = inputs or {}
        # Measured from the start of this attempt, like a node timeout, so a
        # job that waited in a queue is not instantly over budget on resume.
        self._deadline = (
            datetime.now(UTC) + timedelta(seconds=self._plan.max_duration_seconds)
            if self._plan.max_duration_seconds is not None
            else None
        )
        state = self._build_state(resume_from)
        self._durable_state = state

        if resume_from is not None:
            if state.status is not ExecutionStatus.RUNNING:
                state = state.transition(ExecutionStatus.RUNNING)
            state = self._remember_state(state)
            await self._publish(KIND_EXECUTION_RESUMED)
        else:
            state = state.transition(ExecutionStatus.RUNNING)
            state = self._remember_state(state)
            await self._publish(KIND_EXECUTION_STARTED)

        cancelled = False
        paused = False
        failure: ExecutionError | None = None
        try:
            for batch in self._plan.batches:
                await self._check_durable_cancel()
                if self._cancel_event.is_set():
                    cancelled = True
                    break
                failure = self._expired()
                if failure is not None:
                    break
                state, failure = await self._run_batch(batch, state, workflow_inputs, iteration=1)
                if failure is None:
                    state = self._remember_state(state)
                if failure is not None:
                    break
                if state.waiting_node_id is not None:
                    paused = True
                    break
                state, failure = await self._run_loops_after_batch(
                    batch,
                    state,
                    workflow_inputs,
                    on_checkpoint=on_checkpoint,
                )
                if failure is None and state.waiting_node_id is None:
                    state = await self._checkpoint_frontier(state, on_checkpoint)
                if failure is not None:
                    break
                if state.waiting_node_id is not None:
                    paused = True
                    break
                if self._cancel_event.is_set():
                    cancelled = True
                    break
        except Exception as exc:
            failure = ExecutionError(ErrorKind.RUNTIME, f"execution aborted: {exc}", node_id=None)
            state = state.transition(ExecutionStatus.FAILED)
            state = replace(state, error=failure)
            # The exception escapes and the job is redelivered from its last
            # clean frontier. Persist the sequence high-water mark, but do not
            # replace that resumable RUNNING frontier with this transient
            # worker-local failure snapshot.
            await self._publish(KIND_EXECUTION_FAILED, error=failure)
            raise

        if cancelled:
            state = state.transition(ExecutionStatus.CANCELLED)
            await self._publish(KIND_EXECUTION_CANCELLED)
        elif paused:
            # A suspended node is a clean pause, not a failure: the run
            # finished this attempt normally and is waiting on a decision
            # rather than on more attempts. Checkpointed here (after the
            # PAUSED transition) so the durable frontier reflects the status
            # a resume will find, not the RUNNING status batches checkpoint
            # under.
            state = state.transition(ExecutionStatus.PAUSED)
            state = self._remember_state(state)
            state = await self._checkpoint_frontier(state, on_checkpoint)
            await self._publish(KIND_EXECUTION_PAUSED)
        elif failure is not None:
            state = state.transition(ExecutionStatus.FAILED)
            state = replace(state, error=failure)
            await self._publish(KIND_EXECUTION_FAILED, error=failure)
        else:
            state = state.transition(ExecutionStatus.SUCCEEDED)
            await self._publish(KIND_EXECUTION_SUCCEEDED)
        return replace(state, schedule_sequence=self._schedule_sequence)

    def _expired(self) -> ExecutionError | None:
        """Return a timeout error when this run attempt is over its budget.

        Checked at batch and loop-iteration boundaries, where nothing is in
        flight, so no work is abandoned mid-attempt. A node already running
        when the deadline passes is still bounded by its own timeout, so the
        worst-case overshoot is one node attempt rather than unbounded.
        """
        if self._deadline is None or datetime.now(UTC) < self._deadline:
            return None
        assert self._plan.max_duration_seconds is not None
        return ExecutionError(
            ErrorKind.TIMEOUT,
            f"execution exceeded its {self._plan.max_duration_seconds}s budget",
            node_id=None,
        )

    async def cancel(self) -> None:
        """Request cancellation; in-flight attempts are aborted at the next
        check, and the execution finishes with ``CANCELLED`` status."""
        self._cancel_event.set()

    async def _check_durable_cancel(self) -> None:
        """Fold a durably-recorded cancel into this run's own cancel event.

        Checked at the same batch and loop-iteration boundaries as
        :meth:`_expired`. Once folded in, every existing cancellation path --
        aborting an in-flight attempt via the race in :meth:`_run_attempt`,
        skipping the rest of a batch, transitioning to ``CANCELLED`` -- runs
        exactly as it does for a same-process :meth:`cancel` call; this method
        only supplies the trigger a different worker's request left behind.
        """
        if self._cancel_check is None or self._cancel_event.is_set():
            return
        if await self._cancel_check():
            self._cancel_event.set()

    def _build_state(self, resume_from: ExecutionState | None) -> ExecutionState:
        nodes: dict[NodeId, NodeExecution] = {}
        for node_id in self._plan.nodes:
            if resume_from is not None and node_id in resume_from.nodes:
                nodes[node_id] = resume_from.nodes[node_id]
            else:
                nodes[node_id] = NodeExecution(node_id)
        return ExecutionState(
            execution_id=self._execution_id,
            workflow_id=self._plan.workflow_id,
            status=resume_from.status if resume_from is not None else ExecutionStatus.PENDING,
            started_at=resume_from.started_at if resume_from is not None else datetime.now(UTC),
            nodes=nodes,
            error=resume_from.error if resume_from is not None else None,
            loop_iterations=(resume_from.loop_iterations if resume_from is not None else {}),
            workflow_version=(
                resume_from.workflow_version
                if resume_from is not None and resume_from.workflow_version is not None
                else self._plan.version
            ),
            workflow_snapshot=(
                resume_from.workflow_snapshot
                if resume_from is not None and resume_from.workflow_snapshot
                else self._workflow_snapshot
            ),
            schedule_sequence=self._schedule_sequence,
        )

    async def _run_batch(
        self,
        batch: tuple[NodeId, ...],
        state: ExecutionState,
        workflow_inputs: Mapping[str, object],
        *,
        iteration: int,
        active_loop_edge: CompiledEdge | None = None,
    ) -> tuple[ExecutionState, ExecutionError | None]:
        runnable: list[NodeId] = []
        inputs_by_node: dict[NodeId, dict[str, object]] = {}
        skipped: list[NodeId] = []
        for node_id in batch:
            current = state.nodes[node_id]
            if current.status in _FINAL_NODE_STATUSES:
                continue
            try:
                decisions = self._route_decisions(
                    node_id,
                    state,
                    workflow_inputs,
                    active_loop_edge=active_loop_edge,
                )
            except ExpressionError as exc:
                return state, ExecutionError(
                    ErrorKind.CONFIGURATION,
                    f"invalid condition on node {node_id}: {exc}",
                    node_id=node_id,
                )
            for decision in decisions:
                await self._publish_route(decision, iteration=iteration)
            if self._join_satisfied(node_id, decisions):
                try:
                    inputs_by_node[node_id] = self._collect_inputs(decisions, state)
                except _InputResolutionError as exc:
                    return state, ExecutionError(ErrorKind.CONFIGURATION, str(exc), node_id=node_id)
                runnable.append(node_id)
            else:
                skipped.append(node_id)

        if runnable:
            results = await self._execute_runnable(
                runnable,
                inputs_by_node,
                state,
                workflow_inputs,
                iteration=iteration,
            )
            for node_exec in results:
                state = state.with_node(node_exec)

        for node_id in skipped:
            current = state.nodes[node_id]
            if current.status is NodeStatus.PENDING:
                node_exec = current.skip()
                state = state.with_node(node_exec)
                await self._publish(KIND_NODE_SKIPPED, node_exec=node_exec)

        for node_id in batch:
            current = state.nodes[node_id]
            if current.status in _FAILING_NODE_STATUSES:
                error = current.last_attempt.error if current.last_attempt is not None else None
                if error is None:
                    error = ExecutionError(
                        ErrorKind.RUNTIME, f"node {node_id} failed", node_id=node_id
                    )
                return state, error
        return state, None

    def _route_decisions(
        self,
        node_id: NodeId,
        state: ExecutionState,
        workflow_inputs: Mapping[str, object],
        *,
        active_loop_edge: CompiledEdge | None,
    ) -> tuple[_RouteDecision, ...]:
        decisions: list[_RouteDecision] = []
        for edge in self._plan.incoming_edges(node_id):
            if edge.is_loop and edge is not active_loop_edge:
                continue
            source = state.nodes[edge.source]
            if source.status is not NodeStatus.SUCCEEDED:
                decisions.append(_RouteDecision(edge, False, f"source_{source.status.value}"))
                continue
            taken = edge.condition is None or satisfies(
                _condition_expression(edge.condition),
                {"output": source.output, "workflow": workflow_inputs},
            )
            decisions.append(
                _RouteDecision(edge, taken, "condition_true" if taken else "condition_false")
            )
        return tuple(decisions)

    def _join_satisfied(self, node_id: NodeId, decisions: tuple[_RouteDecision, ...]) -> bool:
        if not decisions:
            return True
        node = self._plan.nodes[node_id]
        taken = sum(decision.taken for decision in decisions)
        if node.join_policy.value == "all":
            # False conditions and branches skipped upstream are inactive,
            # not missing ALL-join participants. At least one route must still
            # be active or a fully bypassed branch would run like a root.
            inactive = {"condition_false", "source_skipped"}
            return taken > 0 and all(
                decision.taken or decision.reason in inactive for decision in decisions
            )
        if node.join_policy.value == "any":
            return taken >= 1
        assert node.join_threshold is not None
        return taken >= node.join_threshold

    def _collect_inputs(
        self, decisions: tuple[_RouteDecision, ...], state: ExecutionState
    ) -> dict[str, object]:
        inputs: dict[str, object] = {}
        for decision in decisions:
            if not decision.taken:
                continue
            edge = decision.edge
            source_output = state.nodes[edge.source].output
            if edge.data_key is not None:
                if not isinstance(source_output, Mapping) or edge.data_key not in source_output:
                    raise _InputResolutionError(
                        f"output key {edge.data_key!r} missing from node {edge.source}"
                    )
                value = source_output[edge.data_key]
            else:
                value = source_output
            key = edge.input_key or str(edge.source)
            if edge.aggregation is not None:
                current = inputs.setdefault(key, [])
                assert isinstance(current, list)
                current.append(value)
            else:
                inputs[key] = value
        return inputs

    async def _run_loops_after_batch(
        self,
        batch: tuple[NodeId, ...],
        state: ExecutionState,
        workflow_inputs: Mapping[str, object],
        *,
        on_checkpoint: Callable[[ExecutionState], Awaitable[object]] | None,
    ) -> tuple[ExecutionState, ExecutionError | None]:
        """Run loop regions whose exit node completed in this main batch."""
        for loop in self._plan.loops:
            if loop.edge.source not in batch:
                continue
            source = state.nodes[loop.edge.source]
            if source.status not in (NodeStatus.SUCCEEDED, NodeStatus.SKIPPED):
                continue
            completed = state.loop_iterations.get(loop.edge.edge_id, 0)
            if completed == 0:
                completed = 1
                state = state.with_loop_iteration(loop.edge.edge_id, completed)
                state = self._remember_state(state)
            state, failure = await self._run_loop(
                loop,
                state,
                workflow_inputs,
                completed=completed,
                on_checkpoint=on_checkpoint,
            )
            paused = state.waiting_node_id is not None
            if failure is not None or self._cancel_event.is_set() or paused:
                return state, failure
        return state, None

    async def _execute_runnable(
        self,
        runnable: list[NodeId],
        inputs_by_node: Mapping[NodeId, Mapping[str, object]],
        state: ExecutionState,
        workflow_inputs: Mapping[str, object],
        *,
        iteration: int,
    ) -> list[NodeExecution]:
        """Run a batch without materialising an unbounded number of tasks."""
        configured = tuple(
            limit
            for limit in (
                self._concurrency.max_concurrent_nodes,
                self._concurrency.max_concurrent_nodes_per_workflow,
            )
            if limit is not None
        )
        window = min(configured) if configured else len(runnable)
        results: list[NodeExecution] = []
        for offset in range(0, len(runnable), window):
            node_ids = runnable[offset : offset + window]
            results.extend(
                await asyncio.gather(
                    *(
                        self._execute_node(
                            self._plan.nodes[node_id],
                            inputs=inputs_by_node[node_id],
                            workflow_inputs=workflow_inputs,
                            initial=state.nodes[node_id],
                            iteration=iteration,
                        )
                        for node_id in node_ids
                    )
                )
            )
            if self._cancel_event.is_set():
                for node_id in runnable[offset + window :]:
                    node_exec = state.nodes[node_id].cancel(at=datetime.now(UTC))
                    results.append(node_exec)
                    await self._publish(
                        KIND_NODE_CANCELLED,
                        node_exec=node_exec,
                        iteration=iteration,
                    )
                break
        return results

    async def _run_loop(
        self,
        loop: CompiledLoop,
        state: ExecutionState,
        workflow_inputs: Mapping[str, object],
        *,
        completed: int,
        on_checkpoint: Callable[[ExecutionState], Awaitable[object]] | None,
    ) -> tuple[ExecutionState, ExecutionError | None]:
        """Execute one bounded loop until its predicate exits or its cap wins."""
        edge = loop.edge
        assert edge.max_iterations is not None
        while completed < edge.max_iterations:
            await self._check_durable_cancel()
            if self._cancel_event.is_set():
                return state, None
            expired = self._expired()
            if expired is not None:
                return state, expired
            source = state.nodes[edge.source]
            try:
                taken = source.status is NodeStatus.SUCCEEDED and (
                    edge.condition is None
                    or satisfies(
                        _condition_expression(edge.condition),
                        {"output": source.output, "workflow": workflow_inputs},
                    )
                )
            except ExpressionError as exc:
                return state, ExecutionError(
                    ErrorKind.CONFIGURATION,
                    f"invalid loop condition on edge {edge.edge_id}: {exc}",
                    node_id=edge.source,
                )
            reason = (
                "condition_true"
                if taken
                else (
                    "condition_false"
                    if source.status is NodeStatus.SUCCEEDED
                    else f"source_{source.status.value}"
                )
            )
            await self._publish_route(_RouteDecision(edge, taken, reason), iteration=completed)
            if not taken:
                await self._publish(
                    KIND_LOOP_EXITED,
                    edge_id=edge.edge_id,
                    iteration=completed,
                    max_iterations=edge.max_iterations,
                    reason=reason,
                )
                return state, None

            next_iteration = completed + 1
            await self._publish(
                KIND_LOOP_ITERATION_STARTED,
                edge_id=edge.edge_id,
                iteration=next_iteration,
                max_iterations=edge.max_iterations,
            )
            for loop_batch in loop.batches:
                for node_id in loop_batch:
                    current = state.nodes[node_id]
                    if current.status in (NodeStatus.SUCCEEDED, NodeStatus.SKIPPED):
                        state = state.with_node(current.requeue())
                state, failure = await self._run_batch(
                    loop_batch,
                    state,
                    workflow_inputs,
                    iteration=next_iteration,
                    active_loop_edge=edge,
                )
                if failure is None:
                    state = self._remember_state(state)
                paused = state.waiting_node_id is not None
                if failure is not None or self._cancel_event.is_set() or paused:
                    return state, failure
            completed = next_iteration
            state = state.with_loop_iteration(edge.edge_id, completed)
            state = self._remember_state(state)
            await self._publish(
                KIND_LOOP_ITERATION_COMPLETED,
                edge_id=edge.edge_id,
                iteration=completed,
                max_iterations=edge.max_iterations,
            )
            state = await self._checkpoint_frontier(state, on_checkpoint)

        await self._publish(
            KIND_LOOP_EXHAUSTED,
            edge_id=edge.edge_id,
            iteration=completed,
            max_iterations=edge.max_iterations,
            reason="max_iterations_reached",
        )
        if edge.on_exhaustion is LoopExhaustion.FAIL:
            # The condition was still true when the bound ran out, so the loop
            # was cut off rather than finished. Continuing would let downstream
            # nodes consume the furthest value reached and report a successful
            # run over a result the loop never actually arrived at.
            return state, ExecutionError(
                ErrorKind.CONFIGURATION,
                f"loop on edge {edge.edge_id} did not converge within "
                f"{edge.max_iterations} iteration(s); its condition was still "
                f"true when the bound was reached",
                node_id=edge.source,
            )
        return state, None

    async def _publish_route(self, decision: _RouteDecision, *, iteration: int) -> None:
        await self._publish(
            KIND_ROUTE_EVALUATED,
            node_id=decision.edge.target,
            edge_id=decision.edge.edge_id,
            route_taken=decision.taken,
            reason=decision.reason,
            iteration=iteration,
        )

    async def _execute_node(
        self,
        compiled: CompiledNode,
        *,
        inputs: Mapping[str, object],
        workflow_inputs: Mapping[str, object],
        initial: NodeExecution,
        iteration: int,
    ) -> NodeExecution:
        retry_policy = compiled.retry_policy
        timeout_policy = compiled.timeout_policy
        node_exec = initial
        attempt_offset = len(initial.attempts) if initial.status is NodeStatus.PENDING else 0
        hard_deadline: datetime | None = None
        if timeout_policy is not None and timeout_policy.hard_timeout_seconds is not None:
            hard_deadline = datetime.now(UTC) + timedelta(
                seconds=timeout_policy.hard_timeout_seconds
            )
        while True:
            if self._cancel_event.is_set():
                if node_exec.status is NodeStatus.PENDING:  # pragma: no cover - unreachable
                    node_exec = node_exec.cancel(at=datetime.now(UTC))
                    await self._publish(
                        KIND_NODE_CANCELLED, node_exec=node_exec, iteration=iteration
                    )
                return node_exec

            attempt_count = len(node_exec.attempts) - attempt_offset
            if attempt_count > 0:
                if retry_policy is None or attempt_count >= retry_policy.max_attempts:
                    return node_exec
                await self._sleep_or_cancel(
                    retry_policy.delay_for(attempt_count, randomness=self._random)
                )
                if self._cancel_event.is_set():
                    return node_exec

            attempt = len(node_exec.attempts) + 1
            node_exec = node_exec.start(attempt, at=datetime.now(UTC))
            await self._publish(
                KIND_NODE_STARTED,
                node_exec=node_exec,
                attempt=attempt,
                iteration=iteration,
            )
            outcome = await self._run_attempt(
                compiled, inputs, workflow_inputs, attempt, timeout_policy, iteration=iteration
            )

            if outcome.kind == "suspended":
                node_exec = node_exec.suspend(at=datetime.now(UTC))
                await self._publish(
                    KIND_NODE_WAITING,
                    node_exec=node_exec,
                    attempt=attempt,
                    iteration=iteration,
                )
                return node_exec
            if outcome.kind == "succeeded":
                assert outcome.result is not None
                node_exec = replace(node_exec, output=dict(outcome.result.outputs))
                node_exec = node_exec.finish(NodeStatus.SUCCEEDED, at=datetime.now(UTC))
                await self._publish(
                    KIND_NODE_SUCCEEDED,
                    node_exec=node_exec,
                    attempt=attempt,
                    iteration=iteration,
                )
                return node_exec
            if outcome.kind == "cancelled":
                node_exec = node_exec.cancel(at=datetime.now(UTC))
                await self._publish(
                    KIND_NODE_CANCELLED,
                    node_exec=node_exec,
                    attempt=attempt,
                    iteration=iteration,
                )
                return node_exec

            hard_exceeded = hard_deadline is not None and datetime.now(UTC) >= hard_deadline

            if self._is_unrepeatable(outcome, compiled):
                node_exec = node_exec.finish(
                    NodeStatus.UNKNOWN,
                    error=self._indeterminate_error(outcome, compiled, attempt),
                    at=datetime.now(UTC),
                )
                await self._publish(
                    KIND_NODE_UNKNOWN,
                    node_exec=node_exec,
                    attempt=attempt,
                    error=node_exec.last_attempt.error if node_exec.last_attempt else None,
                    iteration=iteration,
                )
                return node_exec

            status = (
                NodeStatus.TIMED_OUT
                if outcome.kind == "timed_out" or hard_exceeded
                else NodeStatus.FAILED
            )
            node_exec = node_exec.finish(status, error=outcome.error, at=datetime.now(UTC))
            if status is NodeStatus.TIMED_OUT:
                await self._publish(
                    KIND_NODE_TIMED_OUT,
                    node_exec=node_exec,
                    attempt=attempt,
                    error=outcome.error,
                    iteration=iteration,
                )
            else:
                await self._publish(
                    KIND_NODE_FAILED,
                    node_exec=node_exec,
                    attempt=attempt,
                    error=outcome.error,
                    iteration=iteration,
                )
            if (
                hard_exceeded
                or retry_policy is None
                or len(node_exec.attempts) >= retry_policy.max_attempts
            ):
                return node_exec

    def _is_unrepeatable(self, outcome: _AttemptOutcome, compiled: CompiledNode) -> bool:
        """Whether this outcome must stop the node instead of being retried.

        Two conditions must both hold. The outcome has to be genuinely
        ambiguous — the answer was lost, or a dispatched attempt timed out —
        *and* the node's declared effect has to make repeating it unsafe. A
        ``PURE``, ``READ_ONLY``, or ``IDEMPOTENT`` node is retried normally,
        because repeating it cannot produce a second side effect.
        """
        ambiguous = outcome.kind == "indeterminate" or (
            outcome.kind == "timed_out" and outcome.dispatched
        )
        if not ambiguous:
            return False
        return not self._effect_of(compiled).retry_safe_when_indeterminate

    def _effect_of(self, compiled: CompiledNode) -> NodeEffect:
        """Return the effect governing this node, author override first.

        A node type declares itself conservatively because it cannot know how
        it will be used; the workflow author knows the specific use and may say
        so. Absent an override the node type's own declaration wins.
        """
        if compiled.effect is not None:
            return compiled.effect
        return self._effect_for(compiled.node_type)

    def _effect_for(self, node_type: str) -> NodeEffect:
        """Return the node's declared effect, defaulting to the conservative one.

        A registry that does not report effects (a narrow test double, an older
        adapter) yields ``UNSAFE``, so the runtime never assumes repetition is
        safe merely because it could not find out.
        """
        resolve = getattr(self._registry, "effect", None)
        if resolve is None:
            return NodeEffect.UNSAFE
        try:
            return node_effect_from_wire(resolve(node_type))
        except KeyError:
            return NodeEffect.UNSAFE

    def _indeterminate_error(
        self, outcome: _AttemptOutcome, compiled: CompiledNode, attempt: int
    ) -> ExecutionError:
        detail = outcome.error.message if outcome.error is not None else "outcome was lost"
        return ExecutionError(
            ErrorKind.INDETERMINATE,
            f"node {compiled.node_id} outcome is unknown and its effect "
            f"({self._effect_of(compiled).value}) is not safe to repeat: {detail}",
            node_id=compiled.node_id,
            attempt=attempt,
        )

    async def _run_attempt(
        self,
        compiled: CompiledNode,
        inputs: Mapping[str, object],
        workflow_inputs: Mapping[str, object],
        attempt: int,
        timeout_policy: TimeoutPolicy | None,
        *,
        iteration: int = 1,
    ) -> _AttemptOutcome:
        dispatch = _Dispatch()
        invoke = self._invoke(compiled, inputs, workflow_inputs, attempt, dispatch, iteration)
        attempt_task = asyncio.create_task(invoke)
        cancel_task = asyncio.create_task(self._cancel_event.wait())
        timeout = timeout_policy.timeout_seconds if timeout_policy is not None else None
        done, pending = await asyncio.wait(
            {attempt_task, cancel_task},
            timeout=timeout,
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

        if cancel_task in done and cancel_task.result():
            return _AttemptOutcome("cancelled", dispatched=dispatch.started)
        if attempt_task in done:
            try:
                result = attempt_task.result()
            except IndeterminateOutcomeError as exc:
                # The answer was lost, not reported. Whether this is retryable
                # depends on the node's effect, decided by the caller.
                return _AttemptOutcome(
                    "indeterminate",
                    dispatched=True,
                    error=ExecutionError(
                        ErrorKind.INDETERMINATE,
                        exc.reason,
                        node_id=compiled.node_id,
                        attempt=attempt,
                    ),
                )
            except KeyError as exc:
                return _AttemptOutcome(
                    "failed",
                    error=ExecutionError(
                        ErrorKind.CONFIGURATION,
                        f"unknown node type: {exc}",
                        node_id=compiled.node_id,
                        attempt=attempt,
                    ),
                )
            except ExpressionError as exc:
                return _AttemptOutcome(
                    "failed",
                    error=ExecutionError(
                        ErrorKind.CONFIGURATION,
                        str(exc),
                        node_id=compiled.node_id,
                        attempt=attempt,
                    ),
                )
            except CredentialResolutionError as exc:
                return _AttemptOutcome(
                    "failed",
                    error=ExecutionError(
                        ErrorKind.CONFIGURATION,
                        str(exc),
                        node_id=compiled.node_id,
                        attempt=attempt,
                    ),
                )
            except Exception as exc:
                return _AttemptOutcome(
                    "failed",
                    error=ExecutionError(
                        ErrorKind.RUNTIME,
                        str(exc) or exc.__class__.__name__,
                        node_id=compiled.node_id,
                        attempt=attempt,
                    ),
                )
            if result.suspended:
                return _AttemptOutcome("suspended", result=result)
            if result.succeeded:
                return _AttemptOutcome("succeeded", result=result)
            return _AttemptOutcome(
                "failed",
                error=ExecutionError(
                    ErrorKind.RUNTIME,
                    result.error or "node failed",
                    node_id=compiled.node_id,
                    attempt=attempt,
                ),
            )
        return _AttemptOutcome(
            "timed_out",
            dispatched=dispatch.started,
            error=ExecutionError(
                ErrorKind.TIMEOUT,
                f"node timed out after {timeout}s",
                node_id=compiled.node_id,
                attempt=attempt,
            ),
        )

    async def _invoke(
        self,
        compiled: CompiledNode,
        inputs: Mapping[str, object],
        workflow_inputs: Mapping[str, object],
        attempt: int,
        dispatch: _Dispatch,
        iteration: int = 1,
    ) -> NodeResult:
        runner = self._registry.get(compiled.node_type)
        execution_id = str(self._execution_id)
        config = _interpolate_config(
            compiled.config,
            {
                "inputs": inputs,
                "workflow": workflow_inputs,
                "execution_id": execution_id,
                "this": {
                    "node_id": compiled.node_id,
                    "node_name": compiled.name,
                    "attempt": attempt,
                    "iteration": iteration,
                    "execution_id": execution_id,
                },
            },
        )
        credentials = await self._resolve_credentials(compiled, config)
        # Admission control sits between preparation and dispatch. Queueing
        # here costs one suspended coroutine; admitting everything costs a live
        # plugin request per node, which is how a wide fan-out takes a worker
        # (or the plugin) down. The dispatch marker is still unset, so a
        # timeout spent waiting here stays a clean, retryable failure.
        async with self._admission(), _sync(self._attempt_span(compiled, attempt)) as trace_id:
            context = NodeContext(
                workflow_id=cast("UUID", self._plan.workflow_id),
                execution_id=cast("UUID", self._execution_id),
                node_id=str(compiled.node_id),
                node_name=compiled.name,
                attempt=attempt,
                iteration=iteration,
                config=config,
                inputs=inputs,
                workflow_inputs=workflow_inputs,
                credentials=credentials,
                trace_id=trace_id,
            )
            # Everything above this line is host-side preparation that touches
            # nothing external. From here on the outside world may be involved,
            # so a timeout stops being unambiguously safe to retry.
            dispatch.started = True
            return await runner.run(context)

    @asynccontextmanager
    async def _admission(self) -> AsyncIterator[None]:
        """Hold the global and per-workflow slots for one node attempt."""
        async with AsyncExitStack() as stack:
            if self._global_gate is not None:
                await stack.enter_async_context(self._global_gate)
            if self._workflow_gate is not None:
                await stack.enter_async_context(self._workflow_gate)
            yield

    @contextmanager
    def _attempt_span(self, compiled: CompiledNode, attempt: int) -> Iterator[str | None]:
        """Open the tracer's span for one attempt, or a no-op when untraced."""
        if self._tracer is None:
            yield None
            return
        with self._tracer.attempt_span(
            node_type=compiled.node_type,
            node_id=str(compiled.node_id),
            node_name=compiled.name,
            workflow_id=str(self._plan.workflow_id),
            execution_id=str(self._execution_id),
            attempt=attempt,
        ) as trace_id:
            yield trace_id

    async def _resolve_credentials(
        self, compiled: CompiledNode, config: Mapping[str, object]
    ) -> Mapping[str, object]:
        """Resolve the node's declared credentials against its configuration.

        Requirements come from the registry's capability contract; the stored
        credential each requirement maps to is chosen by the
        ``config["credential"]`` convention (see
        :func:`flowforge.application.credentials.credential_reference`). A
        node with no declared requirements, or an executor without a provider,
        receives an empty mapping. Secrets live only in the returned context
        and are never written to checkpoints or audit records.
        """
        if self._credential_provider is None:
            return {}
        resolve_requirements = getattr(self._registry, "requirements", None)
        if resolve_requirements is None:
            return {}
        requirements = resolve_requirements(compiled.node_type)
        if not requirements:
            return {}
        resolved = await resolve_credentials_for_config(
            self._credential_provider,
            requirements,
            config=config,
        )
        return cast("Mapping[str, object]", resolved)

    async def _sleep_or_cancel(self, seconds: float) -> None:
        if seconds <= 0:
            return
        try:
            await asyncio.wait_for(self._cancel_event.wait(), timeout=seconds)
        except TimeoutError:
            return

    async def _checkpoint_frontier(
        self,
        state: ExecutionState,
        on_checkpoint: Callable[[ExecutionState], Awaitable[object]] | None,
    ) -> ExecutionState:
        """Hand ``state`` to the frontier hook stamped with the mark as of now.

        The frontier is threaded through the batch code as a value and carries
        whatever ordering mark it was last stamped with. Anything published
        after that stamp -- ``loop.iteration.completed`` is published between
        the two -- moves the run past it, and writing the frontier then records
        a mark the run has already used. Both hooks write the same durable
        field, so that is a regression: a store enforcing the mark refuses it
        and unwinds the run, and one that does not lets a resume re-emit
        ordering ids already in the stream.

        Stamping here rather than at the call site keeps the two in step no
        matter what is published in between.
        """
        if on_checkpoint is None:
            return state
        stamped = self._remember_state(state)
        await on_checkpoint(stamped)
        return stamped

    def _remember_state(self, state: ExecutionState) -> ExecutionState:
        """Make ``state`` the source for subsequent sequence checkpoints."""
        durable = replace(state, schedule_sequence=self._schedule_sequence)
        self._durable_state = durable
        return durable

    async def _publish(
        self,
        kind: str,
        *,
        node_exec: NodeExecution | None = None,
        node_id: NodeId | None = None,
        attempt: int | None = None,
        error: ExecutionError | None = None,
        edge_id: EdgeId | None = None,
        route_taken: bool | None = None,
        reason: str | None = None,
        iteration: int | None = None,
        max_iterations: int | None = None,
    ) -> None:
        async with self._publish_lock:
            self._schedule_sequence += 1
            self._durable_state = replace(
                self._durable_state,
                schedule_sequence=self._schedule_sequence,
            )
            if self._sequence_checkpoint is not None:
                # Persist the high-water mark before invoking subscribers. A
                # subscriber is application code and may crash this worker;
                # the next worker must still begin after this event's ordering
                # id. The lock also prevents a slower write for N overwriting
                # a concurrent write for N+1.
                await self._sequence_checkpoint(self._durable_state)
            await self._bus.publish(
                ExecutionEvent(
                    kind=kind,
                    execution_id=self._execution_id,
                    workflow_id=self._plan.workflow_id,
                    node_id=node_exec.node_id if node_exec is not None else node_id,
                    attempt=attempt,
                    error=error,
                    output=node_exec.output if node_exec is not None else None,
                    edge_id=edge_id,
                    route_taken=route_taken,
                    reason=reason,
                    iteration=iteration,
                    max_iterations=max_iterations,
                    schedule_sequence=self._schedule_sequence,
                    delivery_id=self._delivery_id,
                )
            )


def _compiled_plan_snapshot(plan: CompiledExecutionPlan) -> dict[str, object]:
    """Best-effort full safe definition for direct executor callers.

    Scheduler-driven runs pass the original workflow definition, including
    author-level policy overrides. This fallback still gives direct callers a
    self-contained immutable graph reconstructed from the compiled plan.
    """
    nodes = []
    edges = []
    for node in plan.nodes.values():
        nodes.append(
            {
                "id": str(node.node_id),
                "node_type": node.node_type,
                "name": node.name,
                "config": dict(node.config),
                "retry_policy": _retry_snapshot(node.retry_policy),
                "timeout_policy": _timeout_snapshot(node.timeout_policy),
                "effect": node.effect.value if node.effect is not None else None,
                "join_policy": node.join_policy.value,
                "join_threshold": node.join_threshold,
            }
        )
        edges.extend(
            [
                {
                    "id": str(edge.edge_id),
                    "source": str(edge.source),
                    "target": str(edge.target),
                    "condition": edge.condition,
                    "data_key": edge.data_key,
                    "input_key": edge.input_key,
                    "aggregation": (
                        edge.aggregation.value if edge.aggregation is not None else None
                    ),
                    "loop": (
                        {"max_iterations": edge.max_iterations}
                        if edge.max_iterations is not None
                        else None
                    ),
                }
                for edge in node.outgoing
            ]
        )
    return {
        "id": str(plan.workflow_id),
        "name": plan.workflow_name,
        "version": plan.version,
        "description": None,
        "nodes": nodes,
        "edges": edges,
        "default_retry_policy": _retry_snapshot(plan.default_retry_policy),
        "default_timeout_policy": _timeout_snapshot(plan.default_timeout_policy),
        "webhook_enabled": False,
    }


def _retry_snapshot(policy: RetryPolicy | None) -> dict[str, object] | None:
    if policy is None:
        return None
    return {
        "max_attempts": policy.max_attempts,
        "base_delay_seconds": policy.base_delay_seconds,
        "max_delay_seconds": policy.max_delay_seconds,
        "backoff": policy.backoff.value,
        "jitter": policy.jitter,
    }


def _timeout_snapshot(policy: TimeoutPolicy | None) -> dict[str, object] | None:
    if policy is None:
        return None
    return {
        "timeout_seconds": policy.timeout_seconds,
        "hard_timeout_seconds": policy.hard_timeout_seconds,
    }


def _condition_expression(condition: str) -> str:
    text = condition.strip()
    if text.startswith("{{") and text.endswith("}}"):
        return text[2:-2].strip()
    return text


def _interpolate_config(
    config: Mapping[str, object], context: Mapping[str, object]
) -> dict[str, object]:
    return {key: _interpolate_value(value, context) for key, value in config.items()}


def _interpolate_value(value: object, context: Mapping[str, object]) -> object:
    if isinstance(value, str):
        return interpolate(value, context)
    if isinstance(value, Mapping):
        return {key: _interpolate_value(item, context) for key, item in value.items()}
    if isinstance(value, list):
        return [_interpolate_value(item, context) for item in value]
    return value
