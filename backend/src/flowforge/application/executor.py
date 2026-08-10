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
    KIND_EXECUTION_RESUMED,
    KIND_EXECUTION_STARTED,
    KIND_EXECUTION_SUCCEEDED,
    KIND_NODE_CANCELLED,
    KIND_NODE_FAILED,
    KIND_NODE_SKIPPED,
    KIND_NODE_STARTED,
    KIND_NODE_SUCCEEDED,
    KIND_NODE_TIMED_OUT,
    EventBus,
    ExecutionEvent,
)
from flowforge.application.expressions import ExpressionError, interpolate, satisfies
from flowforge.domain.execution import (
    ErrorKind,
    ExecutionError,
    ExecutionState,
    ExecutionStatus,
    NodeExecution,
    NodeStatus,
)
from flowforge.domain.ids import ExecutionId
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from flowforge.application.compiler import CompiledExecutionPlan, CompiledNode
    from flowforge.application.ports import CredentialProvider, NodeRegistry
    from flowforge.domain.ids import NodeId
    from flowforge.domain.policies import TimeoutPolicy

_FINAL_NODE_STATUSES = frozenset({NodeStatus.SUCCEEDED, NodeStatus.SKIPPED, NodeStatus.CANCELLED})
_TERMINAL_EXECUTION_STATUSES = frozenset(
    {ExecutionStatus.SUCCEEDED, ExecutionStatus.FAILED, ExecutionStatus.CANCELLED}
)


class _InputResolutionError(Exception):
    """Raised when an incoming edge cannot deliver the requested data."""


@dataclass(frozen=True, slots=True)
class _AttemptOutcome:
    """Result of racing a single node attempt against timeouts and cancels."""

    kind: str
    result: NodeResult | None = None
    error: ExecutionError | None = None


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
    """

    def __init__(
        self,
        *,
        plan: CompiledExecutionPlan,
        registry: NodeRegistry,
        bus: EventBus | None = None,
        credential_provider: CredentialProvider | None = None,
    ) -> None:
        self._plan = plan
        self._registry = registry
        self._bus = bus if bus is not None else EventBus()
        self._credential_provider = credential_provider
        self._cancel_event = asyncio.Event()
        self._random = Random()
        self._execution_id: ExecutionId

    async def execute(
        self,
        *,
        execution_id: ExecutionId | None = None,
        inputs: Mapping[str, object] | None = None,
        resume_from: ExecutionState | None = None,
        on_checkpoint: Callable[[ExecutionState], Awaitable[object]] | None = None,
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

        Returns:
            The final :class:`ExecutionState`.

        Raises:
            InvalidTransitionError: If ``resume_from`` is in an invalid state.
        """
        if resume_from is not None and resume_from.status in _TERMINAL_EXECUTION_STATUSES:
            return resume_from
        self._execution_id = execution_id or ExecutionId(uuid4())
        workflow_inputs = inputs or {}
        state = self._build_state(resume_from)

        if resume_from is not None:
            if state.status is not ExecutionStatus.RUNNING:
                state = state.transition(ExecutionStatus.RUNNING)
            await self._publish(KIND_EXECUTION_RESUMED)
        else:
            state = state.transition(ExecutionStatus.RUNNING)
            await self._publish(KIND_EXECUTION_STARTED)

        cancelled = False
        failure: ExecutionError | None = None
        try:
            for batch in self._plan.batches:
                if self._cancel_event.is_set():
                    cancelled = True
                    break
                state, failure = await self._run_batch(batch, state, workflow_inputs)
                if failure is None and on_checkpoint is not None:
                    await on_checkpoint(state)
                if failure is not None:
                    break
                if self._cancel_event.is_set():
                    cancelled = True
                    break
        except Exception as exc:
            failure = ExecutionError(ErrorKind.RUNTIME, f"execution aborted: {exc}", node_id=None)
            state = state.transition(ExecutionStatus.FAILED)
            state = replace(state, error=failure)
            await self._publish(KIND_EXECUTION_FAILED, error=failure)
            raise

        if cancelled:
            state = state.transition(ExecutionStatus.CANCELLED)
            await self._publish(KIND_EXECUTION_CANCELLED)
        elif failure is not None:
            state = state.transition(ExecutionStatus.FAILED)
            state = replace(state, error=failure)
            await self._publish(KIND_EXECUTION_FAILED, error=failure)
        else:
            state = state.transition(ExecutionStatus.SUCCEEDED)
            await self._publish(KIND_EXECUTION_SUCCEEDED)
        return state

    async def cancel(self) -> None:
        """Request cancellation; in-flight attempts are aborted at the next
        check, and the execution finishes with ``CANCELLED`` status."""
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
        )

    async def _run_batch(
        self,
        batch: tuple[NodeId, ...],
        state: ExecutionState,
        workflow_inputs: Mapping[str, object],
    ) -> tuple[ExecutionState, ExecutionError | None]:
        runnable: list[NodeId] = []
        inputs_by_node: dict[NodeId, dict[NodeId, object]] = {}
        skipped: list[NodeId] = []
        for node_id in batch:
            current = state.nodes[node_id]
            if current.status in _FINAL_NODE_STATUSES:
                continue
            try:
                taken = self._is_taken(node_id, state, workflow_inputs)
            except ExpressionError as exc:
                return state, ExecutionError(
                    ErrorKind.CONFIGURATION,
                    f"invalid condition on node {node_id}: {exc}",
                    node_id=node_id,
                )
            if taken:
                try:
                    inputs_by_node[node_id] = self._collect_inputs(node_id, state)
                except _InputResolutionError as exc:
                    return state, ExecutionError(ErrorKind.CONFIGURATION, str(exc), node_id=node_id)
                runnable.append(node_id)
            else:
                skipped.append(node_id)

        if runnable:
            results = await asyncio.gather(
                *(
                    self._execute_node(
                        self._plan.nodes[node_id],
                        inputs=inputs_by_node[node_id],
                        workflow_inputs=workflow_inputs,
                        initial=state.nodes[node_id],
                    )
                    for node_id in runnable
                )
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
            if current.status in (NodeStatus.FAILED, NodeStatus.TIMED_OUT):
                error = current.last_attempt.error if current.last_attempt is not None else None
                if error is None:
                    error = ExecutionError(
                        ErrorKind.RUNTIME, f"node {node_id} failed", node_id=node_id
                    )
                return state, error
        return state, None

    def _is_taken(
        self,
        node_id: NodeId,
        state: ExecutionState,
        workflow_inputs: Mapping[str, object],
    ) -> bool:
        for edge in self._plan.incoming_edges(node_id):
            source = state.nodes[edge.source]
            if source.status is not NodeStatus.SUCCEEDED:
                return False
            if edge.condition is not None and not satisfies(
                _condition_expression(edge.condition),
                {"output": source.output, "workflow": workflow_inputs},
            ):
                return False
        return True

    def _collect_inputs(self, node_id: NodeId, state: ExecutionState) -> dict[NodeId, object]:
        inputs: dict[NodeId, object] = {}
        for edge in self._plan.incoming_edges(node_id):
            source_output = state.nodes[edge.source].output
            if edge.data_key is not None:
                if not isinstance(source_output, Mapping) or edge.data_key not in source_output:
                    raise _InputResolutionError(
                        f"output key {edge.data_key!r} missing from node {edge.source}"
                    )
                inputs[edge.source] = source_output[edge.data_key]
            else:
                inputs[edge.source] = source_output
        return inputs

    async def _execute_node(
        self,
        compiled: CompiledNode,
        *,
        inputs: Mapping[NodeId, object],
        workflow_inputs: Mapping[str, object],
        initial: NodeExecution,
    ) -> NodeExecution:
        retry_policy = compiled.retry_policy
        timeout_policy = compiled.timeout_policy
        node_exec = initial
        hard_deadline: datetime | None = None
        if timeout_policy is not None and timeout_policy.hard_timeout_seconds is not None:
            hard_deadline = datetime.now(UTC) + timedelta(
                seconds=timeout_policy.hard_timeout_seconds
            )
        while True:
            if self._cancel_event.is_set():
                if node_exec.status is NodeStatus.PENDING:  # pragma: no cover - unreachable
                    node_exec = node_exec.cancel(at=datetime.now(UTC))
                    await self._publish(KIND_NODE_CANCELLED, node_exec=node_exec)
                return node_exec

            attempt_count = len(node_exec.attempts)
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
            await self._publish(KIND_NODE_STARTED, node_exec=node_exec, attempt=attempt)
            outcome = await self._run_attempt(
                compiled, inputs, workflow_inputs, attempt, timeout_policy
            )

            if outcome.kind == "succeeded":
                assert outcome.result is not None
                node_exec = replace(node_exec, output=dict(outcome.result.outputs))
                node_exec = node_exec.finish(NodeStatus.SUCCEEDED, at=datetime.now(UTC))
                await self._publish(KIND_NODE_SUCCEEDED, node_exec=node_exec, attempt=attempt)
                return node_exec
            if outcome.kind == "cancelled":
                node_exec = node_exec.cancel(at=datetime.now(UTC))
                await self._publish(KIND_NODE_CANCELLED, node_exec=node_exec, attempt=attempt)
                return node_exec

            hard_exceeded = hard_deadline is not None and datetime.now(UTC) >= hard_deadline
            status = (
                NodeStatus.TIMED_OUT
                if outcome.kind == "timed_out" or hard_exceeded
                else NodeStatus.FAILED
            )
            node_exec = node_exec.finish(status, error=outcome.error, at=datetime.now(UTC))
            if status is NodeStatus.TIMED_OUT:
                await self._publish(
                    KIND_NODE_TIMED_OUT, node_exec=node_exec, attempt=attempt, error=outcome.error
                )
            else:
                await self._publish(
                    KIND_NODE_FAILED, node_exec=node_exec, attempt=attempt, error=outcome.error
                )
            if (
                hard_exceeded
                or retry_policy is None
                or len(node_exec.attempts) >= retry_policy.max_attempts
            ):
                return node_exec

    async def _run_attempt(
        self,
        compiled: CompiledNode,
        inputs: Mapping[NodeId, object],
        workflow_inputs: Mapping[str, object],
        attempt: int,
        timeout_policy: TimeoutPolicy | None,
    ) -> _AttemptOutcome:
        invoke = self._invoke(compiled, inputs, workflow_inputs, attempt)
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
            return _AttemptOutcome("cancelled")
        if attempt_task in done:
            try:
                result = attempt_task.result()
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
        inputs: Mapping[NodeId, object],
        workflow_inputs: Mapping[str, object],
        attempt: int,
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
                    "execution_id": execution_id,
                },
            },
        )
        credentials = await self._resolve_credentials(compiled, config)
        context = NodeContext(
            workflow_id=cast("UUID", self._plan.workflow_id),
            execution_id=cast("UUID", self._execution_id),
            node_id=str(compiled.node_id),
            node_name=compiled.name,
            attempt=attempt,
            config=config,
            inputs=cast("Mapping[str, object]", inputs),
            workflow_inputs=workflow_inputs,
            credentials=credentials,
        )
        return await runner.run(context)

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

    async def _publish(
        self,
        kind: str,
        *,
        node_exec: NodeExecution | None = None,
        attempt: int | None = None,
        error: ExecutionError | None = None,
    ) -> None:
        await self._bus.publish(
            ExecutionEvent(
                kind=kind,
                execution_id=self._execution_id,
                workflow_id=self._plan.workflow_id,
                node_id=node_exec.node_id if node_exec is not None else None,
                attempt=attempt,
                error=error,
                output=node_exec.output if node_exec is not None else None,
            )
        )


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
