"""Schedules workflow jobs through a :class:`JobQueue`.

The scheduler is the engine's "pull" side: a worker claims jobs from a queue,
compiles the referenced workflow, runs it with a fresh :class:`WorkflowExecutor`,
and acknowledges or rejects the job according to the outcome.

Delivery semantics are at-least-once:

* A job that compiles and runs to a terminal status is acknowledged (``ack``)
  and the outcome is published as a ``job.*`` event.
* A job that fails unexpectedly (e.g. an event handler raised) is rejected
  (``nack``) so it becomes claimable again.
"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from flowforge.application.compiler import compile_workflow
from flowforge.application.events import (
    KIND_JOB_FAILED,
    KIND_JOB_LEASE_LOST,
    KIND_JOB_STARTED,
    KIND_JOB_SUCCEEDED,
    EventBus,
    ExecutionEvent,
)
from flowforge.application.executor import WorkflowExecutor
from flowforge.application.ports import Job
from flowforge.domain.checkpoint import (
    CHECKPOINT_SCHEMA_VERSION,
    CheckpointError,
    ExecutionCheckpoint,
)
from flowforge.domain.execution import (
    ErrorKind,
    ExecutionError,
    ExecutionState,
    ExecutionStatus,
)
from flowforge.domain.ids import ExecutionId, WorkflowId
from flowforge.domain.resources import ConcurrencyLimits

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

    from flowforge.application.ports import (
        CheckpointStore,
        CredentialProvider,
        ExecutionRepository,
        JobQueue,
        NodeRegistry,
        NodeTracer,
        WorkflowProvider,
    )
    from flowforge.domain.policies import RetryPolicy, TimeoutPolicy
    from flowforge.domain.workflow import Workflow


#: Statuses an execution does not come back from; see ``ExecutionState``'s own
#: transition table, which this mirrors for the *stored* status.
_TERMINAL_EXECUTION_STATUSES = frozenset(
    {ExecutionStatus.SUCCEEDED, ExecutionStatus.FAILED, ExecutionStatus.CANCELLED}
)


@dataclass(frozen=True, slots=True)
class _ActiveRun:
    """A run in progress here, together with the claim that authorises it.

    The executor answers "what is running"; the job answers "on whose
    authority". Cancellation needs both, because an ``execution_id`` is stable
    across every delivery of the same work and therefore cannot say which
    delivery is the current one.
    """

    executor: WorkflowExecutor
    job: Job


class Scheduler:
    """Claims and runs workflow jobs from a queue.

    Args:
        queue: Backing job queue to claim work from.
        provider: Resolves workflow definitions for submitted jobs.
        registry: Resolves node type keys to runners.
        bus: Optional event bus; events are published to a fresh bus by
            default.
        executions: Optional repository that records the final execution
            snapshot of every run.
        checkpoints: Optional store of durable execution checkpoints; when
            wired, a checkpoint is saved after every run and jobs submitted
            with ``resume_from`` continue from their stored state instead of
            starting over.
        credential_provider: Optional provider that resolves each node's
            declared credentials at run time; threaded into the executor.
        tracer: Optional tracer wrapping each node attempt in a span;
            threaded into the executor so scheduler-driven runs are traced
            even though no HTTP request span encloses them.
        concurrency: Bounds on simultaneous node attempts. The scheduler owns
            the *global* semaphore rather than the executor, so all concurrent
            executions on this worker draw from one budget — otherwise every
            new run would add its own headroom and the bound would mean
            nothing under load.
    """

    def __init__(
        self,
        *,
        queue: JobQueue,
        provider: WorkflowProvider,
        registry: NodeRegistry,
        bus: EventBus | None = None,
        executions: ExecutionRepository | None = None,
        checkpoints: CheckpointStore | None = None,
        credential_provider: CredentialProvider | None = None,
        tracer: NodeTracer | None = None,
        concurrency: ConcurrencyLimits | None = None,
    ) -> None:
        self._queue = queue
        self._provider = provider
        self._registry = registry
        self._bus = bus if bus is not None else EventBus()
        self._executions = executions
        self._checkpoints = checkpoints
        self._credential_provider = credential_provider
        self._tracer = tracer
        self._concurrency = concurrency or ConcurrencyLimits()
        limit = self._concurrency.max_concurrent_nodes
        self._admission = asyncio.Semaphore(limit) if limit is not None else None
        self._active: dict[ExecutionId, _ActiveRun] = {}

    async def submit(
        self,
        *,
        workflow_id: WorkflowId,
        payload: Mapping[str, object] | None = None,
        trigger: str = "manual",
        execution_id: ExecutionId | None = None,
        resume_from: ExecutionId | None = None,
    ) -> str:
        """Enqueue a job for ``workflow_id`` and return its id.

        The workflow is resolved (and validated) only when the job is claimed,
        so unknown workflows fail at run time, not at submit time. When
        ``resume_from`` is given, the job continues that execution from its
        latest checkpoint instead of starting fresh.
        """
        job = Job(
            job_id=str(uuid4()),
            workflow_id=workflow_id,
            trigger=trigger,
            payload=payload or {},
            execution_id=execution_id,
            resume_from=resume_from,
        )
        await self._queue.enqueue(job)
        if execution_id is not None:
            await self._record_snapshot(
                execution_id=execution_id,
                workflow_id=workflow_id,
                status=ExecutionStatus.PENDING,
            )
        return job.job_id

    async def run_one(self) -> bool:
        """Claim and process a single job.

        Returns:
            ``True`` if a job was claimed, ``False`` if the queue was empty.

        Raises:
            Exception: The claimed job was ``nack``ed and processing failed
                unexpectedly; the exception propagates to the caller.
        """
        job = await self._queue.claim()
        if job is None:
            return False
        execution_id = job.execution_id or job.resume_from or ExecutionId(uuid4())
        # One claim, one publisher. Every event this pass emits carries it, so
        # a stream that has two live workers on one execution_id -- which
        # at-least-once delivery permits -- says which of them spoke.
        delivery_id = uuid4()
        try:
            await self._run_job(job, execution_id, delivery_id)
        except Exception:
            await self._nack(job, execution_id, delivery_id)
            raise
        return True

    async def run_forever(self, *, poll_interval: float = 1.0) -> None:
        """Claim and run jobs until cancelled.

        Unhandled failures are ``nack``ed and the loop keeps polling so a
        transient error does not kill the worker.
        """
        while True:
            with contextlib.suppress(Exception):
                await self.run_one()
            await asyncio.sleep(poll_interval)

    async def cancel(self, execution_id: ExecutionId) -> bool:
        """Signal a currently running execution to stop.

        Returns ``False`` when this scheduler does not currently own the
        execution, allowing an API or distributed control plane to distinguish
        an accepted cancellation from a stale or misrouted request.

        Owning it means two things, and an ``execution_id`` establishes only
        the first. There must be a run of it here, and this worker must still
        hold the claim that authorises the run: a job outliving its visibility
        window is delivered again, so the run still executing here may have
        been taken over. Cancelling that one stops work nobody is waiting on
        while the run that matters continues, and answers the caller as though
        the execution were cancelled. Refusing is the honest answer -- the
        request reached a worker that cannot act on it.
        """
        run = self._active.get(execution_id)
        if run is None:
            return False
        if not await self._queue.owns(run.job):
            return False
        await run.executor.cancel()
        return True

    async def _run_job(self, job: Job, execution_id: ExecutionId, delivery_id: UUID) -> None:
        await self._publish(KIND_JOB_STARTED, execution_id, job.workflow_id, delivery=delivery_id)
        try:
            workflow = await self._provider.get(job.workflow_id)
            plan = compile_workflow(workflow)
        except KeyError:
            error = ExecutionError(ErrorKind.CONFIGURATION, f"workflow {job.workflow_id} not found")
            await self._ack(job, execution_id, delivery_id)
            await self._record_snapshot(
                execution_id=execution_id,
                workflow_id=job.workflow_id,
                status=ExecutionStatus.FAILED,
                error=error,
            )
            await self._publish(
                KIND_JOB_FAILED, execution_id, job.workflow_id, error=error, delivery=delivery_id
            )
            return
        except ValueError as exc:
            error = ExecutionError(ErrorKind.CONFIGURATION, str(exc))
            await self._ack(job, execution_id, delivery_id)
            await self._record_snapshot(
                execution_id=execution_id,
                workflow_id=job.workflow_id,
                status=ExecutionStatus.FAILED,
                error=error,
            )
            await self._publish(
                KIND_JOB_FAILED, execution_id, job.workflow_id, error=error, delivery=delivery_id
            )
            return

        try:
            resume_state, resume_inputs = await self._load_resume_state(job, workflow)
        except (KeyError, CheckpointError) as exc:
            error = ExecutionError(ErrorKind.CONFIGURATION, str(exc))
            await self._ack(job, execution_id, delivery_id)
            await self._record_snapshot(
                execution_id=execution_id,
                workflow_id=job.workflow_id,
                status=ExecutionStatus.FAILED,
                error=error,
            )
            await self._publish(
                KIND_JOB_FAILED, execution_id, job.workflow_id, error=error, delivery=delivery_id
            )
            return

        executor = WorkflowExecutor(
            plan=plan,
            registry=self._registry,
            bus=self._bus,
            credential_provider=self._credential_provider,
            tracer=self._tracer,
            concurrency=self._concurrency,
            admission=self._admission,
            workflow_snapshot=_workflow_snapshot(workflow),
            delivery_id=delivery_id,
        )
        checkpoint_hook: Callable[[ExecutionState], Awaitable[object]] | None = None
        sequence_hook: Callable[[ExecutionState], Awaitable[object]] | None = None
        if self._checkpoints is not None:
            payload = dict(resume_inputs) if resume_state is not None else dict(job.payload)

            async def save_progress(state: ExecutionState) -> None:
                await self._save_checkpoint(job, state, workflow.version, payload)

            async def mark_progress(state: ExecutionState) -> None:
                await self._save_checkpoint(
                    job, state, workflow.version, payload, ordering_only=True
                )

            checkpoint_hook = save_progress
            sequence_hook = mark_progress
        run = _ActiveRun(executor=executor, job=job)
        self._active[execution_id] = run
        try:
            state = await executor.execute(
                execution_id=execution_id,
                inputs=dict(resume_inputs) if resume_state is not None else dict(job.payload),
                resume_from=resume_state,
                on_checkpoint=checkpoint_hook,
                on_sequence_checkpoint=sequence_hook,
                sequence_floor=await self._ordering_floor(execution_id),
            )
        finally:
            # Both deliveries of a redelivered job can land on one worker, and
            # the later one owns the entry. Removing it by key would let a
            # finishing stale run deregister the run that still holds the
            # claim, leaving a live execution nothing can cancel.
            if self._active.get(execution_id) is run:
                del self._active[execution_id]
        if self._executions is not None:
            await self._executions.save(state)
        await self._ack(job, execution_id, delivery_id)
        if state.status is ExecutionStatus.SUCCEEDED:
            await self._publish(
                KIND_JOB_SUCCEEDED, execution_id, job.workflow_id, delivery=delivery_id
            )
        else:
            error = state.error or ExecutionError(
                ErrorKind.RUNTIME, f"execution {state.status.value}"
            )
            await self._publish(
                KIND_JOB_FAILED, execution_id, job.workflow_id, error=error, delivery=delivery_id
            )

    async def _ordering_floor(self, execution_id: ExecutionId) -> int:
        """Return the ordering mark already recorded as emitted for this run.

        A redelivered job does not resume: it runs the execution again from the
        start, so its executor would number events from zero over ids the
        previous delivery already used -- and the stores, which hold the mark
        as a high-water mark, refuse the first write. Reading what is already
        recorded lets the new owner number above it instead.

        The mark is read as the mark and not out of the last checkpoint
        envelope, because the two are no longer written together: events move
        the mark on their own, so an envelope is only ever as current as the
        last completed batch. Reading it there would put the floor at the last
        frontier after a crash and let the new owner renumber over everything
        emitted since -- which is the failure the mark exists to prevent.
        """
        floor = 0
        if self._executions is not None:
            with contextlib.suppress(KeyError):
                floor = max(floor, (await self._executions.get(execution_id)).schedule_sequence)
        if self._checkpoints is not None:
            floor = max(floor, await self._checkpoints.ordering_floor(execution_id))
        return floor

    async def _save_checkpoint(
        self,
        job: Job,
        state: ExecutionState,
        workflow_version: int,
        inputs: Mapping[str, object],
        *,
        ordering_only: bool = False,
    ) -> None:
        """Persist the current execution frontier for resume, if wired.

        Checkpoints are captured after every batch that completes without
        failure while the execution is still ``RUNNING``, so a worker crash
        (or a job re-submitted with ``resume_from``) continues from the last
        captured frontier instead of starting over. A batch that fails a node
        is not checkpointed: the failed node stays ``PENDING`` in the stored
        frontier so a resumed run can re-attempt it. Terminal states are
        recorded by the executions store, not as checkpoints: resuming a
        finished execution is a no-op.

        A checkpoint is the state a later resume restores from, so writing one
        is a claim about the run rather than about this worker. Only the holder
        of the claim may make it. A worker whose window elapsed cannot be
        preempted -- its node is in someone else's hands -- so it runs on, but
        the durable record belongs to whoever owns the job now. Skipping is
        silent here on purpose: the same discovery is reported once, as
        ``job.lease_lost``, when the run finishes and its acknowledgment is
        refused.

        ``ordering_only`` writes just the ordering mark. That write happens
        once per published event, where the frontier has not moved and only
        the mark has, so folding it into a full envelope write made every
        event pay to re-serialize a state identical to the stored one. The
        claim it makes is the same claim, and so is the check that this worker
        is still entitled to make it.
        """
        if self._checkpoints is None:
            return
        if not await self._queue.owns(job):
            return
        checkpoint = ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION,
            workflow_version=workflow_version,
            state=state,
            inputs=inputs,
        )
        if ordering_only:
            await self._checkpoints.mark_sequence(checkpoint)
            return
        await self._checkpoints.save(checkpoint)

    async def _load_resume_state(
        self, job: Job, workflow: Workflow
    ) -> tuple[ExecutionState | None, Mapping[str, object]]:
        """Return the checkpoint state and inputs to resume from.

        A resume must target a checkpoint whose ``workflow_version`` matches
        the definition currently stored for the workflow; resuming an
        execution against a changed definition could silently wire outputs to
        the wrong nodes, so a mismatch is refused as a configuration error.
        The checkpoint's original ``inputs`` are restored so remaining nodes
        evaluate ``workflow.*`` expressions against the same data as the
        original run.

        Returns:
            A pair of the checkpoint's execution state and inputs; ``(None,
            {})`` when the job does not resume.

        Raises:
            KeyError: The referenced execution has no checkpoint.
            CheckpointError: The stored checkpoint is unreadable.
        """
        if job.resume_from is None:
            return None, {}
        if self._checkpoints is None:
            raise CheckpointError(
                f"cannot resume execution {job.resume_from}: checkpoint store is not wired"
            )
        checkpoint = await self._checkpoints.get(job.resume_from)
        if checkpoint.workflow_version != workflow.version:
            raise CheckpointError(
                f"cannot resume execution {job.resume_from}: checkpoint is for workflow "
                f"version {checkpoint.workflow_version}, current definition is version "
                f"{workflow.version}"
            )
        return checkpoint.state, checkpoint.inputs

    async def _record_snapshot(
        self,
        *,
        execution_id: ExecutionId,
        workflow_id: WorkflowId,
        status: ExecutionStatus,
        error: ExecutionError | None = None,
    ) -> None:
        """Persist a fresh snapshot of ``status`` for the execution, if wired.

        Run-lifecycle recording (PENDING on submit, FAILED on configuration
        errors) is distinct from checkpoint persistence: it keeps the
        executions store observable from the moment a run is accepted until
        its final state lands.

        The snapshot is fresh in every respect except one. ``schedule_sequence``
        is the durable high-water mark of emitted event ordering, shared with
        the checkpoint store, and a repository rightly refuses a write that
        moves it backwards. A lifecycle snapshot has no opinion about it, so
        leaving it at the default would assert that nothing has ever been
        emitted for this execution -- and on a resumed run that assertion is
        false, is refused, and takes the failure report down with it. Carrying
        the recorded mark forward states what is already true instead.

        An execution that has already reached a terminal status is history and
        is left alone. These snapshots are written for a *job*, and address the
        execution the job names -- which, for a resume, is one that already
        finished. A resume refused for a changed workflow version is the job
        failing before it ran anything; recording that as the execution's
        outcome would rewrite a run that succeeded. The ``job.failed`` event is
        the report, and the domain's own transition table says a terminal
        status leads nowhere.
        """
        if self._executions is None:
            return
        try:
            recorded = await self._executions.get(execution_id)
        except KeyError:
            schedule_sequence = 0
        else:
            if recorded.status in _TERMINAL_EXECUTION_STATUSES:
                return
            schedule_sequence = recorded.schedule_sequence
        await self._executions.save(
            ExecutionState(
                execution_id=execution_id,
                workflow_id=workflow_id,
                status=status,
                started_at=datetime.now(UTC),
                finished_at=datetime.now(UTC) if status is ExecutionStatus.FAILED else None,
                error=error,
                schedule_sequence=schedule_sequence,
            )
        )

    async def _ack(self, job: Job, execution_id: ExecutionId, delivery_id: UUID) -> None:
        """Acknowledge ``job``, reporting a lease this worker no longer holds.

        A refused acknowledgment means the visibility window elapsed mid-run
        and another worker took the job over, so this run happened alongside a
        second one. Discarding that answer would make the duplicate invisible:
        the operator sees one successful job while two ran.
        """
        if not await self._queue.ack(job):
            await self._publish(
                KIND_JOB_LEASE_LOST, execution_id, job.workflow_id, delivery=delivery_id
            )

    async def _nack(self, job: Job, execution_id: ExecutionId, delivery_id: UUID) -> None:
        """Reject ``job``, reporting a lease this worker no longer holds.

        The job is redelivered either way -- by this rejection, or by the
        window that already elapsed -- but which of the two happened tells an
        operator whether the worker was too slow or the work simply failed.
        """
        if not await self._queue.nack(job):
            await self._publish(
                KIND_JOB_LEASE_LOST, execution_id, job.workflow_id, delivery=delivery_id
            )

    async def _publish(
        self,
        kind: str,
        execution_id: ExecutionId,
        workflow_id: WorkflowId,
        *,
        error: ExecutionError | None = None,
        delivery: UUID | None = None,
    ) -> None:
        await self._bus.publish(
            ExecutionEvent(
                kind=kind,
                execution_id=execution_id,
                workflow_id=workflow_id,
                error=error,
                delivery_id=delivery,
            )
        )


def _workflow_snapshot(workflow: Workflow) -> dict[str, object]:
    """Serialize the exact executed definition without its webhook secret."""
    return {
        "id": str(workflow.id),
        "name": workflow.name,
        "version": workflow.version,
        "description": workflow.description,
        "nodes": [
            {
                "id": str(node.id),
                "node_type": node.node_type,
                "name": node.name,
                "config": dict(node.config),
                "retry_policy": _retry_snapshot(node.retry_policy),
                "timeout_policy": _timeout_snapshot(node.timeout_policy),
                "effect": node.effect.value if node.effect is not None else None,
                "join_policy": node.join_policy.value,
                "join_threshold": node.join_threshold,
            }
            for node in workflow.nodes.values()
        ],
        "edges": [
            {
                "id": str(edge.id),
                "source": str(edge.source),
                "target": str(edge.target),
                "condition": edge.condition,
                "data_key": edge.data_key,
                "input_key": edge.input_key,
                "aggregation": (edge.aggregation.value if edge.aggregation is not None else None),
                "loop": (
                    {"max_iterations": edge.loop.max_iterations} if edge.loop is not None else None
                ),
            }
            for edge in workflow.edges
        ],
        "default_retry_policy": _retry_snapshot(workflow.default_retry_policy),
        "default_timeout_policy": _timeout_snapshot(workflow.default_timeout_policy),
        "webhook_enabled": workflow.webhook_secret is not None,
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
