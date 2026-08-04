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
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.compiler import compile_workflow
from flowforge.application.events import (
    KIND_JOB_FAILED,
    KIND_JOB_STARTED,
    KIND_JOB_SUCCEEDED,
    EventBus,
    ExecutionEvent,
)
from flowforge.application.executor import WorkflowExecutor
from flowforge.application.ports import Job
from flowforge.domain.execution import (
    ErrorKind,
    ExecutionError,
    ExecutionState,
    ExecutionStatus,
)
from flowforge.domain.ids import ExecutionId, WorkflowId

if TYPE_CHECKING:
    from collections.abc import Mapping

    from flowforge.application.ports import (
        ExecutionRepository,
        JobQueue,
        NodeRegistry,
        WorkflowProvider,
    )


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
    """

    def __init__(
        self,
        *,
        queue: JobQueue,
        provider: WorkflowProvider,
        registry: NodeRegistry,
        bus: EventBus | None = None,
        executions: ExecutionRepository | None = None,
    ) -> None:
        self._queue = queue
        self._provider = provider
        self._registry = registry
        self._bus = bus if bus is not None else EventBus()
        self._executions = executions

    async def submit(
        self,
        *,
        workflow_id: WorkflowId,
        payload: Mapping[str, object] | None = None,
        trigger: str = "manual",
        execution_id: ExecutionId | None = None,
    ) -> str:
        """Enqueue a job for ``workflow_id`` and return its id.

        The workflow is resolved (and validated) only when the job is claimed,
        so unknown workflows fail at run time, not at submit time.
        """
        job = Job(
            job_id=str(uuid4()),
            workflow_id=workflow_id,
            trigger=trigger,
            payload=payload or {},
            execution_id=execution_id,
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
        execution_id = job.execution_id or ExecutionId(uuid4())
        try:
            await self._run_job(job, execution_id)
        except Exception:
            await self._queue.nack(job.job_id)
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

    async def _run_job(self, job: Job, execution_id: ExecutionId) -> None:
        await self._publish(KIND_JOB_STARTED, execution_id, job.workflow_id)
        try:
            workflow = await self._provider.get(job.workflow_id)
            plan = compile_workflow(workflow)
        except KeyError:
            error = ExecutionError(ErrorKind.CONFIGURATION, f"workflow {job.workflow_id} not found")
            await self._queue.ack(job.job_id)
            await self._record_snapshot(
                execution_id=execution_id,
                workflow_id=job.workflow_id,
                status=ExecutionStatus.FAILED,
                error=error,
            )
            await self._publish(KIND_JOB_FAILED, execution_id, job.workflow_id, error=error)
            return
        except ValueError as exc:
            error = ExecutionError(ErrorKind.CONFIGURATION, str(exc))
            await self._queue.ack(job.job_id)
            await self._record_snapshot(
                execution_id=execution_id,
                workflow_id=job.workflow_id,
                status=ExecutionStatus.FAILED,
                error=error,
            )
            await self._publish(KIND_JOB_FAILED, execution_id, job.workflow_id, error=error)
            return

        executor = WorkflowExecutor(plan=plan, registry=self._registry, bus=self._bus)
        state = await executor.execute(execution_id=execution_id, inputs=dict(job.payload))
        if self._executions is not None:
            await self._executions.save(state)
        await self._queue.ack(job.job_id)
        if state.status is ExecutionStatus.SUCCEEDED:
            await self._publish(KIND_JOB_SUCCEEDED, execution_id, job.workflow_id)
        else:
            error = state.error or ExecutionError(
                ErrorKind.RUNTIME, f"execution {state.status.value}"
            )
            await self._publish(KIND_JOB_FAILED, execution_id, job.workflow_id, error=error)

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
        """
        if self._executions is None:
            return
        await self._executions.save(
            ExecutionState(
                execution_id=execution_id,
                workflow_id=workflow_id,
                status=status,
                started_at=datetime.now(UTC),
                finished_at=datetime.now(UTC) if status is ExecutionStatus.FAILED else None,
                error=error,
            )
        )

    async def _publish(
        self,
        kind: str,
        execution_id: ExecutionId,
        workflow_id: WorkflowId,
        *,
        error: ExecutionError | None = None,
    ) -> None:
        await self._bus.publish(
            ExecutionEvent(
                kind=kind,
                execution_id=execution_id,
                workflow_id=workflow_id,
                error=error,
            )
        )
