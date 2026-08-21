"""In-memory :class:`JobQueue` implementation.

Jobs live only in process memory: the queue is fast and dependency-free but
loses its contents on restart and does not coordinate across processes. It is
meant for development and tests; production deployments should use the durable
``ARQJobQueue`` instead.

Delivery follows at-least-once semantics: ``claim`` hides a job from later
claims until its visibility window expires, after which the job becomes
claimable again, even if it was never acknowledged.
"""

from __future__ import annotations

from collections import deque
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from flowforge.application.ports import Job


DEFAULT_MAX_PENDING_JOBS = 1024


class JobQueueFullError(Exception):
    """Raised when an in-memory queue reaches its pending-job capacity."""


class MemoryJobQueue:
    """A single-process FIFO job queue.

    ``enqueue`` appends a job; ``claim`` returns the oldest available job, or
    ``None`` when the queue is empty. ``ack`` removes a claimed job
    permanently; ``nack`` requeues it at the back of the queue for another
    delivery attempt.
    """

    def __init__(self, *, max_pending: int = DEFAULT_MAX_PENDING_JOBS) -> None:
        if max_pending < 1:
            raise ValueError(f"max_pending must be >= 1, got {max_pending}")
        self._max_pending = max_pending
        self._pending: deque[Job] = deque()
        self._claims: dict[str, tuple[Job, datetime]] = {}

    async def enqueue(self, job: Job) -> None:
        """Add ``job`` to the queue.

        Raises:
            ValueError: If a job with the same ``job_id`` is already queued or
                claimed; duplicate ids would make acknowledgment ambiguous.
        """
        if job.job_id in self._claims or any(
            pending.job_id == job.job_id for pending in self._pending
        ):
            raise ValueError(f"job {job.job_id} is already enqueued")
        if len(self._pending) + len(self._claims) >= self._max_pending:
            raise JobQueueFullError(
                f"in-memory job queue is full ({self._max_pending} outstanding jobs)"
            )
        self._pending.append(job)

    async def claim(self, *, visibility_seconds: int = 60) -> Job | None:
        """Claim the next available job, or return ``None`` when the queue is
        empty. Claimed jobs are hidden until their visibility window expires."""
        self._requeue_expired()
        if not self._pending:
            return None
        job = self._pending.popleft()
        visible_until = datetime.now(UTC) + timedelta(seconds=visibility_seconds)
        self._claims[job.job_id] = (job, visible_until)
        return job

    async def ack(self, job_id: str) -> None:
        """Mark the claimed ``job_id`` as processed, removing it permanently.

        Acknowledging an unknown or already acknowledged id is a no-op so that
        retried acknowledgments are safe.
        """
        self._claims.pop(job_id, None)

    async def nack(self, job_id: str) -> None:
        """Requeue the claimed ``job_id`` for another delivery attempt.

        A negative acknowledgment for an unknown or already acknowledged id is
        a no-op.
        """
        claimed = self._claims.pop(job_id, None)
        if claimed is not None:
            self._pending.append(claimed[0])

    def _requeue_expired(self) -> None:
        now = datetime.now(UTC)
        expired = sorted(
            (
                (job, visible_until)
                for job, visible_until in self._claims.values()
                if visible_until <= now
            ),
            key=lambda item: item[1],
        )
        for job, _ in expired:
            self._claims.pop(job.job_id, None)
        for job, _ in expired:
            self._pending.append(job)


__all__ = ["JobQueueFullError", "MemoryJobQueue"]
