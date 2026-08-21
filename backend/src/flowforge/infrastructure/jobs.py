"""In-memory :class:`JobQueue` implementation.

Jobs live only in process memory: the queue is fast and dependency-free but
loses its contents on restart and does not coordinate across processes. It is
meant for development and tests; production deployments should use the durable
``ARQJobQueue`` instead.

Delivery follows at-least-once semantics: ``claim`` hides a job from later
claims until its visibility window expires, after which the job becomes
claimable again, even if it was never acknowledged.

Each claim mints a lease. ``ack`` and ``nack`` are honoured only while the
presented lease is the current one, so a worker that stalled past its window
cannot acknowledge away a job that has since been handed to someone else.
``owns`` answers the same ownership question without acting on it.
"""

from __future__ import annotations

from collections import deque
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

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
        #: job id -> (claimed job carrying its lease, visibility deadline)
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
        # A lease belongs to a delivery, not to the work; an enqueued job has none.
        self._pending.append(replace(job, lease=None))

    async def claim(self, *, visibility_seconds: int = 60) -> Job | None:
        """Claim the next available job, or return ``None`` when the queue is
        empty. Claimed jobs are hidden until their visibility window expires."""
        self._requeue_expired()
        if not self._pending:
            return None
        job = replace(self._pending.popleft(), lease=str(uuid4()))
        visible_until = datetime.now(UTC) + timedelta(seconds=visibility_seconds)
        self._claims[job.job_id] = (job, visible_until)
        return job

    async def ack(self, job: Job) -> bool:
        """Mark the claimed ``job`` as processed, removing it permanently.

        Acknowledging an unknown or already acknowledged job is a no-op so that
        retried acknowledgments are safe, and so is acknowledging one whose
        lease has since been handed to another worker.
        """
        if not self._owns(job):
            return False
        self._claims.pop(job.job_id, None)
        return True

    async def nack(self, job: Job) -> bool:
        """Requeue the claimed ``job`` for another delivery attempt.

        A negative acknowledgment for an unknown, already acknowledged, or
        no-longer-owned job is a no-op.
        """
        if not self._owns(job):
            return False
        claimed = self._claims.pop(job.job_id)
        self._pending.append(replace(claimed[0], lease=None))
        return True

    async def owns(self, job: Job) -> bool:
        """Return whether ``job``'s claim is still the current one."""
        return self._owns(job)

    def _owns(self, job: Job) -> bool:
        """Whether ``job`` presents the lease currently held on its id.

        An elapsed visibility window ends ownership even though this adapter
        only sweeps expired claims lazily, on the next :meth:`claim`. Reading
        the deadline here rather than relying on that sweep is what makes the
        window mean the same thing as the Redis adapter's key TTL: without it,
        a worker whose lease had already run out could still acknowledge a job
        that had effectively returned to the queue.
        """
        if job.lease is None:
            return False
        claimed = self._claims.get(job.job_id)
        if claimed is None or claimed[0].lease != job.lease:
            return False
        return claimed[1] > datetime.now(UTC)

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
            # The lease died with the window; the next claim mints a new one.
            self._pending.append(replace(job, lease=None))


__all__ = ["JobQueueFullError", "MemoryJobQueue"]
