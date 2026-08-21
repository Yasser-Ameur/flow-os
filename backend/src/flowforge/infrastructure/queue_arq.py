"""Redis-backed :class:`JobQueue` implementation using ARQ.

Jobs are enqueued with :meth:`arq.connections.ArqRedis.enqueue_job`, which
stores them in ARQ's queue sorted set and job keys, and claiming follows ARQ's
worker semantics: a claimed job is hidden behind an in-progress key for
``visibility_seconds`` and becomes claimable again once that key expires, even
if it was never acknowledged. ``ack`` and ``nack`` map to ARQ's finish/retry
paths (removal and immediate requeue respectively), so delivery stays
at-least-once across processes.

Across a *restart* it stays at-least-once only as far as Redis does. This
adapter keeps no copy of its own: a job the caller was told had been accepted
exists wherever Redis put it, and a server configured for RDB snapshots alone
can hold an accepted write in memory for the length of its longest save
window. Killing a stock Debian Redis mid-workload loses roughly a third of the
acknowledged enqueues, and loses them silently -- no client sees an error,
because the crash happens after its reply. Run Redis with ``appendonly yes``
and ``appendfsync always`` and the floor holds across a crash; run it weaker
and the save window is a stated bound on how much acknowledged work a restart
may discard. ``backend/tests/jepsen/test_queue_durability.py`` is both halves
of that sentence against a real server.

That guarantee needs a fence to hold. The in-progress key stores a lease token
minted by each claim, and ``ack``/``nack`` compare the presented
:attr:`~flowforge.application.ports.Job.lease` against it inside a ``WATCH``
before acting. A worker that stalls past its window therefore loses the job to
the next claimer and has its late acknowledgment refused, instead of deleting
a job the new owner is still executing — which would lose that job entirely
and make the at-least-once claim above false. ``owns`` reads that same key to
answer the ownership question on its own, for callers that must fence work
outside the queue.

The ``FUNCTION`` label stored on each ARQ job names a worker coroutine that is
not used here: this adapter claims and runs jobs itself through the scheduler,
it does not run ARQ's own ``Worker`` loop.
"""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING, cast
from uuid import uuid4

from arq.connections import ArqRedis, RedisSettings, create_pool
from arq.constants import in_progress_key_prefix, job_key_prefix
from arq.jobs import deserialize_job
from arq.utils import timestamp_ms
from redis.exceptions import WatchError

from flowforge.application.ports import Job

if TYPE_CHECKING:
    from collections.abc import Callable

    from redis.asyncio.client import Pipeline

FUNCTION = "flowos.execute_workflow"

CLAIM_BATCH = 100


class ArqJobQueue:
    """A Redis-backed job queue built on ARQ.

    Implements :class:`JobQueue`. ``enqueue`` raises ``ValueError`` for a
    duplicate job id; ``claim`` hides a job until its visibility window expires
    and hands back a job carrying its lease; ``ack`` removes a claimed job
    permanently; ``nack`` makes it claimable again immediately. Both report
    whether they were honoured, and both are a safe no-op for a job that is
    unknown, already acknowledged, or no longer held by the caller.
    """

    def __init__(self, redis: ArqRedis) -> None:
        self._redis = redis

    async def enqueue(self, job: Job) -> None:
        """Add ``job`` to the queue.

        Raises:
            ValueError: If a job with the same ``job_id`` is already queued;
                duplicate ids would make acknowledgment ambiguous.
        """
        queued = await self._redis.enqueue_job(FUNCTION, job=job, _job_id=job.job_id)
        if queued is None:
            raise ValueError(f"job {job.job_id} is already enqueued")

    async def claim(self, *, visibility_seconds: int = 60) -> Job | None:
        """Claim the next available job, or return ``None`` when the queue is
        empty. Claimed jobs are hidden until their visibility window expires."""
        redis = self._redis
        queue_name = redis.default_queue_name
        now = timestamp_ms()
        candidates = await redis.zrangebyscore(
            queue_name, "-inf", now, start=0, num=CLAIM_BATCH, withscores=True
        )
        for job_id_bytes, _score in candidates:
            claimed = await self._claim(job_id_bytes, now, visibility_seconds)
            if claimed is not None:
                return claimed
        return None

    async def ack(self, job: Job) -> bool:
        """Mark the claimed ``job`` as processed, removing it permanently.

        Applied only while ``job.lease`` is the lease currently recorded in the
        in-progress key. Acknowledging an unknown, already acknowledged, or
        no-longer-owned job is a no-op, so a retried acknowledgment stays safe
        and a stalled worker cannot delete a job that has since been handed to
        someone else.
        """
        job_id = job.job_id
        queue_name = self._redis.default_queue_name

        def remove(pipe: Pipeline) -> None:
            pipe.zrem(queue_name, job_id)
            pipe.delete(job_key_prefix + job_id, in_progress_key_prefix + job_id)

        return await self._if_owner(job, remove)

    async def nack(self, job: Job) -> bool:
        """Requeue the claimed ``job`` for another delivery attempt.

        Applied only while ``job.lease`` is current, so a stalled worker cannot
        strip the lease of the worker that legitimately took the job over.
        """
        job_id = job.job_id
        queue_name = self._redis.default_queue_name
        now = timestamp_ms()

        def requeue(pipe: Pipeline) -> None:
            pipe.zadd(queue_name, {job_id: now})
            pipe.delete(in_progress_key_prefix + job_id)

        return await self._if_owner(job, requeue)

    async def owns(self, job: Job) -> bool:
        """Return whether ``job``'s claim is still the current one.

        A plain read of the in-progress key: it holds the lease of the current
        claim and dies with the visibility window, so a missing key and a
        different value both mean the same thing -- this delivery is over.
        """
        if job.lease is None:
            return False
        current = await self._redis.get(in_progress_key_prefix + job.job_id)
        return current is not None and current.decode() == job.lease

    async def _if_owner(self, job: Job, commands: Callable[[Pipeline], None]) -> bool:
        """Run ``commands`` atomically iff ``job`` still holds its lease.

        ``WATCH`` on the in-progress key closes the window between reading the
        lease and acting on it: a competing ``claim`` rewrites that key, which
        aborts this transaction rather than letting it apply to the new
        owner's claim. The explicit lease comparison covers the other half --
        a window that simply elapsed with nobody taking the job over, where
        there is no write to abort on.
        """
        if job.lease is None:
            return False
        in_progress_key = in_progress_key_prefix + job.job_id
        async with self._redis.pipeline(transaction=True) as pipe:
            await pipe.watch(in_progress_key)
            current = await pipe.get(in_progress_key)
            if current is None or current.decode() != job.lease:
                await pipe.reset()  # type: ignore[no-untyped-call]
                return False
            pipe.multi()  # type: ignore[no-untyped-call]
            commands(pipe)
            try:
                await pipe.execute()
            except WatchError:
                return False
        return True

    async def _claim(self, job_id_bytes: object, now: int, visibility_seconds: int) -> Job | None:
        """Claim a single candidate job id, guarding against concurrent claims."""
        redis = self._redis
        job_id = cast("bytes", job_id_bytes).decode()
        queue_name = redis.default_queue_name
        in_progress_key = in_progress_key_prefix + job_id
        async with redis.pipeline(transaction=True) as pipe:
            await pipe.watch(in_progress_key)
            ongoing = await pipe.exists(in_progress_key)
            score = await pipe.zscore(queue_name, job_id)
            if ongoing or not score or score > now:
                await pipe.reset()  # type: ignore[no-untyped-call]
                return None
            pipe.multi()  # type: ignore[no-untyped-call]
            # The in-progress key doubles as the lease record: its value is the
            # token this delivery must present back to ack or nack, and it dies
            # with the visibility window.
            lease = str(uuid4())
            pipe.psetex(in_progress_key, int(visibility_seconds * 1000), lease.encode())
            try:
                await pipe.execute()
            except WatchError:
                return None
        raw = await redis.get(job_key_prefix + job_id)
        if raw is None:
            await redis.zrem(queue_name, job_id)
            return None
        job = deserialize_job(raw).kwargs["job"]
        if not isinstance(job, Job):
            raise ValueError(f"job {job_id} carries an unexpected payload")
        return replace(job, lease=lease)


async def create_arq_queue(url: str) -> ArqJobQueue:
    """Build an ARQ-backed queue from a ``redis://`` connection string."""
    redis = await create_pool(RedisSettings.from_dsn(url))
    return ArqJobQueue(redis)


__all__ = ["ArqJobQueue", "create_arq_queue"]
