"""Redis-backed :class:`JobQueue` implementation using ARQ.

Jobs are enqueued with :meth:`arq.connections.ArqRedis.enqueue_job`, which
stores them in ARQ's queue sorted set and job keys, and claiming follows ARQ's
worker semantics: a claimed job is hidden behind an in-progress key for
``visibility_seconds`` and becomes claimable again once that key expires, even
if it was never acknowledged. ``ack`` and ``nack`` map to ARQ's finish/retry
paths (removal and immediate requeue respectively), so delivery stays
at-least-once across processes and restarts.

The ``FUNCTION`` label stored on each ARQ job names a worker coroutine that is
not used here: this adapter claims and runs jobs itself through the scheduler,
it does not run ARQ's own ``Worker`` loop.
"""

from __future__ import annotations

from typing import cast

from arq.connections import ArqRedis, RedisSettings, create_pool
from arq.constants import in_progress_key_prefix, job_key_prefix
from arq.jobs import deserialize_job
from arq.utils import timestamp_ms
from redis.exceptions import WatchError

from flowforge.application.ports import Job

FUNCTION = "flowforge.execute_workflow"

CLAIM_BATCH = 100


class ArqJobQueue:
    """A Redis-backed job queue built on ARQ.

    Implements :class:`JobQueue`. ``enqueue`` raises ``ValueError`` for a
    duplicate job id; ``claim`` hides a job until its visibility window
    expires; ``ack`` removes a claimed job permanently; ``nack`` makes it
    claimable again immediately. Acknowledging or rejecting an unknown id is a
    safe no-op.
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

    async def ack(self, job_id: str) -> None:
        """Mark the claimed ``job_id`` as processed, removing it permanently.

        Acknowledging an unknown or already acknowledged id is a no-op so that
        retried acknowledgments are safe.
        """
        redis = self._redis
        async with redis.pipeline(transaction=True) as pipe:
            pipe.zrem(redis.default_queue_name, job_id)
            pipe.delete(job_key_prefix + job_id, in_progress_key_prefix + job_id)
            await pipe.execute()

    async def nack(self, job_id: str) -> None:
        """Requeue the claimed ``job_id`` for another delivery attempt.

        A negative acknowledgment for an unknown or already acknowledged id is
        a no-op.
        """
        redis = self._redis
        if not await redis.exists(job_key_prefix + job_id):
            return
        now = timestamp_ms()
        async with redis.pipeline(transaction=True) as pipe:
            pipe.zadd(redis.default_queue_name, {job_id: now})
            pipe.delete(in_progress_key_prefix + job_id)
            await pipe.execute()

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
            pipe.psetex(in_progress_key, int(visibility_seconds * 1000), b"1")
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
        return job


async def create_arq_queue(url: str) -> ArqJobQueue:
    """Build an ARQ-backed queue from a ``redis://`` connection string."""
    redis = await create_pool(RedisSettings.from_dsn(url))
    return ArqJobQueue(redis)


__all__ = ["ArqJobQueue", "create_arq_queue"]
