"""The queue's ownership fence against a real Redis.

Everything else about the Redis adapter is proved on ``fakeredis``. That is a
faithful re-implementation of the command set, and it is not a Redis server:
it does not run the same `WATCH`/`MULTI` machinery, and its key expiry is not
the clock that ends a visibility window in production. The lease *is* the
in-progress key's TTL, so "the window elapsed" and "the key expired" are the
same event -- and that event is the one thing this suite exists to observe
happening for real.

These tests skip unless a Redis is reachable. Point them at a throwaway
instance:

    docker run --rm -p 6379:6379 redis:7-alpine
    FLOWOS_TEST_REDIS_URL=redis://localhost:6379/15 uv run --package flowforge \\
        pytest backend/tests/infrastructure/test_arq_job_queue_integration.py

The database index is used as given and every key is deleted between tests, so
do not aim this at anything you care about.

One test waits on a real second of clock. That is not a race being hoped for:
the TTL running out *is* the behaviour under test, and there is nothing else
to synchronise on. Every other expiry is forced by deleting the key, which is
what the TTL does when it fires.
"""

from __future__ import annotations

import asyncio
import os
import socket
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from urllib.parse import urlparse
from uuid import uuid4

import pytest
from arq.connections import RedisSettings, create_pool
from arq.constants import in_progress_key_prefix

from flowforge.application.ports import Job
from flowforge.domain.ids import WorkflowId
from flowforge.infrastructure.queue_arq import ArqJobQueue

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

REDIS_URL = os.environ.get("FLOWOS_TEST_REDIS_URL")


def _reachable() -> bool:
    """Answer at collection time, so a wrong URL costs half a second.

    Left to the client, an unreachable host is one connection timeout per
    test; the point of a skip is not to make anybody wait for it.
    """
    if not REDIS_URL:
        return False
    parsed = urlparse(REDIS_URL)
    try:
        with socket.create_connection(
            (parsed.hostname or "localhost", parsed.port or 6379), timeout=0.5
        ):
            return True
    except OSError:
        return False


pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not _reachable(),
        reason=(f"no reachable Redis at {REDIS_URL or '<unset>'} (set FLOWOS_TEST_REDIS_URL)"),
    ),
]

#: Short enough to wait on once, long enough that a claim is not born expired.
LEASE_SECONDS = 1


def _job(job_id: str = "job") -> Job:
    return Job(
        job_id=job_id,
        workflow_id=WorkflowId(uuid4()),
        trigger="manual",
        payload={"x": 1},
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


@pytest.fixture
async def queue() -> AsyncIterator[ArqJobQueue]:
    assert REDIS_URL is not None
    try:
        redis = await create_pool(RedisSettings.from_dsn(REDIS_URL))
        await redis.ping()
    except Exception as exc:  # any connection failure is a skip, not a failure
        pytest.skip(f"Redis at {REDIS_URL} is not reachable: {exc}")
    await redis.flushdb()
    try:
        yield ArqJobQueue(redis)
    finally:
        await redis.flushdb()
        await redis.aclose(close_connection_pool=True)


async def test_a_claim_hides_the_job_from_a_second_worker(queue: ArqJobQueue) -> None:
    job = _job()
    await queue.enqueue(job)

    assert await queue.claim(visibility_seconds=60) == job
    assert await queue.claim(visibility_seconds=60) is None


async def test_concurrent_claims_produce_exactly_one_winner(queue: ArqJobQueue) -> None:
    """Eight workers against one server, with real round trips between them."""
    job = _job()
    await queue.enqueue(job)

    results = await asyncio.gather(*(queue.claim(visibility_seconds=60) for _ in range(8)))

    winners = [result for result in results if result is not None]
    assert len(winners) == 1, f"expected one winner, {len(winners)} workers claimed the job"


async def test_the_key_ttl_is_the_lease_clock(queue: ArqJobQueue) -> None:
    """The claim ends because Redis expired the key, not because a test said so.

    This is the assumption every other lease test stands on, and it is the one
    ``fakeredis`` cannot be asked to confirm.
    """
    job = _job()
    await queue.enqueue(job)
    claimed = await queue.claim(visibility_seconds=LEASE_SECONDS)
    assert claimed is not None
    assert await queue.owns(claimed) is True

    await asyncio.sleep(LEASE_SECONDS + 0.5)

    assert await queue.owns(claimed) is False, "the in-progress key outlived its window"
    assert await queue.ack(claimed) is False
    assert await queue.claim(visibility_seconds=60) == job, (
        "the job did not become claimable again after its lease expired"
    )


async def test_a_stale_ack_does_not_destroy_a_live_claim(queue: ArqJobQueue) -> None:
    """The defect the lease exists to prevent, against the real transaction."""
    job = _job()
    await queue.enqueue(job)
    worker_a = await queue.claim(visibility_seconds=60)
    assert worker_a is not None

    await queue._redis.delete(in_progress_key_prefix + job.job_id)  # A stalls out
    worker_b = await queue.claim(visibility_seconds=60)
    assert worker_b is not None
    assert worker_b.lease != worker_a.lease

    assert await queue.ack(worker_a) is False
    assert await queue.owns(worker_b) is True

    await queue._redis.delete(in_progress_key_prefix + job.job_id)  # B dies too
    assert await queue.claim(visibility_seconds=60) == job, (
        "a stale acknowledgment destroyed a job a live worker was executing"
    )


async def test_a_stale_nack_does_not_strip_a_live_lease(queue: ArqJobQueue) -> None:
    job = _job()
    await queue.enqueue(job)
    worker_a = await queue.claim(visibility_seconds=60)
    assert worker_a is not None

    await queue._redis.delete(in_progress_key_prefix + job.job_id)
    assert await queue.claim(visibility_seconds=60) is not None  # B reclaims

    assert await queue.nack(worker_a) is False
    assert await queue.claim(visibility_seconds=60) is None, (
        "a stale negative acknowledgment unhid a job that is still running"
    )


async def test_a_concurrent_reclaim_aborts_a_racing_acknowledgment(
    queue: ArqJobQueue,
) -> None:
    """What ``WATCH`` is there for, exercised where WATCH actually runs.

    The lease comparison alone covers a window that simply elapsed. It cannot
    cover a competing claim landing between this worker's read and its write --
    only the watched key aborting the transaction does, and ``fakeredis`` is
    not where that machinery lives.
    """
    job = _job()
    await queue.enqueue(job)
    worker_a = await queue.claim(visibility_seconds=60)
    assert worker_a is not None
    await queue._redis.delete(in_progress_key_prefix + job.job_id)

    stale_ack, reclaim = await asyncio.gather(
        queue.ack(worker_a), queue.claim(visibility_seconds=60)
    )

    assert stale_ack is False, "an acknowledgment from an expired lease was applied"
    assert reclaim is not None, "the reclaim lost the job to a stale acknowledgment"
    assert await queue.owns(reclaim) is True


async def test_owns_agrees_with_ack_on_a_real_server(queue: ArqJobQueue) -> None:
    job = _job()
    await queue.enqueue(job)
    claimed = await queue.claim(visibility_seconds=60)
    assert claimed is not None

    assert await queue.owns(claimed) is True
    assert await queue.ack(claimed) is True
    assert await queue.owns(claimed) is False
    assert await queue.ack(claimed) is False
