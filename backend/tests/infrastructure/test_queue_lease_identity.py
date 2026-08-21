"""Ownership and lease identity in the job queue port.

``JobQueue`` documents at-least-once delivery: a job claimed but never
acknowledged (or whose visibility window expires) must eventually become
claimable again. Duplicate delivery is therefore *expected* and is not a
defect -- a job whose execution outlives its visibility window will be
delivered twice by design.

What is not expected is a worker affecting a claim it no longer owns. ``ack``
and ``nack`` are addressed by ``job_id`` alone, so neither adapter can tell
worker A's claim of job X from worker B's later claim of job X. These tests
pin the difference between the two, and are written against the *port*, so
both the in-memory and the Redis adapter must satisfy them identically.

Time is never slept on. A visibility window is made to elapse by expiring the
lease directly -- deleting the Redis in-progress key, or moving the in-memory
deadline into the past -- which is exactly what the passage of time does to
each adapter.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

import fakeredis.aioredis
import pytest
from arq.connections import ArqRedis

from flowforge.application.ports import Job
from flowforge.domain.ids import WorkflowId
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.queue_arq import ArqJobQueue

if TYPE_CHECKING:
    from collections.abc import AsyncIterator


def _job(job_id: str = "job") -> Job:
    return Job(
        job_id=job_id,
        workflow_id=WorkflowId(uuid4()),
        trigger="manual",
        payload={"x": 1},
        created_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


class _MemoryHarness:
    """Drives a :class:`MemoryJobQueue` through the shared scenarios."""

    def __init__(self) -> None:
        self.queue = MemoryJobQueue()

    async def expire_lease(self, job_id: str) -> None:
        """Elapse the visibility window of the current claim."""
        claimed = self.queue._claims.get(job_id)
        assert claimed is not None, f"{job_id} is not currently claimed"
        job = claimed[0]
        self.queue._claims[job_id] = (job, datetime.now(UTC) - timedelta(seconds=1))

    async def aclose(self) -> None:
        return None


class _ArqHarness:
    """Drives an :class:`ArqJobQueue` on a fake Redis through the same scenarios."""

    def __init__(self) -> None:
        self._fake = fakeredis.aioredis.FakeRedis()
        self._redis = ArqRedis(pool_or_conn=self._fake.connection_pool)
        self.queue = ArqJobQueue(self._redis)

    async def expire_lease(self, job_id: str) -> None:
        """Elapse the visibility window: the in-progress key's TTL running out."""
        deleted = await self._redis.delete("arq:in-progress:" + job_id)
        assert deleted == 1, f"{job_id} is not currently claimed"

    async def aclose(self) -> None:
        await self._redis.aclose(close_connection_pool=True)


@pytest.fixture(params=[_MemoryHarness, _ArqHarness], ids=["memory", "arq"])
async def harness(request: pytest.FixtureRequest) -> AsyncIterator[_MemoryHarness | _ArqHarness]:
    built = request.param()
    yield built
    await built.aclose()


# --------------------------------------------------------------------------
# Behaviour that is correct today and must stay correct.
# --------------------------------------------------------------------------


async def test_a_claimed_job_is_hidden_from_a_second_worker(
    harness: _MemoryHarness | _ArqHarness,
) -> None:
    """Mutual exclusion holds for as long as the lease does."""
    job = _job()
    await harness.queue.enqueue(job)

    assert await harness.queue.claim(visibility_seconds=60) == job
    assert await harness.queue.claim(visibility_seconds=60) is None


async def test_concurrent_claims_produce_exactly_one_winner(
    harness: _MemoryHarness | _ArqHarness,
) -> None:
    """Eight workers racing for one job: one gets it, seven get nothing."""
    job = _job()
    await harness.queue.enqueue(job)

    results = await asyncio.gather(*(harness.queue.claim(visibility_seconds=60) for _ in range(8)))

    winners = [result for result in results if result is not None]
    assert len(winners) == 1, f"expected one winner, {len(winners)} workers claimed the job"
    assert winners[0] == job


async def test_worker_crash_after_claim_redelivers_the_job(
    harness: _MemoryHarness | _ArqHarness,
) -> None:
    """A worker that dies holding a lease must not strand the job."""
    job = _job()
    await harness.queue.enqueue(job)
    assert await harness.queue.claim(visibility_seconds=60) == job

    # The worker dies: no ack, no nack, just the lease running out.
    await harness.expire_lease(job.job_id)

    assert await harness.queue.claim(visibility_seconds=60) == job


async def test_worker_crash_after_ack_does_not_redeliver(
    harness: _MemoryHarness | _ArqHarness,
) -> None:
    """An acknowledged job is gone even if the worker dies immediately after."""
    job = _job()
    await harness.queue.enqueue(job)
    claimed = await harness.queue.claim(visibility_seconds=60)
    assert claimed == job
    assert claimed is not None
    assert await harness.queue.ack(claimed) is True

    assert await harness.queue.claim(visibility_seconds=60) is None


async def test_execution_outliving_its_lease_is_delivered_twice(
    harness: _MemoryHarness | _ArqHarness,
) -> None:
    """Intentional at-least-once, recorded so a later change cannot quietly
    turn it into at-most-once.

    A job whose execution outruns the visibility window *is* handed to a second
    worker. That duplicate is the contract, not a defect; safety comes from
    idempotency downstream, not from the queue pretending it cannot happen.
    """
    job = _job()
    await harness.queue.enqueue(job)
    assert await harness.queue.claim(visibility_seconds=60) == job

    await harness.expire_lease(job.job_id)

    assert await harness.queue.claim(visibility_seconds=60) == job, (
        "a job outliving its visibility window must be redelivered"
    )


# --------------------------------------------------------------------------
# Ownership: can a worker affect a claim it no longer holds?
# --------------------------------------------------------------------------


async def test_stale_ack_does_not_destroy_a_live_claim(
    harness: _MemoryHarness | _ArqHarness,
) -> None:
    """The at-least-once guarantee, attacked directly.

    Worker A stalls past its visibility window; worker B legitimately reclaims
    and starts executing. A then wakes and acknowledges. If that acknowledgment
    is honoured, B's job is deleted out from under it: B is then a worker that
    claimed but never acknowledged, and the port promises such a job becomes
    claimable again. It does not -- it is gone permanently.
    """
    job = _job()
    await harness.queue.enqueue(job)

    worker_a = await harness.queue.claim(visibility_seconds=60)
    assert worker_a == job
    assert worker_a is not None
    await harness.expire_lease(job.job_id)  # A stalls past its window
    worker_b = await harness.queue.claim(visibility_seconds=60)  # B reclaims
    assert worker_b == job
    assert worker_b is not None
    assert worker_a.lease != worker_b.lease, "each claim must mint a distinct lease"

    assert await harness.queue.ack(worker_a) is False, (
        "the queue accepted an acknowledgment from a worker that no longer owns the job"
    )

    # B now crashes without acknowledging. Its lease must still be honoured.
    await harness.expire_lease(job.job_id)
    assert await harness.queue.claim(visibility_seconds=60) == job, (
        "a stale acknowledgment from a previous lease holder destroyed a job "
        "that a live worker was executing; at-least-once no longer holds"
    )


async def test_stale_nack_does_not_strip_a_live_lease(
    harness: _MemoryHarness | _ArqHarness,
) -> None:
    """A stale negative acknowledgment must not unhide a running job.

    Worker A stalls past its window and B reclaims. A then nacks. If honoured,
    B's lease is dropped and the job becomes immediately claimable by worker C
    while B is still executing it -- an unbounded duplicate fan-out that the
    visibility window exists precisely to bound.
    """
    job = _job()
    await harness.queue.enqueue(job)

    worker_a = await harness.queue.claim(visibility_seconds=60)
    assert worker_a is not None
    await harness.expire_lease(job.job_id)
    worker_b = await harness.queue.claim(visibility_seconds=60)  # B reclaims
    assert worker_b == job

    assert await harness.queue.nack(worker_a) is False, (
        "the queue accepted a negative acknowledgment from a worker that no longer owns the job"
    )

    assert await harness.queue.claim(visibility_seconds=60) is None, (
        "a stale negative acknowledgment stripped a live worker's lease; the "
        "job is claimable again while it is still being executed"
    )


async def test_ack_after_lease_expiry_but_before_reclaim_is_still_stale(
    harness: _MemoryHarness | _ArqHarness,
) -> None:
    """Losing the lease is enough; a second claim need not have happened yet.

    Once A's window has elapsed the job belongs to whoever claims it next. An
    ack from A at that point silently consumes a job nobody ran to completion.
    """
    job = _job()
    await harness.queue.enqueue(job)

    worker_a = await harness.queue.claim(visibility_seconds=60)
    assert worker_a == job
    assert worker_a is not None
    await harness.expire_lease(job.job_id)

    assert await harness.queue.ack(worker_a) is False, (
        "the queue accepted an acknowledgment against an expired lease"
    )

    assert await harness.queue.claim(visibility_seconds=60) == job, (
        "an acknowledgment from an expired lease removed a job that had returned to the queue"
    )


# --------------------------------------------------------------------------
# Asking the ownership question without acting on it.
# --------------------------------------------------------------------------


async def test_owns_is_true_only_for_the_current_claim(
    harness: _MemoryHarness | _ArqHarness,
) -> None:
    """The fence ``ack``/``nack`` apply, exposed as a question.

    Work that happens outside the queue -- writing a checkpoint, accepting a
    cancellation -- is only the current owner's to do. Asking has to give the
    same answer acting would, or a caller fencing on it is fencing on
    something else.
    """
    job = _job()
    await harness.queue.enqueue(job)

    worker_a = await harness.queue.claim(visibility_seconds=60)
    assert worker_a is not None
    assert await harness.queue.owns(worker_a) is True

    await harness.expire_lease(job.job_id)  # A stalls past its window
    assert await harness.queue.owns(worker_a) is False, (
        "a worker whose visibility window elapsed still believes it owns the job"
    )

    worker_b = await harness.queue.claim(visibility_seconds=60)
    assert worker_b is not None
    assert await harness.queue.owns(worker_b) is True
    assert await harness.queue.owns(worker_a) is False, (
        "ownership followed the execution id rather than the claim that holds it"
    )


async def test_owns_agrees_with_ack_on_every_claim_state(
    harness: _MemoryHarness | _ArqHarness,
) -> None:
    """Asking and acting must never disagree.

    Two fences that can answer differently are worse than one, because the
    caller picks whichever it happened to consult.
    """
    job = _job()
    await harness.queue.enqueue(job)
    claimed = await harness.queue.claim(visibility_seconds=60)
    assert claimed is not None

    assert await harness.queue.owns(claimed) is True
    assert await harness.queue.ack(claimed) is True
    assert await harness.queue.owns(claimed) is False, (
        "an acknowledged claim still reports ownership"
    )
    assert await harness.queue.ack(claimed) is False


async def test_an_unclaimed_job_is_owned_by_nobody(
    harness: _MemoryHarness | _ArqHarness,
) -> None:
    """A job that was never claimed carries no lease, so nobody owns it."""
    job = _job()
    await harness.queue.enqueue(job)

    assert await harness.queue.owns(job) is False
