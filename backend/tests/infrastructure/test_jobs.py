"""Tests for the in-memory job queue."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest

from flowforge.application.ports import Job
from flowforge.domain.ids import WorkflowId
from flowforge.infrastructure import jobs as jobs_module
from flowforge.infrastructure.jobs import JobQueueFullError, MemoryJobQueue

_CREATED_AT = datetime(2026, 1, 1, tzinfo=UTC)


def _job(job_id: str = "") -> Job:
    return Job(
        job_id=job_id or str(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        trigger="manual",
        payload={"key": job_id or "value"},
        created_at=_CREATED_AT,
    )


async def test_claim_returns_none_when_empty() -> None:
    queue = MemoryJobQueue()
    assert await queue.claim() is None


async def test_claim_returns_jobs_in_fifo_order() -> None:
    queue = MemoryJobQueue()
    first = _job("first")
    second = _job("second")
    await queue.enqueue(first)
    await queue.enqueue(second)

    assert await queue.claim() == first
    assert await queue.claim() == second
    assert await queue.claim() is None


async def test_claimed_job_is_hidden_from_other_claim() -> None:
    queue = MemoryJobQueue()
    first = _job("first")
    second = _job("second")
    await queue.enqueue(first)
    await queue.enqueue(second)

    assert await queue.claim() == first
    assert await queue.claim() == second
    assert await queue.claim() is None


async def test_ack_removes_job_permanently() -> None:
    queue = MemoryJobQueue()
    job = _job("job")
    await queue.enqueue(job)
    claimed = await queue.claim()
    assert claimed == job
    assert claimed is not None
    assert await queue.ack(claimed) is True
    assert await queue.claim() is None


async def test_ack_is_idempotent_for_unknown_job() -> None:
    queue = MemoryJobQueue()
    unknown = _job("never-enqueued")
    assert await queue.ack(unknown) is False
    assert await queue.ack(unknown) is False


async def test_ack_of_an_already_acknowledged_job_is_refused() -> None:
    """A retried acknowledgment is safe: the second one changes nothing."""
    queue = MemoryJobQueue()
    job = _job("job")
    await queue.enqueue(job)
    claimed = await queue.claim()
    assert claimed is not None
    assert await queue.ack(claimed) is True
    assert await queue.ack(claimed) is False
    assert await queue.claim() is None


async def test_nack_requeues_job_for_redelivery() -> None:
    queue = MemoryJobQueue()
    job = _job("job")
    await queue.enqueue(job)
    claimed = await queue.claim()
    assert claimed == job
    assert claimed is not None
    assert await queue.nack(claimed) is True
    assert await queue.claim() == job


async def test_nack_places_job_at_back_of_queue() -> None:
    queue = MemoryJobQueue()
    first = _job("first")
    second = _job("second")
    third = _job("third")
    await queue.enqueue(first)
    await queue.enqueue(second)
    await queue.enqueue(third)

    claimed = await queue.claim()
    assert claimed == first
    assert claimed is not None
    assert await queue.nack(claimed) is True
    assert await queue.claim() == second
    assert await queue.claim() == third
    assert await queue.claim() == first


async def test_nack_is_noop_for_unknown_job() -> None:
    queue = MemoryJobQueue()
    assert await queue.nack(_job("never-enqueued")) is False
    assert await queue.claim() is None


async def test_enqueue_rejects_duplicate_job_id() -> None:
    queue = MemoryJobQueue()
    job = _job("job")
    await queue.enqueue(job)
    with pytest.raises(ValueError, match="already enqueued"):
        await queue.enqueue(_job("job"))


async def test_enqueue_rejects_id_of_claimed_job() -> None:
    queue = MemoryJobQueue()
    job = _job("job")
    await queue.enqueue(job)
    await queue.claim()
    with pytest.raises(ValueError, match="already enqueued"):
        await queue.enqueue(_job("job"))


async def test_enqueue_explicitly_rejects_when_backlog_is_full() -> None:
    queue = MemoryJobQueue(max_pending=2)
    first = _job("first")
    second = _job("second")
    await queue.enqueue(first)
    await queue.enqueue(second)

    with pytest.raises(JobQueueFullError, match=r"full \(2 outstanding jobs\)"):
        await queue.enqueue(_job("rejected"))

    assert await queue.claim() == first
    assert await queue.claim() == second


async def test_claimed_jobs_still_count_toward_memory_capacity() -> None:
    queue = MemoryJobQueue(max_pending=1)
    await queue.enqueue(_job("claimed"))
    await queue.claim()

    with pytest.raises(JobQueueFullError):
        await queue.enqueue(_job("would-grow-total-backlog"))


def test_memory_queue_rejects_invalid_capacity() -> None:
    with pytest.raises(ValueError, match="max_pending"):
        MemoryJobQueue(max_pending=0)


async def test_expired_claim_becomes_available_again(monkeypatch: pytest.MonkeyPatch) -> None:
    now = {"value": datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)}

    class FakeDatetime:
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            return now["value"]

    monkeypatch.setattr(jobs_module, "datetime", FakeDatetime)
    queue = MemoryJobQueue()
    job = _job("job")
    await queue.enqueue(job)
    await queue.claim(visibility_seconds=30)

    now["value"] = datetime(2026, 1, 1, 12, 0, 29, tzinfo=UTC)
    assert await queue.claim() is None

    now["value"] = datetime(2026, 1, 1, 12, 0, 31, tzinfo=UTC)
    assert await queue.claim() == job


async def test_expired_job_requeues_in_expiry_order(monkeypatch: pytest.MonkeyPatch) -> None:
    now = {"value": datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)}

    class FakeDatetime:
        @classmethod
        def now(cls, tz: object = None) -> datetime:
            return now["value"]

    monkeypatch.setattr(jobs_module, "datetime", FakeDatetime)
    queue = MemoryJobQueue()
    first = _job("first")
    second = _job("second")
    await queue.enqueue(first)
    await queue.enqueue(second)
    await queue.claim(visibility_seconds=30)
    now["value"] = now["value"].replace(minute=0, second=10)
    await queue.claim(visibility_seconds=30)
    now["value"] = now["value"].replace(hour=13)

    assert await queue.claim() == first
    assert await queue.claim() == second
