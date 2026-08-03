"""Tests for the application-layer ports and job value object."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from flowforge.application.ports import Job
from flowforge.domain.ids import WorkflowId


def test_job_defaults() -> None:
    workflow_id = WorkflowId(uuid4())
    job = Job(job_id="j1", workflow_id=workflow_id)
    assert job.trigger == "manual"
    assert job.payload == {}
    now = datetime.now(UTC)
    assert job.created_at - now < timedelta(seconds=1)


def test_job_payload_preserved() -> None:
    job = Job(
        job_id="j1",
        workflow_id=WorkflowId(uuid4()),
        trigger="webhook",
        payload={"amount": 42, "note": "hi"},
    )
    assert job.trigger == "webhook"
    assert dict(job.payload) == {"amount": 42, "note": "hi"}


def test_job_is_immutable() -> None:
    job = Job(job_id="j1", workflow_id=WorkflowId(uuid4()))
    with pytest.raises(AttributeError):
        job.job_id = "j2"  # type: ignore[misc]


def test_job_created_at_explicit() -> None:
    timestamp = datetime(2025, 1, 1, tzinfo=UTC)
    job = Job(job_id="j1", workflow_id=WorkflowId(uuid4()), created_at=timestamp)
    assert job.created_at == timestamp
