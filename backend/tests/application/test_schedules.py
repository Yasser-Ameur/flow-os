"""Tests for the cron schedule dispatcher."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.schedules import ScheduleDispatcher
from flowforge.domain.ids import ScheduleId, WorkflowId
from flowforge.domain.schedule import Schedule
from flowforge.infrastructure.repositories import InMemoryScheduleRepository

if TYPE_CHECKING:
    from collections.abc import Mapping

    import pytest


class RecordingScheduler:
    """Stub scheduler recording every submitted job."""

    def __init__(self) -> None:
        self.submissions: list[dict[str, object]] = []

    async def submit(
        self,
        *,
        workflow_id: WorkflowId,
        payload: Mapping[str, object] | None = None,
        trigger: str = "manual",
        execution_id: object | None = None,
        resume_from: object | None = None,
    ) -> str:
        self.submissions.append(
            {"workflow_id": workflow_id, "payload": dict(payload or {}), "trigger": trigger}
        )
        return str(uuid4())


def _schedule(*, next_run_at: datetime | None, workflow_id: WorkflowId | None = None) -> Schedule:
    now = datetime.now(UTC)
    return Schedule(
        id=ScheduleId(uuid4()),
        workflow_id=workflow_id or WorkflowId(uuid4()),
        cron="*/5 * * * *",
        next_run_at=next_run_at,
        created_at=now,
        updated_at=now,
    )


async def test_tick_fires_once_after_a_long_outage() -> None:
    """A schedule due many periods ago fires exactly once per tick."""
    repo = InMemoryScheduleRepository()
    scheduler = RecordingScheduler()
    now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    schedule = _schedule(next_run_at=now - timedelta(hours=1))
    await repo.save(schedule)

    dispatcher = ScheduleDispatcher(repo, scheduler, clock=lambda: now)  # type: ignore[arg-type]
    submitted = await dispatcher.tick()

    assert submitted == 1
    assert len(scheduler.submissions) == 1
    submission = scheduler.submissions[0]
    assert submission["workflow_id"] == schedule.workflow_id
    assert submission["trigger"] == "cron"
    payload = submission["payload"]
    assert payload["schedule_id"] == str(schedule.id)
    assert payload["scheduled_for"] == (now - timedelta(hours=1)).isoformat()

    # A second tick at the same instant must not fire again: the schedule
    # advanced past `now` on the first claim.
    submitted_again = await dispatcher.tick()
    assert submitted_again == 0
    assert len(scheduler.submissions) == 1


async def test_tick_does_nothing_when_no_schedule_is_due() -> None:
    repo = InMemoryScheduleRepository()
    scheduler = RecordingScheduler()
    now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    await repo.save(_schedule(next_run_at=now + timedelta(hours=1)))

    dispatcher = ScheduleDispatcher(repo, scheduler, clock=lambda: now)  # type: ignore[arg-type]
    submitted = await dispatcher.tick()

    assert submitted == 0
    assert scheduler.submissions == []


async def test_tick_ignores_disabled_schedules() -> None:
    repo = InMemoryScheduleRepository()
    scheduler = RecordingScheduler()
    now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    schedule = Schedule(
        id=ScheduleId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        cron="*/5 * * * *",
        enabled=False,
        next_run_at=now - timedelta(minutes=5),
        created_at=now,
        updated_at=now,
    )
    await repo.save(schedule)

    dispatcher = ScheduleDispatcher(repo, scheduler, clock=lambda: now)  # type: ignore[arg-type]
    submitted = await dispatcher.tick()

    assert submitted == 0
    assert scheduler.submissions == []


async def test_tick_merges_schedule_payload_with_metadata() -> None:
    repo = InMemoryScheduleRepository()
    scheduler = RecordingScheduler()
    now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    schedule = Schedule(
        id=ScheduleId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        cron="*/5 * * * *",
        payload={"foo": "bar"},
        next_run_at=now,
        created_at=now,
        updated_at=now,
    )
    await repo.save(schedule)

    dispatcher = ScheduleDispatcher(repo, scheduler, clock=lambda: now)  # type: ignore[arg-type]
    await dispatcher.tick()

    payload = scheduler.submissions[0]["payload"]
    assert payload["foo"] == "bar"
    assert payload["schedule_id"] == str(schedule.id)


class FailingThenRecordingScheduler:
    """Stub scheduler whose first ``submit`` raises, the rest succeed."""

    def __init__(self) -> None:
        self.submissions: list[dict[str, object]] = []
        self._calls = 0

    async def submit(
        self,
        *,
        workflow_id: WorkflowId,
        payload: Mapping[str, object] | None = None,
        trigger: str = "manual",
        execution_id: object | None = None,
        resume_from: object | None = None,
    ) -> str:
        self._calls += 1
        if self._calls == 1:
            raise RuntimeError("queue is unreachable")
        self.submissions.append(
            {"workflow_id": workflow_id, "payload": dict(payload or {}), "trigger": trigger}
        )
        return str(uuid4())


async def test_tick_continues_past_a_submit_failure_and_logs_it(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """One claimed schedule's submit failure must not cost the rest their job."""
    repo = InMemoryScheduleRepository()
    scheduler = FailingThenRecordingScheduler()
    now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    failing = _schedule(next_run_at=now - timedelta(minutes=5))
    succeeding = _schedule(next_run_at=now - timedelta(minutes=1))
    await repo.save(failing)
    await repo.save(succeeding)

    dispatcher = ScheduleDispatcher(repo, scheduler, clock=lambda: now)  # type: ignore[arg-type]
    with caplog.at_level("ERROR", logger="flowforge.application.schedules"):
        submitted = await dispatcher.tick()

    assert submitted == 1
    assert len(scheduler.submissions) == 1
    assert "failed to submit job for schedule" in caplog.text
    assert str(failing.id) in caplog.text

    failed_schedule = await repo.get(failing.id)
    assert failed_schedule.last_error is not None
    assert "queue is unreachable" in failed_schedule.last_error
    assert failed_schedule.last_failure_at is not None

    succeeded_schedule = await repo.get(succeeding.id)
    assert succeeded_schedule.last_error is None


async def test_tick_clears_last_error_on_next_successful_fire() -> None:
    repo = InMemoryScheduleRepository()
    scheduler = RecordingScheduler()
    now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    schedule = _schedule(next_run_at=now - timedelta(minutes=5))
    failed_at = now - timedelta(minutes=4)
    schedule = replace(schedule, last_error="RuntimeError: boom", last_failure_at=failed_at)
    await repo.save(schedule)

    dispatcher = ScheduleDispatcher(repo, scheduler, clock=lambda: now)  # type: ignore[arg-type]
    submitted = await dispatcher.tick()

    assert submitted == 1
    updated = await repo.get(schedule.id)
    assert updated.last_error is None
    # The history of the earlier failure survives a later success.
    assert updated.last_failure_at == failed_at
