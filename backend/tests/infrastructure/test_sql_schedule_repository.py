"""Tests for the SQLAlchemy-backed schedule repository.

``claim_due`` is the interesting method: it is a compare-and-swap so several
dispatcher replicas can share one table without double-firing a row. The
round trip test uses the shared in-memory engine like the sibling repository
suites; the concurrency test needs real separate connections racing each
other, so it uses a file-backed engine in WAL mode, the same pattern
``test_checkpoint_concurrency.py`` uses for the same reason.
"""

from __future__ import annotations

import asyncio
import os
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest
from sqlalchemy import event

from flowforge.application.schedules import ScheduleDispatcher
from flowforge.domain.ids import ScheduleId, WorkflowId
from flowforge.domain.schedule import Schedule
from flowforge.infrastructure.db import Base, create_engine, create_session_factory
from flowforge.infrastructure.persistence import SqlScheduleRepository

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping

    from sqlalchemy.ext.asyncio import AsyncEngine

#: See ``conftest.py``: when set, the round trip and concurrency tests here
#: also run against a real PostgreSQL server, not only file-backed SQLite.
_POSTGRES_DSN = os.environ.get("FLOWOS_TEST_POSTGRES_DSN")
_ENGINE_KINDS = ["sqlite"] if not _POSTGRES_DSN else ["sqlite", "postgres"]


class RecordingScheduler:
    """Stub scheduler recording every submitted job."""

    def __init__(self) -> None:
        self.submissions: list[dict[str, object]] = []
        self._lock = asyncio.Lock()

    async def submit(
        self,
        *,
        workflow_id: WorkflowId,
        payload: Mapping[str, object] | None = None,
        trigger: str = "manual",
        execution_id: object | None = None,
        resume_from: object | None = None,
    ) -> str:
        async with self._lock:
            self.submissions.append(
                {"workflow_id": workflow_id, "payload": dict(payload or {}), "trigger": trigger}
            )
        return str(uuid4())


def _schedule(*, next_run_at: datetime | None = None) -> Schedule:
    now = datetime.now(UTC)
    return Schedule(
        id=ScheduleId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        cron="*/5 * * * *",
        next_run_at=next_run_at,
        created_at=now,
        updated_at=now,
    )


@pytest.fixture(params=_ENGINE_KINDS)
async def file_engine(request: pytest.FixtureRequest, tmp_path: Any) -> AsyncIterator[AsyncEngine]:
    """A real multi-connection engine, giving each session its own connection.

    File-backed SQLite in WAL mode by default; PostgreSQL too when
    ``FLOWOS_TEST_POSTGRES_DSN`` is set, since it already gives independent
    connections without a WAL workaround.
    """
    if request.param == "postgres":
        engine = create_engine(_POSTGRES_DSN)
    else:
        engine = create_engine(f"sqlite+aiosqlite:///{tmp_path / 'schedules.db'}")

        @event.listens_for(engine.sync_engine, "connect")
        def _configure(dbapi_connection: Any, _record: Any) -> None:
            cursor = dbapi_connection.cursor()
            cursor.execute("PRAGMA journal_mode=WAL")
            cursor.execute("PRAGMA busy_timeout=2000")
            cursor.close()

    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    yield engine
    if request.param == "postgres":
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.drop_all)
    await engine.dispose()


async def test_save_get_list_delete_round_trip(file_engine: AsyncEngine) -> None:
    factory = create_session_factory(file_engine)
    repo = SqlScheduleRepository(factory)
    schedule = _schedule(next_run_at=datetime(2026, 1, 1, tzinfo=UTC))
    schedule = Schedule(
        id=schedule.id,
        workflow_id=schedule.workflow_id,
        cron=schedule.cron,
        timezone="Europe/Zurich",
        enabled=True,
        payload={"key": "value"},
        next_run_at=schedule.next_run_at,
        last_run_at=datetime(2025, 12, 25, tzinfo=UTC),
        last_error="RuntimeError: queue is unreachable",
        last_failure_at=datetime(2025, 12, 25, 0, 5, tzinfo=UTC),
        created_at=schedule.created_at,
        updated_at=schedule.updated_at,
    )

    await repo.save(schedule)

    fetched = await repo.get(schedule.id)
    assert fetched == schedule

    listed = await repo.list(workflow_id=schedule.workflow_id)
    assert listed == (schedule,)

    assert await repo.list(workflow_id=WorkflowId(uuid4())) == ()

    with pytest.raises(KeyError):
        await repo.get(ScheduleId(uuid4()))

    await repo.delete(schedule.id)
    with pytest.raises(KeyError):
        await repo.get(schedule.id)

    with pytest.raises(KeyError):
        await repo.delete(schedule.id)


async def test_save_upserts_an_existing_schedule(file_engine: AsyncEngine) -> None:
    factory = create_session_factory(file_engine)
    repo = SqlScheduleRepository(factory)
    schedule = _schedule(next_run_at=datetime(2026, 1, 1, tzinfo=UTC))
    await repo.save(schedule)

    updated = Schedule(
        id=schedule.id,
        workflow_id=schedule.workflow_id,
        cron="0 * * * *",
        enabled=False,
        next_run_at=None,
        created_at=schedule.created_at,
        updated_at=schedule.updated_at,
    )
    await repo.save(updated)

    fetched = await repo.get(schedule.id)
    assert fetched.cron == "0 * * * *"
    assert fetched.enabled is False
    assert fetched.next_run_at is None


async def test_claim_due_advances_and_returns_only_due_schedules(
    file_engine: AsyncEngine,
) -> None:
    factory = create_session_factory(file_engine)
    repo = SqlScheduleRepository(factory)
    now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    due = _schedule(next_run_at=now - timedelta(minutes=1))
    not_due = _schedule(next_run_at=now + timedelta(hours=1))
    await repo.save(due)
    await repo.save(not_due)

    claimed = await repo.claim_due(now=now)

    assert [schedule.id for schedule in claimed] == [due.id]
    assert claimed[0].next_run_at == due.next_run_at

    advanced = await repo.get(due.id)
    assert advanced.next_run_at is not None
    assert advanced.next_run_at > now
    assert advanced.last_run_at == due.next_run_at

    # Nothing left claimable at the same instant.
    assert await repo.claim_due(now=now) == ()


async def test_two_dispatchers_tick_concurrently_without_double_firing(
    file_engine: AsyncEngine,
) -> None:
    """Two dispatcher replicas racing one table fire each due schedule exactly once."""
    factory = create_session_factory(file_engine)
    repo = SqlScheduleRepository(factory)
    now = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    schedules = [_schedule(next_run_at=now - timedelta(minutes=1)) for _ in range(8)]
    for schedule in schedules:
        await repo.save(schedule)

    scheduler_a = RecordingScheduler()
    scheduler_b = RecordingScheduler()
    dispatcher_a = ScheduleDispatcher(repo, scheduler_a, clock=lambda: now)  # type: ignore[arg-type]
    dispatcher_b = ScheduleDispatcher(repo, scheduler_b, clock=lambda: now)  # type: ignore[arg-type]

    counts = await asyncio.gather(dispatcher_a.tick(), dispatcher_b.tick())

    total_submitted = sum(counts)
    total_fired = len(scheduler_a.submissions) + len(scheduler_b.submissions)
    assert total_submitted == len(schedules)
    assert total_fired == len(schedules)

    fired_ids = {
        submission["payload"]["schedule_id"]
        for submission in (*scheduler_a.submissions, *scheduler_b.submissions)
    }
    assert fired_ids == {str(schedule.id) for schedule in schedules}
