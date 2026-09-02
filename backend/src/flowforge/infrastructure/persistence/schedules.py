"""SQLAlchemy-backed :class:`ScheduleRepository` adapter.

``claim_due`` is the one method here that is not a plain CRUD mapping: it is a
compare-and-swap so that several dispatcher replicas can poll the same table
without double-firing a schedule. Each due row is advanced with
``UPDATE ... WHERE id = :id AND next_run_at = :seen`` -- the exact value this
call last read -- so a replica that loses the race gets ``rowcount == 0`` and
simply does not include that schedule in its result, leaving it for whichever
replica's write actually landed.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, cast

from sqlalchemy import select, update

from flowforge.domain.ids import ScheduleId, WorkflowId
from flowforge.domain.schedule import Schedule
from flowforge.infrastructure.db import ensure_utc
from flowforge.infrastructure.models import ScheduleRow

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlalchemy.engine import CursorResult
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _ensure_utc_optional(value: datetime | None) -> datetime | None:
    return None if value is None else ensure_utc(value)


def _deserialize_schedule(row: ScheduleRow) -> Schedule:
    return Schedule(
        id=ScheduleId(row.id),
        workflow_id=WorkflowId(row.workflow_id),
        cron=row.cron,
        timezone=row.timezone,
        enabled=row.enabled,
        payload=row.payload,
        next_run_at=_ensure_utc_optional(row.next_run_at),
        last_run_at=_ensure_utc_optional(row.last_run_at),
        last_error=row.last_error,
        last_failure_at=_ensure_utc_optional(row.last_failure_at),
        created_at=ensure_utc(row.created_at),
        updated_at=ensure_utc(row.updated_at),
    )


class SqlScheduleRepository:
    """A SQLAlchemy-backed store of cron schedules.

    ``get`` and ``delete`` raise ``KeyError`` for unknown ids, mirroring
    :class:`~flowforge.infrastructure.persistence.workflows.SqlWorkflowRepository`.
    """

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def save(self, schedule: Schedule) -> None:
        """Upsert ``schedule``."""
        async with self._session_factory() as session:
            existing = (
                await session.execute(select(ScheduleRow).where(ScheduleRow.id == schedule.id))
            ).scalar_one_or_none()
            if existing is None:
                session.add(
                    ScheduleRow(
                        id=schedule.id,
                        workflow_id=schedule.workflow_id,
                        cron=schedule.cron,
                        timezone=schedule.timezone,
                        enabled=schedule.enabled,
                        payload=dict(schedule.payload),
                        next_run_at=schedule.next_run_at,
                        last_run_at=schedule.last_run_at,
                        last_error=schedule.last_error,
                        last_failure_at=schedule.last_failure_at,
                        created_at=schedule.created_at,
                        updated_at=schedule.updated_at,
                    )
                )
            else:
                existing.workflow_id = schedule.workflow_id
                existing.cron = schedule.cron
                existing.timezone = schedule.timezone
                existing.enabled = schedule.enabled
                existing.payload = dict(schedule.payload)
                existing.next_run_at = schedule.next_run_at
                existing.last_run_at = schedule.last_run_at
                existing.last_error = schedule.last_error
                existing.last_failure_at = schedule.last_failure_at
                existing.updated_at = schedule.updated_at
            await session.commit()

    async def get(self, schedule_id: ScheduleId) -> Schedule:
        """Return the schedule with the given id, or raise ``KeyError``."""
        async with self._session_factory() as session:
            row = (
                await session.execute(select(ScheduleRow).where(ScheduleRow.id == schedule_id))
            ).scalar_one_or_none()
        if row is None:
            raise KeyError(f"schedule {schedule_id} not found")
        return _deserialize_schedule(row)

    async def list(self, *, workflow_id: WorkflowId | None = None) -> Sequence[Schedule]:
        """Return every stored schedule, optionally filtered by workflow."""
        async with self._session_factory() as session:
            stmt = select(ScheduleRow).order_by(ScheduleRow.created_at)
            if workflow_id is not None:
                stmt = stmt.where(ScheduleRow.workflow_id == workflow_id)
            rows = (await session.execute(stmt)).scalars()
            return tuple(_deserialize_schedule(row) for row in rows)

    async def delete(self, schedule_id: ScheduleId) -> None:
        """Remove the schedule with the given id, or raise ``KeyError``."""
        async with self._session_factory() as session:
            row = (
                await session.execute(select(ScheduleRow).where(ScheduleRow.id == schedule_id))
            ).scalar_one_or_none()
            if row is None:
                raise KeyError(f"schedule {schedule_id} not found")
            await session.delete(row)
            await session.commit()

    async def claim_due(self, *, now: datetime) -> Sequence[Schedule]:
        """Claim and advance every enabled schedule due at or before ``now``."""
        # Every field needed below is read out of the rows up front, before any
        # write. A `rollback()` later in the loop expires the whole session's
        # identity map -- unconditionally, unlike `commit()` -- so an ORM
        # attribute on a row from an earlier fetch that is still un-processed
        # would otherwise need an implicit refresh, which async SQLAlchemy
        # cannot perform outside an explicit `await`.
        async with self._session_factory() as session:
            rows = (
                (
                    await session.execute(
                        select(ScheduleRow).where(
                            ScheduleRow.enabled.is_(True),
                            ScheduleRow.next_run_at.is_not(None),
                            ScheduleRow.next_run_at <= now,
                        )
                    )
                )
                .scalars()
                .all()
            )
            candidates = [(row.id, row.next_run_at, _deserialize_schedule(row)) for row in rows]

            claimed: list[Schedule] = []
            for row_id, seen, schedule in candidates:
                fired_at = schedule.next_run_at or now.astimezone(UTC)
                new_next_run_at = schedule.next_fire(now)
                result = cast(
                    "CursorResult[Any]",
                    await session.execute(
                        update(ScheduleRow)
                        .where(ScheduleRow.id == row_id, ScheduleRow.next_run_at == seen)
                        .values(next_run_at=new_next_run_at, last_run_at=seen, updated_at=now)
                    ),
                )
                if result.rowcount == 1:
                    await session.commit()
                    claimed.append(
                        replace(schedule, last_run_at=fired_at, updated_at=now.astimezone(UTC))
                    )
                else:
                    await session.rollback()
        return tuple(claimed)
