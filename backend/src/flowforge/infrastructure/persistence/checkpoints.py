"""SQLAlchemy-backed :class:`CheckpointStore` adapter.

Checkpoints are stored as a versioned JSON envelope in the ``checkpoint``
column of the ``executions`` row they belong to, keeping the summary columns
(the store of record for history/read APIs) untouched and readable. The
envelope is produced and validated by
:func:`flowforge.domain.checkpoint.serialize_checkpoint` /
:func:`flowforge.domain.checkpoint.deserialize_checkpoint`; a malformed or
unsupported envelope raises :class:`CheckpointError` instead of silently
restoring a partial execution.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

from sqlalchemy import or_, select, update
from sqlalchemy.exc import IntegrityError

from flowforge.domain.checkpoint import deserialize_checkpoint, serialize_checkpoint
from flowforge.domain.execution import workflow_snapshot_data
from flowforge.infrastructure.models import ExecutionRow

if TYPE_CHECKING:
    from collections.abc import Mapping

    from sqlalchemy import CursorResult
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

    from flowforge.domain.checkpoint import ExecutionCheckpoint
    from flowforge.domain.ids import ExecutionId


class SqlCheckpointStore:
    """Stores the latest execution checkpoint on the ``executions`` row.

    Implements :class:`CheckpointStore`. ``save`` is an upsert keyed on the
    checkpoint's ``execution_id``; the store keeps only the latest checkpoint
    per execution.
    """

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def save(self, checkpoint: ExecutionCheckpoint) -> None:
        """Upsert the checkpoint envelope onto the execution's row.

        Two workers on one execution reach this row by whichever path each
        happens to take, and which one they take is a matter of microseconds:
        the row either exists when they read it or it does not. Both paths
        therefore have to reach the same decision, or losing a race would mean
        different things depending on timing -- a refusal naming the ordering
        mark on one side, a unique-constraint violation on the other, and a
        newer frontier silently dropped when the loser was the one holding it.
        """
        if await self._insert(checkpoint):
            return
        await self._update(checkpoint)

    async def _insert(self, checkpoint: ExecutionCheckpoint) -> bool:
        """Create the execution's row, or report that somebody else did.

        The read is only a fast path. The authority is the unique constraint:
        a competing insert that lands first turns this into an update, which is
        where the ordering bound is enforced as part of the write.
        """
        async with self._session_factory() as session:
            if await session.get(ExecutionRow, checkpoint.state.execution_id) is not None:
                return False
            session.add(
                ExecutionRow(
                    execution_id=checkpoint.state.execution_id,
                    workflow_id=checkpoint.state.workflow_id,
                    workflow_version=checkpoint.state.workflow_version,
                    workflow_snapshot=(
                        workflow_snapshot_data(checkpoint.state.workflow_snapshot) or None
                    ),
                    schedule_sequence=checkpoint.state.schedule_sequence,
                    status=checkpoint.state.status.value,
                    started_at=checkpoint.state.started_at,
                    finished_at=checkpoint.state.finished_at,
                    checkpoint=serialize_checkpoint(checkpoint),
                )
            )
            try:
                await session.commit()
            except IntegrityError:
                await session.rollback()
                return False
        return True

    async def _update(self, checkpoint: ExecutionCheckpoint) -> None:
        """Fold the checkpoint into the row that already exists."""
        async with self._session_factory() as session:
            row = await session.get(ExecutionRow, checkpoint.state.execution_id)
            if row is None:
                raise ValueError(
                    f"execution {checkpoint.state.execution_id} disappeared while "
                    "its checkpoint was being written"
                )
            snapshot = workflow_snapshot_data(checkpoint.state.workflow_snapshot)
            _refuse_incompatible(row, checkpoint, snapshot)
            values: dict[str, object] = {
                "schedule_sequence": checkpoint.state.schedule_sequence,
                "checkpoint": serialize_checkpoint(checkpoint),
            }
            if row.workflow_version is None:
                values["workflow_version"] = checkpoint.state.workflow_version
            if row.workflow_snapshot is None and snapshot:
                values["workflow_snapshot"] = snapshot
            # The comparisons above are against a row read a moment ago, and
            # the queue is allowed to put two workers on one execution: a
            # job outliving its visibility window is delivered again, and
            # both writers checkpoint the same execution_id. Re-stating a
            # bound as the UPDATE's own predicate is what makes the guard
            # hold, because the database evaluates it against the row as it
            # is at write time rather than as this worker last saw it. Every
            # bound that can be written as one is written as one: two workers
            # that both read a versionless row would otherwise both decide to
            # fill the version in, and both succeed.
            result = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(ExecutionRow)
                    .where(
                        ExecutionRow.execution_id == checkpoint.state.execution_id,
                        ExecutionRow.schedule_sequence <= checkpoint.state.schedule_sequence,
                        ExecutionRow.workflow_id == checkpoint.state.workflow_id,
                        # Unset, or already this version: the second half is
                        # what keeps an ordinary duplicate delivery -- same
                        # execution, same version -- from being refused.
                        or_(
                            ExecutionRow.workflow_version.is_(None),
                            ExecutionRow.workflow_version == checkpoint.state.workflow_version,
                        ),
                    )
                    .values(**values)
                    .execution_options(synchronize_session=False)
                ),
            )
            if result.rowcount == 0:
                # The predicate refused this write, so the row is not what it
                # was when it was read. Re-read it and let the same rules say
                # which bound was the one that failed, rather than reporting
                # whichever refusal happens to be quoted here.
                await session.rollback()
                fresh = await session.get(
                    ExecutionRow, checkpoint.state.execution_id, populate_existing=True
                )
                if fresh is None:
                    raise ValueError(
                        f"execution {checkpoint.state.execution_id} disappeared while "
                        "its checkpoint was being written"
                    )
                _refuse_incompatible(fresh, checkpoint, snapshot)
                raise ValueError(
                    f"execution {checkpoint.state.execution_id} "
                    "schedule_sequence cannot move backwards"
                )
            await session.commit()

    async def mark_sequence(self, checkpoint: ExecutionCheckpoint) -> None:
        """Move the row's ordering mark without rewriting its envelope.

        This runs once per published event, where the mark is the only field
        that has changed. Every bound ``_update`` states as a predicate is
        stated here too, so the guard is still evaluated against the row as it
        is at write time rather than as this worker last saw it.

        Matching nothing means one of two things, and a rowcount cannot tell
        them apart: the row does not exist yet -- the first event of a run is
        published before any frontier has been written -- or a bound refused
        the write. ``save`` is what distinguishes them, inserting in the first
        case and naming the bound that failed in the second, so the fallback
        is to let it.
        """
        async with self._session_factory() as session:
            result = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(ExecutionRow)
                    .where(
                        ExecutionRow.execution_id == checkpoint.state.execution_id,
                        ExecutionRow.schedule_sequence <= checkpoint.state.schedule_sequence,
                        ExecutionRow.workflow_id == checkpoint.state.workflow_id,
                        or_(
                            ExecutionRow.workflow_version.is_(None),
                            ExecutionRow.workflow_version == checkpoint.state.workflow_version,
                        ),
                    )
                    .values(schedule_sequence=checkpoint.state.schedule_sequence)
                    .execution_options(synchronize_session=False)
                ),
            )
            if result.rowcount:
                await session.commit()
                return
            await session.rollback()
        await self.save(checkpoint)

    async def get(self, execution_id: ExecutionId) -> ExecutionCheckpoint:
        """Return the latest checkpoint for ``execution_id``.

        Raises:
            KeyError: If no checkpoint is stored for ``execution_id``.
            CheckpointError: If the stored envelope is unreadable or uses an
                unsupported schema version.
        """
        async with self._session_factory() as session:
            row = await session.get(ExecutionRow, execution_id)
        if row is None or row.checkpoint is None:
            raise KeyError(f"execution {execution_id} has no checkpoint")
        return deserialize_checkpoint(cast("Mapping[str, object]", row.checkpoint))

    async def ordering_floor(self, execution_id: ExecutionId) -> int:
        """Return the ordering mark on the execution's row, or zero.

        The mark has its own column, which is what lets this read skip
        deserializing -- and skip requiring the existence of -- an envelope.
        """
        async with self._session_factory() as session:
            mark = await session.scalar(
                select(ExecutionRow.schedule_sequence).where(
                    ExecutionRow.execution_id == execution_id
                )
            )
        return mark if mark is not None else 0


def _refuse_incompatible(
    row: ExecutionRow,
    checkpoint: ExecutionCheckpoint,
    snapshot: dict[str, object] | None,
) -> None:
    """Raise if ``row`` cannot accept ``checkpoint``, naming the bound that says so.

    Called twice against the same rules: once on the row as it was read, which
    is the ordinary path and refuses without touching the database, and once on
    a re-read after the write's own predicate refused it, where it is what
    turns "no rows matched" back into the specific reason.

    ``workflow_snapshot`` is checked only here. It is a ``json`` column, and
    PostgreSQL gives that type no equality operator, so unlike the other three
    this bound cannot be re-stated as part of the write. Against a row that
    already carries a snapshot that is enough, because a differing one is
    refused before any write is attempted. Against a row whose snapshot is
    still unset it is not: two workers that both read it unset both fill it in,
    the write's predicate says nothing about the column, and the second one's
    content replaces the first's without an error. The column is immutable
    under one writer and last-write-wins under two.

    Closing that with an ``IS NULL`` predicate would refuse the ordinary case
    along with it -- two deliveries carrying the *same* snapshot would have the
    loser's write matched by nothing and reported as an ordering failure it is
    not. It is left open instead, because two snapshots of one execution at one
    ``workflow_version`` already disagree upstream, which is a problem this
    store cannot see. Both halves are pinned by
    ``tests/infrastructure/test_checkpoint_concurrency.py``.
    """
    execution_id = checkpoint.state.execution_id
    if row.workflow_id != checkpoint.state.workflow_id:
        raise ValueError(f"execution {execution_id} workflow identity is immutable")
    if (
        row.workflow_version is not None
        and row.workflow_version != checkpoint.state.workflow_version
    ):
        raise ValueError(f"execution {execution_id} workflow version is immutable")
    if row.workflow_snapshot is not None and snapshot and row.workflow_snapshot != snapshot:
        raise ValueError(f"execution {execution_id} workflow snapshot is immutable")
    if checkpoint.state.schedule_sequence < row.schedule_sequence:
        raise ValueError(f"execution {execution_id} schedule_sequence cannot move backwards")
