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

from sqlalchemy import update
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
            if row.workflow_id != checkpoint.state.workflow_id:
                raise ValueError(
                    f"execution {checkpoint.state.execution_id} workflow identity is immutable"
                )
            if (
                row.workflow_version is not None
                and row.workflow_version != checkpoint.state.workflow_version
            ):
                raise ValueError(
                    f"execution {checkpoint.state.execution_id} workflow version is immutable"
                )
            if row.workflow_snapshot is not None and snapshot and row.workflow_snapshot != snapshot:
                raise ValueError(
                    f"execution {checkpoint.state.execution_id} workflow snapshot is immutable"
                )
            if checkpoint.state.schedule_sequence < row.schedule_sequence:
                raise ValueError(
                    f"execution {checkpoint.state.execution_id} "
                    "schedule_sequence cannot move backwards"
                )
            values: dict[str, object] = {
                "schedule_sequence": checkpoint.state.schedule_sequence,
                "checkpoint": serialize_checkpoint(checkpoint),
            }
            if row.workflow_version is None:
                values["workflow_version"] = checkpoint.state.workflow_version
            if row.workflow_snapshot is None and snapshot:
                values["workflow_snapshot"] = snapshot
            # The comparison above is against a row read a moment ago, and
            # the queue is allowed to put two workers on one execution: a
            # job outliving its visibility window is delivered again, and
            # both writers checkpoint the same execution_id. Re-stating the
            # bound as the UPDATE's own predicate is what makes the guard
            # hold, because the database evaluates it against the row as it
            # is at write time rather than as this worker last saw it.
            result = cast(
                "CursorResult[Any]",
                await session.execute(
                    update(ExecutionRow)
                    .where(
                        ExecutionRow.execution_id == checkpoint.state.execution_id,
                        ExecutionRow.schedule_sequence <= checkpoint.state.schedule_sequence,
                    )
                    .values(**values)
                    .execution_options(synchronize_session=False)
                ),
            )
            if result.rowcount == 0:
                raise ValueError(
                    f"execution {checkpoint.state.execution_id} "
                    "schedule_sequence cannot move backwards"
                )
            await session.commit()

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
