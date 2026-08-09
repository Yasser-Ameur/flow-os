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

from typing import TYPE_CHECKING, cast

from flowforge.domain.checkpoint import deserialize_checkpoint, serialize_checkpoint
from flowforge.infrastructure.models import ExecutionRow

if TYPE_CHECKING:
    from collections.abc import Mapping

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
        """Upsert the checkpoint envelope onto the execution's row."""
        async with self._session_factory() as session:
            row = await session.get(ExecutionRow, checkpoint.state.execution_id)
            if row is None:
                row = ExecutionRow(
                    execution_id=checkpoint.state.execution_id,
                    workflow_id=checkpoint.state.workflow_id,
                    status=checkpoint.state.status.value,
                    started_at=checkpoint.state.started_at,
                    finished_at=checkpoint.state.finished_at,
                    checkpoint=serialize_checkpoint(checkpoint),
                )
                session.add(row)
            else:
                row.checkpoint = serialize_checkpoint(checkpoint)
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
