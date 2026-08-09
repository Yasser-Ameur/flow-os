"""Tests for the SQLAlchemy-backed checkpoint store."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.domain.checkpoint import (
    CHECKPOINT_SCHEMA_VERSION,
    CheckpointError,
    ExecutionCheckpoint,
)
from flowforge.domain.execution import ExecutionState, ExecutionStatus, NodeExecution, NodeStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.infrastructure.models import ExecutionRow
from flowforge.infrastructure.persistence import SqlCheckpointStore

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _checkpoint(
    *,
    execution_id: ExecutionId | None = None,
    workflow_version: int = 1,
    status: ExecutionStatus = ExecutionStatus.RUNNING,
) -> ExecutionCheckpoint:
    node = NodeExecution(NodeId("a")).start(1).finish(NodeStatus.SUCCEEDED)
    state = ExecutionState(
        execution_id=execution_id or ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        status=status,
        started_at=datetime(2026, 1, 1, tzinfo=UTC),
        nodes={node.node_id: node},
    )
    return ExecutionCheckpoint(
        schema_version=CHECKPOINT_SCHEMA_VERSION,
        workflow_version=workflow_version,
        state=state,
    )


async def test_save_and_get_round_trips(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    store = SqlCheckpointStore(session_factory)
    checkpoint = _checkpoint()

    await store.save(checkpoint)

    assert await store.get(checkpoint.state.execution_id) == checkpoint


async def test_get_missing_raises_key_error(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    store = SqlCheckpointStore(session_factory)

    with pytest.raises(KeyError):
        await store.get(ExecutionId(uuid4()))


async def test_save_replaces_previous_checkpoint(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    store = SqlCheckpointStore(session_factory)
    execution_id = ExecutionId(uuid4())
    first = _checkpoint(execution_id=execution_id, workflow_version=1)
    second = _checkpoint(execution_id=execution_id, workflow_version=2)

    await store.save(first)
    await store.save(second)

    assert await store.get(execution_id) == second


async def test_get_without_checkpoint_column_raises_key_error(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    store = SqlCheckpointStore(session_factory)
    execution_id = ExecutionId(uuid4())
    async with session_factory() as session:
        session.add(
            ExecutionRow(
                execution_id=execution_id,
                workflow_id=WorkflowId(uuid4()),
                status=ExecutionStatus.PENDING.value,
                started_at=datetime(2026, 1, 1, tzinfo=UTC),
            )
        )
        await session.commit()

    with pytest.raises(KeyError):
        await store.get(execution_id)


async def test_corrupt_envelope_raises_checkpoint_error(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    store = SqlCheckpointStore(session_factory)
    checkpoint = _checkpoint()
    await store.save(checkpoint)

    async with session_factory() as session:
        row = await session.get(ExecutionRow, checkpoint.state.execution_id)
        assert row is not None
        row.checkpoint = {"schema_version": 999, "state": {}}  # type: ignore[union-attr]
        await session.commit()

    with pytest.raises(CheckpointError):
        await store.get(checkpoint.state.execution_id)
