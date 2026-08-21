"""Checkpoint monotonicity under the duplicate delivery the queue permits.

``SqlCheckpointStore.save`` refuses a checkpoint whose ``schedule_sequence``
moves backwards. That value is the durable high-water mark of emitted event
ordering -- a resumed executor starts numbering after it -- so letting it
regress makes a resumed run re-emit sequence numbers it has already used.

The guard is correct for one writer. The queue, correctly, allows two: a job
whose execution outlives its visibility window is delivered again, and both
workers run the same ``execution_id`` and both checkpoint it. Whether the
guard survives that depends on *when* it is evaluated. Comparing against a row
read earlier in the transaction decides against a world that may already have
moved; the bound has to be part of the write itself.

These tests therefore use real separate connections rather than the shared
in-memory connection the sibling suites use, and force the damaging interleave
with an explicit gate instead of hoping for it from timing. The database runs
in WAL mode so a reader does not block the writer it is racing, which is what
lets the interleave be driven deterministically rather than deadlocking.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import pytest
from sqlalchemy import event

from flowforge.domain.checkpoint import (
    CHECKPOINT_SCHEMA_VERSION,
    ExecutionCheckpoint,
    deserialize_checkpoint,
)
from flowforge.domain.execution import ExecutionState, ExecutionStatus, NodeExecution, NodeStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.infrastructure.db import Base, create_engine, create_session_factory
from flowforge.infrastructure.models import ExecutionRow
from flowforge.infrastructure.persistence import SqlCheckpointStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


_EXECUTION = ExecutionId(uuid4())
_WORKFLOW = WorkflowId(uuid4())


def _checkpoint(*, schedule_sequence: int) -> ExecutionCheckpoint:
    node = NodeExecution(NodeId("a")).start(1).finish(NodeStatus.SUCCEEDED)
    state = ExecutionState(
        execution_id=_EXECUTION,
        workflow_id=_WORKFLOW,
        workflow_version=1,
        workflow_snapshot={"name": "historical", "version": 1},
        schedule_sequence=schedule_sequence,
        status=ExecutionStatus.RUNNING,
        started_at=datetime(2026, 1, 1, tzinfo=UTC),
        nodes={node.node_id: node},
    )
    return ExecutionCheckpoint(
        schema_version=CHECKPOINT_SCHEMA_VERSION,
        workflow_version=1,
        state=state,
    )


class _GatedSession:
    """An ``AsyncSession`` proxy that pauses on its first write.

    ``save`` reads the row, decides, then writes. Holding it between those two
    is the window a second worker needs to land a newer row underneath it.

    The pause triggers on whichever of ``execute`` or ``commit`` comes first,
    so the same test drives a store that writes through a statement and one
    that writes by flushing mutated ORM state at commit. That is what lets it
    fail against an implementation whose only bound is a Python comparison
    against the earlier read.
    """

    def __init__(self, inner: Any, gate: asyncio.Event | None, reached: asyncio.Event | None):
        self._inner = inner
        self._gate = gate
        self._reached = reached
        self._session: Any = None

    async def __aenter__(self) -> _GatedSession:
        self._session = await self._inner.__aenter__()
        return self

    async def __aexit__(self, *exc: object) -> Any:
        return await self._inner.__aexit__(*exc)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._session, name)

    async def _trip(self) -> None:
        reached, gate = self._reached, self._gate
        self._reached = self._gate = None  # pause once, on the first write
        if reached is not None:
            reached.set()
        if gate is not None:
            await gate.wait()

    async def execute(self, *args: Any, **kwargs: Any) -> Any:
        await self._trip()
        return await self._session.execute(*args, **kwargs)

    async def commit(self) -> Any:
        await self._trip()
        return await self._session.commit()


class _GatedFactory:
    """Wraps a session factory, gating only the next session it hands out."""

    def __init__(self, inner: async_sessionmaker[AsyncSession]) -> None:
        self._inner = inner
        self.gate: asyncio.Event | None = None
        self.reached: asyncio.Event | None = None

    def __call__(self) -> _GatedSession:
        gate, reached = self.gate, self.reached
        self.gate = self.reached = None
        return _GatedSession(self._inner(), gate, reached)


@pytest.fixture
async def file_engine(tmp_path: Any) -> AsyncIterator[AsyncEngine]:
    """A file-backed SQLite engine in WAL mode, giving each session its own
    connection.

    The shared in-memory engine used elsewhere routes every session through one
    connection, so two writers would share a transaction and the race under
    test could not occur at all. WAL keeps the paused reader from blocking the
    writer that has to overtake it.
    """
    engine = create_engine(f"sqlite+aiosqlite:///{tmp_path / 'checkpoints.db'}")

    @event.listens_for(engine.sync_engine, "connect")
    def _configure(dbapi_connection: Any, _record: Any) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA busy_timeout=500")
        cursor.close()

    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    yield engine
    await engine.dispose()


async def _stored(factory: Callable[[], Any]) -> tuple[int, int]:
    """Return the row's sequence and the sequence inside its stored envelope."""
    async with factory() as session:
        row = await session.get(ExecutionRow, _EXECUTION)
        assert row is not None
        assert row.checkpoint is not None
        envelope = deserialize_checkpoint(row.checkpoint)
        return int(row.schedule_sequence), envelope.state.schedule_sequence


async def test_sequential_saves_reject_a_regressing_sequence(
    file_engine: AsyncEngine,
) -> None:
    """The single-writer guard, as a control: it holds when nothing races."""
    factory = create_session_factory(file_engine)
    store = SqlCheckpointStore(factory)

    await store.save(_checkpoint(schedule_sequence=5))
    await store.save(_checkpoint(schedule_sequence=7))
    with pytest.raises(ValueError, match="cannot move backwards"):
        await store.save(_checkpoint(schedule_sequence=6))

    assert await _stored(factory) == (7, 7)


async def test_equal_sequence_is_allowed(file_engine: AsyncEngine) -> None:
    """Re-checkpointing at the same high-water mark is a rewrite, not a regression."""
    factory = create_session_factory(file_engine)
    store = SqlCheckpointStore(factory)

    await store.save(_checkpoint(schedule_sequence=4))
    await store.save(_checkpoint(schedule_sequence=4))

    assert await _stored(factory) == (4, 4)


async def test_concurrent_saves_cannot_move_the_sequence_backwards(
    file_engine: AsyncEngine,
) -> None:
    """Two workers on one execution, interleaved to defeat a stale read.

    Worker B reads the row at sequence 5 and is held before its write. Worker A
    then advances the row to 7 and finishes. B resumes and tries to store 6 -- a
    decision it made against a row that no longer exists.

    B must be refused, and A's checkpoint must survive intact: the envelope
    matters as much as the column, because that envelope is what a resumed run
    restores from.
    """
    factory = create_session_factory(file_engine)
    plain = SqlCheckpointStore(factory)
    await plain.save(_checkpoint(schedule_sequence=5))

    gated_factory = _GatedFactory(factory)
    gated_factory.gate = asyncio.Event()
    gated_factory.reached = asyncio.Event()
    reached, gate = gated_factory.reached, gated_factory.gate
    assert reached is not None
    assert gate is not None
    gated_store = SqlCheckpointStore(gated_factory)  # type: ignore[arg-type]

    worker_b = asyncio.create_task(gated_store.save(_checkpoint(schedule_sequence=6)))
    await asyncio.wait_for(reached.wait(), timeout=5)  # B has read, not yet written

    await plain.save(_checkpoint(schedule_sequence=7))  # worker A overtakes it

    gate.set()
    with pytest.raises(ValueError, match="cannot move backwards"):
        await asyncio.wait_for(worker_b, timeout=5)

    assert await _stored(factory) == (7, 7), (
        "a stale checkpoint write moved the durable event-ordering high-water "
        "mark backwards; a resumed run would re-emit sequence numbers it had "
        "already used, and the overtaking worker's checkpoint was lost"
    )
