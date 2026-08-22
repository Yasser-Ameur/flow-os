"""The executions row under the duplicate delivery the queue permits.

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

The same race has two paths through ``save``, and only one of them was ever
attacked. When a row already exists the bound is re-stated as the UPDATE's own
predicate. When it does not, the write is an INSERT -- and two workers that
both find no row both insert. The loser then meets a unique-constraint
violation rather than the store's own answer, which is a different outcome for
the same question, and if the loser was the one holding the newer frontier its
checkpoint is dropped and the durable mark stays behind.

Two stores write this row, not one: the checkpoint store owns the envelope,
and the execution repository owns the summary columns. They share
``schedule_sequence``, so a race in either can move the durable ordering mark
-- and the repository's contract for the two is different. Its *status* is
last-write-wins between duplicate runs, by design. Its *mark* is not something
it decides at all; it only ever rises.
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
from flowforge.infrastructure.persistence import SqlCheckpointStore, SqlExecutionRepository

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable

    from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


_EXECUTION = ExecutionId(uuid4())
_WORKFLOW = WorkflowId(uuid4())


def _checkpoint(
    *,
    schedule_sequence: int,
    workflow_version: int = 1,
    workflow_snapshot: dict[str, object] | None = None,
) -> ExecutionCheckpoint:
    """A checkpoint for the shared execution.

    ``workflow_snapshot`` defaults to the historical definition every ordering
    test carries; passing an empty mapping instead is how a row with the column
    unset is produced, which is the state the fill-in race needs.
    """
    node = NodeExecution(NodeId("a")).start(1).finish(NodeStatus.SUCCEEDED)
    state = ExecutionState(
        execution_id=_EXECUTION,
        workflow_id=_WORKFLOW,
        workflow_version=workflow_version,
        workflow_snapshot=(
            {"name": "historical", "version": 1} if workflow_snapshot is None else workflow_snapshot
        ),
        schedule_sequence=schedule_sequence,
        status=ExecutionStatus.RUNNING,
        started_at=datetime(2026, 1, 1, tzinfo=UTC),
        nodes={node.node_id: node},
    )
    return ExecutionCheckpoint(
        schema_version=CHECKPOINT_SCHEMA_VERSION,
        workflow_version=workflow_version,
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

    def __init__(self, inner: Any, factory: _GatedFactory):
        self._inner = inner
        self._factory = factory
        self._session: Any = None

    async def __aenter__(self) -> _GatedSession:
        self._session = await self._inner.__aenter__()
        return self

    async def __aexit__(self, *exc: object) -> Any:
        return await self._inner.__aexit__(*exc)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._session, name)

    async def _trip(self) -> None:
        reached, gate = self._factory.reached, self._factory.gate
        # Pause once, on the first write anywhere -- ``save`` may open one
        # session to try an insert and another to update, and it is the write
        # that has to be held, not whichever session happens to come first.
        self._factory.reached = self._factory.gate = None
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
    """Wraps a session factory, gating the next write it hands out.

    The gate belongs to the factory rather than to a session, because one
    ``save`` may open more than one: an insert attempt that finds the row
    already there opens nothing further, and the update that follows it is a
    second session. Holding "the next session" would hold whichever came
    first; holding "the next write" holds the one the race is about.
    """

    def __init__(self, inner: async_sessionmaker[AsyncSession]) -> None:
        self._inner = inner
        self.gate: asyncio.Event | None = None
        self.reached: asyncio.Event | None = None

    def __call__(self) -> _GatedSession:
        return _GatedSession(self._inner(), self)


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


# --------------------------------------------------------------------------
# The other path into the same row: two workers that both find nothing there.
# --------------------------------------------------------------------------


async def _race_the_insert(
    factory: Callable[[], Any], *, held: int, overtaking: int
) -> BaseException | None:
    """Hold one worker before its first write, let another create the row.

    Returns whatever the held worker's ``save`` raised, or ``None``.
    """
    gated_factory = _GatedFactory(factory)  # type: ignore[arg-type]
    gated_factory.gate = asyncio.Event()
    gated_factory.reached = asyncio.Event()
    reached, gate = gated_factory.reached, gated_factory.gate
    assert reached is not None
    assert gate is not None
    held_store = SqlCheckpointStore(gated_factory)  # type: ignore[arg-type]

    worker = asyncio.create_task(held_store.save(_checkpoint(schedule_sequence=held)))
    await asyncio.wait_for(reached.wait(), timeout=5)  # read no row, not yet written

    await SqlCheckpointStore(factory).save(  # type: ignore[arg-type]
        _checkpoint(schedule_sequence=overtaking)
    )

    gate.set()
    try:
        await asyncio.wait_for(worker, timeout=5)
    except Exception as raised:
        return raised
    return None


async def test_a_lost_insert_race_gives_the_stores_own_answer(
    file_engine: AsyncEngine,
) -> None:
    """Losing to a newer frontier is a refusal, not a driver error.

    The update path answers this question with a ``ValueError`` naming the
    ordering mark. Reaching the same row through an INSERT has to reach the
    same answer, or a caller cannot tell "you are behind" from "the database
    is unhappy" -- and the two need different responses.
    """
    factory = create_session_factory(file_engine)

    raised = await _race_the_insert(factory, held=3, overtaking=7)

    assert isinstance(raised, ValueError), (
        f"the losing insert surfaced {type(raised).__module__}.{type(raised).__name__} "
        "instead of the store's own refusal"
    )
    assert "cannot move backwards" in str(raised)
    assert await _stored(factory) == (7, 7)


async def test_winning_an_insert_race_from_behind_still_stores_the_frontier(
    file_engine: AsyncEngine,
) -> None:
    """The case that loses data rather than merely reporting oddly.

    Whether a worker reads the row or finds nothing there is a matter of
    microseconds and says nothing about which frontier is newer. A worker
    holding the further-advanced checkpoint must store it either way; dropping
    it leaves the durable mark behind what has already been emitted, which is
    the regression this whole guard exists to prevent.
    """
    factory = create_session_factory(file_engine)

    raised = await _race_the_insert(factory, held=9, overtaking=7)

    assert raised is None, f"the newer checkpoint was rejected by the insert path: {raised!r}"
    assert await _stored(factory) == (9, 9), (
        "an advancing checkpoint was lost because it arrived through the "
        "insert path instead of the update path"
    )


async def test_a_first_write_with_no_race_still_inserts(file_engine: AsyncEngine) -> None:
    """The negative control: nothing about the ordinary first write changes."""
    factory = create_session_factory(file_engine)

    await SqlCheckpointStore(factory).save(_checkpoint(schedule_sequence=2))

    assert await _stored(factory) == (2, 2)


# --------------------------------------------------------------------------
# The other thing the row carries: which workflow this execution belongs to.
# --------------------------------------------------------------------------


async def _stored_identity(
    factory: Callable[[], Any],
) -> tuple[int | None, dict[str, object] | None]:
    """Return the row's workflow version and snapshot, as stored."""
    async with factory() as session:
        row = await session.get(ExecutionRow, _EXECUTION)
        assert row is not None
        return row.workflow_version, row.workflow_snapshot


async def _seed_versionless_row(factory: Callable[[], Any]) -> None:
    """A row whose workflow version was never filled in.

    Written directly rather than through the store, because the store has no
    way to produce one: every checkpoint carries a version. Rows like this are
    what the ``IS NULL`` half of the write's version predicate exists for.
    """
    async with factory() as session:
        session.add(
            ExecutionRow(
                execution_id=_EXECUTION,
                workflow_id=_WORKFLOW,
                workflow_version=None,
                workflow_snapshot=None,
                schedule_sequence=0,
                status=ExecutionStatus.RUNNING.value,
                started_at=datetime(2026, 1, 1, tzinfo=UTC),
                finished_at=None,
                checkpoint=None,
            )
        )
        await session.commit()


async def _race_the_update(
    factory: Callable[[], Any],
    *,
    held: ExecutionCheckpoint,
    overtaking: ExecutionCheckpoint,
    seed: ExecutionCheckpoint | None = None,
) -> BaseException | None:
    """Hold one checkpoint writer before its write; let another land underneath.

    The held worker carries the *higher* sequence in both callers below. That
    is deliberate: a held worker that is behind on the ordering mark is refused
    by the sequence predicate, which would answer a question neither of these
    tests is asking.
    """
    if seed is not None:
        await SqlCheckpointStore(factory).save(seed)  # type: ignore[arg-type]
    gated_factory = _GatedFactory(factory)  # type: ignore[arg-type]
    gated_factory.gate = asyncio.Event()
    gated_factory.reached = asyncio.Event()
    reached, gate = gated_factory.reached, gated_factory.gate
    assert reached is not None
    assert gate is not None

    worker = asyncio.create_task(
        SqlCheckpointStore(gated_factory).save(held)  # type: ignore[arg-type]
    )
    await asyncio.wait_for(reached.wait(), timeout=5)
    await SqlCheckpointStore(factory).save(overtaking)  # type: ignore[arg-type]
    gate.set()
    try:
        await asyncio.wait_for(worker, timeout=5)
    except Exception as raised:
        return raised
    return None


async def test_two_versions_cannot_both_fill_in_one_versionless_row(
    file_engine: AsyncEngine,
) -> None:
    """The ``IS NULL`` half of the version predicate, under the race it is for.

    ``DEFAULT_DATABASE_URL`` is SQLite, so this file's engine is what an
    out-of-the-box deployment actually runs on, and nothing here had ever put
    two different workflow versions on one row -- every other checkpoint in
    this suite is version 1, which cannot tell a guard that works from one that
    is never consulted.

    Both workers read a row whose version is unset, so both decide to fill it
    in. Only one may: the version is the row's statement of which workflow
    definition the execution ran, and a resumed run reads it to decide what to
    resume into.
    """
    factory = create_session_factory(file_engine)
    await _seed_versionless_row(factory)

    raised = await _race_the_update(
        factory,
        held=_checkpoint(schedule_sequence=3, workflow_version=2),
        overtaking=_checkpoint(schedule_sequence=2, workflow_version=1),
    )

    assert isinstance(raised, ValueError), (
        f"a second workflow version filled in a row that already had one, "
        f"surfacing {raised!r}; the execution now claims a definition it "
        "never ran"
    )
    assert "version is immutable" in str(raised)
    version, _ = await _stored_identity(factory)
    assert version == 1, f"the row settled on version {version}, not the one that landed first"


async def test_a_second_snapshot_is_refused_when_nothing_races(
    file_engine: AsyncEngine,
) -> None:
    """The single-writer control for the test below, which is its whole point."""
    factory = create_session_factory(file_engine)
    store = SqlCheckpointStore(factory)

    await store.save(_checkpoint(schedule_sequence=1, workflow_snapshot={}))
    await store.save(_checkpoint(schedule_sequence=2, workflow_snapshot={"name": "first"}))
    with pytest.raises(ValueError, match="snapshot is immutable"):
        await store.save(_checkpoint(schedule_sequence=3, workflow_snapshot={"name": "second"}))

    _, snapshot = await _stored_identity(factory)
    assert snapshot == {"name": "first"}


async def test_two_workers_filling_one_unset_snapshot_keep_only_the_last(
    file_engine: AsyncEngine,
) -> None:
    """The bound that is not part of the write, and what that costs.

    ``workflow_snapshot`` is a ``json`` column and PostgreSQL gives that type
    no equality operator, so alone among the row's identity columns this one
    cannot be re-stated as the UPDATE's own predicate. It is compared against
    the row as it was *read*. Two workers that both read it unset therefore
    both decide to fill it in, both pass a predicate that says nothing about
    the column, and the second one's content replaces the first's in silence.

    The test above is the control: run sequentially, that same pair is refused.
    This is a guard that holds for one writer and not for two, on a column
    whose own refusal calls it immutable.

    Asserting the overwrite rather than working around it is deliberate. It is
    the evidence behind the qualification in ``_refuse_incompatible``'s
    docstring, and the day this fill-in becomes atomic this test is what says
    that docstring has to change with it.
    """
    factory = create_session_factory(file_engine)

    raised = await _race_the_update(
        factory,
        seed=_checkpoint(schedule_sequence=1, workflow_snapshot={}),
        held=_checkpoint(schedule_sequence=3, workflow_snapshot={"name": "held"}),
        overtaking=_checkpoint(schedule_sequence=2, workflow_snapshot={"name": "overtaking"}),
    )

    assert raised is None, (
        f"the concurrent fill-in was refused ({raised!r}); if this bound is now "
        "enforced at write time, _refuse_incompatible's docstring says it is not"
    )
    _, snapshot = await _stored_identity(factory)
    assert snapshot == {"name": "held"}, (
        f"the row kept {snapshot!r}; this test no longer demonstrates the "
        "silent overwrite its docstring and the store's own describe"
    )


# --------------------------------------------------------------------------
# The other writer of the same row: execution snapshots.
# --------------------------------------------------------------------------


def _snapshot(*, schedule_sequence: int, status: ExecutionStatus) -> ExecutionState:
    return ExecutionState(
        execution_id=_EXECUTION,
        workflow_id=_WORKFLOW,
        workflow_version=1,
        workflow_snapshot={"name": "historical", "version": 1},
        schedule_sequence=schedule_sequence,
        status=status,
        started_at=datetime(2026, 1, 1, tzinfo=UTC),
    )


async def _stored_snapshot(factory: Callable[[], Any]) -> tuple[int, str]:
    async with factory() as session:
        row = await session.get(ExecutionRow, _EXECUTION)
        assert row is not None
        return int(row.schedule_sequence), str(row.status)


async def _race_the_snapshot(
    factory: Callable[[], Any],
    *,
    held: ExecutionState,
    overtaking: ExecutionState,
    seed: ExecutionState | None = None,
) -> BaseException | None:
    """Hold one snapshot writer before its write; let another land underneath."""
    if seed is not None:
        await SqlExecutionRepository(factory).save(seed)  # type: ignore[arg-type]
    gated_factory = _GatedFactory(factory)  # type: ignore[arg-type]
    gated_factory.gate = asyncio.Event()
    gated_factory.reached = asyncio.Event()
    reached, gate = gated_factory.reached, gated_factory.gate
    assert reached is not None
    assert gate is not None

    worker = asyncio.create_task(
        SqlExecutionRepository(gated_factory).save(held)  # type: ignore[arg-type]
    )
    await asyncio.wait_for(reached.wait(), timeout=5)
    await SqlExecutionRepository(factory).save(overtaking)  # type: ignore[arg-type]
    gate.set()
    try:
        await asyncio.wait_for(worker, timeout=5)
    except Exception as raised:
        return raised
    return None


async def test_a_lost_snapshot_insert_race_applies_as_an_update(
    file_engine: AsyncEngine,
) -> None:
    """Losing the insert is not losing the write.

    A snapshot records what a run did. Whether the row happened to exist when
    this worker looked is unrelated to that, so the outcome must land either
    way rather than surfacing a unique-constraint violation.
    """
    factory = create_session_factory(file_engine)

    raised = await _race_the_snapshot(
        factory,
        held=_snapshot(schedule_sequence=9, status=ExecutionStatus.SUCCEEDED),
        overtaking=_snapshot(schedule_sequence=7, status=ExecutionStatus.RUNNING),
    )

    assert raised is None, f"the snapshot was rejected by the insert path: {raised!r}"
    assert await _stored_snapshot(factory) == (9, "succeeded")


async def test_a_lost_snapshot_insert_race_from_behind_gives_the_stores_answer(
    file_engine: AsyncEngine,
) -> None:
    """Behind is behind, whichever door it arrives through."""
    factory = create_session_factory(file_engine)

    raised = await _race_the_snapshot(
        factory,
        held=_snapshot(schedule_sequence=3, status=ExecutionStatus.RUNNING),
        overtaking=_snapshot(schedule_sequence=7, status=ExecutionStatus.SUCCEEDED),
    )

    assert isinstance(raised, ValueError), (
        f"the losing insert surfaced {type(raised).__name__} instead of a refusal"
    )
    assert "cannot move backwards" in str(raised)
    assert await _stored_snapshot(factory) == (7, "succeeded")


async def test_a_concurrent_snapshot_cannot_lower_the_ordering_mark(
    file_engine: AsyncEngine,
) -> None:
    """The stale-read hole, on the writer that shares the column.

    This worker's mark was legitimate when it read the row and is stale by the
    time it writes. Its *status* may still land -- duplicate runs are
    last-write-wins and that is documented -- but the mark it carries is not a
    decision it gets to make. Letting it through would leave the durable
    ordering mark behind events that were already emitted, and the checkpoint
    store reads that same column.
    """
    factory = create_session_factory(file_engine)

    raised = await _race_the_snapshot(
        factory,
        seed=_snapshot(schedule_sequence=5, status=ExecutionStatus.RUNNING),
        held=_snapshot(schedule_sequence=6, status=ExecutionStatus.FAILED),
        overtaking=_snapshot(schedule_sequence=9, status=ExecutionStatus.RUNNING),
    )

    assert raised is None, f"the snapshot write failed outright: {raised!r}"
    mark, status = await _stored_snapshot(factory)
    assert mark == 9, (
        f"a snapshot written from a stale read moved the ordering mark to {mark}; "
        "the checkpoint store reads that column and a resume would reuse ids"
    )
    assert status == "failed", "the snapshot's own outcome was discarded with its mark"
