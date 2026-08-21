"""Does a committed execution write reach the next reader, and does it survive?

``docs/failure-semantics.md`` promises readers *read-your-writes* on the
``executions`` row. Nothing tested that. The only round trip through
``SqlExecutionRepository`` outside this directory runs against an in-memory
SQLite ``StaticPool`` -- one connection shared by the whole suite, where a
write is visible to the next read because there is no second connection for it
to be invisible from. That configuration cannot tell read-your-writes from its
absence, so it is not evidence for the claim.

Both halves of the claim are checked here against a real PostgreSQL, through
two engines with pools of their own: the shape a deployment has when two API
replicas share one primary.

The second half is the one that surprises people. Read-your-writes is a
statement about *visibility* -- a committed write is not hiding from anyone --
and not about *ownership*. ``SqlExecutionRepository._update`` writes ``status``,
``started_at``, ``finished_at`` and ``error`` through an ``UPDATE`` carrying no
predicate but the row's identity, so a duplicate delivery that still believes
the execution is running overwrites a terminal status its author had already
read back. Section 9 says the recorded outcome is whichever worker finished
last; this is that sentence with a failing row behind it, and it means the
guarantee slot must not be read as "your write wins".
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.domain.execution import ExecutionState, ExecutionStatus
from flowforge.domain.ids import ExecutionId, WorkflowId
from flowforge.infrastructure.db import Base, create_engine, create_session_factory
from flowforge.infrastructure.persistence import SqlExecutionRepository
from jepsen.conftest import requires_postgres

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

pytestmark = [pytest.mark.integration, requires_postgres()]

_EXECUTION = ExecutionId(uuid4())
_WORKFLOW = WorkflowId(uuid4())
_STARTED_AT = datetime(2026, 1, 1, tzinfo=UTC)
_FINISHED_AT = datetime(2026, 1, 1, 0, 5, tzinfo=UTC)


#: Two repositories that share a database and nothing else.
Replicas = tuple[SqlExecutionRepository, SqlExecutionRepository]


@pytest.fixture
async def replicas(postgres_dsn: str) -> AsyncIterator[Replicas]:
    """Two repositories on separate engines, as two API replicas would be.

    Separate engines mean separate pools, so no read here can be answered from
    a connection that a write here went through. That is the only arrangement
    in which "the reader saw it" says anything.
    """
    engines = [create_engine(postgres_dsn) for _ in range(2)]
    async with engines[0].begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    first, second = (create_session_factory(engine) for engine in engines)
    yield SqlExecutionRepository(first), SqlExecutionRepository(second)
    async with engines[0].begin() as connection:
        await connection.run_sync(Base.metadata.drop_all)
    for engine in engines:
        await engine.dispose()


def _state(status: ExecutionStatus, *, finished_at: datetime | None = None) -> ExecutionState:
    """A snapshot of the shared execution, carrying one status."""
    return ExecutionState(
        execution_id=_EXECUTION,
        workflow_id=_WORKFLOW,
        status=status,
        started_at=_STARTED_AT,
        finished_at=finished_at,
        workflow_version=1,
        schedule_sequence=7,
    )


async def test_a_committed_write_is_visible_to_a_reader_that_never_shared_its_connection(
    replicas: Replicas,
) -> None:
    """The claim itself, on the insert path and then on the update path.

    Both are checked because they are different statements: the first write to
    an execution inserts, and every one after it updates. A guarantee that held
    only for the insert would be worth very little, since every status a reader
    actually waits for arrives through the second path.
    """
    writer, reader = replicas

    await writer.save(_state(ExecutionStatus.RUNNING))
    assert (await reader.get(_EXECUTION)).status is ExecutionStatus.RUNNING, (
        "an inserted execution was not visible to a reader on another connection"
    )

    await writer.save(_state(ExecutionStatus.SUCCEEDED, finished_at=_FINISHED_AT))
    seen = await reader.get(_EXECUTION)

    assert seen.status is ExecutionStatus.SUCCEEDED, (
        "a committed status change was not visible to a reader on another connection"
    )
    assert seen.finished_at == _FINISHED_AT


async def test_reading_your_own_write_back_does_not_mean_keeping_it(
    replicas: Replicas,
) -> None:
    """Read-your-writes holds and the write is still lost, in that order.

    The first worker finishes, records a terminal status, and reads it back --
    the guarantee, satisfied. Then a duplicate delivery of the same execution
    saves the snapshot it holds, which still says ``RUNNING``, and the finished
    execution is running again with its completion time erased.

    Asserting the loss rather than working around it is deliberate. It is the
    evidence behind the guarantee slot's wording, and the day someone puts a
    predicate on that ``UPDATE`` this test is what tells them the document has
    to change with it.
    """
    finished, duplicate = replicas

    await finished.save(_state(ExecutionStatus.RUNNING))
    await finished.save(_state(ExecutionStatus.SUCCEEDED, finished_at=_FINISHED_AT))
    assert (await finished.get(_EXECUTION)).status is ExecutionStatus.SUCCEEDED

    await duplicate.save(_state(ExecutionStatus.RUNNING))

    after = await finished.get(_EXECUTION)

    assert after.status is ExecutionStatus.RUNNING, (
        "the stale writer's status did not land, so this test no longer "
        "demonstrates what section 9 says about duplicate delivery"
    )
    assert after.finished_at is None, (
        "the completion time survived a stale write; the row is now a mix of "
        "two workers rather than the last one"
    )
