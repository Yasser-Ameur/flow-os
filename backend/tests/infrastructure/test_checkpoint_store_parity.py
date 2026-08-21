"""One contract, two checkpoint stores.

``CheckpointStore`` is a port, so the guarantees belong to the port and not to
whichever adapter a deployment happens to wire. The two implementations had
drifted: the SQL store refuses a checkpoint that moves the durable ordering
mark backwards, or that rewrites the workflow identity an execution was
started under, while the in-memory store accepted everything it was handed.

That divergence is worse than either behaviour on its own. The application
suite runs on the in-memory store; production runs on the SQL one. Semantics
that only one adapter enforces are semantics the tests never exercise -- a
whole class of ownership defect can be green in every run and fail on the
first real deployment.

These tests are written against the port and parameterised over both adapters,
so a guarantee has to hold in both places or in neither.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from sqlalchemy.pool import StaticPool

import flowforge.infrastructure.models  # noqa: F401  (register ORM tables on Base)
from flowforge.domain.checkpoint import CHECKPOINT_SCHEMA_VERSION, ExecutionCheckpoint
from flowforge.domain.execution import ExecutionState, ExecutionStatus, NodeExecution, NodeStatus
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.infrastructure.db import Base, create_engine, create_session_factory
from flowforge.infrastructure.persistence import SqlCheckpointStore
from flowforge.infrastructure.repositories import InMemoryCheckpointStore

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Mapping

    from flowforge.application.ports import CheckpointStore

_EXECUTION = ExecutionId(uuid4())
_WORKFLOW = WorkflowId(uuid4())


def _checkpoint(
    *,
    schedule_sequence: int = 0,
    workflow_id: WorkflowId | None = None,
    workflow_version: int = 1,
    workflow_snapshot: Mapping[str, object] | None = None,
) -> ExecutionCheckpoint:
    node = NodeExecution(NodeId("a")).start(1).finish(NodeStatus.SUCCEEDED)
    state = ExecutionState(
        execution_id=_EXECUTION,
        workflow_id=workflow_id or _WORKFLOW,
        workflow_version=workflow_version,
        workflow_snapshot=(
            dict(workflow_snapshot)
            if workflow_snapshot is not None
            else {"name": "historical", "version": workflow_version}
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


@pytest.fixture(params=["memory", "sql"])
async def store(request: pytest.FixtureRequest) -> AsyncIterator[CheckpointStore]:
    if request.param == "memory":
        yield InMemoryCheckpointStore()
        return
    engine = create_engine("sqlite+aiosqlite://", poolclass=StaticPool)
    async with engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    yield SqlCheckpointStore(create_session_factory(engine))
    await engine.dispose()


async def test_save_and_get_round_trip(store: CheckpointStore) -> None:
    checkpoint = _checkpoint(schedule_sequence=3)

    await store.save(checkpoint)

    assert await store.get(_EXECUTION) == checkpoint


async def test_get_without_a_checkpoint_raises_key_error(store: CheckpointStore) -> None:
    with pytest.raises(KeyError):
        await store.get(ExecutionId(uuid4()))


async def test_a_later_checkpoint_replaces_an_earlier_one(store: CheckpointStore) -> None:
    await store.save(_checkpoint(schedule_sequence=3))
    await store.save(_checkpoint(schedule_sequence=5))

    assert (await store.get(_EXECUTION)).state.schedule_sequence == 5


async def test_rewriting_at_the_same_mark_is_allowed(store: CheckpointStore) -> None:
    """Re-checkpointing at the same high-water mark is a rewrite, not a regression."""
    await store.save(_checkpoint(schedule_sequence=4))
    await store.save(_checkpoint(schedule_sequence=4))

    assert (await store.get(_EXECUTION)).state.schedule_sequence == 4


async def test_the_ordering_mark_cannot_move_backwards(store: CheckpointStore) -> None:
    """The guarantee the whole ordering contract rests on.

    ``schedule_sequence`` is the mark a resumed run numbers after. Letting it
    regress makes that run re-emit ids already in the stream, and a consumer
    de-duplicating on them drops real events. An adapter that does not enforce
    it is not implementing this port.
    """
    await store.save(_checkpoint(schedule_sequence=7))

    with pytest.raises(ValueError, match="cannot move backwards"):
        await store.save(_checkpoint(schedule_sequence=3))

    assert (await store.get(_EXECUTION)).state.schedule_sequence == 7, (
        "the refused checkpoint replaced the stored one anyway"
    )


async def test_the_workflow_an_execution_runs_is_immutable(store: CheckpointStore) -> None:
    """An execution belongs to one workflow for its whole life."""
    await store.save(_checkpoint(schedule_sequence=1))

    with pytest.raises(ValueError, match="workflow identity is immutable"):
        await store.save(_checkpoint(schedule_sequence=2, workflow_id=WorkflowId(uuid4())))


async def test_the_workflow_version_an_execution_runs_is_immutable(
    store: CheckpointStore,
) -> None:
    """Resume is refused across versions, so a checkpoint cannot change one."""
    await store.save(_checkpoint(schedule_sequence=1, workflow_version=1))

    with pytest.raises(ValueError, match="workflow version is immutable"):
        await store.save(_checkpoint(schedule_sequence=2, workflow_version=2))


async def test_the_recorded_definition_is_immutable(store: CheckpointStore) -> None:
    """The snapshot is the evidence of what actually ran; it is not editable."""
    await store.save(_checkpoint(schedule_sequence=1))

    with pytest.raises(ValueError, match="workflow snapshot is immutable"):
        await store.save(
            _checkpoint(schedule_sequence=2, workflow_snapshot={"name": "edited", "version": 1})
        )
