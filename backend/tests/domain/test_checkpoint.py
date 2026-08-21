"""Tests for execution checkpoint serialization.

The checkpoint envelope is the durable projection of an execution snapshot;
these tests assert that a serialized envelope round-trips to an equal
:class:`ExecutionCheckpoint` and that malformed or unsupported envelopes are
rejected loudly instead of being partially restored.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from flowforge.domain.checkpoint import (
    CHECKPOINT_SCHEMA_VERSION,
    CheckpointCorruptError,
    CheckpointSchemaError,
    ExecutionCheckpoint,
    deserialize_checkpoint,
    serialize_checkpoint,
)
from flowforge.domain.execution import (
    ErrorKind,
    ExecutionError,
    ExecutionState,
    ExecutionStatus,
    NodeExecution,
    NodeStatus,
)
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId


def _state(*, with_output: object = None) -> ExecutionState:
    succeeded = (
        NodeExecution(NodeId("a"))
        .start(1, at=datetime(2026, 1, 1, 1, 0, tzinfo=UTC))
        .finish(NodeStatus.SUCCEEDED, at=datetime(2026, 1, 1, 1, 1, tzinfo=UTC))
    )
    failed = NodeExecution(NodeId("b")).start(1, at=datetime(2026, 1, 1, 1, 0, tzinfo=UTC))
    failed = failed.finish(
        NodeStatus.FAILED,
        error=ExecutionError(
            kind=ErrorKind.RUNTIME,
            message="boom",
            node_id=NodeId("b"),
            attempt=1,
        ),
        at=datetime(2026, 1, 1, 1, 1, tzinfo=UTC),
    )
    skipped = NodeExecution(NodeId("c")).skip()
    nodes = {node.node_id: node for node in (succeeded, failed, skipped)}
    return ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.RUNNING,
        started_at=datetime(2026, 1, 1, tzinfo=UTC),
        nodes=nodes,
        error=ExecutionError(
            kind=ErrorKind.RUNTIME,
            message="still running after node b failed",
            node_id=NodeId("b"),
            attempt=1,
        ),
    )


def test_serialize_deserialize_round_trips() -> None:
    state = replace(
        _state(),
        workflow_version=7,
        workflow_snapshot={
            "name": "original",
            "nodes": [{"id": "a", "config": {"value": 1}}],
        },
        schedule_sequence=37,
    )
    checkpoint = ExecutionCheckpoint(
        schema_version=CHECKPOINT_SCHEMA_VERSION,
        workflow_version=7,
        state=state,
        inputs={"customer": {"id": 42}, "dry_run": True},
    )

    envelope = serialize_checkpoint(checkpoint)
    restored = deserialize_checkpoint(envelope)

    assert restored == checkpoint
    assert restored.inputs == {"customer": {"id": 42}, "dry_run": True}
    assert restored.state.schedule_sequence == 37
    assert restored.state.workflow_version == 7
    assert restored.state.workflow_snapshot["name"] == "original"


def test_legacy_checkpoint_defaults_identity_sequence_safely() -> None:
    envelope = serialize_checkpoint(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION,
            workflow_version=4,
            state=_state(),
        )
    )
    envelope["schema_version"] = 1
    del envelope["state"]["workflow_version"]
    del envelope["state"]["workflow_snapshot"]
    del envelope["state"]["schedule_sequence"]

    restored = deserialize_checkpoint(envelope)

    assert restored.state.workflow_version == 4
    assert restored.state.workflow_snapshot == {}
    assert restored.state.schedule_sequence == 0


def test_inputs_default_to_empty_and_are_json_safe() -> None:
    ref = uuid4()
    envelope = serialize_checkpoint(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION,
            workflow_version=1,
            state=_state(),
            inputs={"ref": ref},
        )
    )

    assert envelope["inputs"] == {"ref": str(ref)}
    restored = deserialize_checkpoint(envelope)
    assert restored.inputs == {"ref": str(ref)}

    legacy = dict(envelope)
    del legacy["inputs"]
    assert deserialize_checkpoint(legacy).inputs == {}


def test_envelope_is_json_safe_dict() -> None:
    envelope = serialize_checkpoint(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION,
            workflow_version=1,
            state=_state(),
        )
    )

    assert isinstance(envelope, dict)
    assert envelope["schema_version"] == CHECKPOINT_SCHEMA_VERSION
    assert isinstance(envelope["state"]["nodes"], list)


def test_non_scalar_outputs_are_stringified() -> None:
    state = _state()
    node = state.nodes[NodeId("a")]
    node = replace(node, output={"value": uuid4()})
    state = replace(state, nodes={**state.nodes, node.node_id: node})
    checkpoint = ExecutionCheckpoint(
        schema_version=CHECKPOINT_SCHEMA_VERSION, workflow_version=1, state=state
    )

    envelope = serialize_checkpoint(checkpoint)
    restored = deserialize_checkpoint(envelope)

    assert isinstance(restored.state.nodes[NodeId("a")].output, dict)
    assert isinstance(restored.state.nodes[NodeId("a")].output["value"], str)


def test_unknown_schema_version_is_refused() -> None:
    envelope = serialize_checkpoint(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION, workflow_version=1, state=_state()
        )
    )
    envelope["schema_version"] = CHECKPOINT_SCHEMA_VERSION + 1

    with pytest.raises(CheckpointSchemaError):
        deserialize_checkpoint(envelope)


def test_missing_required_field_is_corrupt() -> None:
    envelope = serialize_checkpoint(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION, workflow_version=1, state=_state()
        )
    )
    del envelope["state"]["execution_id"]

    with pytest.raises(CheckpointCorruptError):
        deserialize_checkpoint(envelope)


def test_unknown_status_is_corrupt() -> None:
    envelope = serialize_checkpoint(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION, workflow_version=1, state=_state()
        )
    )
    envelope["state"]["status"] = "suspended"

    with pytest.raises(CheckpointCorruptError):
        deserialize_checkpoint(envelope)


def test_non_uuid_execution_id_is_corrupt() -> None:
    envelope = serialize_checkpoint(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION, workflow_version=1, state=_state()
        )
    )
    envelope["state"]["execution_id"] = "not-a-uuid"

    with pytest.raises(CheckpointCorruptError):
        deserialize_checkpoint(envelope)


def test_naive_timestamps_are_interpreted_as_utc() -> None:
    envelope = serialize_checkpoint(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION, workflow_version=1, state=_state()
        )
    )
    envelope["state"]["started_at"] = "2026-01-01T00:00:00"

    restored = deserialize_checkpoint(envelope)

    assert restored.state.started_at == datetime(2026, 1, 1, tzinfo=UTC)
