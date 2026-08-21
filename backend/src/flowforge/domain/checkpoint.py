"""Durable execution checkpoints.

A checkpoint is the answer to "what durable state would let a restarted worker
continue a workflow instead of starting over?" It captures:

* which workflow execution this is (``execution_id``),
* which workflow definition and version produced it (``workflow_id`` and
  ``workflow_version``),
* which nodes reached a final status and their durable outputs,
* the execution frontier (status, timestamps, recorded error).

The checkpoint envelope is a versioned, deterministic JSON projection of the
execution snapshot: it stores only data (strings, numbers, booleans, lists,
mappings, timestamps), never runtime objects like asyncio tasks, locks,
transports, plugin processes, or open descriptors.

Schema compatibility
--------------------

The envelope carries ``schema_version`` (the checkpoint wire format) and
``workflow_version`` (the compiled workflow definition it was produced from).

* A checkpoint written by a newer FlowOS than the reader understands is
  refused: readers never guess at an unknown envelope format.
* A checkpoint whose ``workflow_version`` differs from the workflow the worker
  would run against is refused by the scheduler: resuming an execution of an
  older (or newer) definition could silently wire outputs to the wrong nodes.

Corrupt envelopes fail loudly (``CheckpointCorruptError`` /
``CheckpointSchemaError``) rather than partially restoring execution state.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import cast
from uuid import UUID

from flowforge.domain.execution import (
    ErrorKind,
    ExecutionError,
    ExecutionState,
    ExecutionStatus,
    NodeAttempt,
    NodeExecution,
    NodeStatus,
)
from flowforge.domain.ids import EdgeId, ExecutionId, NodeId, WorkflowId

#: Version of the checkpoint envelope wire format.
CHECKPOINT_SCHEMA_VERSION = 2
_READABLE_CHECKPOINT_SCHEMA_VERSIONS = frozenset({1, CHECKPOINT_SCHEMA_VERSION})

#: Wire types the envelope may contain at the leaves, used by ``_json_safe``.
_JSON_SCALARS = (str, int, float, bool)


class CheckpointError(Exception):
    """Base class for anything that makes a checkpoint unusable."""


class CheckpointSchemaError(CheckpointError):
    """The checkpoint envelope is structurally invalid or unsupported."""


class CheckpointCorruptError(CheckpointError):
    """The checkpoint envelope is unreadable (bad shape or unknown statuses)."""


@dataclass(frozen=True, slots=True)
class ExecutionCheckpoint:
    """A durable snapshot of an execution's progress.

    Attributes:
        schema_version: Checkpoint envelope format version; must equal
            :data:`CHECKPOINT_SCHEMA_VERSION` to be readable.
        workflow_version: Version of the workflow definition the execution is
            running against; a resume is refused when it no longer matches the
            current workflow version.
        state: The execution snapshot at the checkpoint frontier.
        inputs: The original workflow inputs; restored on resume so nodes that
            interpolate ``workflow.*`` see the same inputs as the original run.
    """

    schema_version: int
    workflow_version: int
    state: ExecutionState
    inputs: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.workflow_version < 1:
            raise ValueError(f"workflow_version must be >= 1, got {self.workflow_version}")
        if self.state.workflow_version is None:
            object.__setattr__(
                self,
                "state",
                replace(self.state, workflow_version=self.workflow_version),
            )
        elif self.state.workflow_version != self.workflow_version:
            raise ValueError(
                "checkpoint workflow_version does not match execution state: "
                f"{self.workflow_version} != {self.state.workflow_version}"
            )


def _json_safe(value: object) -> object:
    """Coerce *value* into JSON-safe data.

    Scalars, mappings, and sequences are preserved; any other leaf (for
    example a ``UUID``, ``datetime``, or custom object in a node output) is
    stringified so the envelope stays serializable. This is deliberately
    lossy: node outputs are expected to be data, and exotic values are stored
    as their ``str`` representation so a checkpoint can always be written.
    """
    if value is None or isinstance(value, _JSON_SCALARS):
        return value
    if isinstance(value, Mapping):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    return str(value)


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.astimezone(UTC).isoformat()


def _from_iso(value: object, *, field_name: str) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise CheckpointCorruptError(
            f"{field_name} must be an ISO-8601 string, got {type(value).__name__}"
        )
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise CheckpointCorruptError(
            f"{field_name} is not an ISO-8601 timestamp: {value!r}"
        ) from exc
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _require(data: object, key: str, expected: type) -> object:
    if not isinstance(data, Mapping) or key not in data:
        raise CheckpointCorruptError(f"checkpoint missing required field {key!r}")
    value = data[key]
    if not isinstance(value, expected):
        raise CheckpointCorruptError(
            f"checkpoint field {key!r} must be {expected.__name__}, got {type(value).__name__}"
        )
    return value


def _parse_id(value: object, *, field_name: str) -> UUID:
    if not isinstance(value, str):
        raise CheckpointCorruptError(
            f"{field_name} must be a UUID string, got {type(value).__name__}"
        )
    try:
        return UUID(value)
    except ValueError as exc:
        raise CheckpointCorruptError(f"{field_name} is not a UUID: {value!r}") from exc


def _serialize_error(error: ExecutionError | None) -> dict[str, object] | None:
    if error is None:
        return None
    return {
        "kind": error.kind.value,
        "message": error.message,
        "node_id": error.node_id,
        "attempt": error.attempt,
    }


def _deserialize_error(value: object) -> ExecutionError | None:
    if value is None:
        return None
    data = cast("dict[str, object]", value)
    kind = cast("str", _require(data, "kind", str))
    try:
        parsed_kind = ErrorKind(kind)
    except ValueError as exc:
        raise CheckpointCorruptError(f"checkpoint error kind {kind!r} is unknown") from exc
    return ExecutionError(
        kind=parsed_kind,
        message=cast("str", _require(data, "message", str)),
        node_id=cast("NodeId", _require(data, "node_id", str))
        if data.get("node_id") is not None
        else None,
        attempt=cast("int | None", data.get("attempt")),
    )


def _serialize_attempt(attempt: NodeAttempt) -> dict[str, object]:
    return {
        "number": attempt.number,
        "status": attempt.status.value,
        "started_at": _iso(attempt.started_at),
        "finished_at": _iso(attempt.finished_at),
        "error": _serialize_error(attempt.error),
    }


def _deserialize_attempt(value: object) -> NodeAttempt:
    data = cast("dict[str, object]", value)
    status = cast("str", _require(data, "status", str))
    try:
        parsed_status = NodeStatus(status)
    except ValueError as exc:
        raise CheckpointCorruptError(f"checkpoint node status {status!r} is unknown") from exc
    return NodeAttempt(
        number=cast("int", _require(data, "number", int)),
        status=parsed_status,
        started_at=_from_iso(data.get("started_at"), field_name="attempt.started_at"),
        finished_at=_from_iso(data.get("finished_at"), field_name="attempt.finished_at"),
        error=_deserialize_error(data.get("error")),
    )


def _serialize_node(node: NodeExecution) -> dict[str, object]:
    return {
        "node_id": node.node_id,
        "status": node.status.value,
        "attempts": [_serialize_attempt(attempt) for attempt in node.attempts],
        "output": _json_safe(node.output),
    }


def _deserialize_node(value: object) -> NodeExecution:
    data = cast("dict[str, object]", value)
    status = cast("str", _require(data, "status", str))
    try:
        parsed_status = NodeStatus(status)
    except ValueError as exc:
        raise CheckpointCorruptError(f"checkpoint node status {status!r} is unknown") from exc
    attempts_value = _require(data, "attempts", list)
    return NodeExecution(
        node_id=cast("NodeId", _require(data, "node_id", str)),
        status=parsed_status,
        attempts=tuple(_deserialize_attempt(item) for item in cast("list[object]", attempts_value)),
        output=data.get("output"),
    )


def serialize_checkpoint(checkpoint: ExecutionCheckpoint) -> dict[str, object]:
    """Return the deterministic JSON projection of *checkpoint*.

    Nodes are emitted in a stable order (sorted by node id) so the encoding is
    independent of insertion order.
    """
    state = checkpoint.state
    nodes = [_serialize_node(state.nodes[node_id]) for node_id in sorted(state.nodes, key=str)]
    return {
        "schema_version": checkpoint.schema_version,
        "workflow_version": checkpoint.workflow_version,
        "inputs": {str(key): _json_safe(value) for key, value in checkpoint.inputs.items()},
        "state": {
            "execution_id": str(state.execution_id),
            "workflow_id": str(state.workflow_id),
            "status": state.status.value,
            "started_at": _iso(state.started_at),
            "finished_at": _iso(state.finished_at),
            "error": _serialize_error(state.error),
            "workflow_version": state.workflow_version,
            "workflow_snapshot": _json_safe(state.workflow_snapshot),
            "schedule_sequence": state.schedule_sequence,
            "nodes": nodes,
            "loop_iterations": {
                str(edge_id): iteration
                for edge_id, iteration in sorted(
                    state.loop_iterations.items(), key=lambda item: str(item[0])
                )
            },
        },
    }


def deserialize_checkpoint(data: Mapping[str, object]) -> ExecutionCheckpoint:
    """Build an :class:`ExecutionCheckpoint` from its JSON projection.

    Raises:
        CheckpointCorruptError: If the envelope is malformed or carries an
            unknown status or error kind.
        CheckpointSchemaError: If the envelope's ``schema_version`` is not
            supported by this reader.
    """
    schema_version = cast("int", _require(data, "schema_version", int))
    if schema_version not in _READABLE_CHECKPOINT_SCHEMA_VERSIONS:
        raise CheckpointSchemaError(
            f"checkpoint schema version {schema_version} is not readable by this build "
            f"(supported: {CHECKPOINT_SCHEMA_VERSION})"
        )
    workflow_version = cast("int", _require(data, "workflow_version", int))
    raw_inputs = data.get("inputs", {})
    if not isinstance(raw_inputs, Mapping):
        raise CheckpointCorruptError("checkpoint field 'inputs' must be a mapping")
    inputs = {str(key): value for key, value in raw_inputs.items()}
    raw_state = cast("Mapping[str, object]", _require(data, "state", dict))

    status_value = cast("str", _require(raw_state, "status", str))
    try:
        status = ExecutionStatus(status_value)
    except ValueError as exc:
        raise CheckpointCorruptError(
            f"checkpoint execution status {status_value!r} is unknown"
        ) from exc

    raw_nodes = cast("list[object]", _require(raw_state, "nodes", list))
    nodes: dict[NodeId, NodeExecution] = {}
    for raw_node in raw_nodes:
        node = _deserialize_node(raw_node)
        nodes[node.node_id] = node
    raw_iterations = raw_state.get("loop_iterations", {})
    if not isinstance(raw_iterations, Mapping):
        raise CheckpointCorruptError("checkpoint field 'loop_iterations' must be a mapping")
    loop_iterations: dict[EdgeId, int] = {}
    for edge_id, iteration in raw_iterations.items():
        if isinstance(iteration, bool) or not isinstance(iteration, int) or iteration < 1:
            raise CheckpointCorruptError(f"loop iteration for {edge_id!r} must be an integer >= 1")
        loop_iterations[EdgeId(str(edge_id))] = iteration
    raw_snapshot = raw_state.get("workflow_snapshot", {})
    if not isinstance(raw_snapshot, Mapping):
        raise CheckpointCorruptError("checkpoint field 'workflow_snapshot' must be a mapping")
    raw_state_version = raw_state.get("workflow_version", workflow_version)
    if (
        isinstance(raw_state_version, bool)
        or not isinstance(raw_state_version, int)
        or raw_state_version < 1
    ):
        raise CheckpointCorruptError("checkpoint field 'workflow_version' must be an integer >= 1")
    raw_sequence = raw_state.get("schedule_sequence", 0)
    if isinstance(raw_sequence, bool) or not isinstance(raw_sequence, int) or raw_sequence < 0:
        raise CheckpointCorruptError("checkpoint field 'schedule_sequence' must be an integer >= 0")

    state = ExecutionState(
        execution_id=ExecutionId(
            _parse_id(_require(raw_state, "execution_id", str), field_name="state.execution_id")
        ),
        workflow_id=WorkflowId(
            _parse_id(_require(raw_state, "workflow_id", str), field_name="state.workflow_id")
        ),
        status=status,
        started_at=cast(
            "datetime",
            _from_iso(_require(raw_state, "started_at", str), field_name="state.started_at"),
        ),
        finished_at=_from_iso(raw_state.get("finished_at"), field_name="state.finished_at"),
        nodes=nodes,
        error=_deserialize_error(raw_state.get("error")),
        loop_iterations=loop_iterations,
        workflow_version=raw_state_version,
        workflow_snapshot={str(key): value for key, value in raw_snapshot.items()},
        schedule_sequence=raw_sequence,
    )
    return ExecutionCheckpoint(
        schema_version=schema_version,
        workflow_version=workflow_version,
        state=state,
        inputs=inputs,
    )
