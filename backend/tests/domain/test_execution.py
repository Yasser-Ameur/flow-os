"""Tests for execution state value objects and status transitions."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from flowforge.domain.errors import InvalidTransitionError
from flowforge.domain.execution import (
    ErrorKind,
    ExecutionError,
    ExecutionState,
    ExecutionStatus,
    NodeAttempt,
    NodeExecution,
    NodeStatus,
)
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId


def _node(node_id: str = "a") -> NodeExecution:
    return NodeExecution(node_id=NodeId(node_id))


def _at() -> datetime:
    return datetime(2026, 1, 1, tzinfo=UTC)


def _execution_state() -> ExecutionState:
    return ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.PENDING,
        started_at=_at(),
    )


def test_status_enum_values() -> None:
    assert NodeStatus.PENDING.value == "pending"
    assert ExecutionStatus.SUCCEEDED.value == "succeeded"
    assert ErrorKind.TIMEOUT.value == "timeout"


def test_attempt_rejects_zero_number() -> None:
    with pytest.raises(ValueError, match="attempt number"):
        NodeAttempt(number=0, status=NodeStatus.RUNNING)


def test_execution_error_fields() -> None:
    error = ExecutionError(
        kind=ErrorKind.TIMEOUT, message="took too long", node_id=NodeId("a"), attempt=1
    )
    assert error.kind is ErrorKind.TIMEOUT
    assert error.node_id == NodeId("a")
    assert error.attempt == 1


def test_start_records_running_attempt() -> None:
    started = _at()
    node = _node().start(1, at=started)
    assert node.status is NodeStatus.RUNNING
    assert node.last_attempt is not None
    assert node.last_attempt.number == 1
    assert node.last_attempt.started_at == started
    assert node.last_attempt.finished_at is None


def test_start_rejects_wrong_attempt_number() -> None:
    node = _node().start(1, at=_at())
    with pytest.raises(ValueError, match="expected attempt 2"):
        node.start(3, at=_at())


def test_start_rejects_non_pending_node() -> None:
    node = _node().start(1, at=_at())
    with pytest.raises(InvalidTransitionError, match="start"):
        node.start(2, at=_at())


def test_finish_records_success() -> None:
    at = _at()
    node = _node().start(1, at=at).finish(NodeStatus.SUCCEEDED, at=at)
    assert node.status is NodeStatus.SUCCEEDED
    assert node.last_attempt is not None
    assert node.last_attempt.status is NodeStatus.SUCCEEDED
    assert node.last_attempt.finished_at == at


def test_finish_records_error() -> None:
    error = ExecutionError(kind=ErrorKind.RUNTIME, message="boom")
    node = _node().start(1, at=_at()).finish(NodeStatus.FAILED, error=error, at=_at())
    assert node.status is NodeStatus.FAILED
    assert node.last_attempt is not None
    assert node.last_attempt.error == error


def test_finish_supports_timeout_and_cancel() -> None:
    running = _node().start(1, at=_at())
    assert running.finish(NodeStatus.TIMED_OUT, at=_at()).status is NodeStatus.TIMED_OUT
    assert running.finish(NodeStatus.CANCELLED, at=_at()).status is NodeStatus.CANCELLED


def test_finish_rejects_pending_node() -> None:
    with pytest.raises(InvalidTransitionError, match="finish"):
        _node().finish(NodeStatus.SUCCEEDED, at=_at())


def test_finish_rejects_illegal_terminal_status() -> None:
    running = _node().start(1, at=_at())
    with pytest.raises(InvalidTransitionError, match="transition"):
        running.finish(NodeStatus.SKIPPED, at=_at())


def test_finish_rejects_already_finished_node() -> None:
    node = _node().start(1, at=_at()).finish(NodeStatus.SUCCEEDED, at=_at())
    with pytest.raises(InvalidTransitionError, match="finish"):
        node.finish(NodeStatus.FAILED, at=_at())


def test_skip_marks_pending_node() -> None:
    assert _node().skip().status is NodeStatus.SKIPPED


def test_skip_rejects_running_node() -> None:
    running = _node().start(1, at=_at())
    with pytest.raises(InvalidTransitionError, match="skip"):
        running.skip()


def test_cancel_pending_node() -> None:
    cancelled = _node().cancel(at=_at())
    assert cancelled.status is NodeStatus.CANCELLED
    assert cancelled.attempts == ()


def test_cancel_running_node_closes_attempt() -> None:
    running = _node().start(1, at=_at())
    cancelled = running.cancel(at=_at())
    assert cancelled.status is NodeStatus.CANCELLED
    assert cancelled.last_attempt is not None
    assert cancelled.last_attempt.status is NodeStatus.CANCELLED
    assert cancelled.last_attempt.finished_at == _at()


def test_cancel_rejects_terminal_node() -> None:
    done = _node().start(1, at=_at()).finish(NodeStatus.SUCCEEDED, at=_at())
    with pytest.raises(InvalidTransitionError, match="transition"):
        done.cancel(at=_at())


def test_suspend_marks_running_node_waiting() -> None:
    running = _node().start(1, at=_at())
    waiting = running.suspend(at=_at())
    assert waiting.status is NodeStatus.WAITING
    assert waiting.last_attempt is not None
    assert waiting.last_attempt.status is NodeStatus.WAITING
    assert waiting.last_attempt.finished_at is None


def test_suspend_rejects_pending_node() -> None:
    with pytest.raises(InvalidTransitionError, match="suspend"):
        _node().suspend(at=_at())


def test_suspend_rejects_already_waiting_node() -> None:
    waiting = _node().start(1, at=_at()).suspend(at=_at())
    with pytest.raises(InvalidTransitionError, match="suspend"):
        waiting.suspend(at=_at())


def test_resume_with_output_completes_a_waiting_node() -> None:
    waiting = _node().start(1, at=_at()).suspend(at=_at())
    resumed = waiting.resume_with_output({"decision": "approve"}, at=_at())
    assert resumed.status is NodeStatus.SUCCEEDED
    assert resumed.output == {"decision": "approve"}
    assert resumed.last_attempt is not None
    assert resumed.last_attempt.status is NodeStatus.SUCCEEDED
    assert resumed.last_attempt.finished_at == _at()


def test_resume_with_output_rejects_non_waiting_node() -> None:
    running = _node().start(1, at=_at())
    with pytest.raises(InvalidTransitionError, match="resume"):
        running.resume_with_output({"a": 1}, at=_at())


def test_cancel_a_waiting_node() -> None:
    """A paused run's cancel route marks the waiting node CANCELLED directly
    -- there is no active attempt to cancel cooperatively."""
    waiting = _node().start(1, at=_at()).suspend(at=_at())
    cancelled = waiting.cancel(at=_at())
    assert cancelled.status is NodeStatus.CANCELLED
    assert cancelled.last_attempt is not None
    assert cancelled.last_attempt.status is NodeStatus.CANCELLED
    assert cancelled.last_attempt.finished_at == _at()


def test_waiting_node_id_finds_the_suspended_node() -> None:
    waiting = _node("b").start(1, at=_at()).suspend(at=_at())
    state = _execution_state().with_node(_node("a")).with_node(waiting)
    assert state.waiting_node_id == NodeId("b")


def test_waiting_node_id_is_none_without_a_waiting_node() -> None:
    state = _execution_state().with_node(_node("a"))
    assert state.waiting_node_id is None


def test_last_attempt_is_none_before_start() -> None:
    assert _node().last_attempt is None


def test_retry_produces_append_only_history() -> None:
    node = _node()
    node = node.start(1, at=_at()).finish(NodeStatus.FAILED, at=_at())
    node = node.start(2, at=_at()).finish(NodeStatus.SUCCEEDED, at=_at())
    assert len(node.attempts) == 2
    assert node.attempts[0].number == 1
    assert node.attempts[0].status is NodeStatus.FAILED
    assert node.attempts[1].number == 2
    assert node.attempts[1].status is NodeStatus.SUCCEEDED
    assert node.status is NodeStatus.SUCCEEDED


def test_execution_state_defaults_to_empty_nodes() -> None:
    state = _execution_state()
    assert state.nodes == {}
    assert state.finished_at is None
    assert state.error is None


def test_trigger_and_inputs_default() -> None:
    state = _execution_state()
    assert state.trigger == "manual"
    assert state.inputs == {}


def test_trigger_and_inputs_round_trip() -> None:
    state = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.PENDING,
        started_at=_at(),
        trigger="cron",
        inputs={"amount": 42, "nested": {"a": 1}},
    )
    assert state.trigger == "cron"
    assert state.inputs == {"amount": 42, "nested": {"a": 1}}


def test_inputs_are_read_only() -> None:
    state = _execution_state()
    with pytest.raises(TypeError):
        state.inputs["a"] = 1  # type: ignore[index]


def test_execution_transition_pending_to_running() -> None:
    state = _execution_state().transition(ExecutionStatus.RUNNING, at=_at())
    assert state.status is ExecutionStatus.RUNNING
    assert state.finished_at is None


def test_execution_transition_to_terminal_sets_finished_at() -> None:
    state = _execution_state()
    state = state.transition(ExecutionStatus.RUNNING, at=_at())
    state = state.transition(ExecutionStatus.SUCCEEDED, at=_at())
    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.finished_at == _at()


def test_execution_pause_and_resume() -> None:
    state = _execution_state()
    state = state.transition(ExecutionStatus.RUNNING, at=_at())
    state = state.transition(ExecutionStatus.PAUSED, at=_at())
    assert state.status is ExecutionStatus.PAUSED
    state = state.transition(ExecutionStatus.RUNNING, at=_at())
    assert state.status is ExecutionStatus.RUNNING


def test_execution_pending_can_cancel() -> None:
    state = _execution_state().transition(ExecutionStatus.CANCELLED, at=_at())
    assert state.status is ExecutionStatus.CANCELLED
    assert state.finished_at == _at()


@pytest.mark.parametrize(
    ("target", "via"),
    [
        (ExecutionStatus.FAILED, ()),
        (ExecutionStatus.SUCCEEDED, ()),
        (ExecutionStatus.RUNNING, (ExecutionStatus.RUNNING, ExecutionStatus.SUCCEEDED)),
        (ExecutionStatus.PAUSED, (ExecutionStatus.RUNNING, ExecutionStatus.SUCCEEDED)),
        (ExecutionStatus.RUNNING, (ExecutionStatus.CANCELLED,)),
    ],
)
def test_execution_rejects_invalid_transitions(
    target: ExecutionStatus, via: tuple[ExecutionStatus, ...]
) -> None:
    state = _execution_state()
    for status in via:
        state = state.transition(status, at=_at())
    with pytest.raises(InvalidTransitionError, match="transition"):
        state.transition(target, at=_at())


def test_with_node_records_execution() -> None:
    node = _node().start(1, at=_at()).finish(NodeStatus.SUCCEEDED, at=_at())
    state = _execution_state().with_node(node)
    assert state.nodes["a"] == node


def test_with_node_overwrites_previous_state() -> None:
    first = _node("a").start(1, at=_at()).finish(NodeStatus.FAILED, at=_at())
    second = _node("a").start(1, at=_at()).finish(NodeStatus.SUCCEEDED, at=_at())
    state = _execution_state().with_node(first).with_node(second)
    assert state.nodes["a"] == second


def test_execution_state_rejects_node_key_mismatch() -> None:
    with pytest.raises(ValueError, match="does not match"):
        ExecutionState(
            execution_id=ExecutionId(uuid4()),
            workflow_id=WorkflowId(uuid4()),
            status=ExecutionStatus.PENDING,
            started_at=_at(),
            nodes={NodeId("a"): NodeExecution(node_id=NodeId("b"))},
        )


def test_execution_nodes_are_read_only() -> None:
    state = _execution_state()
    with pytest.raises(TypeError):
        state.nodes["a"] = NodeExecution(node_id=NodeId("a"))  # type: ignore[index]


def test_execution_state_is_immutable_snapshot() -> None:
    before = _execution_state()
    after = before.transition(ExecutionStatus.RUNNING, at=_at())
    assert before.status is ExecutionStatus.PENDING
    assert after.status is ExecutionStatus.RUNNING


def test_workflow_snapshot_is_recursively_immutable_and_detached() -> None:
    config = {"nested": {"items": [1, 2]}}
    state = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        workflow_version=3,
        workflow_snapshot={"nodes": [{"config": config}]},
        schedule_sequence=8,
        status=ExecutionStatus.PENDING,
        started_at=_at(),
    )
    config["nested"]["items"].append(3)

    nodes = state.workflow_snapshot["nodes"]
    assert isinstance(nodes, tuple)
    assert nodes[0]["config"]["nested"]["items"] == (1, 2)
    with pytest.raises(TypeError):
        nodes[0]["config"]["new"] = True  # type: ignore[index]


def test_replacing_a_state_reuses_the_snapshot_it_already_froze() -> None:
    """A run replaces its state once per emitted event, and ``replace`` re-runs
    ``__post_init__``. Freezing an already-frozen snapshot returns something
    equal either way, so equality cannot tell whether the work was skipped --
    identity is what says the tree was reused rather than rebuilt.
    """
    state = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        workflow_snapshot={"nodes": [{"config": {"nested": {"items": [1, 2]}}}]},
        status=ExecutionStatus.RUNNING,
        started_at=_at(),
    )

    moved = replace(state, schedule_sequence=state.schedule_sequence + 1)

    assert moved.workflow_snapshot is state.workflow_snapshot


def test_execution_state_rejects_negative_schedule_sequence() -> None:
    with pytest.raises(ValueError, match="schedule_sequence"):
        ExecutionState(
            execution_id=ExecutionId(uuid4()),
            workflow_id=WorkflowId(uuid4()),
            status=ExecutionStatus.PENDING,
            started_at=_at(),
            schedule_sequence=-1,
        )
