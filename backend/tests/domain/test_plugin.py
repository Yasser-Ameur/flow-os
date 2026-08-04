"""Tests for the plugin lifecycle state machine."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest

from flowforge.domain.errors import InvalidTransitionError
from flowforge.domain.ids import CapabilityId, PluginId
from flowforge.domain.plugin import PluginState, PluginStatus


def _plugin_id() -> PluginId:
    return PluginId(uuid4())


def _state(status: PluginStatus = PluginStatus.DISCOVERED) -> PluginState:
    return PluginState(
        plugin_id=_plugin_id(),
        capability_id=CapabilityId("mini.google"),
        status=status,
        display_name="Google",
        error="boom" if status is PluginStatus.FAILED else None,
    )


def _at() -> datetime:
    return datetime(2026, 1, 1, tzinfo=UTC)


def test_status_values() -> None:
    assert PluginStatus.DISCOVERED.value == "discovered"
    assert PluginStatus.RUNNING.value == "ready_and_running"
    assert PluginStatus.STOPPED.value == "stopped"
    assert PluginStatus.FAILED.value == "failed"


def test_full_lifecycle_transitions() -> None:
    state = _state()
    assert state.status is PluginStatus.DISCOVERED
    state = state.transition(PluginStatus.INITIALIZING, at=_at())
    assert state.initialized_at == _at()
    state = state.transition(PluginStatus.READY, at=_at())
    assert state.ready_at == _at()
    state = state.transition(PluginStatus.STOPPING, at=_at())
    assert state.active_executions == 0
    state = state.transition(PluginStatus.STOPPED, at=_at())
    assert state.is_terminal
    assert state.stopped_at == _at()
    assert state.finished_at == _at()


def test_failed_requires_error_message() -> None:
    state = _state()
    with pytest.raises(ValueError, match="error is required"):
        state.transition(PluginStatus.FAILED)


def test_failed_from_any_non_terminal() -> None:
    for status in (
        PluginStatus.DISCOVERED,
        PluginStatus.INITIALIZING,
        PluginStatus.READY,
        PluginStatus.RUNNING,
        PluginStatus.STOPPING,
    ):
        state = _state(status)
        failed = state.transition(PluginStatus.FAILED, error="boom")
        assert failed.status is PluginStatus.FAILED
        assert failed.error == "boom"
        assert failed.is_terminal
        assert failed.finished_at is not None


def test_invalid_transition_raises() -> None:
    state = _state()
    with pytest.raises(InvalidTransitionError, match="cannot transition"):
        state.transition(PluginStatus.READY)
    with pytest.raises(InvalidTransitionError, match="cannot transition"):
        state.transition(PluginStatus.RUNNING)


def test_terminal_states_have_no_outgoing_edges() -> None:
    for terminal in (PluginStatus.STOPPED, PluginStatus.FAILED):
        state = _state(terminal)
        with pytest.raises(InvalidTransitionError):
            state.transition(PluginStatus.INITIALIZING)


def test_active_executions_reset_on_shutdown_and_failure() -> None:
    running = _state(PluginStatus.RUNNING)
    running = running.transition(PluginStatus.STOPPING)
    assert running.active_executions == 0
    failed = _state(PluginStatus.READY).transition(PluginStatus.FAILED, error="boom")
    assert failed.active_executions == 0


def test_state_with_negative_active_executions_rejected() -> None:
    with pytest.raises(ValueError, match="active_executions"):
        PluginState(
            plugin_id=_plugin_id(),
            capability_id=CapabilityId("mini.google"),
            status=PluginStatus.RUNNING,
            active_executions=-1,
        )


def test_failed_state_requires_error() -> None:
    with pytest.raises(ValueError, match="error must be set"):
        PluginState(
            plugin_id=_plugin_id(),
            capability_id=CapabilityId("mini.google"),
            status=PluginStatus.FAILED,
        )


def test_start_execution_transitions_ready_to_running() -> None:
    state = _state(PluginStatus.READY)
    started = state.start_execution()
    assert started.status is PluginStatus.RUNNING
    assert started.active_executions == 1


def test_start_execution_increments_while_running() -> None:
    running = _state(PluginStatus.RUNNING)
    running = running.start_execution()
    running = running.start_execution()
    assert running.status is PluginStatus.RUNNING
    assert running.active_executions == 2


def test_start_execution_rejected_when_not_ready() -> None:
    for status in (PluginStatus.DISCOVERED, PluginStatus.STOPPED, PluginStatus.FAILED):
        with pytest.raises(InvalidTransitionError, match="cannot start execution"):
            _state(status).start_execution()


def test_finish_execution_decrements_counter() -> None:
    running = _state(PluginStatus.RUNNING)
    running = running.start_execution()
    running = running.start_execution()
    remaining = running.finish_execution()
    assert remaining.active_executions == 1
    assert remaining.status is PluginStatus.RUNNING


def test_finish_execution_returns_to_ready_at_zero() -> None:
    running = _state(PluginStatus.READY).start_execution()
    settled = running.finish_execution()
    assert settled.status is PluginStatus.READY
    assert settled.active_executions == 0


def test_finish_execution_rejected_when_idle() -> None:
    with pytest.raises(ValueError, match="no active executions"):
        _state().finish_execution()


def test_can_accept_work() -> None:
    assert _state(PluginStatus.READY).can_accept_work
    assert _state(PluginStatus.RUNNING).can_accept_work
    assert not _state(PluginStatus.DISCOVERED).can_accept_work
    assert not _state(PluginStatus.STOPPED).can_accept_work
    assert not _state(PluginStatus.FAILED).can_accept_work


def test_default_timestamps_set() -> None:
    state = _state()
    assert state.discovered_at is not None
    assert state.initialized_at is None
    assert state.ready_at is None


def test_transition_sets_error_on_failure() -> None:
    failed = _state(PluginStatus.READY).transition(PluginStatus.FAILED, error="boom")
    assert failed.error == "boom"
