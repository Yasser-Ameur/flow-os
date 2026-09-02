"""Tests for the in-memory repository adapters."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.scheduler import Scheduler
from flowforge.domain.audit import AuditAction, AuditEvent, AuditOutcome
from flowforge.domain.checkpoint import CHECKPOINT_SCHEMA_VERSION, ExecutionCheckpoint
from flowforge.domain.credentials import Credential, CredentialType
from flowforge.domain.errors import WorkflowVersionMismatchError
from flowforge.domain.execution import ExecutionState, ExecutionStatus
from flowforge.domain.identity import Role, User
from flowforge.domain.ids import (
    AuditId,
    CredentialId,
    ExecutionId,
    NodeId,
    UserId,
    WorkflowId,
)
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.jobs import MemoryJobQueue
from flowforge.infrastructure.repositories import (
    InMemoryAuditLogRepository,
    InMemoryCheckpointStore,
    InMemoryCredentialRepository,
    InMemoryExecutionRepository,
    InMemoryUserRepository,
    InMemoryWorkflowRepository,
)
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Mapping


class Runner:
    """Adapter exposing a behaviour coroutine as a node runner."""

    def __init__(self, behavior: object) -> None:
        self._behavior = behavior

    async def run(self, context: NodeContext) -> NodeResult:
        return await self._behavior(context)  # type: ignore[misc]


class StubRegistry:
    """Registry mapping node types to scripted behaviours."""

    def __init__(self, runners: Mapping[str, object]) -> None:
        self._runners = {
            node_type: behavior if hasattr(behavior, "run") else Runner(behavior)
            for node_type, behavior in runners.items()
        }

    def get(self, node_type: str) -> object:
        return self._runners[node_type]

    def __contains__(self, node_type: object) -> bool:
        return node_type in self._runners


def _workflow(*, workflow_id: WorkflowId | None = None) -> Workflow:
    node = Node(id=NodeId("a"), node_type="a", name="node a")
    return Workflow.create(
        workflow_id=workflow_id or WorkflowId(uuid4()),
        name="wf",
        nodes=[node],
        edges=[],
    )


def _state(
    *,
    execution_id: ExecutionId | None = None,
    workflow_id: WorkflowId | None = None,
    status: ExecutionStatus = ExecutionStatus.SUCCEEDED,
    started_at: datetime | None = None,
) -> ExecutionState:
    return ExecutionState(
        execution_id=execution_id or ExecutionId(uuid4()),
        workflow_id=workflow_id or WorkflowId(uuid4()),
        status=status,
        started_at=started_at or datetime.now(UTC),
    )


async def test_workflow_save_and_get_roundtrip() -> None:
    repo = InMemoryWorkflowRepository()
    workflow = _workflow()

    await repo.save(workflow)

    assert await repo.get(workflow.id) is workflow


async def test_workflow_error_workflow_id_roundtrips() -> None:
    repo = InMemoryWorkflowRepository()
    handler = _workflow()
    await repo.save(handler)
    main = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="main",
        nodes=[Node(id=NodeId("a"), node_type="a", name="a")],
        edges=[],
        error_workflow_id=handler.id,
    )

    await repo.save(main)

    assert (await repo.get(main.id)).error_workflow_id == handler.id


async def test_workflow_get_missing_raises_key_error() -> None:
    repo = InMemoryWorkflowRepository()

    with pytest.raises(KeyError):
        await repo.get(WorkflowId(uuid4()))


async def test_workflow_save_upserts_by_id() -> None:
    repo = InMemoryWorkflowRepository()
    workflow = _workflow()
    version_two = workflow.next_version()

    await repo.save(workflow)
    await repo.save(version_two)

    assert await repo.get(workflow.id) is version_two
    assert (await repo.list())[0].version == 2


async def test_workflow_save_compare_and_swap_rejects_stale_version() -> None:
    repo = InMemoryWorkflowRepository()
    workflow = _workflow()
    await repo.save(workflow)
    winner = workflow.next_version()
    await repo.save(winner, expected_version=1)

    with pytest.raises(WorkflowVersionMismatchError) as excinfo:
        await repo.save(workflow.with_version(3), expected_version=1)

    assert excinfo.value.actual_version == 2
    assert await repo.get(workflow.id) is winner


async def test_workflow_list_returns_insertion_order() -> None:
    repo = InMemoryWorkflowRepository()
    first = _workflow()
    second = _workflow()

    await repo.save(first)
    await repo.save(second)

    assert await repo.list() == (first, second)


async def test_workflow_list_pages_with_limit_and_offset() -> None:
    repo = InMemoryWorkflowRepository()
    workflows = [_workflow() for _ in range(3)]
    for workflow in workflows:
        await repo.save(workflow)

    assert await repo.list(limit=2) == (workflows[0], workflows[1])
    assert await repo.list(limit=2, offset=2) == (workflows[2],)
    assert await repo.list() == tuple(workflows)


async def test_workflow_delete_removes_and_missing_raises() -> None:
    repo = InMemoryWorkflowRepository()
    workflow = _workflow()
    await repo.save(workflow)

    await repo.delete(workflow.id)

    assert await repo.list() == ()
    with pytest.raises(KeyError):
        await repo.delete(workflow.id)


async def test_workflow_repository_satisfies_scheduler_provider() -> None:
    async def noop(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    provider = InMemoryWorkflowRepository()
    executions = InMemoryExecutionRepository()
    workflow = _workflow()
    await provider.save(workflow)
    scheduler = Scheduler(
        queue=MemoryJobQueue(),
        provider=provider,
        registry=StubRegistry({"a": noop}),
        executions=executions,
    )
    await scheduler.submit(workflow_id=workflow.id)

    assert await scheduler.run_one() is True

    (state,) = await executions.list()
    assert state.workflow_id == workflow.id
    assert state.status is ExecutionStatus.SUCCEEDED


async def test_execution_save_and_get_roundtrip() -> None:
    repo = InMemoryExecutionRepository()
    state = _state()

    await repo.save(state)

    assert await repo.get(state.execution_id) is state


async def test_execution_get_missing_raises_key_error() -> None:
    repo = InMemoryExecutionRepository()

    with pytest.raises(KeyError):
        await repo.get(ExecutionId(uuid4()))


async def test_execution_save_replaces_snapshot() -> None:
    repo = InMemoryExecutionRepository()
    running = _state(status=ExecutionStatus.RUNNING)
    finished = _state(
        execution_id=running.execution_id,
        workflow_id=running.workflow_id,
        status=ExecutionStatus.SUCCEEDED,
    )

    await repo.save(running)
    await repo.save(finished)

    assert await repo.get(running.execution_id) is finished


async def test_execution_transition_succeeds_on_a_matching_status() -> None:
    repo = InMemoryExecutionRepository()
    state = _state(status=ExecutionStatus.PAUSED)
    await repo.save(state)

    assert await repo.transition(
        state.execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.PENDING
    )

    assert (await repo.get(state.execution_id)).status is ExecutionStatus.PENDING


async def test_execution_transition_fails_on_a_mismatched_status() -> None:
    repo = InMemoryExecutionRepository()
    state = _state(status=ExecutionStatus.RUNNING)
    await repo.save(state)

    assert not await repo.transition(
        state.execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.PENDING
    )
    assert (await repo.get(state.execution_id)).status is ExecutionStatus.RUNNING


async def test_execution_transition_fails_for_an_unknown_execution() -> None:
    repo = InMemoryExecutionRepository()

    assert not await repo.transition(
        ExecutionId(uuid4()), expected=ExecutionStatus.PAUSED, to=ExecutionStatus.PENDING
    )


async def test_execution_transition_only_one_of_two_racers_wins() -> None:
    """The exact race two concurrent resume requests run against the row."""
    repo = InMemoryExecutionRepository()
    state = _state(status=ExecutionStatus.PAUSED)
    await repo.save(state)

    results = await asyncio.gather(
        repo.transition(
            state.execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.PENDING
        ),
        repo.transition(
            state.execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.PENDING
        ),
    )

    assert sorted(results) == [False, True]


async def test_execution_transition_to_cancelled_sets_finished_at() -> None:
    repo = InMemoryExecutionRepository()
    state = _state(status=ExecutionStatus.PAUSED)
    await repo.save(state)

    assert await repo.transition(
        state.execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.CANCELLED
    )

    cancelled = await repo.get(state.execution_id)
    assert cancelled.status is ExecutionStatus.CANCELLED
    assert cancelled.finished_at is not None


async def test_request_cancel_stamps_the_flag_for_pending_or_running() -> None:
    repo = InMemoryExecutionRepository()
    pending = _state(status=ExecutionStatus.PENDING)
    running = _state(status=ExecutionStatus.RUNNING)
    await repo.save(pending)
    await repo.save(running)

    assert await repo.request_cancel(pending.execution_id) is True
    assert await repo.request_cancel(running.execution_id) is True

    assert (await repo.get(pending.execution_id)).cancel_requested_at is not None
    assert (await repo.get(running.execution_id)).cancel_requested_at is not None


async def test_request_cancel_refuses_a_paused_or_terminal_execution() -> None:
    repo = InMemoryExecutionRepository()
    paused = _state(status=ExecutionStatus.PAUSED)
    finished = _state(status=ExecutionStatus.SUCCEEDED)
    await repo.save(paused)
    await repo.save(finished)

    assert await repo.request_cancel(paused.execution_id) is False
    assert await repo.request_cancel(finished.execution_id) is False
    assert (await repo.get(paused.execution_id)).cancel_requested_at is None
    assert (await repo.get(finished.execution_id)).cancel_requested_at is None


async def test_request_cancel_fails_for_an_unknown_execution() -> None:
    repo = InMemoryExecutionRepository()

    assert await repo.request_cancel(ExecutionId(uuid4())) is False


async def test_request_cancel_only_one_of_two_racers_wins() -> None:
    repo = InMemoryExecutionRepository()
    state = _state(status=ExecutionStatus.RUNNING)
    await repo.save(state)

    results = await asyncio.gather(
        repo.request_cancel(state.execution_id),
        repo.request_cancel(state.execution_id),
    )

    # Both may legitimately see the row as still RUNNING and both set the
    # same flag -- unlike ``transition``, this is not a status change two
    # racers could disagree about, so both succeeding is correct here.
    assert results == [True, True]
    assert (await repo.get(state.execution_id)).cancel_requested_at is not None


async def test_request_cancel_survives_an_unrelated_lifecycle_save() -> None:
    """A save the scheduler makes for unrelated reasons must not clobber a
    cancel request that landed between the caller's read and this write --
    ``cancel_requested_at`` is store-owned metadata the domain layer's own
    computed states never carry."""
    repo = InMemoryExecutionRepository()
    state = _state(status=ExecutionStatus.PENDING)
    await repo.save(state)
    assert await repo.request_cancel(state.execution_id) is True

    # A fresh, domain-computed PENDING snapshot -- what the scheduler writes
    # on claim -- carries no opinion about the flag (``cancel_requested_at``
    # defaults to ``None``).
    await repo.save(
        _state(
            execution_id=state.execution_id,
            workflow_id=state.workflow_id,
            status=ExecutionStatus.PENDING,
        )
    )

    assert (await repo.get(state.execution_id)).cancel_requested_at is not None


async def test_execution_save_to_terminal_status_clears_cancel_flag() -> None:
    repo = InMemoryExecutionRepository()
    state = _state(status=ExecutionStatus.RUNNING)
    await repo.save(state)
    assert await repo.request_cancel(state.execution_id) is True

    await repo.save(
        _state(
            execution_id=state.execution_id,
            workflow_id=state.workflow_id,
            status=ExecutionStatus.CANCELLED,
        )
    )

    assert (await repo.get(state.execution_id)).cancel_requested_at is None


async def test_execution_transition_clears_cancel_flag() -> None:
    repo = InMemoryExecutionRepository()
    state = _state(status=ExecutionStatus.PAUSED)
    await repo.save(state)

    assert await repo.transition(
        state.execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.CANCELLED
    )

    assert (await repo.get(state.execution_id)).cancel_requested_at is None


async def test_execution_list_is_newest_first_and_filters_by_workflow() -> None:
    repo = InMemoryExecutionRepository()
    workflow = WorkflowId(uuid4())
    other = WorkflowId(uuid4())
    base = datetime(2026, 1, 1, tzinfo=UTC)
    old = _state(workflow_id=workflow, started_at=base)
    recent = _state(workflow_id=workflow, started_at=base + timedelta(seconds=10))
    foreign = _state(workflow_id=other, started_at=base + timedelta(seconds=20))
    await repo.save(old)
    await repo.save(foreign)
    await repo.save(recent)

    all_states = await repo.list()
    assert all_states == (foreign, recent, old)

    filtered = await repo.list(workflow_id=workflow)
    assert filtered == (recent, old)


async def test_execution_list_pages_after_newest_first_ordering() -> None:
    repo = InMemoryExecutionRepository()
    base = datetime(2026, 1, 1, tzinfo=UTC)
    states = [_state(started_at=base + timedelta(seconds=i)) for i in range(3)]
    for state in states:
        await repo.save(state)
    newest_first = tuple(reversed(states))

    assert await repo.list(limit=2) == newest_first[:2]
    assert await repo.list(limit=2, offset=2) == newest_first[2:]
    assert await repo.list() == newest_first


async def test_set_parent_execution_id_stamps_the_field() -> None:
    repo = InMemoryExecutionRepository()
    parent = ExecutionId(uuid4())
    child = _state()
    await repo.save(child)

    await repo.set_parent_execution_id(child.execution_id, parent)

    assert (await repo.get(child.execution_id)).parent_execution_id == parent


async def test_set_parent_execution_id_fails_for_an_unknown_execution() -> None:
    repo = InMemoryExecutionRepository()
    with pytest.raises(KeyError):
        await repo.set_parent_execution_id(ExecutionId(uuid4()), ExecutionId(uuid4()))


async def test_execution_save_after_set_parent_execution_id_preserves_it() -> None:
    """A plain `save` (the domain default `parent_execution_id=None`) must not
    erase a parent link a concurrent `set_parent_execution_id` just stamped."""
    repo = InMemoryExecutionRepository()
    parent = ExecutionId(uuid4())
    child = _state(status=ExecutionStatus.PENDING)
    await repo.save(child)
    await repo.set_parent_execution_id(child.execution_id, parent)

    await repo.save(_state(execution_id=child.execution_id, workflow_id=child.workflow_id))

    assert (await repo.get(child.execution_id)).parent_execution_id == parent


async def test_execution_list_filters_by_parent_execution_id() -> None:
    repo = InMemoryExecutionRepository()
    parent = ExecutionId(uuid4())
    child = _state()
    other_child = _state()
    unrelated = _state()
    await repo.save(child)
    await repo.save(other_child)
    await repo.save(unrelated)
    await repo.set_parent_execution_id(child.execution_id, parent)
    await repo.set_parent_execution_id(other_child.execution_id, parent)

    children = await repo.list(parent_execution_id=parent)

    assert {state.execution_id for state in children} == {
        child.execution_id,
        other_child.execution_id,
    }


async def test_execution_event_records_are_bounded_and_report_drops() -> None:
    repo = InMemoryExecutionRepository()
    execution_id = ExecutionId(uuid4())
    records = [{"event_id": str(uuid4()), "kind": f"event.{index}"} for index in range(3)]

    for record in records:
        await repo.append_event_record(execution_id, record, limit=2)

    history = await repo.load_event_records(execution_id)
    assert history.records == tuple(records[1:])
    assert history.dropped == 1


async def test_execution_prune_deletes_terminal_past_before_and_cascades_history() -> None:
    repo = InMemoryExecutionRepository()
    base = datetime(2026, 1, 1, tzinfo=UTC)
    old = _state(status=ExecutionStatus.SUCCEEDED, started_at=base - timedelta(days=40))
    recent = _state(status=ExecutionStatus.SUCCEEDED, started_at=base - timedelta(days=1))
    await repo.save(old)
    await repo.save(recent)
    await repo.append_event_record(old.execution_id, {"kind": "execution.succeeded"}, limit=10)

    deleted = await repo.prune(before=base - timedelta(days=30), keep_latest=None)

    assert deleted == 1
    remaining = {state.execution_id for state in await repo.list()}
    assert remaining == {recent.execution_id}
    history = await repo.load_event_records(old.execution_id)
    assert history.records == ()


async def test_execution_prune_keeps_only_keep_latest() -> None:
    repo = InMemoryExecutionRepository()
    base = datetime(2026, 1, 1, tzinfo=UTC)
    states = [
        _state(status=ExecutionStatus.SUCCEEDED, started_at=base - timedelta(hours=i))
        for i in range(4)
    ]
    for state in states:
        await repo.save(state)

    deleted = await repo.prune(before=None, keep_latest=1)

    assert deleted == 3
    remaining = {state.execution_id for state in await repo.list()}
    assert remaining == {states[0].execution_id}


async def test_execution_prune_never_touches_in_flight_statuses() -> None:
    repo = InMemoryExecutionRepository()
    base = datetime(2026, 1, 1, tzinfo=UTC)
    for status in (ExecutionStatus.PENDING, ExecutionStatus.RUNNING, ExecutionStatus.PAUSED):
        await repo.save(_state(status=status, started_at=base - timedelta(days=100)))

    deleted = await repo.prune(before=base, keep_latest=0)

    assert deleted == 0
    assert len(await repo.list()) == 3


def _checkpoint(
    *, execution_id: ExecutionId | None = None, workflow_id: WorkflowId | None = None
) -> ExecutionCheckpoint:
    state = _state(
        execution_id=execution_id, workflow_id=workflow_id, status=ExecutionStatus.RUNNING
    )
    return ExecutionCheckpoint(
        schema_version=CHECKPOINT_SCHEMA_VERSION,
        workflow_version=1,
        state=state,
    )


async def test_checkpoint_save_and_get_roundtrip() -> None:
    repo = InMemoryCheckpointStore()
    checkpoint = _checkpoint()

    await repo.save(checkpoint)

    assert await repo.get(checkpoint.state.execution_id) is checkpoint


async def test_checkpoint_get_missing_raises_key_error() -> None:
    repo = InMemoryCheckpointStore()

    with pytest.raises(KeyError):
        await repo.get(ExecutionId(uuid4()))


async def test_checkpoint_save_replaces_previous() -> None:
    repo = InMemoryCheckpointStore()
    execution_id = ExecutionId(uuid4())
    # One execution runs one workflow, so both checkpoints must name it.
    workflow_id = WorkflowId(uuid4())
    first = _checkpoint(execution_id=execution_id, workflow_id=workflow_id)
    second = _checkpoint(execution_id=execution_id, workflow_id=workflow_id)

    await repo.save(first)
    await repo.save(second)

    assert await repo.get(execution_id) is second


def _user(*, email: str = "alice@example.com") -> User:
    return User(id=UserId(uuid4()), email=email, roles=frozenset({Role.VIEWER}))


async def test_user_save_and_get_roundtrip() -> None:
    repo = InMemoryUserRepository()
    user = _user()

    await repo.save(user, password_hash="pbkdf2$100000$AA$AA")

    assert await repo.get(user.id) is user


async def test_user_get_missing_raises_key_error() -> None:
    repo = InMemoryUserRepository()

    with pytest.raises(KeyError):
        await repo.get(UserId(uuid4()))


async def test_user_get_by_email_normalizes_and_misses() -> None:
    repo = InMemoryUserRepository()
    user = _user()
    await repo.save(user, password_hash="h")

    assert await repo.get_by_email(" ALICE@EXAMPLE.COM ") is user
    assert await repo.get_by_email("nobody@example.com") is None


async def test_user_credentials_expose_pair() -> None:
    repo = InMemoryUserRepository()
    user = _user()
    await repo.save(user, password_hash="the-hash")

    assert await repo.credentials("alice@example.com") == (user, "the-hash")
    assert await repo.credentials("nobody@example.com") is None


async def test_user_list_returns_insertion_order() -> None:
    repo = InMemoryUserRepository()
    first = _user()
    second = _user(email="bob@example.com")
    await repo.save(first, password_hash="h")
    await repo.save(second, password_hash="h")

    assert await repo.list() == (first, second)


async def test_scheduler_records_successful_execution() -> None:
    async def noop(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    provider = InMemoryWorkflowRepository()
    executions = InMemoryExecutionRepository()
    workflow = _workflow()
    await provider.save(workflow)
    scheduler = Scheduler(
        queue=MemoryJobQueue(),
        provider=provider,
        registry=StubRegistry({"a": noop}),
        executions=executions,
    )
    await scheduler.submit(workflow_id=workflow.id)

    await scheduler.run_one()

    (state,) = await executions.list()
    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.finished_at is not None


async def test_scheduler_records_failed_execution() -> None:
    async def fail(context: NodeContext) -> NodeResult:
        return NodeResult.failure("boom")

    provider = InMemoryWorkflowRepository()
    executions = InMemoryExecutionRepository()
    workflow = _workflow()
    await provider.save(workflow)
    scheduler = Scheduler(
        queue=MemoryJobQueue(),
        provider=provider,
        registry=StubRegistry({"a": fail}),
        executions=executions,
    )
    await scheduler.submit(workflow_id=workflow.id)

    await scheduler.run_one()

    (state,) = await executions.list()
    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert "boom" in state.error.message


def _credential(*, name: str = "github") -> Credential:
    return Credential(
        credential_id=CredentialId(uuid4()),
        name=name,
        credential_type=CredentialType.BEARER,
        payload={"token": "s3cret"},
    )


async def test_credential_save_and_get_roundtrip() -> None:
    repo = InMemoryCredentialRepository()
    credential = _credential()

    await repo.save(credential)

    assert await repo.get(credential.credential_id) is credential


async def test_credential_get_missing_raises_key_error() -> None:
    repo = InMemoryCredentialRepository()

    with pytest.raises(KeyError):
        await repo.get(CredentialId(uuid4()))


async def test_credential_save_replaces_by_id() -> None:
    repo = InMemoryCredentialRepository()
    credential = _credential()
    replacement = Credential(
        credential_id=credential.credential_id,
        name="github-v2",
        credential_type=credential.credential_type,
        payload={"token": "new"},
    )

    await repo.save(credential)
    await repo.save(replacement)

    assert await repo.get(credential.credential_id) is replacement


async def test_credential_delete_removes_and_missing_raises() -> None:
    repo = InMemoryCredentialRepository()
    credential = _credential()
    await repo.save(credential)

    await repo.delete(credential.credential_id)

    assert await repo.list() == ()
    with pytest.raises(KeyError):
        await repo.delete(credential.credential_id)


async def test_credential_list_returns_insertion_order() -> None:
    repo = InMemoryCredentialRepository()
    first = _credential()
    second = _credential(name="slack")
    await repo.save(first)
    await repo.save(second)

    assert await repo.list() == (first, second)


def _oauth_credential(*, access_token: str = "tok-1") -> Credential:
    return Credential(
        credential_id=CredentialId(uuid4()),
        name="google",
        credential_type=CredentialType.OAUTH2_AUTHORIZATION_CODE,
        payload={"access_token": access_token, "refresh_token": "r1"},
    )


async def test_compare_and_swap_payload_applies_when_access_token_matches() -> None:
    repo = InMemoryCredentialRepository()
    credential = _oauth_credential(access_token="tok-1")
    await repo.save(credential)

    applied = await repo.compare_and_swap_payload(
        credential.credential_id,
        expected_access_token="tok-1",
        payload={"access_token": "tok-2"},
        updated_at=datetime.now(UTC),
    )

    assert applied is True
    assert (await repo.get(credential.credential_id)).payload == {"access_token": "tok-2"}


async def test_compare_and_swap_payload_rejected_when_value_moved() -> None:
    repo = InMemoryCredentialRepository()
    credential = _oauth_credential(access_token="tok-1")
    await repo.save(credential)

    applied = await repo.compare_and_swap_payload(
        credential.credential_id,
        expected_access_token="stale-value",
        payload={"access_token": "tok-2"},
        updated_at=datetime.now(UTC),
    )

    assert applied is False
    assert (await repo.get(credential.credential_id)).payload == {
        "access_token": "tok-1",
        "refresh_token": "r1",
    }


async def test_compare_and_swap_payload_rejected_for_unknown_credential() -> None:
    repo = InMemoryCredentialRepository()

    applied = await repo.compare_and_swap_payload(
        CredentialId(uuid4()),
        expected_access_token="anything",
        payload={"token": "new-value"},
        updated_at=datetime.now(UTC),
    )

    assert applied is False


def _audit_event(*, action: AuditAction = AuditAction.LOGIN) -> AuditEvent:
    return AuditEvent(
        audit_id=AuditId(uuid4()),
        actor_id=UserId(uuid4()),
        action=action,
        resource_type="auth",
        outcome=AuditOutcome.SUCCESS,
    )


async def test_audit_list_is_newest_first() -> None:
    repo = InMemoryAuditLogRepository()
    first = _audit_event()
    second = _audit_event()

    await repo.record(first)
    await repo.record(second)

    assert await repo.list() == (second, first)


async def test_audit_list_filters_by_action_actor_and_resource() -> None:
    repo = InMemoryAuditLogRepository()
    login = _audit_event()
    denied = _audit_event(action=AuditAction.ACCESS_DENIED)
    other_actor = _audit_event()
    workflow_denied = AuditEvent(
        audit_id=AuditId(uuid4()),
        actor_id=denied.actor_id,
        action=AuditAction.ACCESS_DENIED,
        resource_type="workflow",
    )
    await repo.record(login)
    await repo.record(denied)
    await repo.record(other_actor)
    await repo.record(workflow_denied)

    by_action = await repo.list(action=AuditAction.ACCESS_DENIED)
    assert by_action == (workflow_denied, denied)

    by_actor = await repo.list(actor_id=denied.actor_id)
    assert by_actor == (workflow_denied, denied)

    by_resource = await repo.list(resource_type="auth", action=AuditAction.ACCESS_DENIED)
    assert by_resource == (denied,)


async def test_audit_list_applies_limit_after_filtering() -> None:
    repo = InMemoryAuditLogRepository()
    actor = UserId(uuid4())
    events = [
        AuditEvent(
            audit_id=AuditId(uuid4()),
            actor_id=actor,
            action=AuditAction.LOGIN,
            resource_type="auth",
        )
        for _ in range(3)
    ]
    foreign = _audit_event()
    for event in events:
        await repo.record(event)
    await repo.record(foreign)

    limited = await repo.list(actor_id=actor, limit=2)

    assert limited == (events[2], events[1])
