"""Tests for the execution history endpoints."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.domain.checkpoint import CHECKPOINT_SCHEMA_VERSION, ExecutionCheckpoint
from flowforge.domain.execution import (
    ErrorKind,
    ExecutionError,
    ExecutionState,
    ExecutionStatus,
    NodeExecution,
    NodeStatus,
)
from flowforge.domain.identity import Permission, Role
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.presentation.api.executions import RESUME_TOKEN_HEADER

if TYPE_CHECKING:
    from fastapi import FastAPI
    from httpx import AsyncClient

    from flowforge.infrastructure.repositories import (
        InMemoryExecutionRepository,
        InMemoryWorkflowRepository,
    )


def _workflow(*, workflow_id: WorkflowId | None = None) -> Workflow:
    node = Node(id=NodeId("a"), node_type="a", name="start")
    return Workflow.create(
        workflow_id=workflow_id or WorkflowId(uuid4()),
        name="wf",
        nodes=[node],
        edges=[],
    )


def _state(
    *,
    workflow_id: WorkflowId | None = None,
    status: ExecutionStatus = ExecutionStatus.SUCCEEDED,
    error: ExecutionError | None = None,
    workflow_version: int | None = None,
    workflow_snapshot: dict[str, object] | None = None,
    trigger: str = "manual",
    inputs: dict[str, object] | None = None,
) -> ExecutionState:
    return ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=workflow_id or WorkflowId(uuid4()),
        status=status,
        started_at=datetime.now(UTC),
        finished_at=datetime.now(UTC),
        error=error,
        workflow_version=workflow_version,
        workflow_snapshot=workflow_snapshot or {},
        trigger=trigger,
        inputs=inputs or {},
    )


async def test_list_executions_is_empty_by_default(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.get("/executions", headers=auth_headers)

    assert response.status_code == 200
    assert response.json() == []


async def test_list_executions_returns_saved_snapshots(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state()
    await executions.save(state)

    response = await client.get("/executions", headers=auth_headers)

    assert response.status_code == 200
    payload = response.json()
    assert len(payload) == 1
    assert payload[0]["execution_id"] == str(state.execution_id)
    assert payload[0]["workflow_id"] == str(state.workflow_id)
    assert payload[0]["status"] == "succeeded"


async def test_list_executions_filters_by_workflow(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    workflow_id = WorkflowId(uuid4())
    await executions.save(_state(workflow_id=workflow_id))
    await executions.save(_state())

    response = await client.get(f"/executions?workflow_id={workflow_id}", headers=auth_headers)

    assert response.status_code == 200
    assert [item["workflow_id"] for item in response.json()] == [str(workflow_id)]


async def test_list_executions_paginates_newest_first(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    base = datetime.now(UTC)
    states = [replace(_state(), started_at=base.replace(microsecond=i * 1000)) for i in range(3)]
    for state in states:
        await executions.save(state)
    newest_first = sorted(states, key=lambda s: s.started_at, reverse=True)

    first_page = await client.get("/executions?limit=2", headers=auth_headers)
    assert first_page.status_code == 200
    assert [item["execution_id"] for item in first_page.json()] == [
        str(newest_first[0].execution_id),
        str(newest_first[1].execution_id),
    ]

    second_page = await client.get("/executions?limit=2&offset=2", headers=auth_headers)
    assert second_page.status_code == 200
    assert [item["execution_id"] for item in second_page.json()] == [
        str(newest_first[2].execution_id)
    ]


async def test_list_executions_rejects_limit_over_max(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api
    response = await client.get("/executions?limit=501", headers=auth_headers)
    assert response.status_code == 422


async def test_get_execution_returns_snapshot(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(
        status=ExecutionStatus.FAILED,
        error=ExecutionError(kind=ErrorKind.RUNTIME, message="boom"),
        workflow_version=9,
        workflow_snapshot={"name": "historical", "nodes": [{"id": "a"}]},
    )
    await executions.save(state)

    response = await client.get(f"/executions/{state.execution_id}", headers=auth_headers)

    assert response.status_code == 200
    payload = response.json()
    assert payload["execution_id"] == str(state.execution_id)
    assert payload["status"] == "failed"
    assert payload["workflow_version"] == 9
    assert payload["workflow_snapshot"]["name"] == "historical"
    assert payload["error"]["kind"] == "runtime"
    assert payload["error"]["message"] == "boom"


async def test_get_execution_shows_trigger_and_payload(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(trigger="cron", inputs={"order_id": "o-1"})
    await executions.save(state)

    response = await client.get(f"/executions/{state.execution_id}", headers=auth_headers)

    assert response.status_code == 200
    payload = response.json()
    assert payload["trigger"] == "cron"
    assert payload["payload"] == {"order_id": "o-1"}


async def test_get_execution_defaults_trigger_to_manual(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state()
    await executions.save(state)

    response = await client.get(f"/executions/{state.execution_id}", headers=auth_headers)

    payload = response.json()
    assert payload["trigger"] == "manual"
    assert payload["payload"] == {}


async def test_get_unknown_execution_returns_404(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.get(f"/executions/{uuid4()}", headers=auth_headers)

    assert response.status_code == 404


async def test_cancel_execution_routes_request_to_scheduler(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PENDING)
    await executions.save(state)

    class RecordingScheduler:
        def __init__(self) -> None:
            self.cancelled: list[ExecutionId] = []

        async def cancel(self, execution_id: ExecutionId) -> bool:
            self.cancelled.append(execution_id)
            return True

    scheduler = RecordingScheduler()
    app.state.scheduler = scheduler

    response = await client.post(f"/executions/{state.execution_id}/cancel", headers=auth_headers)

    assert response.status_code == 202
    assert scheduler.cancelled == [state.execution_id]


async def test_cancel_execution_rejects_terminal_state(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    finished = _state(status=ExecutionStatus.SUCCEEDED)
    await executions.save(finished)

    finished_response = await client.post(
        f"/executions/{finished.execution_id}/cancel", headers=auth_headers
    )

    assert finished_response.status_code == 409


async def test_cancel_execution_accepts_a_pending_run_not_yet_claimed(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    """A ``pending`` job -- still queued, claimed by no worker yet -- can be
    cancelled durably: the flag is on the row for whichever worker claims the
    job next."""
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    pending = _state(status=ExecutionStatus.PENDING)
    await executions.save(pending)

    class RecordingScheduler:
        async def cancel(self, execution_id: ExecutionId) -> bool:
            return False

    app.state.scheduler = RecordingScheduler()

    pending_response = await client.post(
        f"/executions/{pending.execution_id}/cancel", headers=auth_headers
    )

    assert pending_response.status_code == 202
    cancelled = await executions.get(pending.execution_id)
    assert cancelled.cancel_requested_at is not None


async def test_cancel_execution_is_durable_even_when_no_worker_can_act(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    """A cancel of a ``running`` execution succeeds even when the scheduler's
    fast path can't reach a worker holding the job's claim.

    A cancel request is recorded on the row itself
    (``ExecutionRepository.request_cancel``) before ``scheduler.cancel`` is
    even attempted, so a worker refusing the fast path -- because it does not
    hold the claim, or because the run outlived its visibility window and was
    taken over -- does not make the cancel unfulfillable. The row carries
    ``cancel_requested_at`` so a claim of the job, by this process or another
    replica, can still see it and stop.
    """
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.RUNNING)
    await executions.save(state)

    class RefusingScheduler:
        async def cancel(self, execution_id: ExecutionId) -> bool:
            return False

    app.state.scheduler = RefusingScheduler()

    response = await client.post(f"/executions/{state.execution_id}/cancel", headers=auth_headers)

    assert response.status_code == 202
    cancelled = await executions.get(state.execution_id)
    assert cancelled.cancel_requested_at is not None
    assert cancelled.status is ExecutionStatus.RUNNING


async def test_cancel_a_paused_execution_needs_no_worker(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    """A ``paused`` execution has no active executor to ask cooperatively, so
    cancel is handled entirely here: compare-and-swap the row, mark the
    checkpoint's waiting node cancelled, publish ``execution.cancelled``."""
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PAUSED)
    await executions.save(state)
    waiting_node = NodeExecution(NodeId("wait")).start(1).suspend()
    checkpoint_state = ExecutionState(
        execution_id=state.execution_id,
        workflow_id=state.workflow_id,
        status=ExecutionStatus.PAUSED,
        started_at=state.started_at,
        nodes={NodeId("wait"): waiting_node},
    )
    await app.state.checkpoints.save(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION, workflow_version=1, state=checkpoint_state
        )
    )

    events: list[str] = []

    async def record(event: object) -> None:
        events.append(event.kind)  # type: ignore[attr-defined]

    app.state.bus.subscribe(record)

    response = await client.post(f"/executions/{state.execution_id}/cancel", headers=auth_headers)

    assert response.status_code == 202
    cancelled = await executions.get(state.execution_id)
    assert cancelled.status is ExecutionStatus.CANCELLED
    assert "execution.cancelled" in events

    checkpoint = await app.state.checkpoints.get(state.execution_id)
    assert checkpoint.state.status is ExecutionStatus.CANCELLED
    assert checkpoint.state.nodes[NodeId("wait")].status is NodeStatus.CANCELLED


async def test_a_resume_racing_a_cancel_of_a_paused_execution_gets_409(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PAUSED)
    await executions.save(state)

    cancel_response = await client.post(
        f"/executions/{state.execution_id}/cancel", headers=auth_headers
    )
    assert cancel_response.status_code == 202

    resume_response = await client.post(
        f"/executions/{state.execution_id}/resume", headers=auth_headers
    )

    assert resume_response.status_code == 409
    assert resume_response.json()["detail"]["code"] == "not_paused"


async def test_resume_execution_submits_a_job(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PAUSED)
    await executions.save(state)

    class RecordingScheduler:
        def __init__(self) -> None:
            self.calls: list[dict[str, object]] = []

        async def submit(self, **kwargs: object) -> str:
            self.calls.append(kwargs)
            return "job-1"

    scheduler = RecordingScheduler()
    app.state.scheduler = scheduler

    response = await client.post(
        f"/executions/{state.execution_id}/resume",
        json={"payload": {"decision": "approved"}},
        headers=auth_headers,
    )

    assert response.status_code == 202
    body = response.json()
    assert body == {"execution_id": str(state.execution_id), "job_id": "job-1"}
    assert scheduler.calls == [
        {
            "workflow_id": state.workflow_id,
            "payload": {"decision": "approved"},
            "trigger": "resume",
            "resume_from": state.execution_id,
        }
    ]


async def test_resume_execution_defaults_payload_to_empty(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PAUSED)
    await executions.save(state)

    class RecordingScheduler:
        async def submit(self, **kwargs: object) -> str:
            return "job-1"

    app.state.scheduler = RecordingScheduler()

    response = await client.post(f"/executions/{state.execution_id}/resume", headers=auth_headers)

    assert response.status_code == 202


async def test_resume_unknown_execution_returns_404(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.post(f"/executions/{uuid4()}/resume", headers=auth_headers)

    assert response.status_code == 404


@pytest.mark.parametrize(
    "status",
    [
        ExecutionStatus.PENDING,
        ExecutionStatus.RUNNING,
        ExecutionStatus.SUCCEEDED,
        ExecutionStatus.FAILED,
        ExecutionStatus.CANCELLED,
    ],
)
async def test_resume_rejects_a_non_paused_execution(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
    status: ExecutionStatus,
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=status)
    await executions.save(state)

    response = await client.post(f"/executions/{state.execution_id}/resume", headers=auth_headers)

    assert response.status_code == 409
    assert response.json()["detail"]["code"] == "not_paused"


async def test_second_resume_of_an_already_resumed_run_is_refused(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    """The first resume's job runs and the execution is no longer paused, so a
    second resume request finds it no longer paused and is refused."""
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PAUSED)
    await executions.save(state)

    class RunsTheJobImmediately:
        async def submit(self, **kwargs: object) -> str:
            await executions.save(replace(state, status=ExecutionStatus.SUCCEEDED))
            return "job-1"

    app.state.scheduler = RunsTheJobImmediately()

    first = await client.post(f"/executions/{state.execution_id}/resume", headers=auth_headers)
    second = await client.post(f"/executions/{state.execution_id}/resume", headers=auth_headers)

    assert first.status_code == 202
    assert second.status_code == 409
    assert second.json()["detail"]["code"] == "not_paused"


async def test_concurrent_resumes_only_one_wins(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    """Two ``POST .../resume`` calls before either job is claimed: exactly one
    202. This is the fence for the double-execution bug -- the checkpoint a
    resume applies its payload against does not change until a resume job
    actually runs, so without a live compare-and-swap on the row both
    requests would be accepted."""
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PAUSED)
    await executions.save(state)

    first, second = await asyncio.gather(
        client.post(f"/executions/{state.execution_id}/resume", headers=auth_headers),
        client.post(f"/executions/{state.execution_id}/resume", headers=auth_headers),
    )

    statuses = sorted([first.status_code, second.status_code])
    assert statuses == [202, 409], (
        f"expected exactly one 202 and one 409, got {[first.status_code, second.status_code]}"
    )
    refused = second if first.status_code == 202 else first
    assert refused.json()["detail"]["code"] == "not_paused"


async def test_workflow_executions_lists_history(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    workflow_id = WorkflowId(uuid4())
    workflows: InMemoryWorkflowRepository = app.state.workflows
    await workflows.save(_workflow(workflow_id=workflow_id))
    executions: InMemoryExecutionRepository = app.state.executions
    await executions.save(_state(workflow_id=workflow_id))

    response = await client.get(f"/workflows/{workflow_id}/executions", headers=auth_headers)

    assert response.status_code == 200
    assert len(response.json()) == 1


async def test_workflow_executions_unknown_workflow_returns_404(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.get(f"/workflows/{uuid4()}/executions", headers=auth_headers)

    assert response.status_code == 404


async def test_executions_require_authentication(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await client.get("/executions")

    assert response.status_code == 401


async def test_executions_denied_without_any_role(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    auth = app.state.auth
    user = await auth.create_user(email="nobody@example.com", password="s3cret-password")
    headers = {"Authorization": f"Bearer {auth.issue_token(user_id=user.id)}"}

    response = await client.get("/executions", headers=headers)

    assert response.status_code == 403


async def test_resume_with_valid_token_succeeds_without_a_bearer_token(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    """A caller without a platform login resumes with the header alone."""
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = replace(_state(status=ExecutionStatus.PAUSED), resume_token="tok-valid")
    await executions.save(state)

    response = await client.post(
        f"/executions/{state.execution_id}/resume", headers={RESUME_TOKEN_HEADER: "tok-valid"}
    )

    assert response.status_code == 202


async def test_resume_with_wrong_token_is_refused(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = replace(_state(status=ExecutionStatus.PAUSED), resume_token="tok-correct")
    await executions.save(state)

    response = await client.post(
        f"/executions/{state.execution_id}/resume", headers={RESUME_TOKEN_HEADER: "wrong"}
    )

    assert response.status_code == 401
    still_paused = await executions.get(state.execution_id)
    assert still_paused.status is ExecutionStatus.PAUSED


async def test_resume_with_no_credentials_at_all_is_refused(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = replace(_state(status=ExecutionStatus.PAUSED), resume_token="tok-present")
    await executions.save(state)

    response = await client.post(f"/executions/{state.execution_id}/resume")

    assert response.status_code == 401


async def test_resume_token_is_single_use(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = replace(_state(status=ExecutionStatus.PAUSED), resume_token="tok-once")
    await executions.save(state)
    headers = {RESUME_TOKEN_HEADER: "tok-once"}

    first = await client.post(f"/executions/{state.execution_id}/resume", headers=headers)
    assert first.status_code == 202

    second = await client.post(f"/executions/{state.execution_id}/resume", headers=headers)
    assert second.status_code == 401


async def test_resume_token_is_refused_after_cancel(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = replace(_state(status=ExecutionStatus.PAUSED), resume_token="tok-cancel")
    await executions.save(state)

    admin = app.state.auth
    user = await admin.create_user(
        email="op@example.com", password="s3cret-password", roles=[Role.ADMIN]
    )
    admin_headers = {"Authorization": f"Bearer {admin.issue_token(user_id=user.id)}"}
    cancel = await client.post(f"/executions/{state.execution_id}/cancel", headers=admin_headers)
    assert cancel.status_code == 202

    response = await client.post(
        f"/executions/{state.execution_id}/resume",
        headers={RESUME_TOKEN_HEADER: "tok-cancel"},
    )
    assert response.status_code == 401


async def test_execution_read_shows_resume_token_only_while_paused(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    paused = replace(_state(status=ExecutionStatus.PAUSED), resume_token="tok-visible")
    await executions.save(paused)
    succeeded = _state(status=ExecutionStatus.SUCCEEDED)
    await executions.save(succeeded)

    paused_read = (
        await client.get(f"/executions/{paused.execution_id}", headers=auth_headers)
    ).json()
    assert paused_read["resume_token"] == "tok-visible"
    assert paused_read["resume_url"] == (f"http://test/executions/{paused.execution_id}/resume")

    succeeded_read = (
        await client.get(f"/executions/{succeeded.execution_id}", headers=auth_headers)
    ).json()
    assert succeeded_read["resume_token"] is None
    assert succeeded_read["resume_url"] is None


async def test_execution_read_hides_resume_token_without_execute_permission(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    paused = replace(_state(status=ExecutionStatus.PAUSED), resume_token="tok-secret")
    await executions.save(paused)

    auth = app.state.auth
    viewer = await auth.create_user(
        email="viewer@example.com", password="s3cret-password", roles=[Role.VIEWER]
    )
    viewer_headers = {"Authorization": f"Bearer {auth.issue_token(user_id=viewer.id)}"}

    response = await client.get(f"/executions/{paused.execution_id}", headers=viewer_headers)

    assert response.status_code == 200
    assert response.json()["resume_token"] is None
    assert response.json()["resume_url"] is None


# --- cancel: 404, races, and best-effort checkpoint fix-up ------------------


async def test_cancel_unknown_execution_returns_404(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.post(f"/executions/{uuid4()}/cancel", headers=auth_headers)

    assert response.status_code == 404


class _AlwaysFailTransitionRepo:
    """Wraps a real repository but loses every ``transition`` race."""

    def __init__(self, inner: object) -> None:
        self._inner = inner

    async def transition(self, *args: object, **kwargs: object) -> bool:
        return False

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


async def test_cancel_a_paused_execution_losing_the_cas_race_is_409(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PAUSED)
    await executions.save(state)
    app.state.executions = _AlwaysFailTransitionRepo(executions)

    response = await client.post(f"/executions/{state.execution_id}/cancel", headers=auth_headers)

    assert response.status_code == 409


class _AlwaysFailRequestCancelRepo:
    """Wraps a real repository but always loses the durable-cancel race."""

    def __init__(self, inner: object) -> None:
        self._inner = inner

    async def request_cancel(self, *args: object, **kwargs: object) -> bool:
        return False

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


async def test_cancel_a_running_execution_losing_the_race_is_409(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.RUNNING)
    await executions.save(state)
    app.state.executions = _AlwaysFailRequestCancelRepo(executions)

    response = await client.post(f"/executions/{state.execution_id}/cancel", headers=auth_headers)

    assert response.status_code == 409


async def test_cancel_a_paused_execution_with_no_checkpoint_service_still_succeeds(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PAUSED)
    await executions.save(state)
    app.state.checkpoints = None

    response = await client.post(f"/executions/{state.execution_id}/cancel", headers=auth_headers)

    assert response.status_code == 202
    cancelled = await executions.get(state.execution_id)
    assert cancelled.status is ExecutionStatus.CANCELLED


async def test_cancel_a_paused_execution_with_a_stale_terminal_checkpoint_still_succeeds(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    """The checkpoint can lag the executions row: if it already reflects a
    terminal outcome, transitioning it to ``CANCELLED`` raises
    ``InvalidTransitionError`` -- best-effort fix-up gives up cleanly, and the
    row itself (already the fencing truth) still moves to ``CANCELLED``."""
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PAUSED)
    await executions.save(state)
    stale_checkpoint_state = ExecutionState(
        execution_id=state.execution_id,
        workflow_id=state.workflow_id,
        status=ExecutionStatus.SUCCEEDED,
        started_at=state.started_at,
    )
    await app.state.checkpoints.save(
        ExecutionCheckpoint(
            schema_version=CHECKPOINT_SCHEMA_VERSION,
            workflow_version=1,
            state=stale_checkpoint_state,
        )
    )

    response = await client.post(f"/executions/{state.execution_id}/cancel", headers=auth_headers)

    assert response.status_code == 202
    cancelled = await executions.get(state.execution_id)
    assert cancelled.status is ExecutionStatus.CANCELLED
    checkpoint = await app.state.checkpoints.get(state.execution_id)
    assert checkpoint.state.status is ExecutionStatus.SUCCEEDED


# --- resume form: rate limiting and the waiting-node config lookup ---------


class _AlwaysDenyRateLimiter:
    async def allow(self, key: str, *, limit: int, window_seconds: float) -> bool:
        return False


async def test_resume_form_get_is_rate_limited(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = replace(_state(status=ExecutionStatus.PAUSED), resume_token="tok-rl")
    await executions.save(state)
    app.state.rate_limiter = _AlwaysDenyRateLimiter()

    response = await client.get(
        f"/executions/{state.execution_id}/resume", params={"token": "tok-rl"}
    )

    assert response.status_code == 429


async def test_resume_form_with_no_waiting_node_shows_bare_continue_button(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = replace(_state(status=ExecutionStatus.PAUSED), resume_token="tok-nonode")
    await executions.save(state)

    response = await client.get(
        f"/executions/{state.execution_id}/resume", params={"token": "tok-nonode"}
    )

    assert response.status_code == 200
    assert "<select" not in response.text


async def test_resume_form_with_non_list_snapshot_nodes_shows_bare_continue_button(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.PAUSED,
        started_at=datetime.now(UTC),
        workflow_snapshot={"name": "wf"},  # no "nodes" key at all
        nodes={NodeId("w"): NodeExecution(NodeId("w")).start(1).suspend()},
        resume_token="tok-badsnap",
    )
    await executions.save(state)

    response = await client.get(
        f"/executions/{state.execution_id}/resume", params={"token": "tok-badsnap"}
    )

    assert response.status_code == 200
    assert "<select" not in response.text


async def test_resume_form_with_no_matching_snapshot_node_shows_bare_continue_button(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.PAUSED,
        started_at=datetime.now(UTC),
        workflow_snapshot={"name": "wf", "nodes": [{"id": "other-node"}]},
        nodes={NodeId("w"): NodeExecution(NodeId("w")).start(1).suspend()},
        resume_token="tok-nomatch",
    )
    await executions.save(state)

    response = await client.get(
        f"/executions/{state.execution_id}/resume", params={"token": "tok-nomatch"}
    )

    assert response.status_code == 200
    assert "<select" not in response.text


# --- POST resume: JSON body errors and bearer-token error branches --------


async def test_resume_with_invalid_json_body_is_422(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PAUSED)
    await executions.save(state)

    response = await client.post(
        f"/executions/{state.execution_id}/resume",
        content=b"{not valid json",
        headers={**auth_headers, "content-type": "application/json"},
    )

    assert response.status_code == 422
    assert response.json()["detail"] == "invalid JSON body"


async def test_resume_with_invalid_payload_shape_is_422(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PAUSED)
    await executions.save(state)

    response = await client.post(
        f"/executions/{state.execution_id}/resume",
        json={"payload": "not-an-object"},
        headers=auth_headers,
    )

    assert response.status_code == 422


async def test_resume_with_invalid_bearer_token_is_401(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PAUSED)
    await executions.save(state)

    response = await client.post(
        f"/executions/{state.execution_id}/resume",
        headers={"Authorization": "Bearer garbage-token"},
    )

    assert response.status_code == 401


async def test_resume_with_bearer_token_missing_permission_is_403(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PAUSED)
    await executions.save(state)

    auth = app.state.auth
    viewer = await auth.create_user(
        email="viewer2@example.com", password="s3cret-password", roles=[Role.VIEWER]
    )
    assert not viewer.has_permission(Permission.WORKFLOW_EXECUTE)
    viewer_headers = {"Authorization": f"Bearer {auth.issue_token(user_id=viewer.id)}"}

    response = await client.post(f"/executions/{state.execution_id}/resume", headers=viewer_headers)

    assert response.status_code == 403


class _StaleReadRepo:
    """Always returns a cached snapshot from ``get``, delegating everything else.

    Simulates a resume request racing a second one: both read the same
    (already-stale) ``paused`` snapshot, so both pass the status check, but
    only the first wins the real compare-and-swap in ``transition``.
    """

    def __init__(self, inner: object, cached: ExecutionState) -> None:
        self._inner = inner
        self._cached = cached

    async def get(self, execution_id: ExecutionId) -> ExecutionState:
        return self._cached

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


async def test_resume_racing_a_stale_read_loses_the_transition_cas(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api
    executions: InMemoryExecutionRepository = app.state.executions
    state = _state(status=ExecutionStatus.PAUSED)
    await executions.save(state)
    app.state.executions = _StaleReadRepo(executions, state)

    first = await client.post(f"/executions/{state.execution_id}/resume", headers=auth_headers)
    second = await client.post(f"/executions/{state.execution_id}/resume", headers=auth_headers)

    assert first.status_code == 202
    assert second.status_code == 409
    assert second.json()["detail"]["code"] == "not_paused"
