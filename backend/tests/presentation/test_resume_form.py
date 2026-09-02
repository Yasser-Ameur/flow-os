"""Tests for the unauthenticated wait-resume form (n8n's "form submitted" mode).

``GET /executions/{execution_id}/resume`` renders a self-contained HTML page;
``POST /executions/{execution_id}/resume`` accepts what that page's form
submits, alongside the existing JSON contract.
"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from httpx import ASGITransport, AsyncClient

from flowforge.domain.execution import (
    ExecutionState,
    ExecutionStatus,
    NodeExecution,
)
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.api.executions import RESUME_TOKEN_HEADER
from flowforge.presentation.main import create_app

if TYPE_CHECKING:
    from fastapi import FastAPI

_FORM = {
    "title": "Approve this run?",
    "fields": [
        {
            "key": "decision",
            "label": "Decision",
            "type": "select",
            "required": True,
            "options": ["approve", "reject"],
        },
        {"key": "notes", "label": "Notes", "type": "textarea", "required": False},
        {"key": "score", "label": "Score", "type": "number", "required": True},
        {"key": "signed_off", "label": "Signed off", "type": "boolean", "required": False},
    ],
}


def _paused_state(
    *,
    reason: str | None = "approval needed",
    form: dict[str, object] | None = _FORM,
    resume_token: str = "tok-form",
    workflow_name: str = "Approval Flow",
) -> ExecutionState:
    config: dict[str, object] = {}
    if reason is not None:
        config["reason"] = reason
    if form is not None:
        config["form"] = form
    return ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=WorkflowId(uuid4()),
        status=ExecutionStatus.PAUSED,
        started_at=datetime.now(UTC),
        workflow_snapshot={
            "id": str(uuid4()),
            "name": workflow_name,
            "nodes": [{"id": "w", "node_type": "core.wait", "name": "w", "config": config}],
        },
        nodes={NodeId("w"): NodeExecution(NodeId("w")).start(1).suspend()},
        resume_token=resume_token,
    )


async def test_get_renders_fields_with_the_right_input_types(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    state = _paused_state()
    await app.state.executions.save(state)

    response = await client.get(
        f"/executions/{state.execution_id}/resume", params={"token": "tok-form"}
    )

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    body = response.text
    assert "Approve this run?" in body
    assert "approval needed" in body
    assert '<select id="wait-form-decision"' in body
    assert '<option value="approve">approve</option>' in body
    assert "<textarea" in body
    assert 'type="number"' in body
    assert 'type="checkbox"' in body
    assert 'value="tok-form"' in body


async def test_get_escapes_a_hostile_reason_string(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    hostile = "<script>alert('x')</script>"
    state = _paused_state(reason=hostile, form=None)
    await app.state.executions.save(state)

    response = await client.get(
        f"/executions/{state.execution_id}/resume", params={"token": "tok-form"}
    )

    assert response.status_code == 200
    assert "<script>" not in response.text
    assert "&lt;script&gt;" in response.text


async def test_get_with_no_form_renders_a_bare_continue_button(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    state = _paused_state(form=None)
    await app.state.executions.save(state)

    response = await client.get(
        f"/executions/{state.execution_id}/resume", params={"token": "tok-form"}
    )

    assert response.status_code == 200
    assert "<button" in response.text
    assert "Continue" in response.text
    assert "<select" not in response.text
    assert "<textarea" not in response.text


async def test_get_with_wrong_token_is_401(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    state = _paused_state()
    await app.state.executions.save(state)

    response = await client.get(
        f"/executions/{state.execution_id}/resume", params={"token": "wrong"}
    )

    assert response.status_code == 401
    assert response.headers["content-type"].startswith("text/html")


async def test_get_with_no_token_is_401(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    state = _paused_state()
    await app.state.executions.save(state)

    response = await client.get(f"/executions/{state.execution_id}/resume")

    assert response.status_code == 401


async def test_get_unknown_execution_is_404(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await client.get(f"/executions/{uuid4()}/resume", params={"token": "x"})

    assert response.status_code == 404
    assert response.headers["content-type"].startswith("text/html")


async def test_get_on_a_run_that_already_continued_says_so(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    state = _paused_state()
    await app.state.executions.save(state)
    # The token is only valid while the row is genuinely paused; a resumed
    # execution has already cleared it, mirroring the POST route.
    await app.state.executions.save(replace(state, status=ExecutionStatus.SUCCEEDED))

    response = await client.get(
        f"/executions/{state.execution_id}/resume", params={"token": "tok-form"}
    )

    assert response.status_code in (401, 409)


async def test_post_form_required_field_missing_re_renders_with_422(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    state = _paused_state()
    await app.state.executions.save(state)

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
        data={"token": "tok-form", "decision": "", "score": "9"},
    )

    assert response.status_code == 422
    assert response.headers["content-type"].startswith("text/html")
    assert "required" in response.text.lower()
    assert scheduler.calls == []
    still_paused = await app.state.executions.get(state.execution_id)
    assert still_paused.status is ExecutionStatus.PAUSED


async def test_post_form_bad_number_re_renders_with_422(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    state = _paused_state()
    await app.state.executions.save(state)

    response = await client.post(
        f"/executions/{state.execution_id}/resume",
        data={"token": "tok-form", "decision": "approve", "score": "not-a-number"},
    )

    assert response.status_code == 422
    assert "number" in response.text.lower()
    still_paused = await app.state.executions.get(state.execution_id)
    assert still_paused.status is ExecutionStatus.PAUSED


async def test_post_form_with_wrong_token_is_401(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    state = _paused_state()
    await app.state.executions.save(state)

    response = await client.post(
        f"/executions/{state.execution_id}/resume",
        data={"token": "wrong", "decision": "approve", "score": "1"},
    )

    assert response.status_code == 401


async def test_post_form_coerces_types_and_resumes_the_run(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    state = _paused_state()
    await app.state.executions.save(state)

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
        data={
            "token": "tok-form",
            "decision": "approve",
            "notes": "looks fine",
            "score": "9.5",
            "signed_off": "on",
        },
    )

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    assert "continues" in response.text.lower()
    assert len(scheduler.calls) == 1
    payload = scheduler.calls[0]["payload"]
    assert payload == {
        "decision": "approve",
        "notes": "looks fine",
        "score": 9.5,
        "signed_off": True,
    }
    assert isinstance(payload["score"], float)
    assert payload["signed_off"] is True


async def test_post_form_unchecked_boolean_coerces_to_false(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    state = _paused_state()
    await app.state.executions.save(state)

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
        data={"token": "tok-form", "decision": "reject", "score": "0"},
    )

    assert response.status_code == 200
    assert scheduler.calls[0]["payload"]["signed_off"] is False


async def test_post_form_with_no_form_configured_resumes_with_empty_payload(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    state = _paused_state(form=None)
    await app.state.executions.save(state)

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
        data={"token": "tok-form"},
    )

    assert response.status_code == 200
    assert scheduler.calls[0]["payload"] == {}


async def test_json_resume_path_is_unchanged(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    """The JSON contract stays byte-identical alongside the new form branch."""
    app, client = api
    state = _paused_state(form=None)
    await app.state.executions.save(state)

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
    assert response.headers["content-type"].startswith("application/json")
    assert response.json() == {"execution_id": str(state.execution_id), "job_id": "job-1"}
    assert scheduler.calls == [
        {
            "workflow_id": state.workflow_id,
            "payload": {"decision": "approved"},
            "trigger": "resume",
            "resume_from": state.execution_id,
        }
    ]


async def test_json_resume_via_token_header_is_unchanged(
    api: tuple[FastAPI, AsyncClient],
) -> None:
    app, client = api
    state = _paused_state(form=None)
    await app.state.executions.save(state)

    response = await client.post(
        f"/executions/{state.execution_id}/resume", headers={RESUME_TOKEN_HEADER: "tok-form"}
    )

    assert response.status_code == 202
    assert response.json() == {
        "execution_id": str(state.execution_id),
        "job_id": response.json()["job_id"],
    }


async def _poll_status(client: AsyncClient, execution_id: str, headers: dict[str, str]) -> str:
    status = "pending"
    for _ in range(200):
        response = await client.get(f"/executions/{execution_id}", headers=headers)
        status = response.json()["status"]
        if status in ("paused", "succeeded", "failed"):
            return status
        await asyncio.sleep(0.05)
    return status


async def test_form_submission_resumes_a_real_run_with_the_coerced_payload() -> None:
    """End-to-end: a browser opens the rendered form, submits it, and the run
    continues with the payload as the wait node's output -- through the real
    worker loop, not a stubbed scheduler."""
    app = create_app(
        start_worker=True, hasher=Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)
    )
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            await client.post(
                "/auth/bootstrap",
                json={"email": "admin@example.com", "password": "s3cret-password"},
            )
            login = await client.post(
                "/auth/login",
                json={"email": "admin@example.com", "password": "s3cret-password"},
            )
            headers = {"Authorization": f"Bearer {login.json()['token']}"}

            workflow = (
                await client.post(
                    "/workflows",
                    json={
                        "name": "approval",
                        "nodes": [
                            {
                                "id": "c",
                                "node_type": "core.constant",
                                "name": "c",
                                "config": {"value": {"seed": 1}},
                            },
                            {
                                "id": "w",
                                "node_type": "core.wait",
                                "name": "w",
                                "config": {"reason": "needs approval", "form": _FORM},
                            },
                            {
                                "id": "s",
                                "node_type": "core.set",
                                "name": "s",
                                "config": {"fields": {}},
                            },
                        ],
                        "edges": [
                            {"id": "e1", "source": "c", "target": "w"},
                            {"id": "e2", "source": "w", "target": "s"},
                        ],
                    },
                    headers=headers,
                )
            ).json()

            run = (await client.post(f"/workflows/{workflow['id']}/runs", headers=headers)).json()
            execution_id = run["execution_id"]
            assert await _poll_status(client, execution_id, headers) == "paused"

            snapshot = (await client.get(f"/executions/{execution_id}", headers=headers)).json()
            token = snapshot["resume_token"]
            assert token
            assert (
                snapshot["resume_form_url"]
                == f"http://test/executions/{execution_id}/resume?token={token}"
            )

            form_page = await client.get(
                f"/executions/{execution_id}/resume", params={"token": token}
            )
            assert form_page.status_code == 200
            assert "needs approval" in form_page.text

            # The human without a platform login submits the rendered form --
            # no Authorization header at all.
            submit = await AsyncClient(transport=transport, base_url="http://test").post(
                f"/executions/{execution_id}/resume",
                data={
                    "token": token,
                    "decision": "approve",
                    "notes": "ship it",
                    "score": "8",
                    "signed_off": "on",
                },
            )
            assert submit.status_code == 200, submit.text
            assert "continues" in submit.text.lower()

            assert await _poll_status(client, execution_id, headers) == "succeeded"
            final = await app.state.executions.get(ExecutionId(UUID(execution_id)))
            assert final.nodes["s"].output == {
                "decision": "approve",
                "notes": "ship it",
                "score": 8.0,
                "signed_off": True,
            }
            assert isinstance(final.nodes["s"].output["score"], float)
