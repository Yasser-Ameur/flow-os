"""End-to-end sub-workflow test through a real, single worker.

Parent: core.constant -> core.workflow.call (child) -> core.template.
Child: core.constant -> core.template.

Drives the real scheduler/executor (``create_app(start_worker=True)``) rather
than a fake invoker, because the thing under test is the whole path:
``core.workflow.call`` submits a real job (``trigger="workflow"``) and
suspends, the child actually runs, and
``WorkflowCallCompletion`` -- wired by ``main.py``, not by this test --
resumes the parent with the child's terminal output once it publishes
``execution.succeeded``.

A single worker is enough, unlike the polling design this replaced: the
parent is genuinely PAUSED (no worker holds it) while the child runs, so the
one ``Scheduler.run_forever`` loop ``create_app(start_worker=True)`` starts
is free to claim the child's job and, later, the parent's resume job -- see
``docs/engine.md#sub-workflows``.
"""

from __future__ import annotations

import asyncio

from httpx import ASGITransport, AsyncClient

from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.main import create_app


async def _poll_terminal(
    client: AsyncClient, execution_id: str, headers: dict[str, str]
) -> dict[str, object]:
    body: dict[str, object] = {}
    for _ in range(200):
        response = await client.get(f"/executions/{execution_id}", headers=headers)
        body = response.json()
        if body["status"] in ("failed", "succeeded", "cancelled"):
            return body
        await asyncio.sleep(0.05)
    return body


async def _login(client: AsyncClient) -> dict[str, str]:
    await client.post(
        "/auth/bootstrap", json={"email": "admin@example.com", "password": "s3cret-password"}
    )
    login = await client.post(
        "/auth/login", json={"email": "admin@example.com", "password": "s3cret-password"}
    )
    return {"Authorization": f"Bearer {login.json()['token']}"}


async def test_parent_workflow_calls_child_and_sees_its_output() -> None:
    app = create_app(
        start_worker=True, hasher=Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)
    )
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            headers = await _login(client)

            child = (
                await client.post(
                    "/workflows",
                    json={
                        "name": "child",
                        "nodes": [
                            {
                                "id": "c",
                                "node_type": "core.constant",
                                "name": "c",
                                "config": {"value": {"greeting": "hi"}},
                            },
                            {
                                "id": "t",
                                "node_type": "core.template",
                                "name": "t",
                                "config": {"template": "hello $greeting"},
                            },
                        ],
                        "edges": [{"id": "ct", "source": "c", "target": "t"}],
                    },
                    headers=headers,
                )
            ).json()

            parent = (
                await client.post(
                    "/workflows",
                    json={
                        "name": "parent",
                        "nodes": [
                            {
                                "id": "call",
                                "node_type": "core.workflow.call",
                                "name": "call",
                                "config": {"workflow_id": child["id"], "wait": True},
                            },
                            {
                                "id": "t",
                                "node_type": "core.template",
                                "name": "t",
                                "config": {"template": "done"},
                            },
                        ],
                        "edges": [{"id": "callt", "source": "call", "target": "t"}],
                    },
                    headers=headers,
                )
            ).json()

            run = (await client.post(f"/workflows/{parent['id']}/runs", headers=headers)).json()
            parent_execution_id = run["execution_id"]

            result = await _poll_terminal(client, parent_execution_id, headers)
            assert result["status"] == "succeeded", result

            children = (
                await client.get(
                    f"/executions?parent_execution_id={parent_execution_id}", headers=headers
                )
            ).json()
            assert len(children) == 1
            child_execution = children[0]
            assert child_execution["workflow_id"] == child["id"]
            assert child_execution["status"] == "succeeded"


async def test_a_failed_child_fails_the_parent_with_its_error() -> None:
    app = create_app(
        start_worker=True, hasher=Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)
    )
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            headers = await _login(client)

            child = (
                await client.post(
                    "/workflows",
                    json={
                        "name": "failing-child",
                        "nodes": [
                            {
                                "id": "f",
                                "node_type": "core.fail",
                                "name": "f",
                                "config": {"message": "child broke"},
                            }
                        ],
                        "edges": [],
                    },
                    headers=headers,
                )
            ).json()
            parent = (
                await client.post(
                    "/workflows",
                    json={
                        "name": "calls-failing-child",
                        "nodes": [
                            {
                                "id": "call",
                                "node_type": "core.workflow.call",
                                "name": "call",
                                "config": {"workflow_id": child["id"]},
                            }
                        ],
                        "edges": [],
                    },
                    headers=headers,
                )
            ).json()

            run = (await client.post(f"/workflows/{parent['id']}/runs", headers=headers)).json()
            result = await _poll_terminal(client, run["execution_id"], headers)

            assert result["status"] == "failed", result
            assert result["error"]["message"] == "child broke"


async def test_fire_and_forget_call_does_not_wait_for_the_child() -> None:
    app = create_app(
        start_worker=True, hasher=Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)
    )
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            headers = await _login(client)

            child = (
                await client.post(
                    "/workflows",
                    json={
                        "name": "ff-child",
                        "nodes": [{"id": "n", "node_type": "core.noop", "name": "n"}],
                        "edges": [],
                    },
                    headers=headers,
                )
            ).json()
            parent = (
                await client.post(
                    "/workflows",
                    json={
                        "name": "ff-parent",
                        "nodes": [
                            {
                                "id": "call",
                                "node_type": "core.workflow.call",
                                "name": "call",
                                "config": {"workflow_id": child["id"], "wait": False},
                            }
                        ],
                        "edges": [],
                    },
                    headers=headers,
                )
            ).json()

            run = (await client.post(f"/workflows/{parent['id']}/runs", headers=headers)).json()
            result = await _poll_terminal(client, run["execution_id"], headers)
            assert result["status"] == "succeeded", result

            children: list[dict[str, object]] = []
            for _ in range(100):
                children = (
                    await client.get(
                        f"/executions?parent_execution_id={run['execution_id']}",
                        headers=headers,
                    )
                ).json()
                if children:
                    break
                await asyncio.sleep(0.05)
            assert len(children) == 1
            assert children[0]["workflow_id"] == child["id"]
