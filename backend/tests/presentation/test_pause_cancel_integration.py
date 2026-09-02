"""End-to-end reproduction of a cancel-of-a-paused-run checkpoint bug.

Regression test for a live-reproduced bug: cancelling a genuinely paused
execution raised instead of answering ``202``, because
``_cancel_paused_checkpoint`` wrote the checkpoint's cancelled state back with
the *envelope's own* ``schedule_sequence`` -- which can lag the checkpoint
store's ordering mark, since ``mark_sequence`` bumps that mark on every
published event between full checkpoint saves. Both checkpoint stores refuse
a save that would move the mark backwards, so the cancel route's own
best-effort checkpoint update crashed the request instead of degrading
quietly.

This drives the real worker loop through ``create_app(start_worker=True)``
with the real in-memory checkpoint store (no stub), because the bug only
reproduces once actual node events have bumped the ordering mark past what
the last full checkpoint envelope recorded.
"""

from __future__ import annotations

import asyncio

from httpx import ASGITransport, AsyncClient

from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.main import create_app


async def _poll_status(client: AsyncClient, execution_id: str, headers: dict[str, str]) -> str:
    status = "pending"
    for _ in range(200):
        response = await client.get(f"/executions/{execution_id}", headers=headers)
        status = response.json()["status"]
        if status == "paused":
            return status
        await asyncio.sleep(0.05)
    return status


async def test_cancelling_a_paused_run_succeeds_with_the_real_checkpoint_store() -> None:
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
                        "name": "pause-cancel",
                        "nodes": [
                            {
                                "id": "c",
                                "node_type": "core.constant",
                                "name": "c",
                                "config": {"value": {"seed": 1}},
                            },
                            {"id": "w", "node_type": "core.wait", "name": "w", "config": {}},
                            {
                                "id": "t",
                                "node_type": "core.template",
                                "name": "t",
                                "config": {"template": "decision is $decision"},
                            },
                        ],
                        "edges": [
                            {"id": "e1", "source": "c", "target": "w"},
                            {"id": "e2", "source": "w", "target": "t"},
                        ],
                    },
                    headers=headers,
                )
            ).json()

            run = (await client.post(f"/workflows/{workflow['id']}/runs", headers=headers)).json()
            execution_id = run["execution_id"]
            assert await _poll_status(client, execution_id, headers) == "paused"

            cancel_response = await client.post(
                f"/executions/{execution_id}/cancel", headers=headers
            )
            assert cancel_response.status_code == 202, cancel_response.text

            after_cancel = (await client.get(f"/executions/{execution_id}", headers=headers)).json()
            assert after_cancel["status"] == "cancelled"

            resume_response = await client.post(
                f"/executions/{execution_id}/resume",
                json={"payload": {"decision": "yes"}},
                headers=headers,
            )
            assert resume_response.status_code == 409
            assert resume_response.json()["detail"]["code"] == "not_paused"
