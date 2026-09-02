"""End-to-end: a ``core.wait`` mode 'interval' resumes on its own, no caller involved.

Drives the real worker loop and the real ``WaitDeadlineSweeper`` through
``create_app(start_worker=True)`` (see ``test_pause_cancel_integration.py`` for
why this needs the real app rather than a scheduler built by hand): the
sweeper's default poll interval is 5s, so this waits up to ~10s for a 1s
``timeout_seconds`` wait to resolve on its own.
"""

from __future__ import annotations

import asyncio

from httpx import ASGITransport, AsyncClient

from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.main import create_app


async def _poll_status(
    client: AsyncClient, execution_id: str, headers: dict[str, str], *, want: str, attempts: int
) -> str:
    status = "pending"
    for _ in range(attempts):
        response = await client.get(f"/executions/{execution_id}", headers=headers)
        status = response.json()["status"]
        if status == want:
            return status
        await asyncio.sleep(0.1)
    return status


async def test_interval_mode_resumes_on_its_own_with_an_empty_output() -> None:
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
                        "name": "interval-wait",
                        "nodes": [
                            {
                                "id": "w",
                                "node_type": "core.wait",
                                "name": "w",
                                "config": {"mode": "interval", "timeout_seconds": 1},
                            },
                        ],
                        "edges": [],
                    },
                    headers=headers,
                )
            ).json()

            run = (await client.post(f"/workflows/{workflow['id']}/runs", headers=headers)).json()
            execution_id = run["execution_id"]
            assert (
                await _poll_status(client, execution_id, headers, want="paused", attempts=100)
                == "paused"
            )

            final_status = await _poll_status(
                client, execution_id, headers, want="succeeded", attempts=100
            )
            assert final_status == "succeeded", final_status

            final = (await client.get(f"/executions/{execution_id}", headers=headers)).json()
            assert final["trigger"] == "timeout"
