"""End-to-end coverage of durable cancellation.

Drives a real worker loop through ``create_app(start_worker=True)`` with
``ASGITransport`` -- the same rig ``test_pause_cancel_integration.py`` uses --
and cancels a genuinely in-flight execution (a ``core.delay`` node long
enough to still be running when the cancel request lands) from the API. This
exercises the full path the unit tests only cover piecewise: the durable flag
is recorded on the row, and the worker running the job actually stops because
of it.

The execution's own snapshot never reports ``running`` through this route --
the executions store only records ``pending`` on submit and the final
terminal status, matching ``test_worker.py``'s own observation of this
(a snapshot's status is ``pending`` or ``running`` -- whichever the store
happens to hold -- while a job is in flight) -- so this waits on wall-clock
time instead, giving the single background worker's event loop a turn to
claim the job and reach the delay node's sleep before cancelling.
"""

from __future__ import annotations

import asyncio

from httpx import ASGITransport, AsyncClient

from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.main import create_app


async def _poll_terminal(client: AsyncClient, execution_id: str, headers: dict[str, str]) -> str:
    status = "running"
    for _ in range(200):
        response = await client.get(f"/executions/{execution_id}", headers=headers)
        status = response.json()["status"]
        if status not in ("pending", "running"):
            return status
        await asyncio.sleep(0.02)
    return status


async def test_cancelling_a_running_core_delay_run_stops_it_durably() -> None:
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
                        "name": "cancel-durability",
                        "nodes": [
                            {
                                "id": "d",
                                "node_type": "core.delay",
                                "name": "d",
                                "config": {"seconds": 30},
                            }
                        ],
                        "edges": [],
                    },
                    headers=headers,
                )
            ).json()

            run = (await client.post(f"/workflows/{workflow['id']}/runs", headers=headers)).json()
            execution_id = run["execution_id"]
            # Give the background worker a turn to claim the job and reach
            # the delay node's 30-second sleep before cancelling it.
            await asyncio.sleep(0.2)

            cancel_response = await client.post(
                f"/executions/{execution_id}/cancel", headers=headers
            )
            assert cancel_response.status_code == 202, cancel_response.text

            final_status = await _poll_terminal(client, execution_id, headers)
            assert final_status == "cancelled"
