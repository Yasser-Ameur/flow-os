"""End-to-end reproduction of the error-workflow recursion guard.

Regression test for a live-reproduced bug: a job submitted without an
``execution_id`` (an internally triggered error-workflow run) had no
executions-store row until it finished, so ``ErrorWorkflowTrigger``'s
recursion guard -- which reads the failed run's own ``trigger`` from that
store -- saw the default ``"manual"`` instead of ``"error"`` and cascaded a
second time. This drives the real worker loop through ``create_app`` end to
end (no stubbed scheduler) because the bug only reproduces when
``execution.failed`` is published *before* the final snapshot is saved, which
only happens with the real executor and the real event bus.
"""

from __future__ import annotations

import asyncio

from httpx import ASGITransport, AsyncClient

from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.main import create_app


def _workflow_body(
    name: str, nodes: list[dict[str, object]], *, error_workflow_id: str | None = None
) -> dict[str, object]:
    body: dict[str, object] = {"name": name, "nodes": nodes, "edges": []}
    if error_workflow_id is not None:
        body["error_workflow_id"] = error_workflow_id
    return body


async def _poll_terminal(client: AsyncClient, execution_id: str, headers: dict[str, str]) -> str:
    status = "pending"
    for _ in range(100):
        response = await client.get(f"/executions/{execution_id}", headers=headers)
        status = response.json()["status"]
        if status in ("failed", "succeeded", "cancelled"):
            return status
        await asyncio.sleep(0.05)
    return status


async def test_error_workflow_recursion_guard_holds_through_a_real_worker() -> None:
    """H (error_workflow_id=F) fails, F (error_workflow_id=E) fails as the
    error handler, and F's own failure must NOT cascade to E a second time.
    """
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

            e = (
                await client.post(
                    "/workflows",
                    json=_workflow_body("E", [{"id": "n", "node_type": "core.noop", "name": "n"}]),
                    headers=headers,
                )
            ).json()
            f = (
                await client.post(
                    "/workflows",
                    json=_workflow_body(
                        "F",
                        [
                            {
                                "id": "f",
                                "node_type": "core.fail",
                                "name": "f",
                                "config": {"message": "boom-F"},
                            }
                        ],
                        error_workflow_id=e["id"],
                    ),
                    headers=headers,
                )
            ).json()
            h = (
                await client.post(
                    "/workflows",
                    json=_workflow_body(
                        "H",
                        [
                            {
                                "id": "h",
                                "node_type": "core.fail",
                                "name": "h",
                                "config": {"message": "boom-H"},
                            }
                        ],
                        error_workflow_id=f["id"],
                    ),
                    headers=headers,
                )
            ).json()

            # Run F directly first: F's own trigger is "manual", so it must
            # legitimately fire E once.
            run = (await client.post(f"/workflows/{f['id']}/runs", headers=headers)).json()
            assert await _poll_terminal(client, run["execution_id"], headers) == "failed"

            # Run H: H fails, submits F (trigger="error"), F fails again --
            # and this second F failure must NOT submit E a second time.
            run = (await client.post(f"/workflows/{h['id']}/runs", headers=headers)).json()
            assert await _poll_terminal(client, run["execution_id"], headers) == "failed"

            # Give the second F run (submitted asynchronously by the error
            # trigger) and any incorrect cascade from it time to settle.
            f_executions: list[dict[str, object]] = []
            for _ in range(100):
                f_executions = (
                    await client.get(f"/executions?workflow_id={f['id']}", headers=headers)
                ).json()
                if len(f_executions) >= 2:
                    break
                await asyncio.sleep(0.05)
            assert len(f_executions) == 2
            await asyncio.sleep(0.5)  # let a wrongly-submitted second E job get claimed too

            e_executions = (
                await client.get(f"/executions?workflow_id={e['id']}", headers=headers)
            ).json()
            assert len(e_executions) == 1, (
                f"expected E to run exactly once, got {len(e_executions)}: {e_executions}"
            )
            assert e_executions[0]["trigger"] == "error"
