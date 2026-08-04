"""Tests for the workflow CRUD endpoints."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.domain.identity import Role

if TYPE_CHECKING:
    from fastapi import FastAPI
    from httpx import AsyncClient


def _workflow_body(name: str = "demo") -> dict[str, object]:
    """A minimal valid workflow definition."""
    return {
        "name": name,
        "nodes": [
            {"id": "a", "node_type": "core.noop", "name": "start"},
        ],
        "edges": [],
    }


async def test_create_workflow_returns_201_with_snapshot(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.post("/workflows", json=_workflow_body(), headers=auth_headers)

    assert response.status_code == 201
    payload = response.json()
    assert payload["name"] == "demo"
    assert payload["version"] == 1
    assert payload["nodes"] == [
        {"id": "a", "node_type": "core.noop", "name": "start", "config": {}}
    ]
    assert payload["edges"] == []


async def test_create_workflow_rejects_invalid_definition(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.post(
        "/workflows",
        json={
            "name": "broken",
            "nodes": [
                {"id": "a", "node_type": "a", "name": "start"},
                {"id": "b", "node_type": "b", "name": "finish"},
            ],
            "edges": [
                {"id": "ab", "source": "a", "target": "b"},
                {"id": "ba", "source": "b", "target": "a"},
            ],
        },
        headers=auth_headers,
    )

    assert response.status_code == 422
    codes = {issue["code"] for issue in response.json()["detail"]}
    assert "cycle" in codes


async def test_list_workflows_returns_created(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api
    created = (await client.post("/workflows", json=_workflow_body(), headers=auth_headers)).json()

    response = await client.get("/workflows", headers=auth_headers)

    assert response.status_code == 200
    assert response.json() == [{"id": created["id"], "name": "demo", "version": 1}]


async def test_get_workflow_returns_full_definition(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api
    created = (await client.post("/workflows", json=_workflow_body(), headers=auth_headers)).json()

    response = await client.get(f"/workflows/{created['id']}", headers=auth_headers)

    assert response.status_code == 200
    payload = response.json()
    assert payload["id"] == created["id"]
    assert payload["name"] == "demo"


async def test_get_unknown_workflow_returns_404(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.get(f"/workflows/{uuid4()}", headers=auth_headers)

    assert response.status_code == 404
    assert response.json()["detail"] == "workflow not found"


async def test_get_workflow_with_malformed_id_returns_422(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.get("/workflows/not-a-uuid", headers=auth_headers)

    assert response.status_code == 422


async def test_delete_workflow_returns_204_then_404(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api
    created = (await client.post("/workflows", json=_workflow_body(), headers=auth_headers)).json()
    workflow_id = created["id"]

    response = await client.delete(f"/workflows/{workflow_id}", headers=auth_headers)

    assert response.status_code == 204
    assert (await client.get(f"/workflows/{workflow_id}", headers=auth_headers)).status_code == 404


async def test_delete_unknown_workflow_returns_404(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.delete(f"/workflows/{uuid4()}", headers=auth_headers)

    assert response.status_code == 404


async def test_workflows_require_authentication(api: tuple[FastAPI, AsyncClient]) -> None:
    _, client = api

    response = await client.get("/workflows")

    assert response.status_code == 401


async def test_viewer_cannot_create_workflow(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    auth = app.state.auth
    viewer = await auth.create_user(
        email="viewer@example.com",
        password="s3cret-password",
        roles=[Role.VIEWER],
    )
    headers = {"Authorization": f"Bearer {auth.issue_token(user_id=viewer.id)}"}

    response = await client.post("/workflows", json=_workflow_body(), headers=headers)

    assert response.status_code == 403
