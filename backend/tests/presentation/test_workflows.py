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
        {
            "id": "a",
            "node_type": "core.noop",
            "name": "start",
            "config": {},
            "join_policy": "all",
            "join_threshold": None,
        }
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


async def test_list_workflows_paginates_with_limit_and_offset(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api
    created = []
    for i in range(3):
        response = await client.post(
            "/workflows", json=_workflow_body(f"wf-{i}"), headers=auth_headers
        )
        created.append(response.json())

    first_page = await client.get("/workflows?limit=2", headers=auth_headers)
    assert first_page.status_code == 200
    assert [item["id"] for item in first_page.json()] == [created[0]["id"], created[1]["id"]]

    second_page = await client.get("/workflows?limit=2&offset=2", headers=auth_headers)
    assert second_page.status_code == 200
    assert [item["id"] for item in second_page.json()] == [created[2]["id"]]


async def test_list_workflows_rejects_limit_over_max(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api
    response = await client.get("/workflows?limit=501", headers=auth_headers)
    assert response.status_code == 422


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


async def test_update_workflow_bumps_version(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api
    created = (await client.post("/workflows", json=_workflow_body(), headers=auth_headers)).json()
    workflow_id = created["id"]

    response = await client.put(
        f"/workflows/{workflow_id}",
        json={
            "name": "renamed",
            "description": "updated definition",
            "nodes": [
                {"id": "a", "node_type": "core.noop", "name": "start"},
                {"id": "b", "node_type": "core.noop", "name": "finish"},
            ],
            "edges": [{"id": "ab", "source": "a", "target": "b"}],
            "expected_version": 1,
        },
        headers=auth_headers,
    )

    assert response.status_code == 200
    payload = response.json()
    assert payload["id"] == workflow_id
    assert payload["name"] == "renamed"
    assert payload["version"] == 2
    assert payload["description"] == "updated definition"
    assert len(payload["nodes"]) == 2
    assert len(payload["edges"]) == 1


async def test_update_persists_and_is_returned_by_list(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api
    created = (await client.post("/workflows", json=_workflow_body(), headers=auth_headers)).json()
    workflow_id = created["id"]
    await client.put(
        f"/workflows/{workflow_id}",
        json={**_workflow_body(name="renamed"), "expected_version": 1},
        headers=auth_headers,
    )

    response = await client.get("/workflows", headers=auth_headers)

    assert response.status_code == 200
    assert response.json() == [{"id": workflow_id, "name": "renamed", "version": 2}]


async def test_update_unknown_workflow_returns_404(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.put(
        f"/workflows/{uuid4()}",
        json={**_workflow_body(), "expected_version": 1},
        headers=auth_headers,
    )

    assert response.status_code == 404
    assert response.json()["detail"] == "workflow not found"


async def test_update_rejects_invalid_definition(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api
    created = (await client.post("/workflows", json=_workflow_body(), headers=auth_headers)).json()

    response = await client.put(
        f"/workflows/{created['id']}",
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
            "expected_version": 1,
        },
        headers=auth_headers,
    )

    assert response.status_code == 422
    codes = {issue["code"] for issue in response.json()["detail"]}
    assert "cycle" in codes


async def test_update_rejects_stale_expected_version_without_overwriting(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api
    created = (await client.post("/workflows", json=_workflow_body(), headers=auth_headers)).json()
    workflow_id = created["id"]
    first = await client.put(
        f"/workflows/{workflow_id}",
        json={**_workflow_body(name="winner"), "expected_version": 1},
        headers=auth_headers,
    )

    stale = await client.put(
        f"/workflows/{workflow_id}",
        json={**_workflow_body(name="stale"), "expected_version": 1},
        headers=auth_headers,
    )

    assert first.status_code == 200
    assert stale.status_code == 409
    assert stale.json()["detail"] == {
        "code": "version_mismatch",
        "message": "workflow version changed: expected 1, current version is 2",
        "expected_version": 1,
        "actual_version": 2,
    }
    stored = (await client.get(f"/workflows/{workflow_id}", headers=auth_headers)).json()
    assert stored["name"] == "winner"
    assert stored["version"] == 2


async def test_create_rejects_unregistered_node_before_persistence(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api

    response = await client.post(
        "/workflows",
        json={
            "name": "unknown",
            "nodes": [{"id": "a", "node_type": "missing.node", "name": "missing"}],
            "edges": [],
        },
        headers=auth_headers,
    )

    assert response.status_code == 422
    assert [issue["code"] for issue in response.json()["detail"]] == ["unknown_node_type"]
    assert await app.state.workflows.list() == ()


async def test_create_validates_node_config_against_registry_schema(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.post(
        "/workflows",
        json={
            "name": "bad config",
            "nodes": [
                {
                    "id": "delay",
                    "node_type": "core.delay",
                    "name": "delay",
                    "config": {"seconds": "soon"},
                }
            ],
            "edges": [],
        },
        headers=auth_headers,
    )

    assert response.status_code == 422
    assert {issue["code"] for issue in response.json()["detail"]} == {"invalid_node_config"}


async def test_update_rejects_a_workflow_call_node_naming_its_own_workflow(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    """A direct self-call is refused at save time; a longer cycle (A calls B
    calls A) is instead stopped at run time by the sub-workflow depth limit,
    since static validation alone cannot see it -- see docs/engine.md."""
    _, client = api
    created = (await client.post("/workflows", json=_workflow_body(), headers=auth_headers)).json()
    workflow_id = created["id"]

    response = await client.put(
        f"/workflows/{workflow_id}",
        json={
            "name": "self-caller",
            "nodes": [
                {
                    "id": "call",
                    "node_type": "core.workflow.call",
                    "name": "call",
                    "config": {"workflow_id": workflow_id},
                }
            ],
            "edges": [],
            "expected_version": 1,
        },
        headers=auth_headers,
    )

    assert response.status_code == 422
    assert {issue["code"] for issue in response.json()["detail"]} == {"invalid_node_config"}


async def test_create_validates_conditions_and_named_edge_keys(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.post(
        "/workflows",
        json={
            "name": "bad edge contract",
            "nodes": [
                {"id": "source", "node_type": "core.constant", "name": "source"},
                {"id": "target", "node_type": "core.condition", "name": "target"},
            ],
            "edges": [
                {
                    "id": "edge",
                    "source": "source",
                    "target": "target",
                    "condition": "output.value +",
                    "data_key": "missing",
                    "input_key": "missing",
                }
            ],
        },
        headers=auth_headers,
    )

    assert response.status_code == 422
    assert {issue["code"] for issue in response.json()["detail"]} == {
        "invalid_condition",
        "invalid_data_key",
        "invalid_input_key",
    }


async def test_create_rejects_overlapping_loop_regions_before_persistence(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    app, client = api

    response = await client.post(
        "/workflows",
        json={
            "name": "overlapping loops",
            "nodes": [
                {"id": node_id, "node_type": "core.noop", "name": node_id}
                for node_id in ("a", "b", "c")
            ],
            "edges": [
                {"id": "ab", "source": "a", "target": "b"},
                {"id": "bc", "source": "b", "target": "c"},
                {
                    "id": "ca",
                    "source": "c",
                    "target": "a",
                    "loop": {"max_iterations": 3},
                },
                {
                    "id": "ba",
                    "source": "b",
                    "target": "a",
                    "loop": {"max_iterations": 2},
                },
            ],
        },
        headers=auth_headers,
    )

    assert response.status_code == 422
    assert "overlapping_loop" in {issue["code"] for issue in response.json()["detail"]}
    assert await app.state.workflows.list() == ()


async def test_viewer_cannot_update_workflow(api: tuple[FastAPI, AsyncClient]) -> None:
    app, client = api
    auth = app.state.auth
    admin = await auth.create_user(
        email="update-admin@example.com",
        password="s3cret-password",
        roles=[Role.ADMIN],
    )
    admin_headers = {"Authorization": f"Bearer {auth.issue_token(user_id=admin.id)}"}
    created = (await client.post("/workflows", json=_workflow_body(), headers=admin_headers)).json()
    viewer = await auth.create_user(
        email="update-viewer@example.com",
        password="s3cret-password",
        roles=[Role.VIEWER],
    )
    viewer_headers = {"Authorization": f"Bearer {auth.issue_token(user_id=viewer.id)}"}

    response = await client.put(
        f"/workflows/{created['id']}",
        json={**_workflow_body(name="renamed"), "expected_version": 1},
        headers=viewer_headers,
    )

    assert response.status_code == 403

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


async def test_create_workflow_rejects_self_referential_error_workflow_id(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    """A workflow cannot name itself as its own error workflow.

    The id does not exist yet at creation time, so this can only be exercised
    through an update that points a workflow at itself.
    """
    _, client = api
    created = (await client.post("/workflows", json=_workflow_body(), headers=auth_headers)).json()

    response = await client.put(
        f"/workflows/{created['id']}",
        json={
            **_workflow_body(name="renamed"),
            "expected_version": 1,
            "error_workflow_id": created["id"],
        },
        headers=auth_headers,
    )

    assert response.status_code == 422


async def test_create_workflow_rejects_unknown_error_workflow_id(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api

    response = await client.post(
        "/workflows",
        json={**_workflow_body(), "error_workflow_id": str(uuid4())},
        headers=auth_headers,
    )

    assert response.status_code == 422


async def test_create_workflow_accepts_an_existing_error_workflow_id(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api
    handler = (
        await client.post("/workflows", json=_workflow_body(name="handler"), headers=auth_headers)
    ).json()

    response = await client.post(
        "/workflows",
        json={**_workflow_body(name="main"), "error_workflow_id": handler["id"]},
        headers=auth_headers,
    )

    assert response.status_code == 201
    assert response.json()["error_workflow_id"] == handler["id"]


async def test_delete_refuses_a_workflow_still_named_as_an_error_workflow(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api
    handler = (
        await client.post("/workflows", json=_workflow_body(name="handler"), headers=auth_headers)
    ).json()
    main = (
        await client.post(
            "/workflows",
            json={**_workflow_body(name="main"), "error_workflow_id": handler["id"]},
            headers=auth_headers,
        )
    ).json()

    response = await client.delete(f"/workflows/{handler['id']}", headers=auth_headers)

    assert response.status_code == 409
    assert main["name"] in response.json()["detail"]

    # The referencing workflow is deletable first, then the handler is free.
    await client.delete(f"/workflows/{main['id']}", headers=auth_headers)
    response = await client.delete(f"/workflows/{handler['id']}", headers=auth_headers)
    assert response.status_code == 204


async def test_update_workflow_rejects_unknown_error_workflow_id(
    api: tuple[FastAPI, AsyncClient],
    auth_headers: dict[str, str],
) -> None:
    _, client = api
    created = (await client.post("/workflows", json=_workflow_body(), headers=auth_headers)).json()

    response = await client.put(
        f"/workflows/{created['id']}",
        json={
            **_workflow_body(name="renamed"),
            "expected_version": 1,
            "error_workflow_id": str(uuid4()),
        },
        headers=auth_headers,
    )

    assert response.status_code == 422
