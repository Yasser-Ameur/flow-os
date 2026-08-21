"""Tests for the node registry endpoints."""

from __future__ import annotations

from typing import TYPE_CHECKING

from httpx import ASGITransport, AsyncClient

from flowforge.domain.identity import Role
from flowforge.infrastructure import registry as registry_module
from flowforge.infrastructure.registry import EntryPointNodeRegistry
from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.main import create_app
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult

if TYPE_CHECKING:
    import pytest
    from fastapi import FastAPI

    from flowforge.application.auth import AuthService

_DEFAULT_GROUP = "flowforge.nodes"


class _FakeDistribution:
    def __init__(self, name: str) -> None:
        self.name = name


class _FakeEntryPoint:
    def __init__(self, name: str, node_cls: type[BaseNode], group: str = _DEFAULT_GROUP) -> None:
        self.name = name
        self.group = group
        self.dist = _FakeDistribution("core-dist")
        self._node_cls = node_cls

    def load(self) -> type[BaseNode]:
        return self._node_cls


class _FakeEntryPoints:
    def __init__(self, entries: list[_FakeEntryPoint]) -> None:
        self._entries = entries

    def select(self, *, group: str) -> _FakeEntryPoints:
        return _FakeEntryPoints([entry for entry in self._entries if entry.group == group])

    def __iter__(self):
        return iter(self._entries)


class EmailNode(BaseNode):
    manifest = NodeManifest(
        node_type="core.email",
        display_name="Send email",
        description="Delivers an email message.",
        category="core",
        icon="mail",
        version="2.1.0",
        input_keys=("to", "subject"),
        output_keys=("sent",),
        config_schema={"smtp_host": {"type": "string"}},
    )

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success()


class SleepNode(BaseNode):
    manifest = NodeManifest(node_type="core.sleep", display_name="Sleep", category="utility")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success()


def _registry(
    monkeypatch: pytest.MonkeyPatch,
    entries: list[_FakeEntryPoint],
) -> EntryPointNodeRegistry:
    monkeypatch.setattr(registry_module, "entry_points", lambda: _FakeEntryPoints(entries))
    return EntryPointNodeRegistry()


def _client(app: FastAPI) -> AsyncClient:
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


async def _admin_headers(app: FastAPI) -> dict[str, str]:
    auth: AuthService = app.state.auth
    user = await auth.create_user(
        email="admin@example.com",
        password="s3cret-password",
        roles=[Role.ADMIN],
    )
    return {"Authorization": f"Bearer {auth.issue_token(user_id=user.id)}"}


def _hasher() -> Argon2PasswordHasher:
    return Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)


async def test_list_nodes_returns_manifests(monkeypatch: pytest.MonkeyPatch) -> None:
    registry = _registry(
        monkeypatch,
        [_FakeEntryPoint("email", EmailNode), _FakeEntryPoint("sleep", SleepNode)],
    )
    app = create_app(registry=registry, hasher=_hasher())
    headers = await _admin_headers(app)

    async with _client(app) as client:
        response = await client.get("/nodes", headers=headers)

    assert response.status_code == 200
    payload = response.json()
    assert {node["node_type"] for node in payload} == {"core.email", "core.sleep"}
    email = next(node for node in payload if node["node_type"] == "core.email")
    assert email["display_name"] == "Send email"
    assert email["description"] == "Delivers an email message."
    assert email["category"] == "core"
    assert email["icon"] == "mail"
    assert email["version"] == "2.1.0"
    assert email["input_keys"] == ["to", "subject"]
    assert email["output_keys"] == ["sent"]
    assert email["config_schema"] == {"smtp_host": {"type": "string"}}


async def test_list_nodes_is_sorted_by_type(monkeypatch: pytest.MonkeyPatch) -> None:
    registry = _registry(
        monkeypatch,
        [_FakeEntryPoint("sleep", SleepNode), _FakeEntryPoint("email", EmailNode)],
    )
    app = create_app(registry=registry, hasher=_hasher())
    headers = await _admin_headers(app)

    async with _client(app) as client:
        payload = (await client.get("/nodes", headers=headers)).json()

    assert [node["node_type"] for node in payload] == ["core.email", "core.sleep"]


async def test_get_node_returns_manifest(monkeypatch: pytest.MonkeyPatch) -> None:
    registry = _registry(monkeypatch, [_FakeEntryPoint("email", EmailNode)])
    app = create_app(registry=registry, hasher=_hasher())
    headers = await _admin_headers(app)

    async with _client(app) as client:
        response = await client.get("/nodes/core.email", headers=headers)

    assert response.status_code == 200
    assert response.json()["node_type"] == "core.email"


async def test_get_unknown_node_returns_404(monkeypatch: pytest.MonkeyPatch) -> None:
    registry = _registry(monkeypatch, [_FakeEntryPoint("email", EmailNode)])
    app = create_app(registry=registry, hasher=_hasher())
    headers = await _admin_headers(app)

    async with _client(app) as client:
        response = await client.get("/nodes/core.nope", headers=headers)

    assert response.status_code == 404
    assert response.json()["detail"] == "node not found"


async def test_default_app_serves_node_listing() -> None:
    app = create_app(hasher=_hasher())
    headers = await _admin_headers(app)

    async with _client(app) as client:
        response = await client.get("/nodes", headers=headers)

    assert response.status_code == 200
    assert isinstance(response.json(), list)


async def test_nodes_require_authentication(monkeypatch: pytest.MonkeyPatch) -> None:
    registry = _registry(monkeypatch, [_FakeEntryPoint("email", EmailNode)])
    app = create_app(registry=registry, hasher=_hasher())

    async with _client(app) as client:
        response = await client.get("/nodes")

    assert response.status_code == 401
