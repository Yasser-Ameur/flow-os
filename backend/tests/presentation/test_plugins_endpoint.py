"""Tests for the plugin inventory and health endpoints.

These cover the operator questions the endpoint exists to answer: what is
installed, at which version, what it provides, is it usable, and if not, when
and why did it stop being usable.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient

from flowforge.application.ports import PluginPackage
from flowforge.domain.execution import ErrorKind, ExecutionStatus
from flowforge.domain.identity import Role
from flowforge.domain.ids import ExecutionId, NodeId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.main import create_app
from flowforge_contracts.capability import (
    CapabilityManifest,
    CredentialRequirement,
    NodeContract,
    PluginPermission,
    RuntimeKind,
)
from flowforge_contracts.protocol import (
    ExecuteRequest,
    ExecuteResult,
    HandshakeResult,
    ProtocolCapabilities,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from fastapi import FastAPI

    from flowforge.domain.execution import ExecutionState
    from flowforge.domain.ids import PluginId


def _manifest(capability_id: str = "acme", node_type: str = "acme.thing") -> CapabilityManifest:
    return CapabilityManifest(
        id=capability_id,
        namespace=capability_id,
        display_name="Acme Integration",
        version="2.3.1",
        description="Does acme things.",
        supported_runtime=RuntimeKind.IN_PROCESS,
        permissions=(PluginPermission.CREDENTIALS,),
        nodes=(
            NodeContract(
                node_type=node_type,
                display_name="Thing",
                description="Does a thing.",
                category="acme",
                version="1.4.0",
                required_credentials=(
                    CredentialRequirement(name="acme.api_key", credential_type="api_key"),
                ),
            ),
        ),
    )


def _package(manifest: CapabilityManifest, distribution: str = "acme-dist") -> PluginPackage:
    return PluginPackage(distribution=distribution, manifest=manifest)


class _FakeDiscovery:
    def __init__(self, packages: Sequence[PluginPackage] = ()) -> None:
        self._packages = packages

    async def discover(self, directories: Sequence[str]) -> Sequence[PluginPackage]:
        return self._packages


class _FakeHost:
    def __init__(self, *, fail_on_start: set[str] | None = None) -> None:
        self.fail_on_start = fail_on_start or set()

    async def start(self, plugin_id: PluginId, package: PluginPackage) -> None:
        if package.capability_id in self.fail_on_start:
            raise OSError(f"cannot start {package.capability_id}")

    async def initialize(self, plugin_id: PluginId, package: PluginPackage) -> HandshakeResult:
        return HandshakeResult(capabilities=ProtocolCapabilities(), manifest=package.manifest)

    async def execute(self, plugin_id: PluginId, request: ExecuteRequest) -> ExecuteResult:
        return ExecuteResult(
            execution_id=request.execution_id or "e1", sync=True, outputs={"ok": True}
        )

    async def shutdown(self, plugin_id: PluginId) -> None:
        return None


def _hasher() -> Argon2PasswordHasher:
    return Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)


async def _admin_headers(app: FastAPI) -> dict[str, str]:
    auth = app.state.auth
    user = await auth.create_user(
        email=f"admin-{uuid4().hex}@example.com",
        password="s3cret-password",
        roles=[Role.ADMIN],
    )
    return {"Authorization": f"Bearer {auth.issue_token(user_id=user.id)}"}


def _client(app: FastAPI) -> AsyncClient:
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


@pytest.mark.asyncio
async def test_lists_a_ready_plugin_with_its_capabilities() -> None:
    app = create_app(
        plugin_discovery=_FakeDiscovery([_package(_manifest())]),
        plugin_host=_FakeHost(),
        hasher=_hasher(),
    )

    async with app.router.lifespan_context(app):
        headers = await _admin_headers(app)
        async with _client(app) as client:
            payload = (await client.get("/plugins", headers=headers)).json()

    plugin = next(item for item in payload if item["capability_id"] == "acme")
    assert plugin["display_name"] == "Acme Integration"
    assert plugin["distribution"] == "acme-dist"
    assert plugin["version"] == "2.3.1"
    assert plugin["runtime"] == "in_process"
    assert plugin["status"] == "ready"
    assert plugin["healthy"] is True
    assert plugin["bound"] is True
    assert plugin["error"] is None
    assert plugin["ready_at"] is not None
    assert plugin["nodes"] == [
        {
            "node_type": "acme.thing",
            "display_name": "Thing",
            "description": "Does a thing.",
            "category": "acme",
            "version": "1.4.0",
            "required_credentials": ["acme.api_key"],
            # Declared conservatively: nothing said it was safe to repeat.
            "effect": "unsafe",
        }
    ]
    assert plugin["permissions"] == ["credentials"]
    assert plugin["restart_count"] == 0
    limits = {item["limit"]: item for item in plugin["limits"]}
    # Honest reporting: a memory cap FlowOS cannot apply is never claimed.
    assert limits["max_concurrent_executions"]["enforcement"] == "enforced"
    assert limits["memory_bytes"]["enforcement"] == "unset"


@pytest.mark.asyncio
async def test_a_failed_plugin_reports_when_and_why() -> None:
    app = create_app(
        plugin_discovery=_FakeDiscovery([_package(_manifest())]),
        plugin_host=_FakeHost(fail_on_start={"acme"}),
        hasher=_hasher(),
    )

    async with app.router.lifespan_context(app):
        headers = await _admin_headers(app)
        async with _client(app) as client:
            payload = (await client.get("/plugins/acme", headers=headers)).json()

    assert payload["status"] == "failed"
    assert payload["healthy"] is False
    assert payload["bound"] is False
    assert "cannot start acme" in payload["error"]
    assert payload["finished_at"] is not None


@pytest.mark.asyncio
async def test_unknown_capability_returns_404() -> None:
    app = create_app(plugin_discovery=_FakeDiscovery(), hasher=_hasher())

    async with app.router.lifespan_context(app):
        headers = await _admin_headers(app)
        async with _client(app) as client:
            response = await client.get("/plugins/nope", headers=headers)

    assert response.status_code == 404


@pytest.mark.asyncio
async def test_requires_authentication() -> None:
    app = create_app(plugin_discovery=_FakeDiscovery(), hasher=_hasher())

    async with app.router.lifespan_context(app), _client(app) as client:
        response = await client.get("/plugins")

    assert response.status_code == 401


@pytest.mark.asyncio
async def test_installed_workspace_plugins_are_reported() -> None:
    """The real discovery path, not a fake, must produce a usable inventory."""
    app = create_app(hasher=_hasher())

    async with app.router.lifespan_context(app):
        headers = await _admin_headers(app)
        async with _client(app) as client:
            payload = (await client.get("/plugins", headers=headers)).json()

    by_id = {item["capability_id"]: item for item in payload}
    assert {"notifly", "mini.google", "pulse", "flowos.demo"} <= set(by_id)
    notifly = by_id["notifly"]
    assert notifly["distribution"] == "flowos-notifly-nodes"
    assert notifly["healthy"] is True
    send = next(node for node in notifly["nodes"] if node["node_type"] == "notifly.send")
    assert send["required_credentials"] == ["notifly.api_key"]


def _uncredentialed_manifest() -> CapabilityManifest:
    return CapabilityManifest(
        id="acme",
        namespace="acme",
        display_name="Acme Integration",
        version="2.3.1",
        supported_runtime=RuntimeKind.IN_PROCESS,
        nodes=(NodeContract(node_type="acme.thing", display_name="Thing"),),
    )


async def _run_one_node(app: FastAPI) -> ExecutionState:
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="wf",
        nodes=[Node(id=NodeId("a"), node_type="acme.thing", name="thing")],
        edges=[],
    )
    await app.state.workflows.save(workflow)
    execution_id = ExecutionId(uuid4())
    await app.state.scheduler.submit(workflow_id=workflow.id, payload={}, execution_id=execution_id)
    assert await app.state.scheduler.run_one() is True
    return await app.state.executions.get(execution_id)


@pytest.mark.asyncio
async def test_plugin_dispatch_is_counted_and_timed() -> None:
    """Metrics must let an operator see plugin throughput and failure rate."""
    app = create_app(
        plugin_discovery=_FakeDiscovery([_package(_uncredentialed_manifest())]),
        plugin_host=_FakeHost(),
        hasher=_hasher(),
    )

    async with app.router.lifespan_context(app):
        state = await _run_one_node(app)
        assert state.status is ExecutionStatus.SUCCEEDED

        headers = await _admin_headers(app)
        async with _client(app) as client:
            metrics = (await client.get("/metrics", headers=headers)).text

    assert 'flowos_plugin_executions_total{capability="acme"' in metrics
    assert 'node_type="acme.thing",outcome="succeeded"} 1.0' in metrics
    assert 'flowos_plugin_execution_duration_seconds_count{capability="acme"' in metrics


@pytest.mark.asyncio
async def test_a_missing_required_credential_fails_before_the_plugin_is_called() -> None:
    """Credential resolution fails closed: the plugin is never reached.

    The declared ``acme.api_key`` credential does not exist in this
    deployment, so the node must fail as a configuration error rather than
    dispatching without the secret and letting the plugin decide.
    """
    host = _FakeHost()
    app = create_app(
        plugin_discovery=_FakeDiscovery([_package(_manifest())]),
        plugin_host=host,
        hasher=_hasher(),
    )

    async with app.router.lifespan_context(app):
        state = await _run_one_node(app)

        headers = await _admin_headers(app)
        async with _client(app) as client:
            metrics = (await client.get("/metrics", headers=headers)).text

    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert state.error.kind is ErrorKind.CONFIGURATION
    assert "acme.api_key" in str(state.error)
    # Never dispatched, so nothing was counted against the capability.
    assert 'flowos_plugin_executions_total{capability="acme"' not in metrics


@pytest.mark.asyncio
async def test_plugin_lifecycle_metrics_are_emitted() -> None:
    """Metrics that are defined but never incremented are misleading telemetry."""
    app = create_app(
        plugin_discovery=_FakeDiscovery([_package(_uncredentialed_manifest())]),
        plugin_host=_FakeHost(),
        hasher=_hasher(),
    )

    async with app.router.lifespan_context(app):
        metrics = app.state.metrics.render().decode()
        assert 'flowos_plugin_start_total{capability="acme"} 1.0' in metrics
        assert 'flowos_plugin_ready{capability="acme"} 1.0' in metrics

    # Shutdown makes it unavailable without counting a crash: an alert on crash
    # rate must not fire on an ordinary deploy.
    after = app.state.metrics.render().decode()
    assert 'flowos_plugin_ready{capability="acme"} 0.0' in after
    assert 'flowos_plugin_crash_total{capability="acme"}' not in after


@pytest.mark.asyncio
async def test_a_failed_start_reports_the_capability_as_unavailable() -> None:
    app = create_app(
        plugin_discovery=_FakeDiscovery([_package(_uncredentialed_manifest())]),
        plugin_host=_FakeHost(fail_on_start={"acme"}),
        hasher=_hasher(),
    )

    async with app.router.lifespan_context(app):
        metrics = app.state.metrics.render().decode()

    assert 'flowos_plugin_ready{capability="acme"} 0.0' in metrics
    assert 'flowos_plugin_start_total{capability="acme"}' not in metrics
