"""Migration tests for the executor authority switch (Step 4).

After the migration the default application resolves workflow nodes through a
capability-backed registry: built-in ``flowforge.nodes`` entry points are bound
in-process at composition time and discovered plugins bind during the lifespan.
:class:`~flowforge.infrastructure.registry.EntryPointNodeRegistry` remains the
discovery source but is no longer the execution authority.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest
from httpx import ASGITransport, AsyncClient

from flowforge.application.compiler import compile_workflow
from flowforge.application.executor import WorkflowExecutor
from flowforge.domain.execution import ErrorKind, ExecutionStatus, NodeStatus
from flowforge.domain.identity import Role
from flowforge.domain.ids import ExecutionId, NodeId, PluginId, WorkflowId
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.plugins.inprocess import InProcessPluginHost
from flowforge.infrastructure.plugins.process_host import ProcessPluginHost
from flowforge.infrastructure.plugins.registry import CapabilityRegistry
from flowforge.infrastructure.registry import EntryPointNodeRegistry
from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.main import create_app
from flowforge_contracts.capability import CapabilityManifest, NodeContract
from flowforge_contracts.protocol import HandshakeResult, ProtocolCapabilities
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult

if TYPE_CHECKING:
    from collections.abc import Sequence
    from pathlib import Path

    from fastapi import FastAPI


def _manifest(capability_id: str, node_type: str) -> CapabilityManifest:
    return CapabilityManifest(
        id=capability_id,
        namespace=capability_id,
        display_name=capability_id,
        version="1.0.0",
        nodes=(NodeContract(node_type=node_type, display_name=node_type),),
    )


class _FakeDiscovery:
    def __init__(self, manifests: Sequence[CapabilityManifest] = ()) -> None:
        self._manifests = manifests

    async def discover(self, directories: Sequence[str]) -> Sequence[CapabilityManifest]:
        return self._manifests


class _FakeHost:
    def __init__(self, *, fail_on_start: set[str] | None = None) -> None:
        self.fail_on_start = fail_on_start or set()

    async def start(self, plugin_id: PluginId, manifest: CapabilityManifest) -> None:
        if manifest.id in self.fail_on_start:
            raise OSError(f"cannot start {manifest.id}")

    async def initialize(
        self, plugin_id: PluginId, manifest: CapabilityManifest
    ) -> HandshakeResult:
        return HandshakeResult(capabilities=ProtocolCapabilities(), manifest=manifest)

    async def shutdown(self, plugin_id: PluginId) -> None:
        return None


class _EchoNode(BaseNode):
    manifest = NodeManifest(
        node_type="acme.echo.reply",
        display_name="Echo",
        version="1.0.0",
    )

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"echoed": True})


class _SingleNodeRegistry:
    """A NodeRegistry exposing exactly one SDK node runner."""

    def __init__(self, runner: BaseNode) -> None:
        self._runner = runner

    def get(self, node_type: str) -> BaseNode:
        if node_type != self._runner.manifest.node_type:
            raise KeyError(node_type)
        return self._runner

    def __contains__(self, node_type: object) -> bool:
        return node_type == self._runner.manifest.node_type

    def list(self) -> list[NodeManifest]:
        return [self._runner.manifest]


def _workflow(node_type: str, *, name: str = "wf") -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name=name,
        nodes=[Node(id=NodeId("a"), node_type=node_type, name="node a")],
        edges=[],
    )


def _hasher() -> Argon2PasswordHasher:
    return Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)


async def _admin_headers(app: FastAPI) -> dict[str, str]:
    auth = app.state.auth
    user = await auth.create_user(
        email="admin@example.com",
        password="s3cret-password",
        roles=[Role.ADMIN],
    )
    return {"Authorization": f"Bearer {auth.issue_token(user_id=user.id)}"}


async def _run_workflow(app: FastAPI, workflow: Workflow) -> object:
    await app.state.workflows.save(workflow)
    execution_id = ExecutionId(uuid4())
    await app.state.scheduler.submit(
        workflow_id=workflow.id,
        payload={},
        execution_id=execution_id,
    )
    assert await app.state.scheduler.run_one() is True
    return await app.state.executions.get(execution_id)


def test_default_app_uses_capability_registry_as_authority() -> None:
    app = create_app(hasher=_hasher())

    assert isinstance(app.state.registry, CapabilityRegistry)
    assert "core.noop" in app.state.registry
    assert "core.http.request" in app.state.registry


def test_capability_registry_has_parity_with_entry_point_discovery() -> None:
    app = create_app(hasher=_hasher())
    entry_point = EntryPointNodeRegistry()

    entry_point_types = {manifest.node_type for manifest in entry_point.list()}
    authoritative_types = {manifest.node_type for manifest in app.state.registry.list()}

    assert authoritative_types == entry_point_types
    assert "core.noop" in authoritative_types


@pytest.mark.asyncio
async def test_core_node_executes_through_authoritative_registry() -> None:
    app = create_app(hasher=_hasher())

    async with app.router.lifespan_context(app):
        state = await _run_workflow(app, _workflow("core.noop"))

    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.nodes[NodeId("a")].status is NodeStatus.SUCCEEDED


@pytest.mark.asyncio
async def test_plugin_node_executes_in_process_through_capability_registry() -> None:
    host = InProcessPluginHost(_SingleNodeRegistry(_EchoNode()))
    discovery = _FakeDiscovery([_manifest("acme.echo", "acme.echo.reply")])
    app = create_app(plugin_discovery=discovery, plugin_host=host, hasher=_hasher())

    async with app.router.lifespan_context(app):
        assert isinstance(app.state.registry, CapabilityRegistry)
        assert "acme.echo.reply" in app.state.registry
        state = await _run_workflow(app, _workflow("acme.echo.reply"))

    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.nodes[NodeId("a")].status is NodeStatus.SUCCEEDED
    assert state.nodes[NodeId("a")].output == {"echoed": True}


@pytest.mark.asyncio
async def test_nodes_endpoint_reflects_authoritative_registry() -> None:
    discovery = _FakeDiscovery([_manifest("acme.dummy", "acme.dummy.thing")])
    app = create_app(plugin_discovery=discovery, plugin_host=_FakeHost(), hasher=_hasher())

    async with app.router.lifespan_context(app):
        headers = await _admin_headers(app)
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://test") as client:
            payload = (await client.get("/nodes", headers=headers)).json()

    node_types = [node["node_type"] for node in payload]
    assert "core.noop" in node_types
    assert "acme.dummy.thing" in node_types
    assert node_types == sorted(node_types)

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        single = await client.get("/nodes/acme.dummy.thing", headers=headers)
    assert single.status_code == 200
    assert single.json()["node_type"] == "acme.dummy.thing"


@pytest.mark.asyncio
async def test_missing_node_fails_execution_as_configuration_error() -> None:
    app = create_app(plugin_discovery=_FakeDiscovery(), hasher=_hasher())

    async with app.router.lifespan_context(app):
        state = await _run_workflow(app, _workflow("acme.missing.node"))

    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert state.error.kind is ErrorKind.CONFIGURATION
    assert "unknown node type" in str(state.error)


@pytest.mark.asyncio
async def test_unavailable_plugin_node_is_not_executable() -> None:
    discovery = _FakeDiscovery([_manifest("acme.dummy", "acme.dummy.thing")])
    host = _FakeHost(fail_on_start={"acme.dummy"})
    app = create_app(plugin_discovery=discovery, plugin_host=host, hasher=_hasher())

    async with app.router.lifespan_context(app):
        assert "acme.dummy.thing" not in app.state.registry
        state = await _run_workflow(app, _workflow("acme.dummy.thing"))

    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert state.error.kind is ErrorKind.CONFIGURATION


@pytest.mark.asyncio
async def test_executor_accepts_capability_registry_as_plain_node_registry() -> None:
    registry = CapabilityRegistry()
    registry.bind(
        plugin_id=PluginId(uuid4()),
        manifest=_manifest("acme.echo", "acme.echo.reply"),
        runner=_EchoNode(),
    )
    plan = compile_workflow(_workflow("acme.echo.reply"))

    state = await WorkflowExecutor(plan=plan, registry=registry).execute()

    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.nodes[NodeId("a")].output == {"echoed": True}


_PROCESS_INTEGRATION_MODULE = """
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult


class IntegNode(BaseNode):
    manifest = NodeManifest(node_type="acme.integ", display_name="Integ")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.success({"from_process": True})


class FailNode(BaseNode):
    manifest = NodeManifest(node_type="acme.fail.node", display_name="FailNode")

    async def run(self, context: NodeContext) -> NodeResult:
        return NodeResult.failure("process-side boom")
"""


def _install_process_dist(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Fabricate a plugin distribution providing ``acme.integ``/``acme.integfail``."""
    dist = tmp_path / "flowforge_fake_plugin-1.0.0.dist-info"
    dist.mkdir()
    (dist / "METADATA").write_text(
        "Metadata-Version: 2.1\nName: flowforge-fake-plugin\nVersion: 1.0.0\n",
        encoding="utf-8",
    )
    (dist / "entry_points.txt").write_text(
        "[flowforge.nodes]\ninteg = pluginnodes:IntegNode\nintegfail = pluginnodes:FailNode\n",
        encoding="utf-8",
    )
    (tmp_path / "pluginnodes.py").write_text(_PROCESS_INTEGRATION_MODULE, encoding="utf-8")
    monkeypatch.setenv(
        "PYTHONPATH",
        os.pathsep.join([str(tmp_path), os.environ.get("PYTHONPATH", "")]),
    )


@pytest.mark.asyncio
async def test_process_plugin_executes_workflow_end_to_end(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Lifecycle → registry → executor → host → real subprocess → workflow success."""
    _install_process_dist(tmp_path, monkeypatch)
    host = ProcessPluginHost()
    discovery = _FakeDiscovery(
        [_manifest("acme", "acme.integ"), _manifest("acme.fail", "acme.integfail")]
    )
    app = create_app(plugin_discovery=discovery, plugin_host=host, hasher=_hasher())

    async with app.router.lifespan_context(app):
        assert isinstance(app.state.registry, CapabilityRegistry)
        assert "acme.integ" in app.state.registry
        state = await _run_workflow(app, _workflow("acme.integ"))

    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.nodes[NodeId("a")].status is NodeStatus.SUCCEEDED
    assert state.nodes[NodeId("a")].output == {"from_process": True}


@pytest.mark.asyncio
async def test_process_plugin_failure_fails_workflow_as_runtime_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failing process-plugin node surfaces as a RUNTIME workflow error."""
    _install_process_dist(tmp_path, monkeypatch)
    host = ProcessPluginHost()
    discovery = _FakeDiscovery(
        [_manifest("acme", "acme.integ"), _manifest("acme.fail", "acme.fail.node")]
    )
    app = create_app(plugin_discovery=discovery, plugin_host=host, hasher=_hasher())

    async with app.router.lifespan_context(app):
        assert "acme.fail.node" in app.state.registry
        state = await _run_workflow(app, _workflow("acme.fail.node"))

    assert state.status is ExecutionStatus.FAILED
    assert state.nodes[NodeId("a")].status is NodeStatus.FAILED
    assert state.error is not None
    assert state.error.kind is ErrorKind.RUNTIME
    assert "process-side boom" in str(state.error)
