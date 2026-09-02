"""End-to-end proof of the production plugin path, on a really installed plugin.

Every other plugin test fabricates a ``dist-info`` directory to control the
scenario. Those are useful unit tests, but they cannot catch a packaging
mistake — a wrong entry-point value, a manifest that does not match the
shipped code, a module that is not importable from a clean subprocess.

This module uses no fixtures of that kind. It drives ``flowos-demo-nodes``,
the reference plugin installed into this environment by ``uv sync``, through
the whole chain:

    installed package -> packaging metadata -> discovery -> PluginPackage
    -> manifest -> compatibility -> process host -> subprocess
    -> capability runtime -> handshake -> reconciliation -> registry
    -> executor -> node -> response -> shutdown

If any link is broken these tests fail, which is exactly what a shipped
example plugin is for.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.domain.execution import ExecutionStatus, NodeStatus
from flowforge.domain.ids import EdgeId, ExecutionId, NodeId, PluginId, WorkflowId
from flowforge.domain.plugin import PluginStatus
from flowforge.domain.workflow import Edge, Node, Workflow
from flowforge.infrastructure.plugins.discovery import EntryPointPluginDiscovery
from flowforge.infrastructure.plugins.process_host import ProcessPluginHost
from flowforge.infrastructure.plugins.registry import CapabilityRegistry
from flowforge.infrastructure.security import Argon2PasswordHasher
from flowforge.presentation.main import create_app
from flowforge_contracts.capability import RuntimeKind
from flowforge_contracts.protocol import ExecuteRequest

if TYPE_CHECKING:
    from flowforge.application.ports import PluginPackage

DISTRIBUTION = "flowos-demo-nodes"
CAPABILITY = "flowos.demo"


def _hasher() -> Argon2PasswordHasher:
    return Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)


async def _discover_reference_plugin() -> PluginPackage:
    """Find the installed reference plugin through real discovery."""
    packages = await EntryPointPluginDiscovery().discover([])
    for package in packages:
        if package.capability_id == CAPABILITY:
            return package
    raise AssertionError(f"{DISTRIBUTION} is not installed; run `uv sync --all-packages`")


class TestPackagingAndDiscovery:
    async def test_the_reference_plugin_is_discovered_from_real_metadata(self) -> None:
        package = await _discover_reference_plugin()

        assert package.distribution == DISTRIBUTION
        assert package.manifest.id == CAPABILITY
        # Declaring `process` is what makes this the production path.
        assert package.manifest.supported_runtime is RuntimeKind.PROCESS
        assert {node.node_type for node in package.manifest.nodes} == {
            "flowos.demo.sum",
            "flowos.demo.uppercase",
            "flowos.demo.wait",
        }


class TestProcessRoundTrip:
    async def test_host_spawns_the_real_plugin_and_executes_a_node(self) -> None:
        """host -> subprocess -> JSON-RPC -> real installed node -> host."""
        package = await _discover_reference_plugin()
        host = ProcessPluginHost(handshake_timeout=30.0)
        plugin_id = PluginId(uuid4())

        try:
            await host.start(plugin_id, package)
            handshake = await host.initialize(plugin_id, package)

            # Reconciliation ran against the manifest discovery produced, so a
            # packaging/code mismatch would have failed here.
            assert handshake.ok
            assert handshake.manifest is not None
            assert handshake.manifest.id == CAPABILITY

            result = await host.execute(
                plugin_id,
                ExecuteRequest(
                    node_type="flowos.demo.sum",
                    config={"input_key": "values"},
                    workflow_inputs={"values": [1, 2, 3.5]},
                    execution_id=str(uuid4()),
                    node_id="a",
                ),
            )

            assert result.ok
            assert result.outputs == {"total": 6.5}
        finally:
            await host.shutdown(plugin_id)

        assert await host.is_alive(plugin_id) is False

    async def test_the_real_plugin_refuses_a_node_it_does_not_own(self) -> None:
        """Isolation holds for the shipped package, not just for fixtures."""
        from flowforge.infrastructure.protocol.client import RpcError

        package = await _discover_reference_plugin()
        host = ProcessPluginHost(handshake_timeout=30.0)
        plugin_id = PluginId(uuid4())

        try:
            await host.start(plugin_id, package)
            assert (await host.initialize(plugin_id, package)).ok

            # core.noop is installed in this very environment.
            with pytest.raises(RpcError):
                await host.execute(plugin_id, ExecuteRequest(node_type="core.noop"))
        finally:
            await host.shutdown(plugin_id)


class TestWholeApplication:
    async def test_the_default_application_runs_the_plugin_out_of_process(self) -> None:
        """The shipped app really does spawn a subprocess for this capability."""
        app = create_app(hasher=_hasher())

        async with app.router.lifespan_context(app):
            states = {str(state.capability_id): state for state in app.state.plugins.plugins}
            demo = states[CAPABILITY]
            assert demo.status is PluginStatus.READY

            registry = app.state.registry
            assert isinstance(registry, CapabilityRegistry)
            binding = registry.capability(CAPABILITY)
            assert binding is not None
            # A host-backed binding means dispatch crosses the process boundary.
            assert binding.host is not None
            assert binding.manifest.supported_runtime is RuntimeKind.PROCESS

    async def test_a_workflow_executes_end_to_end_through_the_subprocess(self) -> None:
        app = create_app(hasher=_hasher())

        async with app.router.lifespan_context(app):
            workflow = Workflow.create(
                workflow_id=WorkflowId(uuid4()),
                name="demo",
                nodes=[
                    Node(
                        id=NodeId("sum"),
                        node_type="flowos.demo.sum",
                        name="Sum",
                        config={"input_key": "values"},
                    ),
                    Node(
                        id=NodeId("shout"),
                        node_type="core.template",
                        name="Shout",
                        config={"template": "total=$total"},
                    ),
                ],
                edges=[Edge(id=EdgeId("e1"), source=NodeId("sum"), target=NodeId("shout"))],
            )
            await app.state.workflows.save(workflow)
            execution_id = ExecutionId(uuid4())
            await app.state.scheduler.submit(
                workflow_id=workflow.id,
                payload={"values": [2, 3, 5]},
                execution_id=execution_id,
            )
            assert await app.state.scheduler.run_one() is True
            state = await app.state.executions.get(execution_id)

        assert state.status is ExecutionStatus.SUCCEEDED
        # Produced by the node running inside a separate OS process...
        assert state.nodes[NodeId("sum")].output == {"total": 10}
        # ...and consumed by a built-in node running in this one.
        assert state.nodes[NodeId("shout")].status is NodeStatus.SUCCEEDED

    async def test_a_process_hosted_wait_node_pauses_the_run(self) -> None:
        """``NodeResult.suspend()`` from inside the subprocess must pause the
        execution exactly like an in-process node does -- not report a
        completed result with empty outputs (the bug this guards against)."""
        app = create_app(hasher=_hasher())

        async with app.router.lifespan_context(app):
            workflow = Workflow.create(
                workflow_id=WorkflowId(uuid4()),
                name="demo pause",
                nodes=[Node(id=NodeId("wait"), node_type="flowos.demo.wait", name="Wait")],
                edges=[],
            )
            await app.state.workflows.save(workflow)
            execution_id = ExecutionId(uuid4())
            await app.state.scheduler.submit(workflow_id=workflow.id, execution_id=execution_id)
            assert await app.state.scheduler.run_one() is True
            state = await app.state.executions.get(execution_id)

        assert state.status is ExecutionStatus.PAUSED
        assert state.nodes[NodeId("wait")].status is NodeStatus.WAITING
        assert state.waiting_node_id == NodeId("wait")

    async def test_the_plugin_process_is_reaped_on_shutdown(self) -> None:
        """No orphaned subprocess survives the application lifespan."""
        app = create_app(hasher=_hasher())

        async with app.router.lifespan_context(app):
            lifecycle = app.state.plugins
            demo = next(
                state for state in lifecycle.plugins if str(state.capability_id) == CAPABILITY
            )
            assert await app.state.plugin_host.is_alive(demo.plugin_id) is True
            plugin_id = demo.plugin_id

        assert await app.state.plugin_host.is_alive(plugin_id) is False
        state = next(
            item for item in app.state.plugins.plugins if str(item.capability_id) == CAPABILITY
        )
        assert state.status is PluginStatus.STOPPED


class TestSupervisionOfTheRealPlugin:
    async def test_killing_the_real_process_unbinds_and_restarts_it(self) -> None:
        """The supervisor recovers a genuine subprocess death, not a simulated one."""
        app = create_app(hasher=_hasher())

        async with app.router.lifespan_context(app):
            lifecycle = app.state.plugins
            demo = next(
                state for state in lifecycle.plugins if str(state.capability_id) == CAPABILITY
            )
            plugin_id = demo.plugin_id
            registry = app.state.registry
            assert "flowos.demo.sum" in registry

            host = app.state.plugin_host.host_for(RuntimeKind.PROCESS)
            session = host._sessions[plugin_id]
            assert session.process is not None
            session.process.kill()

            # Wait for the supervisor to *act*, not merely for a status that
            # was already true before the kill landed.
            await _until(
                lambda: (
                    lifecycle.get(plugin_id).restart_count >= 1
                    or lifecycle.get(plugin_id).status is PluginStatus.FAILED
                ),
                seconds=30.0,
            )
            assert lifecycle.get(plugin_id).status is not PluginStatus.FAILED

            await _until(
                lambda: lifecycle.get(plugin_id).status is PluginStatus.READY,
                seconds=30.0,
            )
            assert lifecycle.get(plugin_id).restart_count >= 1
            # Re-bound, so the capability is dispatchable again.
            assert "flowos.demo.sum" in registry

            # And it genuinely works again.
            result = await registry.get("flowos.demo.sum").run(_context_for_sum())
            assert result.succeeded
            assert result.outputs == {"total": 3}


def _context_for_sum() -> object:
    from flowforge_sdk import NodeContext

    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="a",
        node_name="Sum",
        attempt=1,
        config={"input_key": "values"},
        workflow_inputs={"values": [1, 2]},
    )


async def _until(predicate: object, seconds: float = 10.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + seconds
    while not predicate():  # type: ignore[operator]
        if loop.time() > deadline:
            raise AssertionError("condition not met within timeout")
        await asyncio.sleep(0.02)
