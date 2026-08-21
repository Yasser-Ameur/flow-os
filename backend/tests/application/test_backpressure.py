"""Tests that concurrency bounds are actually applied, not merely configured.

A limit that exists only as a dataclass field is decoration. These tests run
real fan-out through the executor and the registry and assert on observed peak
concurrency, which is the only evidence that admission control is doing
anything.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.compiler import compile_workflow
from flowforge.application.executor import WorkflowExecutor
from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.ids import NodeId, PluginId, WorkflowId
from flowforge.domain.policies import NodeEffect
from flowforge.domain.resources import (
    ConcurrencyLimits,
    PluginResourcePolicy,
    ResourceLimits,
)
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure.plugins.registry import CapabilityRegistry
from flowforge_contracts.capability import CapabilityManifest, NodeContract
from flowforge_contracts.protocol import ExecuteRequest, ExecuteResult
from flowforge_sdk import NodeContext, NodeManifest, NodeResult

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge.application.compiler import CompiledExecutionPlan
    from flowforge.application.ports import PluginPackage


class _ConcurrencyProbe:
    """Records the highest number of simultaneous callers it ever saw."""

    def __init__(self, hold: float = 0.02) -> None:
        self.active = 0
        self.peak = 0
        self.total = 0
        self._hold = hold

    async def enter(self) -> None:
        self.active += 1
        self.total += 1
        self.peak = max(self.peak, self.active)
        await asyncio.sleep(self._hold)
        self.active -= 1


class _ProbeRunner:
    def __init__(self, probe: _ConcurrencyProbe, node_type: str = "fan.out") -> None:
        self.manifest = NodeManifest(node_type=node_type, display_name="Probe")
        self._probe = probe

    async def run(self, context: NodeContext) -> NodeResult:
        await self._probe.enter()
        return NodeResult.success({"ok": True})


class _Registry:
    def __init__(self, runner: object, node_type: str = "fan.out") -> None:
        self._runner = runner
        self._node_type = node_type

    def get(self, node_type: str) -> object:
        if node_type != self._node_type:
            raise KeyError(node_type)
        return self._runner

    def __contains__(self, node_type: object) -> bool:
        return node_type == self._node_type

    def list(self) -> Sequence[object]:
        return ()

    def requirements(self, node_type: str) -> Sequence[object]:
        return ()

    def effect(self, node_type: str) -> NodeEffect:
        return NodeEffect.PURE


def _fan_out_plan(width: int, node_type: str = "fan.out") -> CompiledExecutionPlan:
    """A workflow whose whole width is one parallel batch."""
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="fan-out",
        nodes=[
            Node(id=NodeId(f"n{index}"), node_type=node_type, name=f"n{index}")
            for index in range(width)
        ],
        edges=[],
    )
    return compile_workflow(workflow)


class TestExecutorAdmission:
    async def test_a_wide_batch_does_not_materialise_one_task_per_node(self) -> None:
        started = 0
        window_full = asyncio.Event()

        async def blocking(context: NodeContext) -> NodeResult:
            nonlocal started
            started += 1
            if started == 64:
                window_full.set()
            await asyncio.Event().wait()
            return NodeResult.success()

        class BlockingRunner:
            async def run(self, context: NodeContext) -> NodeResult:
                return await blocking(context)

        executor = WorkflowExecutor(
            plan=_fan_out_plan(500),
            registry=_Registry(BlockingRunner()),
        )
        task = asyncio.create_task(executor.execute())
        await asyncio.wait_for(window_full.wait(), timeout=2)

        node_tasks = [
            pending
            for pending in asyncio.all_tasks()
            if "WorkflowExecutor._execute_node" in repr(pending.get_coro())
        ]
        assert len(node_tasks) <= 64
        assert started == 64

        await executor.cancel()
        state = await asyncio.wait_for(task, timeout=2)
        assert state.status is ExecutionStatus.CANCELLED

    async def test_a_wide_batch_is_bounded_by_the_global_limit(self) -> None:
        probe = _ConcurrencyProbe()
        plan = _fan_out_plan(40)

        state = await WorkflowExecutor(
            plan=plan,
            registry=_Registry(_ProbeRunner(probe)),
            admission=asyncio.Semaphore(4),
        ).execute()

        assert state.status is ExecutionStatus.SUCCEEDED
        # Every node still ran; they were queued, not dropped.
        assert probe.total == 40
        assert probe.peak <= 4

    async def test_a_per_workflow_limit_bounds_one_run(self) -> None:
        probe = _ConcurrencyProbe()
        plan = _fan_out_plan(20)

        await WorkflowExecutor(
            plan=plan,
            registry=_Registry(_ProbeRunner(probe)),
            concurrency=ConcurrencyLimits(max_concurrent_nodes_per_workflow=3),
        ).execute()

        assert probe.total == 20
        assert probe.peak <= 3

    async def test_concurrent_executions_share_one_global_budget(self) -> None:
        """Otherwise each new run adds headroom and the bound means nothing."""
        probe = _ConcurrencyProbe()
        shared = asyncio.Semaphore(5)
        registry = _Registry(_ProbeRunner(probe))

        await asyncio.gather(
            *(
                WorkflowExecutor(
                    plan=_fan_out_plan(10), registry=registry, admission=shared
                ).execute()
                for _ in range(4)
            )
        )

        assert probe.total == 40
        assert probe.peak <= 5

    async def test_an_unbounded_executor_really_is_unbounded(self) -> None:
        """Confirms the probe would have detected a missing limit."""
        probe = _ConcurrencyProbe()

        await WorkflowExecutor(
            plan=_fan_out_plan(25),
            registry=_Registry(_ProbeRunner(probe)),
            concurrency=ConcurrencyLimits(max_concurrent_nodes=None),
        ).execute()

        assert probe.peak > 5


class _CountingHost:
    """A plugin host that reports peak in-flight executions."""

    def __init__(self, hold: float = 0.02) -> None:
        self.active = 0
        self.peak = 0
        self._hold = hold

    async def start(self, plugin_id: PluginId, package: PluginPackage) -> None:
        return None

    async def execute(self, plugin_id: PluginId, request: ExecuteRequest) -> ExecuteResult:
        self.active += 1
        self.peak = max(self.peak, self.active)
        await asyncio.sleep(self._hold)
        self.active -= 1
        return ExecuteResult(execution_id=request.execution_id or "e1", sync=True, outputs={})

    async def shutdown(self, plugin_id: PluginId) -> None:
        return None


def _manifest(*node_types: str) -> CapabilityManifest:
    return CapabilityManifest(
        id="acme",
        namespace="acme",
        display_name="Acme",
        version="1.0.0",
        nodes=tuple(
            NodeContract(node_type=node_type, display_name=node_type) for node_type in node_types
        ),
    )


class TestPluginConcurrencyLimit:
    async def test_a_plugin_never_sees_more_than_its_limit(self) -> None:
        host = _CountingHost()
        registry = CapabilityRegistry(
            resources=PluginResourcePolicy(default=ResourceLimits(max_concurrent_executions=3))
        )
        registry.bind(PluginId(uuid4()), _manifest("acme.a"), host)
        runner = registry.get("acme.a")

        await asyncio.gather(*(runner.run(_context()) for _ in range(20)))

        assert host.peak <= 3

    async def test_the_limit_bounds_the_plugin_not_each_node_type(self) -> None:
        """One gate per capability; three node types must not triple the budget."""
        host = _CountingHost()
        registry = CapabilityRegistry(
            resources=PluginResourcePolicy(default=ResourceLimits(max_concurrent_executions=2))
        )
        registry.bind(PluginId(uuid4()), _manifest("acme.a", "acme.b", "acme.c"), host)

        await asyncio.gather(
            *(
                registry.get(node_type).run(_context())
                for node_type in ("acme.a", "acme.b", "acme.c")
                for _ in range(6)
            )
        )

        assert host.peak <= 2

    async def test_an_unlimited_capability_is_not_gated(self) -> None:
        host = _CountingHost()
        registry = CapabilityRegistry(
            resources=PluginResourcePolicy(default=ResourceLimits(max_concurrent_executions=None))
        )
        registry.bind(PluginId(uuid4()), _manifest("acme.a"), host)
        runner = registry.get("acme.a")

        await asyncio.gather(*(runner.run(_context()) for _ in range(12)))

        assert host.peak > 3

    async def test_a_rebound_capability_gets_a_fresh_gate(self) -> None:
        """A restarted plugin must not inherit permits held by the dead one."""
        host = _CountingHost()
        policy = PluginResourcePolicy(default=ResourceLimits(max_concurrent_executions=2))
        registry = CapabilityRegistry(resources=policy)
        plugin_id = PluginId(uuid4())

        registry.bind(plugin_id, _manifest("acme.a"), host)
        registry.unbind(plugin_id)
        registry.bind(plugin_id, _manifest("acme.a"), host)

        await asyncio.gather(*(registry.get("acme.a").run(_context()) for _ in range(8)))

        assert host.peak <= 2

    def test_limits_are_reported_per_capability(self) -> None:
        registry = CapabilityRegistry(
            resources=PluginResourcePolicy(
                default=ResourceLimits(max_concurrent_executions=9),
                overrides={"acme": ResourceLimits(max_concurrent_executions=1)},
            )
        )

        assert registry.limits_for("acme").max_concurrent_executions == 1
        assert registry.limits_for("other").max_concurrent_executions == 9


def _context() -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="n1",
        node_name="n1",
        attempt=1,
    )
