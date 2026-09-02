"""Tests for the asynchronous DAG executor."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from flowforge.application.compiler import compile_workflow
from flowforge.application.events import (
    KIND_EXECUTION_CANCELLED,
    KIND_EXECUTION_PAUSED,
    KIND_EXECUTION_RESUMED,
    KIND_EXECUTION_STARTED,
    KIND_EXECUTION_SUCCEEDED,
    KIND_NODE_FAILED,
    KIND_NODE_STARTED,
    KIND_NODE_SUCCEEDED,
    KIND_NODE_WAITING,
    EventBus,
    ExecutionEvent,
)
from flowforge.application.executor import WorkflowExecutor
from flowforge.application.expressions import ExpressionError
from flowforge.domain.execution import (
    ErrorKind,
    ExecutionState,
    ExecutionStatus,
    NodeExecution,
    NodeStatus,
)
from flowforge.domain.ids import EdgeId, ExecutionId, NodeId, WorkflowId
from flowforge.domain.policies import NodeEffect, RetryPolicy, TimeoutPolicy
from flowforge.domain.workflow import Edge, LoopPolicy, Node, Workflow
from flowforge_contracts.capability import CredentialRequirement
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from flowforge.application.compiler import CompiledExecutionPlan


class Runner:
    """Adapter exposing a behaviour coroutine as a node runner."""

    def __init__(self, behavior: object) -> None:
        self._behavior = behavior

    async def run(self, context: NodeContext) -> NodeResult:
        return await self._behavior(context)  # type: ignore[misc]


class FakeRegistry:
    """Registry mapping node types to scripted behaviours.

    Scripted test functions touch nothing external, so nodes default to
    :attr:`NodeEffect.PURE` here — repeating them is always safe. Tests that
    care about indeterminate-outcome handling pass ``effects`` explicitly.
    """

    def __init__(
        self,
        runners: Mapping[str, object],
        *,
        requirements: Mapping[str, Sequence[CredentialRequirement]] | None = None,
        effects: Mapping[str, NodeEffect] | None = None,
    ) -> None:
        self._runners = {
            node_type: behavior if hasattr(behavior, "run") else Runner(behavior)
            for node_type, behavior in runners.items()
        }
        self._requirements = requirements or {}
        self._effects = effects or {}

    def get(self, node_type: str) -> object:
        return self._runners[node_type]

    def __contains__(self, node_type: object) -> bool:
        return node_type in self._runners

    def list(self) -> Sequence[object]:
        return ()

    def requirements(self, node_type: str) -> Sequence[CredentialRequirement]:
        return self._requirements.get(node_type, ())

    def effect(self, node_type: str) -> NodeEffect:
        return self._effects.get(node_type, NodeEffect.PURE)


class _CredentialProvider:
    """CredentialProvider port backed by a behaviour coroutine."""

    def __init__(self, behavior: object) -> None:
        self._behavior = behavior

    async def resolve(
        self,
        credential_name: str,
        *,
        scopes: Sequence[str] = (),
        credential_type: str | None = None,
    ) -> object:
        return await self._behavior(  # type: ignore[misc]
            credential_name, scopes=scopes, credential_type=credential_type
        )


def _provider(behavior: object) -> _CredentialProvider:
    return _CredentialProvider(behavior)


def _node(
    node_id: str,
    node_type: str | None = None,
    *,
    retry_policy: RetryPolicy | None = None,
    timeout_policy: TimeoutPolicy | None = None,
    **config: object,
) -> Node:
    return Node(
        id=NodeId(node_id),
        node_type=node_type or node_id,
        name=f"node {node_id}",
        config=config,
        retry_policy=retry_policy,
        timeout_policy=timeout_policy,
    )


def _edge(source: str, target: str, **kwargs: object) -> Edge:
    return Edge(
        id=EdgeId(f"{source}-{target}"),
        source=NodeId(source),
        target=NodeId(target),
        **kwargs,
    )


def _plan(nodes: Sequence[Node], edges: Sequence[Edge], **kwargs: object) -> CompiledExecutionPlan:
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="wf",
        nodes=nodes,
        edges=edges,
        **kwargs,
    )
    return compile_workflow(workflow)


async def _record(bus: EventBus, events: list[ExecutionEvent]) -> None:
    async def handler(event: ExecutionEvent) -> None:
        events.append(event)

    bus.subscribe(handler)


async def test_linear_chain_routes_outputs() -> None:
    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success({"v": 1})

    async def b(context: NodeContext) -> NodeResult:
        return NodeResult.success({"double": context.inputs["a"]["v"] * 2})  # type: ignore[operator]

    async def c(context: NodeContext) -> NodeResult:
        return NodeResult.success({"quad": context.inputs["b"]["double"] * 2})  # type: ignore[operator]

    plan = _plan([_node("a"), _node("b"), _node("c")], [_edge("a", "b"), _edge("b", "c")])
    bus = EventBus()
    events: list[ExecutionEvent] = []
    await _record(bus, events)
    state = await WorkflowExecutor(
        plan=plan,
        registry=FakeRegistry({"a": a, "b": b, "c": c}),
        bus=bus,
    ).execute()

    assert state.status is ExecutionStatus.SUCCEEDED
    for node_id in ("a", "b", "c"):
        assert state.nodes[NodeId(node_id)].status is NodeStatus.SUCCEEDED
    assert state.nodes[NodeId("c")].output == {"quad": 4}
    kinds = [event.kind for event in events]
    assert kinds[0] == KIND_EXECUTION_STARTED
    assert kinds[-1] == KIND_EXECUTION_SUCCEEDED
    assert kinds.count(KIND_NODE_STARTED) == 3
    assert kinds.count(KIND_NODE_SUCCEEDED) == 3


async def test_parallel_batch_nodes_run_concurrently() -> None:
    entered = asyncio.Event()
    release = asyncio.Event()

    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    async def branch(context: NodeContext) -> NodeResult:
        entered.set()
        await asyncio.wait_for(release.wait(), timeout=1)
        return NodeResult.success()

    async def sink(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    plan = _plan(
        [_node("a"), _node("b"), _node("c"), _node("d")],
        [_edge("a", "b"), _edge("a", "c"), _edge("b", "d"), _edge("c", "d")],
    )
    executor = WorkflowExecutor(
        plan=plan,
        registry=FakeRegistry({"a": a, "b": branch, "c": branch, "d": sink}),
    )
    task = asyncio.create_task(executor.execute())
    await asyncio.wait_for(entered.wait(), timeout=1)
    release.set()
    state = await task
    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.nodes[NodeId("b")].status is NodeStatus.SUCCEEDED
    assert state.nodes[NodeId("c")].status is NodeStatus.SUCCEEDED


async def test_conditional_edge_skips_when_false() -> None:
    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success({"ok": False})

    plan = _plan(
        [_node("a"), _node("b"), _node("c")],
        [_edge("a", "b", condition="{{ output.ok == true }}"), _edge("b", "c")],
    )
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a})).execute()
    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.nodes[NodeId("b")].status is NodeStatus.SKIPPED
    assert state.nodes[NodeId("c")].status is NodeStatus.SKIPPED


async def test_conditional_edge_taken() -> None:
    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success({"ok": True})

    async def b(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    plan = _plan(
        [_node("a"), _node("b")],
        [_edge("a", "b", condition="output.ok == true")],
    )
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a, "b": b})).execute()
    assert state.nodes[NodeId("b")].status is NodeStatus.SUCCEEDED


async def test_all_join_ignores_inactive_conditional_route() -> None:
    """A false route is bypassed; it is not an absent ALL-join participant."""
    seen: list[dict[str, object]] = []

    async def active(context: NodeContext) -> NodeResult:
        return NodeResult.success({"take": True, "value": "active"})

    async def inactive(context: NodeContext) -> NodeResult:
        return NodeResult.success({"take": False, "value": "inactive"})

    async def joined(context: NodeContext) -> NodeResult:
        seen.append(dict(context.inputs))
        return NodeResult.success()

    plan = _plan(
        [_node("active"), _node("inactive"), _node("joined")],
        [
            _edge("active", "joined", condition="{{ output.take == true }}"),
            _edge("inactive", "joined", condition="{{ output.take == true }}"),
        ],
    )

    state = await WorkflowExecutor(
        plan=plan,
        registry=FakeRegistry({"active": active, "inactive": inactive, "joined": joined}),
    ).execute()

    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.nodes[NodeId("joined")].status is NodeStatus.SUCCEEDED
    assert seen == [{"active": {"take": True, "value": "active"}}]


async def test_all_join_skips_when_every_conditional_route_is_inactive() -> None:
    async def source(context: NodeContext) -> NodeResult:
        return NodeResult.success({"take": False})

    plan = _plan(
        [_node("a", "source"), _node("b", "source"), _node("joined")],
        [
            _edge("a", "joined", condition="{{ output.take == true }}"),
            _edge("b", "joined", condition="{{ output.take == true }}"),
        ],
    )
    state = await WorkflowExecutor(
        plan=plan,
        registry=FakeRegistry({"source": source}),
    ).execute()

    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.nodes[NodeId("joined")].status is NodeStatus.SKIPPED


async def test_condition_expression_error_fails_execution() -> None:
    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success({"ok": True})

    plan = _plan(
        [_node("a"), _node("b")],
        [_edge("a", "b", condition="{{ output.ok + }}")],
    )
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a})).execute()
    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert state.error.kind is ErrorKind.CONFIGURATION
    assert state.nodes[NodeId("b")].status is NodeStatus.PENDING


async def test_node_failure_fails_execution() -> None:
    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.failure("boom")

    plan = _plan([_node("a")], [])
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a})).execute()
    assert state.status is ExecutionStatus.FAILED
    failed = state.nodes[NodeId("a")]
    assert failed.status is NodeStatus.FAILED
    assert failed.last_attempt is not None
    assert failed.last_attempt.error is not None
    assert failed.last_attempt.error.message == "boom"
    assert state.error is not None
    assert state.error.message == "boom"


async def test_retry_then_success() -> None:
    calls = 0

    async def a(context: NodeContext) -> NodeResult:
        nonlocal calls
        calls += 1
        if calls < 3:
            return NodeResult.failure("flaky")
        return NodeResult.success()

    retry = RetryPolicy(max_attempts=3, base_delay_seconds=0.0)
    plan = _plan([_node("a", retry_policy=retry)], [])
    bus = EventBus()
    events: list[ExecutionEvent] = []
    await _record(bus, events)
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a}), bus=bus).execute()

    assert state.nodes[NodeId("a")].status is NodeStatus.SUCCEEDED
    assert len(state.nodes[NodeId("a")].attempts) == 3
    kinds = [event.kind for event in events]
    assert kinds.count(KIND_NODE_STARTED) == 3
    assert kinds.count(KIND_NODE_FAILED) == 2
    assert kinds.count(KIND_NODE_SUCCEEDED) == 1


async def test_retry_exhausted() -> None:
    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.failure("stuck")

    retry = RetryPolicy(max_attempts=2, base_delay_seconds=0.0)
    plan = _plan([_node("a", retry_policy=retry)], [])
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a})).execute()
    assert state.status is ExecutionStatus.FAILED
    assert state.nodes[NodeId("a")].status is NodeStatus.FAILED
    assert len(state.nodes[NodeId("a")].attempts) == 2
    assert state.error is not None
    assert state.error.message == "stuck"


async def test_timeout_then_success_on_retry() -> None:
    async def a(context: NodeContext) -> NodeResult:
        if context.attempt == 1:
            await asyncio.sleep(10)
        return NodeResult.success()

    timeout = TimeoutPolicy(timeout_seconds=0.05)
    retry = RetryPolicy(max_attempts=2, base_delay_seconds=0.0)
    plan = _plan([_node("a", timeout_policy=timeout, retry_policy=retry)], [])
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a})).execute()
    node = state.nodes[NodeId("a")]
    assert node.status is NodeStatus.SUCCEEDED
    assert len(node.attempts) == 2
    assert node.attempts[0].status is NodeStatus.TIMED_OUT
    assert node.attempts[1].status is NodeStatus.SUCCEEDED


async def test_timeout_exhausted() -> None:
    async def a(context: NodeContext) -> NodeResult:
        await asyncio.sleep(10)
        return NodeResult.success()

    timeout = TimeoutPolicy(timeout_seconds=0.05)
    plan = _plan([_node("a", timeout_policy=timeout)], [])
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a})).execute()
    assert state.status is ExecutionStatus.FAILED
    node = state.nodes[NodeId("a")]
    assert node.status is NodeStatus.TIMED_OUT
    assert state.error is not None
    assert state.error.kind is ErrorKind.TIMEOUT


async def test_hard_timeout_caps_total_time() -> None:
    async def a(context: NodeContext) -> NodeResult:
        await asyncio.sleep(10)
        return NodeResult.success()

    timeout = TimeoutPolicy(timeout_seconds=0.03, hard_timeout_seconds=0.05)
    retry = RetryPolicy(max_attempts=10, base_delay_seconds=0.0)
    plan = _plan([_node("a", timeout_policy=timeout, retry_policy=retry)], [])
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a})).execute()
    node = state.nodes[NodeId("a")]
    assert node.status is NodeStatus.TIMED_OUT
    assert len(node.attempts) >= 2
    assert len(node.attempts) <= 3


async def test_retry_backoff_elapses() -> None:
    calls = 0

    async def a(context: NodeContext) -> NodeResult:
        nonlocal calls
        calls += 1
        if calls == 1:
            return NodeResult.failure("flaky")
        return NodeResult.success()

    retry = RetryPolicy(max_attempts=2, base_delay_seconds=0.02, jitter=0.0)
    plan = _plan([_node("a", retry_policy=retry)], [])
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a})).execute()
    node = state.nodes[NodeId("a")]
    assert node.status is NodeStatus.SUCCEEDED
    assert len(node.attempts) == 2
    assert calls == 2


async def test_cancel_mid_attempt() -> None:
    async def a(context: NodeContext) -> NodeResult:
        await asyncio.sleep(10)
        return NodeResult.success()

    plan = _plan([_node("a")], [])
    bus = EventBus()
    events: list[ExecutionEvent] = []
    await _record(bus, events)
    executor = WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a}), bus=bus)
    task = asyncio.create_task(executor.execute())
    await asyncio.sleep(0.05)
    await executor.cancel()
    state = await task
    assert state.status is ExecutionStatus.CANCELLED
    assert state.nodes[NodeId("a")].status is NodeStatus.CANCELLED
    kinds = [event.kind for event in events]
    assert KIND_EXECUTION_CANCELLED in kinds
    assert kinds.count(KIND_NODE_STARTED) == 1


async def test_cancel_aborts_retry_backoff() -> None:
    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.failure("flaky")

    retry = RetryPolicy(max_attempts=5, base_delay_seconds=5.0, jitter=0.0)
    plan = _plan([_node("a", retry_policy=retry)], [])
    executor = WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a}))
    task = asyncio.create_task(executor.execute())
    await asyncio.sleep(0.1)
    await executor.cancel()
    state = await task
    assert state.status is ExecutionStatus.FAILED
    assert len(state.nodes[NodeId("a")].attempts) == 1


async def test_cancel_skips_other_nodes_in_same_batch() -> None:
    holder: dict[str, WorkflowExecutor] = {}

    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    async def b(context: NodeContext) -> NodeResult:
        await holder["executor"].cancel()
        await asyncio.sleep(10)
        return NodeResult.success()

    async def c(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    plan = _plan(
        [_node("a"), _node("b"), _node("c")],
        [_edge("a", "b"), _edge("a", "c")],
    )
    executor = WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a, "b": b, "c": c}))
    holder["executor"] = executor
    state = await executor.execute()
    assert state.status is ExecutionStatus.CANCELLED
    assert state.nodes[NodeId("b")].status is NodeStatus.CANCELLED
    assert state.nodes[NodeId("c")].status is NodeStatus.CANCELLED


async def test_cancel_before_execution() -> None:
    plan = _plan([_node("a")], [])
    executor = WorkflowExecutor(plan=plan, registry=FakeRegistry({}))
    await executor.cancel()
    state = await executor.execute()
    assert state.status is ExecutionStatus.CANCELLED
    assert state.nodes[NodeId("a")].status is NodeStatus.PENDING


async def test_durable_cancel_check_stops_at_the_next_batch_boundary() -> None:
    """A cancel recorded durably elsewhere (not this executor's own
    :meth:`cancel`) is folded in through the ``cancel_check`` callback at the
    same batch boundary ``max_duration_seconds`` is checked, so a node that
    has not started yet never runs."""
    seen: list[str] = []
    flagged = False

    async def a(context: NodeContext) -> NodeResult:
        nonlocal flagged
        seen.append("a")
        flagged = True
        return NodeResult.success()

    async def b(context: NodeContext) -> NodeResult:
        seen.append("b")
        return NodeResult.success()

    async def cancel_check() -> bool:
        return flagged

    plan = _plan([_node("a"), _node("b")], [_edge("a", "b")])
    executor = WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a, "b": b}))

    state = await executor.execute(cancel_check=cancel_check)

    assert seen == ["a"]
    assert state.status is ExecutionStatus.CANCELLED
    assert state.nodes[NodeId("a")].status is NodeStatus.SUCCEEDED
    assert state.nodes[NodeId("b")].status is NodeStatus.PENDING


async def test_durable_cancel_check_stops_a_loop_at_the_next_iteration_boundary() -> None:
    """Same guarantee, at a loop-iteration boundary instead of a batch one:
    the flag flips during the loop body's first pass, so a second iteration
    never starts even though ``max_iterations`` would otherwise allow it."""
    seen: list[str] = []
    flagged = False

    async def node_a(context: NodeContext) -> NodeResult:
        seen.append("a")
        return NodeResult.success()

    async def node_b(context: NodeContext) -> NodeResult:
        nonlocal flagged
        seen.append("b")
        flagged = True
        return NodeResult.success()

    async def cancel_check() -> bool:
        return flagged

    loop_edge = Edge(
        id=EdgeId("b-a-loop"),
        source=NodeId("b"),
        target=NodeId("a"),
        loop=LoopPolicy(max_iterations=5),
    )
    plan = _plan([_node("a"), _node("b")], [_edge("a", "b"), loop_edge])
    executor = WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": node_a, "b": node_b}))

    state = await executor.execute(cancel_check=cancel_check)

    assert seen == ["a", "b"]
    assert state.status is ExecutionStatus.CANCELLED


async def test_data_key_routing() -> None:
    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success({"value": 5, "other": 9})

    async def b(context: NodeContext) -> NodeResult:
        return NodeResult.success({"seen": context.inputs["a"]})

    plan = _plan(
        [_node("a"), _node("b")],
        [_edge("a", "b", data_key="value")],
    )
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a, "b": b})).execute()
    assert state.nodes[NodeId("b")].output == {"seen": 5}


async def test_missing_data_key_fails() -> None:
    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success({"other": 1})

    plan = _plan(
        [_node("a"), _node("b")],
        [_edge("a", "b", data_key="missing")],
    )
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a})).execute()
    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert state.error.kind is ErrorKind.CONFIGURATION
    assert "output key 'missing'" in state.error.message


async def test_unknown_node_type_fails() -> None:
    plan = _plan([_node("a", node_type="does.not.exist")], [])
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({})).execute()
    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert state.error.kind is ErrorKind.CONFIGURATION
    assert "unknown node type" in state.error.message


async def test_runner_expression_error_is_configuration() -> None:
    async def a(context: NodeContext) -> NodeResult:
        raise ExpressionError("bad template")

    plan = _plan([_node("a")], [])
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a})).execute()
    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert state.error.kind is ErrorKind.CONFIGURATION
    assert state.error.message == "bad template"


async def test_runner_raises_is_runtime_failure() -> None:
    async def a(context: NodeContext) -> NodeResult:
        raise RuntimeError("kaboom")

    plan = _plan([_node("a")], [])
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a})).execute()
    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert state.error.kind is ErrorKind.RUNTIME
    assert state.error.message == "kaboom"


async def test_config_interpolation() -> None:
    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success({"greeting": "hi"})

    async def b(context: NodeContext) -> NodeResult:
        return NodeResult.success(
            {
                "msg": context.config["msg"],
                "n": context.config["n"],
                "items": context.config["items"],
                "nested": context.config["nested"],
                "this_node": context.config["this_node"],
                "this_exec": context.config["this_exec"],
                "exec_id": context.config["exec_id"],
                "factor": context.config["factor"],
            }
        )

    plan = _plan(
        [
            _node("a"),
            _node(
                "b",
                msg="{{ inputs.a.greeting }} world",
                n="{{ workflow.n }}",
                items=["{{ inputs.a.greeting }}"],
                nested={"x": "{{ inputs.a.greeting }}"},
                this_node="{{ this.node_name }}",
                this_exec="{{ this.execution_id }}",
                exec_id="{{ execution_id }}",
                factor=7,
            ),
        ],
        [_edge("a", "b")],
    )
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a, "b": b})).execute(
        inputs={"n": 42}
    )
    output = state.nodes[NodeId("b")].output
    assert output is not None
    assert output["msg"] == "hi world"
    assert output["n"] == 42
    assert output["items"] == ["hi"]
    assert output["nested"] == {"x": "hi"}
    assert output["this_node"] == "node b"
    assert output["this_exec"] == output["exec_id"]
    assert UUID(output["exec_id"]) == state.execution_id
    assert output["factor"] == 7


async def test_execution_id_interpolation_stable_across_retries() -> None:
    calls = 0
    execution_ids: list[str] = []

    async def flaky(context: NodeContext) -> NodeResult:
        nonlocal calls
        calls += 1
        execution_ids.append(str(context.config["execution_id"]))
        if calls == 1:
            return NodeResult.failure("boom")
        return NodeResult.success({"ok": True})

    plan = _plan(
        [
            _node(
                "a",
                execution_id="{{ execution_id }}",
                retry_policy=RetryPolicy(max_attempts=2, base_delay_seconds=0),
            )
        ],
        [],
    )
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": flaky})).execute()
    assert state.status is ExecutionStatus.SUCCEEDED
    assert len(execution_ids) == 2
    assert execution_ids[0] == execution_ids[1]
    assert UUID(execution_ids[0]) == state.execution_id


async def test_resume_continues_without_rerunning_completed() -> None:
    calls: list[str] = []

    async def a(context: NodeContext) -> NodeResult:
        calls.append("a")
        return NodeResult.success({"done": True})

    async def b(context: NodeContext) -> NodeResult:
        calls.append("b")
        return NodeResult.success({"next": True})

    async def c(context: NodeContext) -> NodeResult:
        calls.append("c")
        return NodeResult.success()

    plan = _plan([_node("a"), _node("b"), _node("c")], [_edge("a", "b"), _edge("b", "c")])
    node_a = replace(
        NodeExecution(NodeId("a")).start(1).finish(NodeStatus.SUCCEEDED),
        output={"done": True},
    )
    snapshot = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=plan.workflow_id,
        status=ExecutionStatus.PAUSED,
        started_at=datetime.now(UTC),
        nodes={
            NodeId("a"): node_a,
            NodeId("b"): NodeExecution(NodeId("b")),
            NodeId("c"): NodeExecution(NodeId("c")),
        },
    )
    bus = EventBus()
    events: list[ExecutionEvent] = []
    await _record(bus, events)
    state = await WorkflowExecutor(
        plan=plan, registry=FakeRegistry({"a": a, "b": b, "c": c}), bus=bus
    ).execute(resume_from=snapshot)

    assert state.status is ExecutionStatus.SUCCEEDED
    assert calls == ["b", "c"]
    assert state.nodes[NodeId("a")].output == {"done": True}
    kinds = [event.kind for event in events]
    assert KIND_EXECUTION_RESUMED in kinds
    assert KIND_EXECUTION_STARTED not in kinds


async def test_resume_continues_schedule_sequence_after_durable_high_watermark() -> None:
    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    plan = _plan([_node("a")], [])
    snapshot = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=plan.workflow_id,
        workflow_version=plan.version,
        status=ExecutionStatus.RUNNING,
        started_at=datetime.now(UTC),
        nodes={NodeId("a"): NodeExecution(NodeId("a"))},
        schedule_sequence=50,
    )
    bus = EventBus()
    events: list[ExecutionEvent] = []
    sequence_checkpoints: list[int] = []
    await _record(bus, events)

    async def save_sequence(state: ExecutionState) -> None:
        sequence_checkpoints.append(state.schedule_sequence)

    state = await WorkflowExecutor(
        plan=plan,
        registry=FakeRegistry({"a": a}),
        bus=bus,
    ).execute(
        execution_id=snapshot.execution_id,
        resume_from=snapshot,
        on_sequence_checkpoint=save_sequence,
    )

    sequences = [event.schedule_sequence for event in events]
    assert sequences == list(range(51, 51 + len(events)))
    assert sequence_checkpoints == sequences
    assert state.schedule_sequence == sequences[-1]


async def test_resume_terminal_returns_immediately() -> None:
    plan = _plan([_node("a")], [])
    snapshot = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=plan.workflow_id,
        status=ExecutionStatus.SUCCEEDED,
        started_at=datetime.now(UTC),
        finished_at=datetime.now(UTC),
        nodes={NodeId("a"): NodeExecution(NodeId("a")).start(1).finish(NodeStatus.SUCCEEDED)},
    )
    bus = EventBus()
    events: list[ExecutionEvent] = []
    await _record(bus, events)
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({}), bus=bus).execute(
        resume_from=snapshot
    )
    assert state is snapshot
    assert events == []


async def test_resume_failed_node_reruns() -> None:
    calls: list[str] = []

    async def a(context: NodeContext) -> NodeResult:
        calls.append("a")
        return NodeResult.success()

    async def b(context: NodeContext) -> NodeResult:
        calls.append("b")
        return NodeResult.failure("still failing")

    retry = RetryPolicy(max_attempts=2, base_delay_seconds=0.0)
    plan = _plan([_node("a"), _node("b", retry_policy=retry)], [_edge("a", "b")])
    node_a = replace(
        NodeExecution(NodeId("a")).start(1).finish(NodeStatus.SUCCEEDED),
        output={},
    )
    node_b = NodeExecution(NodeId("b")).start(1).finish(NodeStatus.FAILED)
    snapshot = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=plan.workflow_id,
        status=ExecutionStatus.RUNNING,
        started_at=datetime.now(UTC),
        nodes={NodeId("a"): node_a, NodeId("b"): node_b},
    )
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a, "b": b})).execute(
        resume_from=snapshot
    )
    assert state.status is ExecutionStatus.FAILED
    assert calls == ["b"]
    assert len(state.nodes[NodeId("b")].attempts) == 2


async def test_resume_failed_node_without_retry_does_not_rerun() -> None:
    calls: list[str] = []

    async def a(context: NodeContext) -> NodeResult:
        calls.append("a")
        return NodeResult.success()

    async def b(context: NodeContext) -> NodeResult:
        calls.append("b")
        return NodeResult.success()

    plan = _plan([_node("a"), _node("b")], [_edge("a", "b")])
    node_a = replace(
        NodeExecution(NodeId("a")).start(1).finish(NodeStatus.SUCCEEDED),
        output={},
    )
    node_b = NodeExecution(NodeId("b")).start(1).finish(NodeStatus.FAILED)
    snapshot = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=plan.workflow_id,
        status=ExecutionStatus.RUNNING,
        started_at=datetime.now(UTC),
        nodes={NodeId("a"): node_a, NodeId("b"): node_b},
    )
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a, "b": b})).execute(
        resume_from=snapshot
    )
    assert state.status is ExecutionStatus.FAILED
    assert calls == []
    assert len(state.nodes[NodeId("b")].attempts) == 1


async def test_suspended_node_pauses_execution() -> None:
    calls: list[str] = []

    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success({"x": 1})

    async def wait(context: NodeContext) -> NodeResult:
        return NodeResult.suspend(reason="need a decision")

    async def c(context: NodeContext) -> NodeResult:
        calls.append("c")
        return NodeResult.success()

    plan = _plan([_node("a"), _node("wait"), _node("c")], [_edge("a", "wait"), _edge("wait", "c")])
    bus = EventBus()
    events: list[ExecutionEvent] = []
    await _record(bus, events)
    checkpoints: list[ExecutionState] = []

    async def on_checkpoint(state: ExecutionState) -> None:
        checkpoints.append(state)

    state = await WorkflowExecutor(
        plan=plan, registry=FakeRegistry({"a": a, "wait": wait, "c": c}), bus=bus
    ).execute(on_checkpoint=on_checkpoint)

    assert state.status is ExecutionStatus.PAUSED
    assert state.nodes[NodeId("wait")].status is NodeStatus.WAITING
    assert state.nodes[NodeId("c")].status is NodeStatus.PENDING
    assert state.waiting_node_id == NodeId("wait")
    assert calls == []
    kinds = [event.kind for event in events]
    assert KIND_NODE_WAITING in kinds
    assert kinds[-1] == KIND_EXECUTION_PAUSED
    # The job is acked cleanly -- nothing failed -- so no execution.failed event.
    assert "execution.failed" not in kinds
    assert checkpoints
    assert checkpoints[-1].status is ExecutionStatus.PAUSED
    assert checkpoints[-1].nodes[NodeId("wait")].status is NodeStatus.WAITING


async def test_resume_delivers_payload_as_waiting_node_output() -> None:
    async def wait(context: NodeContext) -> NodeResult:
        raise AssertionError("a resumed wait node must not run again")

    async def c(context: NodeContext) -> NodeResult:
        return NodeResult.success({"seen": context.inputs["wait"]["decision"]})

    plan = _plan([_node("wait"), _node("c")], [_edge("wait", "c")])
    waiting_node = NodeExecution(NodeId("wait")).start(1).suspend()
    resumed_node = waiting_node.resume_with_output({"decision": "approved"})
    snapshot = ExecutionState(
        execution_id=ExecutionId(uuid4()),
        workflow_id=plan.workflow_id,
        status=ExecutionStatus.PAUSED,
        started_at=datetime.now(UTC),
        nodes={NodeId("wait"): resumed_node, NodeId("c"): NodeExecution(NodeId("c"))},
    )
    bus = EventBus()
    events: list[ExecutionEvent] = []
    await _record(bus, events)
    state = await WorkflowExecutor(
        plan=plan, registry=FakeRegistry({"wait": wait, "c": c}), bus=bus
    ).execute(resume_from=snapshot)

    assert state.status is ExecutionStatus.SUCCEEDED
    assert state.nodes[NodeId("c")].output == {"seen": "approved"}
    kinds = [event.kind for event in events]
    assert KIND_EXECUTION_RESUMED in kinds


async def test_ordering_ids_stay_monotone_across_pause_and_resume() -> None:
    async def wait(context: NodeContext) -> NodeResult:
        return NodeResult.suspend()

    async def c(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    plan = _plan([_node("wait"), _node("c")], [_edge("wait", "c")])
    execution_id = ExecutionId(uuid4())
    first_bus = EventBus()
    first_events: list[ExecutionEvent] = []
    await _record(first_bus, first_events)
    paused = await WorkflowExecutor(
        plan=plan, registry=FakeRegistry({"wait": wait, "c": c}), bus=first_bus
    ).execute(execution_id=execution_id)
    assert paused.status is ExecutionStatus.PAUSED

    waiting_node = paused.nodes[NodeId("wait")]
    resumed_node = waiting_node.resume_with_output({})
    resumed_snapshot = replace(paused, nodes={**paused.nodes, NodeId("wait"): resumed_node})

    second_bus = EventBus()
    second_events: list[ExecutionEvent] = []
    await _record(second_bus, second_events)
    final = await WorkflowExecutor(
        plan=plan, registry=FakeRegistry({"wait": wait, "c": c}), bus=second_bus
    ).execute(
        execution_id=execution_id,
        resume_from=resumed_snapshot,
        sequence_floor=paused.schedule_sequence,
    )

    assert final.status is ExecutionStatus.SUCCEEDED
    all_sequences = [e.schedule_sequence for e in first_events] + [
        e.schedule_sequence for e in second_events
    ]
    assert all_sequences == sorted(all_sequences)
    assert all_sequences == list(range(1, len(all_sequences) + 1))


async def test_failing_event_handler_does_not_abort_execution() -> None:
    """A subscriber's own failure must not affect the run it is watching.

    ``EventBus.publish`` isolates handlers from each other and from the
    publisher; the executor must complete normally regardless of what a
    subscriber does when it is notified.
    """

    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    bus = EventBus()

    async def boom(event: ExecutionEvent) -> None:
        raise RuntimeError("subscriber failed")

    bus.subscribe(boom)
    plan = _plan([_node("a")], [])
    executor = WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a}), bus=bus)

    state = await executor.execute()

    assert state.status is ExecutionStatus.SUCCEEDED


async def test_a_subscriber_exploding_on_node_started_does_not_fail_the_run() -> None:
    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    bus = EventBus()

    async def boom(event: ExecutionEvent) -> None:
        if event.kind == KIND_NODE_STARTED:
            raise RuntimeError("subscriber exploded")

    bus.subscribe(boom)
    plan = _plan([_node("a")], [])
    executor = WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a}), bus=bus)

    state = await executor.execute()

    assert state.status is ExecutionStatus.SUCCEEDED


async def test_execution_started_event_carries_ids() -> None:
    async def a(context: NodeContext) -> NodeResult:
        return NodeResult.success()

    plan = _plan([_node("a")], [])
    bus = EventBus()
    events: list[ExecutionEvent] = []
    await _record(bus, events)
    execution_id = ExecutionId(uuid4())
    await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a}), bus=bus).execute(
        execution_id=execution_id
    )
    started = next(event for event in events if event.kind == KIND_EXECUTION_STARTED)
    assert started.execution_id == execution_id
    assert started.workflow_id == plan.workflow_id


async def test_node_receives_resolved_credentials() -> None:
    seen: list[Mapping[str, object]] = []

    async def a(context: NodeContext) -> NodeResult:
        seen.append(dict(context.credentials))
        return NodeResult.success({"received": dict(context.credentials)})

    async def provider(name: str, *, scopes: Sequence[str], credential_type: str | None) -> object:
        assert name == "notifly-prod"
        assert credential_type == "api_key"
        return {"value": "secret"}

    requirements = [CredentialRequirement(name="api_key", credential_type="api_key")]
    plan = _plan([_node("a", "caller", credential="notifly-prod")], [])
    executor = WorkflowExecutor(
        plan=plan,
        registry=FakeRegistry({"caller": a}, requirements={"caller": requirements}),
        credential_provider=_provider(provider),
    )
    state = await executor.execute()
    assert state.status is ExecutionStatus.SUCCEEDED
    assert seen == [{"api_key": {"value": "secret"}}]


async def test_node_without_requirements_receives_empty_credentials() -> None:
    seen: list[Mapping[str, object]] = []

    async def a(context: NodeContext) -> NodeResult:
        seen.append(dict(context.credentials))
        return NodeResult.success()

    async def provider(name: str, *, scopes: Sequence[str], credential_type: str | None) -> object:
        raise AssertionError("provider must not be consulted")

    plan = _plan([_node("a")], [])
    executor = WorkflowExecutor(
        plan=plan,
        registry=FakeRegistry({"a": a}),
        credential_provider=_provider(provider),
    )
    state = await executor.execute()
    assert state.status is ExecutionStatus.SUCCEEDED
    assert seen == [{}]


async def test_node_without_provider_receives_empty_credentials() -> None:
    seen: list[Mapping[str, object]] = []

    async def a(context: NodeContext) -> NodeResult:
        seen.append(dict(context.credentials))
        return NodeResult.success()

    plan = _plan([_node("a")], [])
    state = await WorkflowExecutor(plan=plan, registry=FakeRegistry({"a": a})).execute()
    assert state.status is ExecutionStatus.SUCCEEDED
    assert seen == [{}]


async def test_missing_required_credential_fails_with_configuration_error() -> None:
    async def a(context: NodeContext) -> NodeResult:
        raise AssertionError("node must not run without its credential")

    async def provider(name: str, *, scopes: Sequence[str], credential_type: str | None) -> object:
        raise KeyError(name)

    requirements = [CredentialRequirement(name="api_key", credential_type="api_key")]
    plan = _plan([_node("a", "caller", credential="missing-prod")], [])
    executor = WorkflowExecutor(
        plan=plan,
        registry=FakeRegistry({"caller": a}, requirements={"caller": requirements}),
        credential_provider=_provider(provider),
    )
    state = await executor.execute()
    assert state.status is ExecutionStatus.FAILED
    assert state.error is not None
    assert state.error.kind is ErrorKind.CONFIGURATION
    assert "missing-prod" in state.error.message


async def test_credential_config_reference_is_interpolated_first() -> None:
    seen: list[Mapping[str, object]] = []

    async def a(context: NodeContext) -> NodeResult:
        seen.append(dict(context.credentials))
        return NodeResult.success()

    async def provider(name: str, *, scopes: Sequence[str], credential_type: str | None) -> object:
        assert name == "resolved-name"
        return {"value": "secret"}

    requirements = [CredentialRequirement(name="api_key", credential_type="api_key")]
    plan = _plan([_node("a", "caller", credential="{{ workflow.name }}")], [])
    executor = WorkflowExecutor(
        plan=plan,
        registry=FakeRegistry({"caller": a}, requirements={"caller": requirements}),
        credential_provider=_provider(provider),
    )
    state = await executor.execute(inputs={"name": "resolved-name"})
    assert state.status is ExecutionStatus.SUCCEEDED
    assert seen == [{"api_key": {"value": "secret"}}]
