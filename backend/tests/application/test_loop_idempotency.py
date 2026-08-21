"""Idempotency identity across loop iterations.

``NodeContext.idempotency_key`` deliberately excludes ``attempt`` so that a
*retry* of a node re-presents the same key and a well-behaved external service
replays its original result instead of applying the side effect twice.

A loop iteration is the opposite case. Iteration 2 of a ``notify`` node inside
a loop body is not a retry of iteration 1 — it is a second, intended side
effect. If both iterations present the same key, a service that honours the
key suppresses every iteration after the first, and the loop silently performs
one unit of work no matter how many times it runs.

These tests pin the distinction: stable across attempts, distinct across
iterations.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.compiler import compile_workflow
from flowforge.application.events import EventBus
from flowforge.application.executor import WorkflowExecutor
from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
from flowforge.domain.policies import NodeEffect, RetryPolicy
from flowforge.domain.workflow import Edge, LoopPolicy, Node, Workflow
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge.application.compiler import CompiledExecutionPlan
    from flowforge_contracts.capability import CredentialRequirement


class _Runner:
    def __init__(self, behavior: object) -> None:
        self._behavior = behavior

    async def run(self, context: NodeContext) -> NodeResult:
        return await self._behavior(context)  # type: ignore[misc]


class _Registry:
    def __init__(self, runners: dict[str, object]) -> None:
        self._runners = {key: _Runner(value) for key, value in runners.items()}

    def get(self, node_type: str) -> object:
        return self._runners[node_type]

    def __contains__(self, node_type: object) -> bool:
        return node_type in self._runners

    def list(self) -> Sequence[object]:
        return ()

    def requirements(self, node_type: str) -> Sequence[CredentialRequirement]:
        return ()

    def effect(self, node_type: str) -> NodeEffect:
        return NodeEffect.PURE


def _loop_plan(*, condition: str, max_iterations: int = 3) -> CompiledExecutionPlan:
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="loop",
        nodes=[
            Node(id=NodeId("start"), node_type="start", name="start"),
            Node(id=NodeId("body"), node_type="body", name="body"),
        ],
        edges=[
            Edge(id=EdgeId("start-body"), source=NodeId("start"), target=NodeId("body")),
            Edge(
                id=EdgeId("body-start"),
                source=NodeId("body"),
                target=NodeId("start"),
                input_key="carry",
                condition=condition,
                loop=LoopPolicy(max_iterations=max_iterations),
            ),
        ],
    )
    return compile_workflow(workflow)


async def test_idempotency_key_is_distinct_per_loop_iteration() -> None:
    """A loop body's side effect is intended once per iteration, not once per run.

    An external service that honours ``idempotency_key`` must see a different
    key each time round, or it deduplicates iterations 2..N into nothing.
    """
    keys: list[str] = []

    async def start(context: NodeContext) -> NodeResult:
        carried = context.inputs.get("carry")
        count = carried.get("count", 0) if isinstance(carried, dict) else 0
        return NodeResult.success({"count": count + 1})

    async def body(context: NodeContext) -> NodeResult:
        keys.append(context.idempotency_key)
        upstream = context.inputs["start"]
        assert isinstance(upstream, dict)
        return NodeResult.success({"count": upstream["count"]})

    state = await WorkflowExecutor(
        plan=_loop_plan(condition="output.count < 3"),
        registry=_Registry({"start": start, "body": body}),
        bus=EventBus(),
    ).execute()

    assert state.status is ExecutionStatus.SUCCEEDED
    assert len(keys) == 3, f"expected the body to run three times, ran {len(keys)}"
    assert len(set(keys)) == len(keys), (
        "every loop iteration presented the same idempotency key "
        f"({keys[0]!r}); a deduplicating service would suppress "
        f"{len(keys) - 1} of {len(keys)} iterations"
    )


async def test_idempotency_key_is_stable_across_retries_of_one_iteration() -> None:
    """Distinguishing iterations must not accidentally distinguish attempts.

    A retry is the same logical side effect and must re-present the same key,
    otherwise a retried payment is charged twice.
    """
    keys: list[str] = []

    async def flaky(context: NodeContext) -> NodeResult:
        keys.append(context.idempotency_key)
        if context.attempt < 3:
            raise RuntimeError("transient")
        return NodeResult.success({"ok": True})

    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="retry",
        nodes=[
            Node(
                id=NodeId("flaky"),
                node_type="flaky",
                name="flaky",
                retry_policy=RetryPolicy(max_attempts=3, base_delay_seconds=0.0),
            )
        ],
        edges=[],
    )

    state = await WorkflowExecutor(
        plan=compile_workflow(workflow),
        registry=_Registry({"flaky": flaky}),
        bus=EventBus(),
    ).execute()

    assert state.status is ExecutionStatus.SUCCEEDED
    assert len(keys) == 3, f"expected three attempts, saw {len(keys)}"
    assert len(set(keys)) == 1, f"a retry must reuse its key, saw {sorted(set(keys))}"


async def test_wire_protocol_carries_iteration_to_out_of_process_plugins() -> None:
    """Both hosting modes must present the same key, or a plugin's behaviour
    depends on where it happens to be hosted."""
    from flowforge.infrastructure.plugins.node_context import build_node_context
    from flowforge_contracts.protocol import ExecuteRequest

    execution_id = uuid4()
    in_process = NodeContext(
        workflow_id=uuid4(),
        execution_id=execution_id,
        node_id="send",
        node_name="send",
        attempt=1,
        iteration=3,
    )
    request = ExecuteRequest(
        node_type="notify",
        execution_id=str(execution_id),
        node_id="send",
        node_name="send",
        attempt=1,
        iteration=3,
    )
    round_tripped = ExecuteRequest.from_mapping(request.to_mapping())
    out_of_process = build_node_context(round_tripped)

    assert round_tripped.iteration == 3
    assert out_of_process.idempotency_key == in_process.idempotency_key
    assert out_of_process.idempotency_key == f"{execution_id}#3:send"


async def test_first_iteration_keeps_the_historical_key_form() -> None:
    """Workflows without loops, and keys already stored for them, are untouched."""
    from flowforge.infrastructure.plugins.node_context import build_node_context
    from flowforge_contracts.protocol import ExecuteRequest

    execution_id = uuid4()
    context = NodeContext(
        workflow_id=uuid4(),
        execution_id=execution_id,
        node_id="send",
        node_name="send",
        attempt=1,
    )
    assert context.idempotency_key == f"{execution_id}:send"

    # A host that predates the field omits it entirely; the plugin must still
    # derive the historical key rather than a random one.
    legacy = ExecuteRequest.from_mapping(
        {"node_type": "notify", "execution_id": str(execution_id), "node_id": "send"}
    )
    assert "iteration" not in ExecuteRequest(node_type="notify").to_mapping()
    assert build_node_context(legacy).idempotency_key == f"{execution_id}:send"


async def test_iteration_suffix_cannot_collide_with_a_crafted_node_id() -> None:
    """A node id is free-form, so the iteration marker must not live on it."""
    execution_id = uuid4()
    crafted = NodeContext(
        workflow_id=uuid4(),
        execution_id=execution_id,
        node_id="send#2",
        node_name="send#2",
        attempt=1,
    )
    genuine = NodeContext(
        workflow_id=uuid4(),
        execution_id=execution_id,
        node_id="send",
        node_name="send",
        attempt=1,
        iteration=2,
    )
    assert crafted.idempotency_key != genuine.idempotency_key
