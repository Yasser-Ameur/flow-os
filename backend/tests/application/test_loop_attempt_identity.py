"""What ``attempt`` means for a node inside a loop body.

``attempt`` answers one question for a node author: *is this a retry of work I
already tried?* The overwhelmingly common use is ``if context.attempt > 1``,
and the protocol documents it as "the only identifier that changes on retry".

A loop iteration is not a retry. Iteration 3 of a node that has never failed
is its first and only try of that pass, and reporting ``attempt=3`` tells the
node — and the operator reading "Running - attempt 3" in the UI — that it
failed twice when it did not.

The recorded attempt history is therefore per iteration. The full cross-
iteration forensic record lives in the event stream, where every
``node.started``/``node.failed`` event carries both ``attempt`` and
``iteration``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.application.compiler import compile_workflow
from flowforge.application.events import (
    KIND_NODE_STARTED,
    EventBus,
    ExecutionEvent,
)
from flowforge.application.executor import WorkflowExecutor
from flowforge.domain.execution import ExecutionStatus
from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
from flowforge.domain.policies import NodeEffect, RetryPolicy
from flowforge.domain.workflow import Edge, LoopPolicy, Node, Workflow
from flowforge_sdk import NodeContext, NodeResult

if TYPE_CHECKING:
    from collections.abc import Sequence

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


def _loop_workflow(*, body_retry: RetryPolicy | None = None) -> Workflow:
    return Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="loop",
        nodes=[
            Node(id=NodeId("start"), node_type="start", name="start"),
            Node(id=NodeId("body"), node_type="body", name="body", retry_policy=body_retry),
        ],
        edges=[
            Edge(id=EdgeId("start-body"), source=NodeId("start"), target=NodeId("body")),
            Edge(
                id=EdgeId("body-start"),
                source=NodeId("body"),
                target=NodeId("start"),
                input_key="carry",
                condition="output.count < 3",
                loop=LoopPolicy(max_iterations=3),
            ),
        ],
    )


async def _counter(context: NodeContext) -> NodeResult:
    carried = context.inputs.get("carry")
    count = carried.get("count", 0) if isinstance(carried, dict) else 0
    return NodeResult.success({"count": count + 1})


async def test_a_node_that_never_fails_always_reports_attempt_one() -> None:
    """Three clean iterations are three first tries, not one try retried twice."""
    seen: list[tuple[int, int]] = []

    async def body(context: NodeContext) -> NodeResult:
        seen.append((context.iteration, context.attempt))
        upstream = context.inputs["start"]
        assert isinstance(upstream, dict)
        return NodeResult.success({"count": upstream["count"]})

    state = await WorkflowExecutor(
        plan=compile_workflow(_loop_workflow()),
        registry=_Registry({"start": _counter, "body": body}),
        bus=EventBus(),
    ).execute()

    assert state.status is ExecutionStatus.SUCCEEDED
    assert seen == [(1, 1), (2, 1), (3, 1)], (
        f"a loop body that never failed reported a rising attempt number; saw {seen}"
    )


async def test_retries_within_one_iteration_still_count_up() -> None:
    """Resetting per iteration must not stop a real retry from being visible."""
    seen: list[tuple[int, int]] = []

    async def body(context: NodeContext) -> NodeResult:
        seen.append((context.iteration, context.attempt))
        # Fail once on the second iteration only.
        if context.iteration == 2 and context.attempt == 1:
            raise RuntimeError("transient")
        upstream = context.inputs["start"]
        assert isinstance(upstream, dict)
        return NodeResult.success({"count": upstream["count"]})

    state = await WorkflowExecutor(
        plan=compile_workflow(
            _loop_workflow(body_retry=RetryPolicy(max_attempts=2, base_delay_seconds=0.0))
        ),
        registry=_Registry({"start": _counter, "body": body}),
        bus=EventBus(),
    ).execute()

    assert state.status is ExecutionStatus.SUCCEEDED
    assert seen == [(1, 1), (2, 1), (2, 2), (3, 1)], (
        f"expected one retry inside iteration 2 and clean first tries elsewhere, saw {seen}"
    )


async def test_recorded_attempts_describe_the_current_iteration() -> None:
    """``attempts`` is a current-state projection, not a cross-iteration log.

    "three attempts, all succeeded" is not a coherent retry record.
    """

    async def body(context: NodeContext) -> NodeResult:
        upstream = context.inputs["start"]
        assert isinstance(upstream, dict)
        return NodeResult.success({"count": upstream["count"]})

    state = await WorkflowExecutor(
        plan=compile_workflow(_loop_workflow()),
        registry=_Registry({"start": _counter, "body": body}),
        bus=EventBus(),
    ).execute()

    attempts = state.nodes[NodeId("body")].attempts
    assert [attempt.number for attempt in attempts] == [1], (
        f"expected the final iteration's single try, saw {[a.number for a in attempts]}"
    )


async def test_event_stream_retains_every_iteration() -> None:
    """Resetting per-iteration state must not lose the forensic history."""
    events: list[ExecutionEvent] = []
    bus = EventBus()

    async def handler(event: ExecutionEvent) -> None:
        events.append(event)

    bus.subscribe(handler)

    async def body(context: NodeContext) -> NodeResult:
        upstream = context.inputs["start"]
        assert isinstance(upstream, dict)
        return NodeResult.success({"count": upstream["count"]})

    await WorkflowExecutor(
        plan=compile_workflow(_loop_workflow()),
        registry=_Registry({"start": _counter, "body": body}),
        bus=bus,
    ).execute()

    starts = [
        (event.iteration, event.attempt)
        for event in events
        if event.kind == KIND_NODE_STARTED and event.node_id == NodeId("body")
    ]
    assert starts == [(1, 1), (2, 1), (3, 1)], (
        f"the event stream must still show every iteration, saw {starts}"
    )
