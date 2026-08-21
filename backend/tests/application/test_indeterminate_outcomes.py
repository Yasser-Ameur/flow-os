"""Tests for lost-outcome handling and effect-gated retries.

The distinction under test is the one that keeps a workflow engine honest:

* a node that **reports** failure asserted its own outcome, so retrying it is
  ordinary behaviour;
* a node whose answer was **lost** — the plugin died, the transport closed, the
  request timed out in flight — may or may not have done its work, and
  retrying it can duplicate a payment, a notification, or a published message.

FlowOS resolves that ambiguity from the node's declared
:class:`~flowforge.domain.policies.NodeEffect`, never by guessing.
"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.compiler import compile_workflow
from flowforge.application.events import (
    KIND_NODE_FAILED,
    KIND_NODE_UNKNOWN,
    EventBus,
    ExecutionEvent,
)
from flowforge.application.executor import WorkflowExecutor
from flowforge.domain.errors import IndeterminateOutcomeError
from flowforge.domain.execution import ErrorKind, ExecutionStatus, NodeStatus
from flowforge.domain.ids import NodeId, WorkflowId
from flowforge.domain.policies import NodeEffect, RetryPolicy, TimeoutPolicy
from flowforge.domain.workflow import Node, Workflow
from flowforge_contracts.capability import CredentialRequirement
from flowforge_sdk import NodeContext, NodeManifest, NodeResult

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from flowforge.application.compiler import CompiledExecutionPlan


class _Runner:
    """Adapter exposing a behaviour coroutine as a node runner."""

    def __init__(self, behavior: object, node_type: str = "a") -> None:
        self.manifest = NodeManifest(node_type=node_type, display_name=node_type)
        self._behavior = behavior

    async def run(self, context: NodeContext) -> NodeResult:
        return await self._behavior(context)  # type: ignore[misc]


class _Registry:
    """Minimal NodeRegistry double with explicit per-node effects."""

    def __init__(
        self,
        runners: Mapping[str, object],
        *,
        effects: Mapping[str, NodeEffect] | None = None,
        requirements: Mapping[str, Sequence[CredentialRequirement]] | None = None,
        report_effects: bool = True,
    ) -> None:
        self._runners = {
            node_type: behavior if hasattr(behavior, "run") else _Runner(behavior, node_type)
            for node_type, behavior in runners.items()
        }
        self._effects = effects or {}
        self._requirements = requirements or {}
        if not report_effects:
            # Simulates a narrow adapter that cannot report effects at all.
            del self.effect  # type: ignore[misc]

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


class _RegistryWithoutEffects(_Registry):
    """A registry that does not implement ``effect`` at all."""

    effect = None  # type: ignore[assignment]


class _CredentialProvider:
    def __init__(self, behavior: object) -> None:
        self._behavior = behavior

    async def resolve(
        self,
        credential_name: str,
        *,
        scopes: Sequence[str] = (),
        credential_type: str | None = None,
    ) -> Mapping[str, str]:
        return await self._behavior(credential_name)  # type: ignore[misc]


class _LosingRunner:
    """A runner whose answer is always lost rather than reported."""

    def __init__(self, node_type: str = "a") -> None:
        self.manifest = NodeManifest(node_type=node_type, display_name="Lost")
        self.calls = 0

    async def run(self, context: NodeContext) -> NodeResult:
        self.calls += 1
        raise IndeterminateOutcomeError("plugin process died before answering")


def _plan(
    node_type: str = "a",
    *,
    retry: RetryPolicy | None = None,
    timeout: TimeoutPolicy | None = None,
) -> CompiledExecutionPlan:
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="wf",
        nodes=[
            Node(
                id=NodeId("a"),
                node_type=node_type,
                name="node a",
                retry_policy=retry,
                timeout_policy=timeout,
            )
        ],
        edges=[],
    )
    return compile_workflow(workflow)


class TestLostAnswerIsNotAFailure:
    async def test_unsafe_node_stops_at_unknown_instead_of_retrying(self) -> None:
        runner = _LosingRunner()
        plan = _plan(retry=RetryPolicy(max_attempts=5, base_delay_seconds=0.0))

        state = await WorkflowExecutor(
            plan=plan, registry=_Registry({"a": runner}, effects={"a": NodeEffect.UNSAFE})
        ).execute()

        node = state.nodes[NodeId("a")]
        assert node.status is NodeStatus.UNKNOWN
        # The retry policy permitted five attempts; exactly one was made.
        assert runner.calls == 1
        assert len(node.attempts) == 1
        assert state.status is ExecutionStatus.FAILED
        assert state.error is not None
        assert state.error.kind is ErrorKind.INDETERMINATE

    async def test_unknown_error_names_the_effect_that_blocked_the_retry(self) -> None:
        plan = _plan()

        state = await WorkflowExecutor(
            plan=plan, registry=_Registry({"a": _LosingRunner()}, effects={"a": NodeEffect.UNSAFE})
        ).execute()

        assert state.error is not None
        assert "unsafe" in state.error.message
        assert "not safe to repeat" in state.error.message

    @pytest.mark.parametrize(
        "effect", [NodeEffect.PURE, NodeEffect.READ_ONLY, NodeEffect.IDEMPOTENT]
    )
    async def test_retry_safe_node_is_retried_normally(self, effect: NodeEffect) -> None:
        """Repeating these cannot produce a second side effect, so retry."""
        runner = _LosingRunner()
        plan = _plan(retry=RetryPolicy(max_attempts=3, base_delay_seconds=0.0))

        state = await WorkflowExecutor(
            plan=plan, registry=_Registry({"a": runner}, effects={"a": effect})
        ).execute()

        assert runner.calls == 3
        assert state.nodes[NodeId("a")].status is NodeStatus.FAILED

    async def test_idempotent_node_recovers_when_a_later_attempt_answers(self) -> None:
        attempts = 0

        async def a(context: NodeContext) -> NodeResult:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise IndeterminateOutcomeError("transport closed")
            return NodeResult.success({"ok": True})

        plan = _plan(retry=RetryPolicy(max_attempts=3, base_delay_seconds=0.0))

        state = await WorkflowExecutor(
            plan=plan, registry=_Registry({"a": a}, effects={"a": NodeEffect.IDEMPOTENT})
        ).execute()

        assert state.status is ExecutionStatus.SUCCEEDED
        assert state.nodes[NodeId("a")].output == {"ok": True}

    async def test_a_registry_that_cannot_report_effects_defaults_to_unsafe(self) -> None:
        """Not knowing what a node does must never imply retry safety."""
        runner = _LosingRunner()
        plan = _plan(retry=RetryPolicy(max_attempts=4, base_delay_seconds=0.0))

        state = await WorkflowExecutor(
            plan=plan, registry=_RegistryWithoutEffects({"a": runner})
        ).execute()

        assert state.nodes[NodeId("a")].status is NodeStatus.UNKNOWN
        assert runner.calls == 1

    async def test_a_reported_failure_is_still_retried_for_an_unsafe_node(self) -> None:
        """The node asserted it failed; that is definite, so retry as configured."""
        calls = 0

        async def a(context: NodeContext) -> NodeResult:
            nonlocal calls
            calls += 1
            return NodeResult.failure("upstream said no")

        plan = _plan(retry=RetryPolicy(max_attempts=3, base_delay_seconds=0.0))

        state = await WorkflowExecutor(
            plan=plan, registry=_Registry({"a": a}, effects={"a": NodeEffect.UNSAFE})
        ).execute()

        assert calls == 3
        assert state.nodes[NodeId("a")].status is NodeStatus.FAILED


class TestTimeoutAmbiguity:
    async def test_a_dispatched_timeout_is_indeterminate_for_an_unsafe_node(self) -> None:
        """The request was in flight; the work may well have landed."""
        calls = 0

        async def a(context: NodeContext) -> NodeResult:
            nonlocal calls
            calls += 1
            await asyncio.sleep(10)
            return NodeResult.success()

        plan = _plan(
            retry=RetryPolicy(max_attempts=3, base_delay_seconds=0.0),
            timeout=TimeoutPolicy(timeout_seconds=0.05),
        )

        state = await WorkflowExecutor(
            plan=plan, registry=_Registry({"a": a}, effects={"a": NodeEffect.UNSAFE})
        ).execute()

        assert calls == 1
        assert state.nodes[NodeId("a")].status is NodeStatus.UNKNOWN

    async def test_a_dispatched_timeout_still_retries_a_retry_safe_node(self) -> None:
        calls = 0

        async def a(context: NodeContext) -> NodeResult:
            nonlocal calls
            calls += 1
            if calls == 1:
                await asyncio.sleep(10)
            return NodeResult.success()

        plan = _plan(
            retry=RetryPolicy(max_attempts=2, base_delay_seconds=0.0),
            timeout=TimeoutPolicy(timeout_seconds=0.05),
        )

        state = await WorkflowExecutor(
            plan=plan, registry=_Registry({"a": a}, effects={"a": NodeEffect.READ_ONLY})
        ).execute()

        node = state.nodes[NodeId("a")]
        assert node.status is NodeStatus.SUCCEEDED
        assert node.attempts[0].status is NodeStatus.TIMED_OUT

    async def test_a_timeout_before_dispatch_is_a_clean_failure(self) -> None:
        """Nothing external was touched, so even an unsafe node may retry.

        Credential resolution runs before the node does. Treating a timeout
        there as indeterminate would strand runs that provably did nothing.
        """
        resolves = 0

        async def a(context: NodeContext) -> NodeResult:  # pragma: no cover - never reached
            return NodeResult.success()

        async def slow_credentials(name: str) -> Mapping[str, str]:
            nonlocal resolves
            resolves += 1
            await asyncio.sleep(10)
            return {}

        plan = _plan(
            retry=RetryPolicy(max_attempts=2, base_delay_seconds=0.0),
            timeout=TimeoutPolicy(timeout_seconds=0.05),
        )
        registry = _Registry(
            {"a": a},
            effects={"a": NodeEffect.UNSAFE},
            requirements={"a": (CredentialRequirement(name="k", credential_type="api_key"),)},
        )

        state = await WorkflowExecutor(
            plan=plan,
            registry=registry,
            credential_provider=_CredentialProvider(slow_credentials),
        ).execute()

        node = state.nodes[NodeId("a")]
        assert node.status is NodeStatus.TIMED_OUT
        assert resolves == 2


class TestUnknownIsTerminal:
    async def test_an_unknown_node_is_not_re_run_on_resume(self) -> None:
        """Resume must not become a back door to the duplicate side effect."""
        runner = _LosingRunner()
        plan = _plan()
        registry = _Registry({"a": runner}, effects={"a": NodeEffect.UNSAFE})

        first = await WorkflowExecutor(plan=plan, registry=registry).execute()
        assert first.nodes[NodeId("a")].status is NodeStatus.UNKNOWN

        running = replace(first, status=ExecutionStatus.RUNNING, finished_at=None)
        resumed = await WorkflowExecutor(plan=plan, registry=registry).execute(resume_from=running)

        assert runner.calls == 1
        assert resumed.nodes[NodeId("a")].status is NodeStatus.UNKNOWN

    async def test_an_unknown_node_never_checkpoints(self) -> None:
        """A checkpoint is a clean frontier; an ambiguous batch is not one."""
        saved: list[object] = []
        plan = _plan()

        await WorkflowExecutor(
            plan=plan, registry=_Registry({"a": _LosingRunner()}, effects={"a": NodeEffect.UNSAFE})
        ).execute(on_checkpoint=lambda state: _record(saved, state))

        assert saved == []

    async def test_an_unknown_node_emits_its_own_event_kind(self) -> None:
        events: list[ExecutionEvent] = []
        bus = EventBus()

        async def collect(event: ExecutionEvent) -> None:
            events.append(event)

        bus.subscribe(collect)

        await WorkflowExecutor(
            plan=_plan(),
            registry=_Registry({"a": _LosingRunner()}, effects={"a": NodeEffect.UNSAFE}),
            bus=bus,
        ).execute()

        kinds = [event.kind for event in events]
        assert KIND_NODE_UNKNOWN in kinds
        assert KIND_NODE_FAILED not in kinds


async def _record(sink: list[object], state: object) -> None:
    sink.append(state)
