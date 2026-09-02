"""Tests for the ``core.workflow.call`` node against a fake ``WorkflowInvoker``.

The node's own job is small now that ``wait: true`` suspends instead of
polling: parse config, enforce the depth limit, invoke the child, and either
return immediately (``wait: false``) or suspend (``wait: true``). Everything
about how the parent wakes back up belongs to
``WorkflowCallCompletion`` -- see ``test_workflow_call_completion.py`` -- and
the real submission path is covered by ``test_workflow_calls.py``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from flowforge.application.credentials import CredentialResolutionError
from flowforge.domain.ids import ExecutionId, WorkflowId
from flowforge.infrastructure.nodes import workflow_call
from flowforge.infrastructure.nodes.workflow_call import WorkflowCallNode
from flowforge_sdk import NodeContext

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping


def _context(**kwargs: object) -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="call",
        node_name="call",
        attempt=1,
        **kwargs,
    )


class FakeInvoker:
    """A hand-controlled ``WorkflowInvoker`` double: records every ``invoke`` call."""

    def __init__(self, *, execution_id: ExecutionId | None = None) -> None:
        self.execution_id = execution_id or ExecutionId(uuid4())
        self.invocations: list[dict[str, object]] = []

    async def invoke(
        self,
        *,
        workflow_id: WorkflowId,
        payload: Mapping[str, object],
        parent_execution_id: ExecutionId,
        depth: int,
    ) -> ExecutionId:
        self.invocations.append(
            {
                "workflow_id": workflow_id,
                "payload": dict(payload),
                "parent_execution_id": parent_execution_id,
                "depth": depth,
            }
        )
        return self.execution_id


@pytest.fixture(autouse=True)
def _reset_invoker() -> Iterator[None]:
    WorkflowCallNode.invoker = None
    yield
    WorkflowCallNode.invoker = None


async def test_run_fails_configuration_when_no_invoker_is_wired() -> None:
    node = WorkflowCallNode()

    with pytest.raises(CredentialResolutionError, match="not enabled"):
        await node.run(_context(config={"workflow_id": str(uuid4())}))


async def test_run_fails_configuration_when_workflow_id_is_missing() -> None:
    WorkflowCallNode.invoker = FakeInvoker()
    node = WorkflowCallNode()

    result = await node.run(_context(config={}))

    assert not result.succeeded
    assert "workflow_id" in (result.error or "")


async def test_run_refuses_at_max_depth_without_invoking() -> None:
    invoker = FakeInvoker()
    WorkflowCallNode.invoker = invoker
    node = WorkflowCallNode()

    with pytest.raises(CredentialResolutionError, match="depth exceeded"):
        await node.run(
            _context(
                config={"workflow_id": str(uuid4())},
                workflow_inputs={workflow_call.DEPTH_KEY: workflow_call.MAX_DEPTH},
            )
        )
    assert invoker.invocations == []


async def test_run_passes_its_own_depth_to_invoke() -> None:
    invoker = FakeInvoker()
    WorkflowCallNode.invoker = invoker
    node = WorkflowCallNode()
    workflow_id = uuid4()

    await node.run(
        _context(
            config={"workflow_id": str(workflow_id), "payload": {"x": 1}, "wait": False},
            workflow_inputs={workflow_call.DEPTH_KEY: 3},
        )
    )

    assert len(invoker.invocations) == 1
    call = invoker.invocations[0]
    assert call["depth"] == 3
    assert call["payload"] == {"x": 1}
    assert str(call["workflow_id"]) == str(workflow_id)


async def test_wait_false_returns_immediately_without_suspending() -> None:
    invoker = FakeInvoker()
    WorkflowCallNode.invoker = invoker
    node = WorkflowCallNode()

    result = await node.run(_context(config={"workflow_id": str(uuid4()), "wait": False}))

    assert result.succeeded
    assert not result.suspended
    assert result.outputs["status"] == "pending"
    assert result.outputs["outputs"] is None
    assert result.outputs["error"] is None
    assert result.outputs["execution_id"] == str(invoker.execution_id)


async def test_wait_true_invokes_then_suspends_with_the_child_named_in_the_reason() -> None:
    child_id = ExecutionId(uuid4())
    invoker = FakeInvoker(execution_id=child_id)
    WorkflowCallNode.invoker = invoker
    node = WorkflowCallNode()

    result = await node.run(_context(config={"workflow_id": str(uuid4())}))

    assert len(invoker.invocations) == 1
    assert result.suspended
    assert result.reason is not None
    assert str(child_id) in result.reason


async def test_invalid_config_types_fail_without_invoking() -> None:
    invoker = FakeInvoker()
    WorkflowCallNode.invoker = invoker
    node = WorkflowCallNode()

    for bad_config in (
        {"workflow_id": str(uuid4()), "payload": "not-an-object"},
        {"workflow_id": str(uuid4()), "wait": "yes"},
        {"workflow_id": str(uuid4()), "fail_on_child_failure": "yes"},
        {"workflow_id": str(uuid4()), "timeout_seconds": "soon"},
        {"workflow_id": str(uuid4()), "timeout_seconds": -1},
    ):
        result = await node.run(_context(config=bad_config))
        assert not result.succeeded, bad_config

    assert invoker.invocations == []
