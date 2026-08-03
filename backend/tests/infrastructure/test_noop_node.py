"""Tests for the core ``noop`` node."""

from __future__ import annotations

from uuid import uuid4

from flowforge.infrastructure.nodes import NoopNode
from flowforge_sdk import NodeContext, NodeManifest, NodeResult


def _context(**kwargs: object) -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="n1",
        node_name="noop",
        attempt=1,
        **kwargs,
    )


async def test_noop_echoes_inputs() -> None:
    context = _context(inputs={"upstream": {"value": 7}})
    result = await NoopNode().run(context)
    assert isinstance(result, NodeResult)
    assert result.succeeded
    assert result.outputs == {"upstream": {"value": 7}}


async def test_noop_returns_empty_outputs_without_inputs() -> None:
    context = _context(inputs={})
    result = await NoopNode().run(context)
    assert result.succeeded
    assert result.outputs == {}


def test_noop_manifest() -> None:
    manifest = NoopNode.manifest
    assert isinstance(manifest, NodeManifest)
    assert manifest.node_type == "core.noop"
    assert manifest.category == "core"
