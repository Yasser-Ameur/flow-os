"""Tests for the reference FlowOS plugin.

The reference plugin is the example third-party authors copy, so its tests
double as the worked example of how a plugin is tested: nodes are exercised
directly against a hand-built :class:`~flowforge_sdk.NodeContext`, and the
published capability is checked against the packaging metadata that the host
will actually discover.
"""

from __future__ import annotations

from importlib.metadata import distribution
from uuid import uuid4

from flowforge_sdk import NodeContext, NodeResult
from flowos_demo_nodes import CAPABILITY, SumNode, UppercaseNode, WaitNode

DISTRIBUTION = "flowos-demo-nodes"


def _context(
    config: dict[str, object] | None = None,
    *,
    inputs: dict[str, object] | None = None,
    workflow_inputs: dict[str, object] | None = None,
) -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="n1",
        node_name="node",
        attempt=1,
        config=config or {},
        inputs=inputs or {},
        workflow_inputs=workflow_inputs or {},
    )


def _assert_failure(result: NodeResult, message: str) -> None:
    assert not result.succeeded
    assert result.error is not None
    assert message in result.error


async def test_sum_adds_payload_numbers() -> None:
    result = await SumNode().run(
        _context({"input_key": "values"}, workflow_inputs={"values": [1, 2, 3.5]})
    )

    assert result.succeeded
    assert result.outputs == {"total": 6.5}


async def test_sum_requires_a_configured_input_key() -> None:
    _assert_failure(await SumNode().run(_context()), "'input_key'")
    _assert_failure(await SumNode().run(_context({"input_key": "  "})), "'input_key'")


async def test_sum_rejects_a_missing_or_empty_payload_key() -> None:
    _assert_failure(await SumNode().run(_context({"input_key": "values"})), "non-empty list")
    _assert_failure(
        await SumNode().run(_context({"input_key": "values"}, workflow_inputs={"values": []})),
        "non-empty list",
    )


async def test_sum_rejects_non_numeric_values() -> None:
    _assert_failure(
        await SumNode().run(
            _context({"input_key": "values"}, workflow_inputs={"values": [1, "two"]})
        ),
        "only numbers",
    )


async def test_sum_rejects_booleans_which_are_not_numbers_here() -> None:
    _assert_failure(
        await SumNode().run(_context({"input_key": "values"}, workflow_inputs={"values": [True]})),
        "only numbers",
    )


async def test_uppercase_reads_the_default_input_key() -> None:
    result = await UppercaseNode().run(_context(inputs={"upstream": {"text": "hello"}}))

    assert result.succeeded
    assert result.outputs == {"text": "HELLO"}


async def test_uppercase_reads_a_configured_input_key() -> None:
    result = await UppercaseNode().run(
        _context({"input_key": "subject"}, inputs={"upstream": {"subject": "hi"}})
    )

    assert result.succeeded
    assert result.outputs == {"text": "HI"}


async def test_uppercase_accepts_a_bare_string_upstream_output() -> None:
    result = await UppercaseNode().run(_context(inputs={"upstream": "hello"}))

    assert result.succeeded
    assert result.outputs == {"text": "HELLO"}


async def test_uppercase_fails_when_no_matching_input_exists() -> None:
    _assert_failure(
        await UppercaseNode().run(_context(inputs={"upstream": {"other": "x"}})),
        "no string input found",
    )


async def test_uppercase_rejects_a_blank_input_key() -> None:
    _assert_failure(await UppercaseNode().run(_context({"input_key": "  "})), "'input_key'")


def test_capability_declares_exactly_the_implemented_node_types() -> None:
    """The manifest is derived from the nodes, so the two cannot drift."""
    declared = {node["node_type"] for node in CAPABILITY["nodes"]}  # type: ignore[union-attr]

    assert declared == {
        SumNode.manifest.node_type,
        UppercaseNode.manifest.node_type,
        WaitNode.manifest.node_type,
    }
    assert CAPABILITY["id"] == "flowos.demo"
    assert CAPABILITY["namespace"] == "flowos.demo"
    # Ships as a genuine out-of-process plugin; see the package docstring.
    assert CAPABILITY["supported_runtime"] == "process"


def test_capability_carries_the_config_schemas_the_editor_renders() -> None:
    schemas = {
        node["node_type"]: node["config_schema"]  # type: ignore[index]
        for node in CAPABILITY["nodes"]  # type: ignore[union-attr]
    }

    assert "input_key" in schemas["flowos.demo.sum"]
    assert "input_key" in schemas["flowos.demo.uppercase"]


def test_packaging_registers_the_capability_and_every_node() -> None:
    """The installed distribution must expose what the host discovers."""
    entry_points = distribution(DISTRIBUTION).entry_points

    capabilities = {entry.value for entry in entry_points.select(group="flowforge.capabilities")}
    nodes = {entry.value for entry in entry_points.select(group="flowforge.nodes")}

    assert capabilities == {"flowos_demo_nodes:CAPABILITY"}
    assert nodes == {
        "flowos_demo_nodes.nodes:SumNode",
        "flowos_demo_nodes.nodes:UppercaseNode",
        "flowos_demo_nodes.nodes:WaitNode",
    }
