"""Tests for the language-neutral graph authoring contract."""

import pytest

from flowforge_contracts.graph import (
    GraphEdgeContract,
    GraphNodeContract,
    InputAggregation,
    JoinPolicy,
    LoopContract,
)


def test_graph_edge_round_trip_with_named_port_and_loop() -> None:
    edge = GraphEdgeContract(
        condition="output.more == true",
        data_key="item",
        input_key="items",
        aggregation=InputAggregation.LIST,
        loop=LoopContract(max_iterations=8),
    )
    assert GraphEdgeContract.from_mapping(edge.to_mapping()) == edge


def test_graph_edge_legacy_defaults_are_empty() -> None:
    assert GraphEdgeContract.from_mapping({}).to_mapping() == {}


def test_quorum_requires_positive_threshold() -> None:
    with pytest.raises(ValueError, match="join_threshold"):
        GraphNodeContract(join_policy=JoinPolicy.QUORUM)
    assert GraphNodeContract(join_policy=JoinPolicy.QUORUM, join_threshold=2).to_mapping() == {
        "join_policy": "quorum",
        "join_threshold": 2,
    }


@pytest.mark.parametrize("value", [0, 1001, -1])
def test_loop_bound_is_enforced(value: int) -> None:
    with pytest.raises(ValueError, match="max_iterations"):
        LoopContract(max_iterations=value)
