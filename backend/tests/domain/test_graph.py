"""Tests for graph algorithms used by workflow validation."""

from __future__ import annotations

import pytest

from flowforge.domain.graph import (
    entry_points,
    find_cycles,
    is_acyclic,
    parallel_batches,
    reachable_from,
    topological_order,
)

NodeIds = str


def _edges(*pairs: tuple[NodeIds, NodeIds]) -> list[tuple[NodeIds, NodeIds]]:
    return list(pairs)


def test_entry_points_in_chain() -> None:
    assert entry_points({"a", "b", "c"}, _edges(("a", "b"), ("b", "c"))) == frozenset({"a"})


def test_entry_points_no_edges_all_are_entry() -> None:
    assert entry_points({"a", "b"}, _edges()) == frozenset({"a", "b"})


def test_entry_points_diamond() -> None:
    nodes = {"a", "b", "c", "d"}
    edges = _edges(("a", "b"), ("a", "c"), ("b", "d"), ("c", "d"))
    assert entry_points(nodes, edges) == frozenset({"a"})


def test_reachable_from_covers_branch() -> None:
    edges = _edges(("a", "b"), ("b", "c"), ("b", "d"))
    assert reachable_from({"a"}, edges) == frozenset({"a", "b", "c", "d"})


def test_reachable_from_stops_at_disconnected_nodes() -> None:
    edges = _edges(("a", "b"), ("c", "d"))
    assert reachable_from({"a"}, edges) == frozenset({"a", "b"})


def test_reachable_from_multiple_roots() -> None:
    edges = _edges(("a", "b"), ("c", "d"))
    assert reachable_from({"a", "c"}, edges) == frozenset({"a", "b", "c", "d"})


def test_reachable_from_empty_roots() -> None:
    assert reachable_from(set(), _edges(("a", "b"))) == frozenset()


def test_find_cycles_returns_empty_for_dag() -> None:
    assert find_cycles(_edges(("a", "b"), ("b", "c"))) == []


def test_find_cycles_detects_simple_cycle() -> None:
    assert find_cycles(_edges(("a", "b"), ("b", "c"), ("c", "a"))) == [["a", "b", "c", "a"]]


def test_find_cycles_detects_two_node_cycle() -> None:
    assert find_cycles(_edges(("a", "b"), ("b", "a"))) == [["a", "b", "a"]]


def test_find_cycles_detects_self_loop() -> None:
    assert find_cycles(_edges(("a", "a"))) == [["a", "a"]]


def test_find_cycles_reports_once_regardless_of_start() -> None:
    cycles = find_cycles(_edges(("a", "b"), ("b", "a"), ("c", "a"), ("c", "b")))
    assert len(cycles) == 1


def test_find_cycles_reports_each_distinct_cycle() -> None:
    cycles = find_cycles(_edges(("a", "b"), ("b", "a"), ("a", "c"), ("c", "a")))
    assert len(cycles) == 2


def test_find_cycles_ignores_acyclic_components() -> None:
    cycles = find_cycles(_edges(("a", "b"), ("b", "a"), ("x", "y")))
    assert len(cycles) == 1


def test_is_acyclic() -> None:
    assert is_acyclic(_edges(("a", "b"), ("b", "c")))
    assert not is_acyclic(_edges(("a", "b"), ("b", "a")))


def test_topological_order_chain() -> None:
    assert topological_order({"a", "b", "c"}, _edges(("a", "b"), ("b", "c"))) == ["a", "b", "c"]


def test_topological_order_diamond() -> None:
    nodes = ["a", "b", "c", "d"]
    edges = _edges(("a", "b"), ("a", "c"), ("b", "d"), ("c", "d"))
    assert topological_order(nodes, edges) == ["a", "b", "c", "d"]


def test_topological_order_preserves_source_order_for_independent_nodes() -> None:
    order = topological_order(["a", "b", "c"], _edges())
    assert order == ["a", "b", "c"]


def test_topological_order_rejects_cycle() -> None:
    with pytest.raises(ValueError, match="cycle"):
        topological_order({"a", "b"}, _edges(("a", "b"), ("b", "a")))


def test_topological_order_rejects_self_loop() -> None:
    with pytest.raises(ValueError, match="cycle"):
        topological_order({"a"}, _edges(("a", "a")))


def test_parallel_batches_chain_gives_single_node_layers() -> None:
    batches = parallel_batches({"a", "b", "c"}, _edges(("a", "b"), ("b", "c")))
    assert batches == [["a"], ["b"], ["c"]]


def test_parallel_batches_fan_out_siblings_share_layer() -> None:
    nodes = {"a", "b", "c", "d", "e"}
    edges = _edges(("a", "b"), ("a", "c"), ("b", "d"), ("c", "d"), ("d", "e"))
    assert parallel_batches(nodes, edges) == [["a"], ["b", "c"], ["d"], ["e"]]


def test_parallel_batches_disconnected_components_batch_together() -> None:
    nodes = ["a", "b", "c", "d"]
    edges = _edges(("a", "b"), ("c", "d"))
    assert parallel_batches(nodes, edges) == [["a", "c"], ["b", "d"]]


def test_parallel_batches_single_layer() -> None:
    assert parallel_batches(["a", "b"], _edges()) == [["a", "b"]]


def test_parallel_batches_rejects_cycle() -> None:
    with pytest.raises(ValueError, match="cycle"):
        parallel_batches({"a", "b"}, _edges(("a", "b"), ("b", "a")))


def test_parallel_batches_rejects_self_loop() -> None:
    with pytest.raises(ValueError, match="cycle"):
        parallel_batches({"a"}, _edges(("a", "a")))
