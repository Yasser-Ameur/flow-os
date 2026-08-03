"""Graph algorithms used to validate workflow topologies.

The functions in this module are generic over the node identifier type and
operate on plain ``(source, target)`` pairs, so they never import the
workflow aggregate and cannot participate in an import cycle.
"""

from __future__ import annotations

from collections import deque
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable


def entry_points[T](node_ids: Iterable[T], edges: Iterable[tuple[T, T]]) -> frozenset[T]:
    """Return nodes that no edge points into.

    Args:
        node_ids: All node identifiers in the graph.
        edges: Directed ``(source, target)`` pairs.

    Returns:
        The subset of ``node_ids`` with no incoming edge.
    """
    targets = frozenset(target for _, target in edges)
    return frozenset(node_ids) - targets


def reachable_from[T](roots: Iterable[T], edges: Iterable[tuple[T, T]]) -> frozenset[T]:
    """Return every node reachable from any of ``roots`` following ``edges``.

    Args:
        roots: Node identifiers to start the traversal from.
        edges: Directed ``(source, target)`` pairs.

    Returns:
        The transitive closure of ``roots`` along outgoing edges.
    """
    adjacency: dict[T, list[T]] = {}
    for source, target in edges:
        adjacency.setdefault(source, []).append(target)
    seen = set(roots)
    frontier = list(seen)
    while frontier:
        current = frontier.pop()
        for neighbor in adjacency.get(current, ()):
            if neighbor not in seen:
                seen.add(neighbor)
                frontier.append(neighbor)
    return frozenset(seen)


def find_cycles[T](edges: Iterable[tuple[T, T]]) -> list[list[T]]:
    """Enumerate every simple cycle in the directed graph.

    Cycles are reported once regardless of the traversal entry point: each
    cycle is canonicalized by rotating it to its lowest-identity node and
    deduplicated.

    Args:
        edges: Directed ``(source, target)`` pairs.

    Returns:
        A list of cycles; each cycle is a list of node identifiers beginning
        and ending with the same node. An empty list means the graph is
        acyclic.
    """
    adjacency: dict[T, list[T]] = {}
    for source, target in edges:
        adjacency.setdefault(source, []).append(target)
        adjacency.setdefault(target, [])

    state: dict[T, int] = dict.fromkeys(adjacency, 0)  # 0 white, 1 gray, 2 black
    stack: list[T] = []
    found: dict[tuple[T, ...], None] = {}

    for start in adjacency:
        if state[start] != 0:
            continue
        state[start] = 1
        stack.append(start)
        while stack:
            top = stack[-1]
            advanced = False
            for neighbor in adjacency[top]:
                if state[neighbor] == 0:
                    state[neighbor] = 1
                    stack.append(neighbor)
                    advanced = True
                    break
                if state[neighbor] == 1:
                    found[_canonical_cycle(stack, neighbor)] = None
            if not advanced:
                state[top] = 2
                stack.pop()

    return [list(cycle) for cycle in found]


def is_acyclic[T](edges: Iterable[tuple[T, T]]) -> bool:
    """Return ``True`` when the directed graph contains no cycles."""
    return not find_cycles(edges)


def topological_order[T](node_ids: Iterable[T], edges: Iterable[tuple[T, T]]) -> list[T]:
    """Return a linear ordering of nodes where every edge goes forward.

    Uses Kahn's algorithm. Every ``source -> target`` edge guarantees
    ``source`` appears before ``target`` in the result. The order is
    deterministic given the input order of ``node_ids``.

    Args:
        node_ids: All node identifiers in the graph.
        edges: Directed ``(source, target)`` pairs.

    Returns:
        A list of every node in topological order.

    Raises:
        ValueError: If the graph contains a cycle.
    """
    nodes = list(node_ids)
    indegree: dict[T, int] = dict.fromkeys(nodes, 0)
    dependents: dict[T, list[T]] = {}
    for source, target in edges:
        indegree[target] += 1
        dependents.setdefault(source, []).append(target)

    ready = deque(node for node in nodes if indegree[node] == 0)
    order: list[T] = []
    while ready:
        node = ready.popleft()
        order.append(node)
        for dependent in dependents.get(node, ()):
            indegree[dependent] -= 1
            if indegree[dependent] == 0:
                ready.append(dependent)

    if len(order) != len(nodes):
        raise ValueError("graph contains a cycle; cannot topologically order")
    return order


def parallel_batches[T](node_ids: Iterable[T], edges: Iterable[tuple[T, T]]) -> list[list[T]]:
    """Partition nodes into layers that may run concurrently.

    Nodes whose dependencies all live in earlier layers are grouped into the
    same layer, so every batch can be executed in parallel and execution must
    wait only for the longest dependency path. The number of layers equals the
    critical path length. Within a batch, nodes keep the input order.

    Args:
        node_ids: All node identifiers in the graph.
        edges: Directed ``(source, target)`` pairs.

    Returns:
        A list of batches; each batch is a list of node identifiers with no
        dependency between its members.

    Raises:
        ValueError: If the graph contains a cycle.
    """
    nodes = list(node_ids)
    indegree: dict[T, int] = dict.fromkeys(nodes, 0)
    dependents: dict[T, list[T]] = {}
    for source, target in edges:
        indegree[target] += 1
        dependents.setdefault(source, []).append(target)

    batches: list[list[T]] = []
    ready = [node for node in nodes if indegree[node] == 0]
    while ready:
        batches.append(ready)
        next_ready: list[T] = []
        for node in ready:
            for dependent in dependents.get(node, ()):
                indegree[dependent] -= 1
                if indegree[dependent] == 0:
                    next_ready.append(dependent)
        ready = next_ready

    if sum(len(batch) for batch in batches) != len(nodes):
        raise ValueError("graph contains a cycle; cannot batch")
    return batches


def _canonical_cycle[T](stack: list[T], closing: T) -> tuple[T, ...]:
    """Rotate the cycle on ``stack`` ending at ``closing`` to a stable form."""
    start = stack.index(closing)
    cycle = [*stack[start:], closing]
    pivot = min(range(len(cycle)), key=lambda index: id(cycle[index]))
    return tuple(cycle[pivot:] + cycle[:pivot])
