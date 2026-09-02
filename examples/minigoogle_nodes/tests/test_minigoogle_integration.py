"""Optional live integration tests for the MiniGoogle FlowOS nodes.

These tests exercise the nodes against a real MiniGoogle instance and skip
automatically unless ``MINIGOOGLE_URL`` is set and answers. They never depend
on an external internet service: the probe only checks that one target, and
an unset variable means the suite is not opted in, whatever is listening on
the default port.

Run a local MiniGoogle instance first (``java -jar build/libs/mini-google.jar``
inside ``services/minigoogle``, or ``docker compose up minigoogle``), then::

    MINIGOOGLE_URL=http://127.0.0.1:8080 uv run --package flowforge \
        pytest examples/minigoogle_nodes/tests -q

The suite is environment-gated, so it is safe (and green) to run without a
live MiniGoogle: reachability is probed once at import time.
"""

from __future__ import annotations

import os
from collections.abc import Mapping

import httpx
import pytest

from flowforge_sdk import NodeContext, NodeResult
from flowos_minigoogle_nodes.nodes import CrawlNode, SearchNode, StatsNode, SuggestNode

MINIGOOGLE_URL = os.environ.get("MINIGOOGLE_URL")
_PROBE_TIMEOUT = 2.0


def _instance_reachable() -> bool:
    if not MINIGOOGLE_URL:
        return False
    try:
        with httpx.Client(timeout=_PROBE_TIMEOUT) as client:
            response = client.get(f"{MINIGOOGLE_URL}/api/v1/health")
            return response.status_code == 200
    except httpx.HTTPError:
        return False


pytestmark = pytest.mark.skipif(
    not _instance_reachable(),
    reason=(
        f"no reachable MiniGoogle instance at {MINIGOOGLE_URL or '<unset>'} (set MINIGOOGLE_URL)"
    ),
)


def _context(config: dict[str, object]) -> NodeContext:
    from uuid import uuid4

    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="n1",
        node_name="node",
        attempt=1,
        config=config,
    )


async def _expect_success(result: NodeResult) -> Mapping[str, object]:
    assert result.succeeded, result.error
    assert isinstance(result.outputs, Mapping)
    return result.outputs


async def test_integration_search() -> None:
    outputs = await _expect_success(await SearchNode().run(_context({"query": "distributed"})))
    results = outputs["results"]
    assert isinstance(results, list)
    assert len(results) >= 1
    first = results[0]
    assert isinstance(first, Mapping)
    assert "url" in first
    assert "title" in first
    assert "snippet" in first
    assert outputs["total_results"] >= 1
    assert isinstance(outputs["execution_time_ms"], int)


async def test_integration_suggest() -> None:
    outputs = await _expect_success(await SuggestNode().run(_context({"q": "dist"})))
    suggestions = outputs["suggestions"]
    assert isinstance(suggestions, list)
    assert len(suggestions) >= 1
    assert all(isinstance(s, str) for s in suggestions)


async def test_integration_stats() -> None:
    outputs = await _expect_success(await StatsNode().run(_context({})))
    assert isinstance(outputs["document_count"], int)
    assert isinstance(outputs["vocabulary_size"], int)
    assert isinstance(outputs["average_document_length"], (int, float))
    assert isinstance(outputs["version"], str)


async def test_integration_crawl_contract() -> None:
    result = await CrawlNode().run(_context({"url": "https://example.com"}))
    # The crawl operation itself can fail (e.g. the Windows memory-mapped-index
    # limitation), but the node must still answer with a structured outcome
    # that either succeeded with title/url or failed with a message.
    assert result.outputs is not None
    if result.succeeded:
        assert "title" in result.outputs
        assert "url" in result.outputs
    else:
        assert result.error is not None
