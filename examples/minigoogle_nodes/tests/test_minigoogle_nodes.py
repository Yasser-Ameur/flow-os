"""Tests for the MiniGoogle FlowOS nodes."""

from __future__ import annotations

from collections.abc import Callable
from uuid import uuid4

import httpx

from flowforge_sdk import NodeContext, NodeResult
from flowos_minigoogle_nodes.nodes import CrawlNode, SearchNode, StatsNode, SuggestNode

Handler = Callable[[httpx.Request], httpx.Response]


def _context(config: dict[str, object]) -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="n1",
        node_name="node",
        attempt=1,
        config=config,
    )


def _assert_failure(result: NodeResult, message: str) -> None:
    assert not result.succeeded
    assert result.error is not None
    assert message in result.error


async def test_search_success() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.path == "/api/v1/search"
        payload = request.read()
        assert b"distributed" in payload
        return httpx.Response(
            200,
            json={
                "executionTimeMs": 37,
                "totalResults": 2431,
                "results": [
                    {
                        "url": "https://example.com/dist-systems",
                        "title": "Distributed Systems 101",
                        "snippet": "An introduction to distributed systems...",
                        "score": 0.95,
                        "bm25Score": 0.88,
                        "pageRankScore": 0.07,
                    }
                ],
                "didYouMean": None,
            },
        )

    result = await SearchNode(transport=httpx.MockTransport(handler)).run(
        _context({"query": "distributed"})
    )
    assert result.succeeded
    assert result.outputs["total_results"] == 2431
    assert result.outputs["execution_time_ms"] == 37
    assert result.outputs["results"][0]["title"] == "Distributed Systems 101"
    assert result.outputs["did_you_mean"] is None


async def test_search_base_url_override() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url).startswith("http://minigoogle:9999/api/v1/search")
        return httpx.Response(200, json={"executionTimeMs": 1, "totalResults": 0, "results": []})

    result = await SearchNode(transport=httpx.MockTransport(handler)).run(
        _context({"query": "x", "base_url": "http://minigoogle:9999/"})
    )
    assert result.succeeded
    assert result.outputs["total_results"] == 0


async def test_search_missing_query_does_not_call_network() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise AssertionError("network must not be contacted")

    result = await SearchNode(transport=httpx.MockTransport(handler)).run(_context({}))
    _assert_failure(result, "'query'")


async def test_search_invalid_page() -> None:
    result = await SearchNode(transport=httpx.MockTransport(lambda _: httpx.Response(200))).run(
        _context({"query": "x", "page": 0})
    )
    _assert_failure(result, "'page'")


async def test_search_http_error() -> None:
    result = await SearchNode(transport=httpx.MockTransport(lambda _: httpx.Response(500))).run(
        _context({"query": "x"})
    )
    _assert_failure(result, "HTTP 500")


async def test_search_connection_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("boom")

    result = await SearchNode(transport=httpx.MockTransport(handler)).run(_context({"query": "x"}))
    _assert_failure(result, "request failed")


async def test_suggest_success() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.path == "/api/v1/suggest"
        assert request.url.params["q"] == "dist"
        return httpx.Response(200, json=["distributed", "distribution"])

    result = await SuggestNode(transport=httpx.MockTransport(handler)).run(_context({"q": "dist"}))
    assert result.succeeded
    assert result.outputs["suggestions"] == ["distributed", "distribution"]


async def test_suggest_invalid_payload() -> None:
    transport = httpx.MockTransport(lambda _: httpx.Response(200, json={}))
    result = await SuggestNode(transport=transport).run(_context({"q": "dist"}))
    _assert_failure(result, "unexpected payload")


async def test_stats_success() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/v1/stats"
        return httpx.Response(
            200,
            json={
                "documentCount": 42,
                "vocabularySize": 1000,
                "averageDocumentLength": 210.5,
                "version": "1.0.0",
            },
        )

    result = await StatsNode(transport=httpx.MockTransport(handler)).run(_context({}))
    assert result.succeeded
    assert result.outputs["document_count"] == 42
    assert result.outputs["vocabulary_size"] == 1000
    assert result.outputs["average_document_length"] == 210.5
    assert result.outputs["version"] == "1.0.0"


async def test_crawl_success() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.path == "/api/v1/crawl"
        return httpx.Response(
            200,
            json={"success": True, "title": "Example", "url": "https://example.com"},
        )

    result = await CrawlNode(transport=httpx.MockTransport(handler)).run(
        _context({"url": "https://example.com"})
    )
    assert result.succeeded
    assert result.outputs["title"] == "Example"
    assert result.outputs["url"] == "https://example.com"


async def test_crawl_failure_reported_by_server() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"success": False, "error": "Failed to fetch URL"})

    result = await CrawlNode(transport=httpx.MockTransport(handler)).run(
        _context({"url": "https://example.com"})
    )
    _assert_failure(result, "Failed to fetch URL")


async def test_crawl_missing_url() -> None:
    result = await CrawlNode(transport=httpx.MockTransport(lambda _: httpx.Response(200))).run(
        _context({})
    )
    _assert_failure(result, "'url'")
