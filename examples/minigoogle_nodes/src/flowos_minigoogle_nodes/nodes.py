"""MiniGoogle search engine nodes for FlowOS.

Each node performs one REST call against a MiniGoogle instance and exposes
the response as node outputs. The engine interpolates ``{{ workflow.key }}``
placeholders in configuration strings before a node runs, so ``query`` and
``base_url`` may reference run payload data.

Nodes fail with a descriptive :class:`NodeResult.failure` when the query is
malformed, the endpoint is unreachable, or MiniGoogle answers with a
non-2xx status (or, for crawl, with ``"success": false``).
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from urllib.parse import urlparse

import httpx

from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult

DEFAULT_BASE_URL = os.environ.get("MINIGOOGLE_URL", "http://127.0.0.1:8080")
REQUEST_TIMEOUT_SECONDS = 10.0
_ALLOWED_SCHEMES = frozenset({"http", "https"})


class MiniGoogleError(Exception):
    """Raised when a MiniGoogle request cannot be completed."""


async def _call(
    *,
    base_url: str,
    path: str,
    method: str = "GET",
    payload: object | None = None,
    params: Mapping[str, str] | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> object:
    """Perform a request against MiniGoogle and return the parsed response."""
    try:
        async with httpx.AsyncClient(
            transport=transport, timeout=httpx.Timeout(REQUEST_TIMEOUT_SECONDS)
        ) as client:
            response = await client.request(
                method, f"{base_url}{path}", json=payload, params=params
            )
    except httpx.HTTPError as exc:
        raise MiniGoogleError(f"minigoogle request failed: {exc}") from None
    if response.status_code < 200 or response.status_code >= 300:
        raise MiniGoogleError(f"minigoogle returned HTTP {response.status_code}")
    try:
        return response.json()
    except ValueError as exc:
        raise MiniGoogleError(f"minigoogle returned invalid JSON: {exc}") from None


def _base_url(config: Mapping[str, object]) -> str:
    """Resolve and validate the MiniGoogle base URL from node configuration."""
    raw = config.get("base_url")
    if raw is None:
        url = DEFAULT_BASE_URL
    elif isinstance(raw, str) and raw.strip():
        url = raw.strip()
    else:
        raise ValueError("config key 'base_url' must be a non-empty string")
    parsed = urlparse(url)
    if parsed.scheme.lower() not in _ALLOWED_SCHEMES:
        raise ValueError(f"unsupported URL scheme: {parsed.scheme!r}")
    return url.rstrip("/")


def _positive_int(config: Mapping[str, object], key: str, default: int) -> int:
    """Return an integer configuration value that is at least one."""
    raw = config.get(key, default)
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise ValueError(f"config key {key!r} must be an integer")
    if raw < 1:
        raise ValueError(f"config key {key!r} must be >= 1")
    return raw


class SearchNode(BaseNode):
    """Searches the MiniGoogle index and returns ranked results."""

    manifest = NodeManifest(
        node_type="mini.google.search",
        display_name="MiniGoogle Search",
        description="Searches the MiniGoogle index and returns ranked results.",
        category="minigoogle",
        icon="search",
        version="1.0.0",
        output_keys=("results", "total_results", "execution_time_ms", "did_you_mean"),
        config_schema={
            "query": {"type": "string", "description": "The search query."},
            "base_url": {
                "type": "string",
                "description": "MiniGoogle base URL (defaults to $MINIGOOGLE_URL or "
                "http://127.0.0.1:8080).",
            },
            "page": {"type": "integer", "description": "Page number (default 1)."},
            "page_size": {
                "type": "integer",
                "description": "Results per page (default 10).",
            },
        },
    )

    def __init__(self, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._transport = transport

    async def run(self, context: NodeContext) -> NodeResult:
        query = context.config.get("query")
        if not isinstance(query, str) or not query.strip():
            return NodeResult.failure("config key 'query' must be a non-empty string")
        try:
            url = _base_url(context.config)
            page = _positive_int(context.config, "page", 1)
            page_size = _positive_int(context.config, "page_size", 10)
            data = await _call(
                base_url=url,
                path="/api/v1/search",
                method="POST",
                payload={"query": query, "page": page, "pageSize": page_size},
                transport=self._transport,
            )
        except (ValueError, MiniGoogleError) as exc:
            return NodeResult.failure(str(exc))
        if not isinstance(data, Mapping):
            return NodeResult.failure("minigoogle search returned an unexpected payload")
        return NodeResult.success(
            {
                "results": data.get("results", []),
                "total_results": data.get("totalResults"),
                "execution_time_ms": data.get("executionTimeMs"),
                "did_you_mean": data.get("didYouMean"),
            }
        )


class SuggestNode(BaseNode):
    """Returns autocomplete suggestions for a prefix."""

    manifest = NodeManifest(
        node_type="mini.google.suggest",
        display_name="MiniGoogle Suggest",
        description="Returns autocomplete suggestions for a prefix.",
        category="minigoogle",
        icon="suggest",
        version="1.0.0",
        output_keys=("suggestions",),
        config_schema={
            "q": {"type": "string", "description": "The prefix to complete."},
            "base_url": {
                "type": "string",
                "description": "MiniGoogle base URL (defaults to $MINIGOOGLE_URL or "
                "http://127.0.0.1:8080).",
            },
        },
    )

    def __init__(self, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._transport = transport

    async def run(self, context: NodeContext) -> NodeResult:
        prefix = context.config.get("q")
        if not isinstance(prefix, str) or not prefix.strip():
            return NodeResult.failure("config key 'q' must be a non-empty string")
        try:
            url = _base_url(context.config)
            data = await _call(
                base_url=url,
                path="/api/v1/suggest",
                params={"q": prefix},
                transport=self._transport,
            )
        except (ValueError, MiniGoogleError) as exc:
            return NodeResult.failure(str(exc))
        if not isinstance(data, list):
            return NodeResult.failure("minigoogle suggest returned an unexpected payload")
        return NodeResult.success({"suggestions": data})


class StatsNode(BaseNode):
    """Returns MiniGoogle index statistics."""

    manifest = NodeManifest(
        node_type="mini.google.stats",
        display_name="MiniGoogle Stats",
        description="Returns MiniGoogle index statistics.",
        category="minigoogle",
        icon="stats",
        version="1.0.0",
        output_keys=(
            "document_count",
            "vocabulary_size",
            "average_document_length",
            "version",
        ),
        config_schema={
            "base_url": {
                "type": "string",
                "description": "MiniGoogle base URL (defaults to $MINIGOOGLE_URL or "
                "http://127.0.0.1:8080).",
            },
        },
    )

    def __init__(self, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._transport = transport

    async def run(self, context: NodeContext) -> NodeResult:
        try:
            url = _base_url(context.config)
            data = await _call(base_url=url, path="/api/v1/stats", transport=self._transport)
        except (ValueError, MiniGoogleError) as exc:
            return NodeResult.failure(str(exc))
        if not isinstance(data, Mapping):
            return NodeResult.failure("minigoogle stats returned an unexpected payload")
        return NodeResult.success(
            {
                "document_count": data.get("documentCount"),
                "vocabulary_size": data.get("vocabularySize"),
                "average_document_length": data.get("averageDocumentLength"),
                "version": data.get("version"),
            }
        )


class CrawlNode(BaseNode):
    """Crawls a URL and adds it to the MiniGoogle index."""

    manifest = NodeManifest(
        node_type="mini.google.crawl",
        display_name="MiniGoogle Crawl",
        description="Crawls a URL and adds it to the MiniGoogle index.",
        category="minigoogle",
        icon="crawl",
        version="1.0.0",
        output_keys=("title", "url"),
        config_schema={
            "url": {"type": "string", "description": "The URL to crawl and index."},
            "base_url": {
                "type": "string",
                "description": "MiniGoogle base URL (defaults to $MINIGOOGLE_URL or "
                "http://127.0.0.1:8080).",
            },
        },
    )

    def __init__(self, *, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._transport = transport

    async def run(self, context: NodeContext) -> NodeResult:
        target = context.config.get("url")
        if not isinstance(target, str) or not target.strip():
            return NodeResult.failure("config key 'url' must be a non-empty string")
        try:
            url = _base_url(context.config)
            data = await _call(
                base_url=url,
                path="/api/v1/crawl",
                method="POST",
                payload={"url": target},
                transport=self._transport,
            )
        except (ValueError, MiniGoogleError) as exc:
            return NodeResult.failure(str(exc))
        if not isinstance(data, Mapping):
            return NodeResult.failure("minigoogle crawl returned an unexpected payload")
        if data.get("success") is not True:
            return NodeResult.failure(
                f"minigoogle crawl failed: {data.get('error', 'unknown error')}"
            )
        return NodeResult.success({"title": data.get("title"), "url": data.get("url")})
