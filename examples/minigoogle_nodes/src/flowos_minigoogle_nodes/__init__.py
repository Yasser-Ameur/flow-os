"""MiniGoogle integration nodes for FlowOS.

This plugin exposes MiniGoogle — a from-scratch distributed search engine —
as FlowOS workflow nodes. Each node talks to a MiniGoogle REST endpoint; the
base URL is resolved from the node's ``base_url`` configuration, the
``MINIGOOGLE_URL`` environment variable, or a localhost default.

Install this package into the backend environment, restart the API, and the
nodes appear under ``GET /nodes`` as ``mini.google.*``.
"""

from flowos_minigoogle_nodes.nodes import CrawlNode, SearchNode, StatsNode, SuggestNode

__all__ = ["CrawlNode", "SearchNode", "StatsNode", "SuggestNode"]
