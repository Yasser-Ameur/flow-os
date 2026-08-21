"""MiniGoogle integration nodes for FlowOS.

This plugin exposes MiniGoogle — a from-scratch distributed search engine —
as FlowOS workflow nodes. Each node talks to a MiniGoogle REST endpoint; the
base URL is resolved from the node's ``base_url`` configuration, the
``MINIGOOGLE_URL`` environment variable, or a localhost default.

Install this package into the backend environment, restart the API, and the
nodes appear under ``GET /nodes`` as ``mini.google.*``.
"""

from __future__ import annotations

from flowforge_sdk import PluginPermission, capability_manifest
from flowos_minigoogle_nodes.nodes import CrawlNode, SearchNode, StatsNode, SuggestNode

#: The capability this distribution publishes.
#:
#: Registered under the ``flowforge.capabilities`` entry-point group so the
#: host discovers, validates, and isolates this plugin as a unit. The node list
#: is derived from the node classes themselves, so the manifest can never
#: promise a node type this package does not implement.
CAPABILITY = capability_manifest(
    capability_id="mini.google",
    display_name="MiniGoogle",
    version="1.0.0",
    description="Search, autocomplete, index statistics, and crawling via MiniGoogle.",
    author="FlowOS",
    icon="search",
    tags=("search", "crawler"),
    categories=("minigoogle",),
    permissions=(PluginPermission.NETWORK,),
    nodes=[
        SearchNode.manifest,
        SuggestNode.manifest,
        StatsNode.manifest,
        CrawlNode.manifest,
    ],
)

__all__ = ["CAPABILITY", "CrawlNode", "SearchNode", "StatsNode", "SuggestNode"]
