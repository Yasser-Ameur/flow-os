"""Pulse pub/sub broker nodes for FlowOS.

This plugin exposes Pulse — a durable, ordered event streaming platform — as
FlowOS workflow nodes. Each node performs one gRPC call against a Pulse broker
and exposes the response as node outputs. The engine interpolates
``{{ workflow.key }}`` placeholders in configuration strings before a node
runs, so ``topic``, ``address`` and message fields may reference run payload
data.

Install this package into the backend environment, restart the API, and the
nodes appear under ``GET /nodes`` as ``pulse.*``.
"""

from __future__ import annotations

from flowforge_sdk import PluginPermission, capability_manifest
from flowos_pulse_nodes.nodes import BrokerInfoNode, ConsumeNode, CreateTopicNode, PublishNode

#: The capability this distribution publishes.
#:
#: Registered under the ``flowforge.capabilities`` entry-point group so the
#: host discovers, validates, and isolates this plugin as a unit. The node list
#: is derived from the node classes themselves, so the manifest can never
#: promise a node type this package does not implement.
CAPABILITY = capability_manifest(
    capability_id="pulse",
    display_name="Pulse",
    version="1.0.0",
    description="Publish to and consume from Pulse topics, and manage the broker.",
    author="FlowOS",
    icon="publish",
    tags=("streaming", "pubsub"),
    categories=("pulse",),
    permissions=(PluginPermission.NETWORK,),
    nodes=[
        PublishNode.manifest,
        ConsumeNode.manifest,
        CreateTopicNode.manifest,
        BrokerInfoNode.manifest,
    ],
)

__all__ = [
    "CAPABILITY",
    "BrokerInfoNode",
    "ConsumeNode",
    "CreateTopicNode",
    "PublishNode",
]
