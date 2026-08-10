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

from flowos_pulse_nodes.nodes import BrokerInfoNode, ConsumeNode, CreateTopicNode, PublishNode

__all__ = ["BrokerInfoNode", "ConsumeNode", "CreateTopicNode", "PublishNode"]
