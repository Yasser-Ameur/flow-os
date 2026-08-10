"""NotiFly notification orchestration nodes for FlowOS.

This plugin exposes NotiFly — a channel-agnostic notification platform — as
FlowOS workflow nodes. Each node performs one REST call against a NotiFly
instance and exposes the response as node outputs. The engine interpolates
``{{ workflow.key }}`` placeholders in configuration strings before a node
runs, so ``api_key``, ``base_url``, ``notification_id`` and the notification
body fields may reference run payload data.

Authenticate with the ``X-Notifly-Key`` header (the value of a NotiFly
application API key); requests may also carry a ``correlation_id`` that NotiFly
echoes back so workflow logs can be correlated with NotiFly audit trails.

Install this package into the backend environment, restart the API, and the
nodes appear under ``GET /nodes`` as ``notifly.*``.
"""

from __future__ import annotations

from flowos_notifly_nodes.nodes import CancelNode, PollNode, PreviewNode, SendNode

__all__ = ["CancelNode", "PollNode", "PreviewNode", "SendNode"]
