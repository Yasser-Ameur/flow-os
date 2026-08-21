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

from flowforge_sdk import PluginPermission, capability_manifest
from flowos_notifly_nodes.nodes import CancelNode, PollNode, PreviewNode, SendNode

#: The capability this distribution publishes.
#:
#: Registered under the ``flowforge.capabilities`` entry-point group so the
#: host discovers, validates, and isolates this plugin as a unit. The node list
#: is derived from the node classes themselves, so the manifest can never
#: promise a node type this package does not implement.
CAPABILITY = capability_manifest(
    capability_id="notifly",
    display_name="NotiFly",
    version="1.0.0",
    description="Send, poll, cancel, and preview notifications through NotiFly.",
    author="FlowOS",
    icon="send",
    tags=("notifications", "messaging"),
    categories=("notifly",),
    # Declared for operator review before installation. CREDENTIALS is
    # enforced: without it the host refuses to register nodes that ask
    # for secrets.
    permissions=(PluginPermission.NETWORK, PluginPermission.CREDENTIALS),
    nodes=[
        SendNode.manifest,
        PollNode.manifest,
        CancelNode.manifest,
        PreviewNode.manifest,
    ],
)

__all__ = ["CAPABILITY", "CancelNode", "PollNode", "PreviewNode", "SendNode"]
