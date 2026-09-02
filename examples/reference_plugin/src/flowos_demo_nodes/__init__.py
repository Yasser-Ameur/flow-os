"""Reference FlowOS plugin.

This package is the canonical example of how a FlowOS plugin is written and
packaged. It shows the whole shape in as little code as possible:

1. **Nodes** — :class:`~flowos_demo_nodes.nodes.SumNode` and
   :class:`~flowos_demo_nodes.nodes.UppercaseNode` subclass
   :class:`~flowforge_sdk.BaseNode`, declare a frozen
   :class:`~flowforge_sdk.NodeManifest` (including a ``config_schema`` the
   editor renders a real form from), and implement a stateless async ``run``.
2. **Capability** — :data:`CAPABILITY` describes the plugin as a whole and is
   built with :func:`~flowforge_sdk.capability_manifest` from the node
   manifests themselves, so the declaration cannot drift from the code.
3. **Packaging** — ``pyproject.toml`` registers the capability under the
   ``flowforge.capabilities`` entry-point group and each node under
   ``flowforge.nodes``. The host discovers the capability, validates it, and
   runs the plugin in a runtime scoped to exactly these node types.
4. **Out-of-process execution** — the manifest declares
   ``supported_runtime: process``, so a host configured with
   ``ProcessPluginHost`` spawns this package in its own operating-system
   process and speaks the plugin protocol to it over stdio.

Install the package into the backend environment and restart the API; the
nodes appear under ``GET /nodes`` as ``flowos.demo.sum`` and
``flowos.demo.uppercase``. See ``docs/plugins.md`` for the full guide.
"""

from __future__ import annotations

from flowforge_sdk import RUNTIME_PROCESS, capability_manifest
from flowos_demo_nodes.nodes import SumNode, UppercaseNode, WaitNode

#: The capability this distribution publishes.
#:
#: ``RUNTIME_PROCESS`` is deliberate. A reference plugin that only ever ran
#: in-process would leave the production path — spawn, handshake, reconcile,
#: dispatch over JSON-RPC, supervise, shut down — proven by tests alone. This
#: package exercises it for real, and is the template a third-party author
#: should copy. Switching to ``RUNTIME_IN_PROCESS`` runs the identical code
#: inside the host with no other change.
CAPABILITY = capability_manifest(
    capability_id="flowos.demo",
    display_name="FlowOS Demo",
    version="1.0.0",
    description="Reference plugin demonstrating the FlowOS node SDK and packaging.",
    author="FlowOS",
    icon="demo",
    tags=("reference", "example"),
    categories=("demo",),
    supported_runtime=RUNTIME_PROCESS,
    nodes=[SumNode.manifest, UppercaseNode.manifest, WaitNode.manifest],
)

__all__ = ["CAPABILITY", "SumNode", "UppercaseNode", "WaitNode"]
