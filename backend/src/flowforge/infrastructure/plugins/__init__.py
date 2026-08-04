"""Plugin infrastructure adapters (Phase 5D).

Plugins are found by :class:`~flowforge.infrastructure.plugins.discovery.EntryPointPluginDiscovery`,
hosted in-process by :class:`~flowforge.infrastructure.plugins.inprocess.InProcessPluginHost`
or out-of-process by :class:`~flowforge.infrastructure.plugins.process_host.ProcessPluginHost`,
and routed by :class:`~flowforge.infrastructure.plugins.registry.CapabilityRegistry`.

Nothing in the application or domain layers imports this package.
"""

from __future__ import annotations

from flowforge.infrastructure.plugins.discovery import EntryPointPluginDiscovery
from flowforge.infrastructure.plugins.inprocess import InProcessPluginHost
from flowforge.infrastructure.plugins.process_host import PluginSession, ProcessPluginHost
from flowforge.infrastructure.plugins.registry import CapabilityRegistry, PluginBinding

__all__ = [
    "CapabilityRegistry",
    "EntryPointPluginDiscovery",
    "InProcessPluginHost",
    "PluginBinding",
    "PluginSession",
    "ProcessPluginHost",
]
