"""Core node plugins shipped with FlowForge.

These are plain ``flowforge_sdk`` plugins: each class declares a manifest and
implements ``run``, so the entry-point registry can load them without any
special casing.
"""

from __future__ import annotations

from flowforge.infrastructure.nodes.noop import NoopNode

__all__ = ["NoopNode"]
