"""FlowForge plugin SDK package.

Third-party plugins implement :class:`flowforge_sdk.BaseNode` and are discovered
by the core via ``importlib.metadata`` entry points. This package has no
runtime dependencies and never imports core modules.
"""

from __future__ import annotations

__version__ = "0.1.0"
