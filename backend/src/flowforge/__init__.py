"""FlowForge backend package.

This package follows Clean Architecture with a strict dependency rule:

- ``flowforge.domain``        — pure Python business entities and rules (stdlib only)
- ``flowforge.application``   — use cases, ports, and orchestration
- ``flowforge.infrastructure``— adapters that implement application ports
- ``flowforge.presentation``  — FastAPI application, REST, and WebSockets

Dependencies always point inward: ``infrastructure`` and ``presentation`` may
depend on ``application`` and ``domain``, but business logic never depends on
frameworks.
"""

from __future__ import annotations

__version__ = "0.1.0"
