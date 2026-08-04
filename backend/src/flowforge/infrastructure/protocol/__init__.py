"""Protocol adapters for the plugin transport (Phase 5D).

The plugin protocol is language-neutral: host and plugin exchange
newline-delimited JSON over a byte stream. This package provides the
Python reference implementation of that wire protocol:

* :mod:`flowforge.infrastructure.protocol.transport` — framing layer.
* :mod:`flowforge.infrastructure.protocol.client` — host-side RPC client.
* :mod:`flowforge.infrastructure.protocol.server` — plugin-side RPC server.

Nothing in the application or domain layers imports this package.
"""

from __future__ import annotations

from flowforge.infrastructure.protocol.client import (
    NotificationHandler,
    RemoteError,
    ResponseTimeoutError,
    RpcClient,
    RpcError,
)
from flowforge.infrastructure.protocol.server import RpcRequestError, RpcServer
from flowforge.infrastructure.protocol.transport import (
    ByteWriter,
    ConnectionClosedError,
    MessageTooLargeError,
    MessageTransport,
    TransportDecodeError,
    TransportError,
)

__all__ = [
    "ByteWriter",
    "ConnectionClosedError",
    "MessageTooLargeError",
    "MessageTransport",
    "NotificationHandler",
    "RemoteError",
    "ResponseTimeoutError",
    "RpcClient",
    "RpcError",
    "RpcRequestError",
    "RpcServer",
    "TransportDecodeError",
    "TransportError",
]
