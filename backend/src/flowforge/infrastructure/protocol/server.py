"""Plugin-side JSON-RPC server for the plugin protocol.

A :class:`RpcServer` runs inside a plugin process. It reads host-initiated
requests (``initialize``, ``execute``, ``validate``, ``cancel``,
``heartbeat``, ``shutdown``) from the transport, dispatches them to a caller
supplied :class:`RpcHandler`, and writes JSON-RPC responses back.

The server owns the request/response envelope only. Version negotiation,
capability validation, and execution semantics live in the handler; the
server maps handler failures onto the protocol's error codes:

* :class:`ValueError` / :class:`TypeError` → ``INVALID_PARAMS``
* :class:`KeyError` / :class:`NotImplementedError` → ``METHOD_NOT_FOUND``
* :class:`RpcRequestError` → its declared code (e.g. ``UNSUPPORTED_VERSION``)
* anything else → ``INTERNAL_ERROR``
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from typing import Protocol

from flowforge.infrastructure.protocol.transport import (
    MessageTransport,
    TransportError,
)
from flowforge_contracts.protocol import ErrorCode

logger = logging.getLogger(__name__)


class RpcHandler(Protocol):
    """Handles a single protocol request method."""

    async def handle(self, method: str, params: Mapping[str, object]) -> Mapping[str, object]:
        """Handle *method* and return its result mapping.

        Raises:
            ValueError: If *params* are invalid for *method*.
            KeyError: If *method* is not implemented.
            RpcRequestError: To answer with a specific protocol error code.
        """
        ...


class RpcRequestError(Exception):
    """Raised by a handler to answer a request with a specific error code.

    Attributes:
        code: Wire error code from :class:`flowforge_contracts.protocol.ErrorCode`.
        message: Human-readable error message sent to the host.
        data: Optional structured details attached to the error object.
    """

    def __init__(
        self,
        code: int,
        message: str,
        data: Mapping[str, object] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.data: Mapping[str, object] = dict(data or {})


class RpcServer:
    """Serves host requests from a message transport until EOF.

    Args:
        transport: Framed transport connected to the host.
        handler: Object satisfying :class:`RpcHandler`.
        name: Optional label used in log messages.
    """

    def __init__(self, transport: MessageTransport, handler: RpcHandler, *, name: str = "") -> None:
        self._transport = transport
        self._handler = handler
        self._name = name

    async def serve(self) -> None:
        """Read and answer requests until the host closes the transport.

        Requests are dispatched as independent tasks so control-plane RPCs
        such as ``cancel`` and ``shutdown`` can be received while an
        ``execute`` call is still running. Request ids keep responses
        correlated even when they complete out of order. Every task is
        cancelled and joined before the server exits, preventing plugin work
        from leaking beyond transport shutdown.
        """
        logger.debug("%s: serving requests", self._name or "server")
        requests: set[asyncio.Task[None]] = set()
        try:
            while True:
                try:
                    message = await self._transport.recv()
                except TransportError as exc:
                    logger.debug("%s: transport failed: %s", self._name or "server", exc)
                    return
                if message is None:
                    logger.debug("%s: transport closed", self._name or "server")
                    return
                if not isinstance(message, Mapping):
                    continue
                if "method" not in message or "id" not in message:
                    continue
                method = str(message.get("method") or "")
                request_id = str(message.get("id") or "")
                params_raw = message.get("params")
                params = params_raw if isinstance(params_raw, Mapping) else {}
                task = asyncio.create_task(
                    self._handle_request(method, request_id, params),
                    name=f"{self._name or 'rpc'}-{method}-{request_id}",
                )
                requests.add(task)
                task.add_done_callback(requests.discard)
        finally:
            for task in requests:
                task.cancel()
            if requests:
                await asyncio.gather(*requests, return_exceptions=True)

    async def _handle_request(
        self,
        method: str,
        request_id: str,
        params: Mapping[str, object],
    ) -> None:
        try:
            result = await self._handler.handle(method, params)
        except RpcRequestError as exc:
            await self._send_error(request_id, exc.code, exc.message, exc.data)
        except (ValueError, TypeError) as exc:
            await self._send_error(
                request_id,
                ErrorCode.INVALID_PARAMS,
                f"invalid parameters for {method}: {exc}",
            )
        except (KeyError, NotImplementedError):
            await self._send_error(
                request_id, ErrorCode.METHOD_NOT_FOUND, f"method {method!r} unknown"
            )
        except Exception as exc:
            logger.warning("%s: %s failed: %s", self._name or "server", method, exc)
            await self._send_error(
                request_id,
                ErrorCode.INTERNAL,
                f"{method} failed: {exc}",
            )
        else:
            payload: dict[str, object] = {"id": request_id, "result": result}
            await self._transport.send(payload)

    async def _send_error(
        self,
        request_id: str,
        code: int,
        message: str,
        data: Mapping[str, object] | None = None,
    ) -> None:
        error: dict[str, object] = {"code": code, "message": message}
        if data:
            error["data"] = dict(data)
        try:
            await self._transport.send({"id": request_id, "error": error})
        except TransportError:
            logger.debug("%s: failed to send error response", self._name or "server")
