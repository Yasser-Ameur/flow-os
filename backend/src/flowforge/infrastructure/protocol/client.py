"""Host-side JSON-RPC client for the plugin protocol.

A :class:`RpcClient` owns the conversation with one plugin. It sends
host-initiated requests (``initialize``, ``execute``, ``validate``,
``cancel``, ``heartbeat``, ``shutdown``) and routes plugin-initiated
notifications to a caller-supplied handler.

The client multiplexes requests and responses over a single
:class:`~flowforge.infrastructure.protocol.transport.MessageTransport`:
a background reader task consumes frames, resolves pending request futures by
``id``, and dispatches notifications. Responses that arrive without a matching
pending request (and notifications) are routed to the notification handler.

RPC-level failures are surfaced as :class:`RpcError` subclasses:

* :class:`RemoteError` — the plugin answered with a JSON-RPC error object.
* :class:`ResponseTimeoutError` — no response arrived within the timeout.
* :class:`ConnectionClosedError` — the transport reached EOF mid-session.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable, Mapping
from typing import TYPE_CHECKING

from flowforge.infrastructure.protocol.transport import (
    MessageTransport,
    TransportError,
)

if TYPE_CHECKING:
    from flowforge_contracts.protocol import (
        ExecuteRequest,
        ExecuteResult,
        HandshakeResult,
        ProtocolCapabilities,
        ValidateRequest,
        ValidateResult,
    )

logger = logging.getLogger(__name__)

#: Signature of a notification handler: ``(type, params)``.
NotificationHandler = Callable[[str, Mapping[str, object]], Awaitable[None]]


class RpcError(Exception):
    """Base class for RPC-level failures."""


class RemoteError(RpcError):
    """The plugin answered a request with a JSON-RPC error object."""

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

    def __str__(self) -> str:
        return f"remote error {self.code}: {self.message}"


class ResponseTimeoutError(RpcError):
    """No response arrived for a request within its timeout."""


class RpcClient:
    """Sends requests and awaits responses over a message transport.

    Args:
        transport: Framed transport connected to the plugin.
        request_timeout: Default seconds to wait for a response before
            raising :class:`ResponseTimeoutError`.
        notification_handler: Optional coroutine function invoked for every
            plugin-initiated notification (``type``, ``params``). Exceptions
            raised by the handler are logged, never propagated to the reader.
    """

    def __init__(
        self,
        transport: MessageTransport,
        *,
        request_timeout: float = 30.0,
        notification_handler: NotificationHandler | None = None,
    ) -> None:
        if request_timeout <= 0:
            raise ValueError(f"request_timeout must be positive, got {request_timeout}")
        self._transport = transport
        self._timeout = request_timeout
        self._handler = notification_handler
        self._pending: dict[str, asyncio.Future[Mapping[str, object]]] = {}
        self._next_id = 0
        self._closed = False
        self._closed_event = asyncio.Event()
        self._reader_task: asyncio.Task[None] | None = None

    @property
    def is_closed(self) -> bool:
        """Return whether the client is closed and no longer usable."""
        return self._closed

    async def wait_closed(self) -> None:
        """Wait until the client closes or its transport fails.

        Completes when :meth:`close` runs or the reader loop terminates the
        client because the transport reached EOF or errored. Used by crash
        detection to notice a plugin that closed its stdio without exiting.
        """
        await self._closed_event.wait()

    async def start(self) -> None:
        """Begin reading responses and notifications from the transport."""
        if self._reader_task is not None:
            raise RuntimeError("client already started")
        self._reader_task = asyncio.create_task(self._reader_loop())

    async def close(self) -> None:
        """Stop the reader, fail pending requests, and close the transport."""
        self._closed = True
        self._closed_event.set()
        if self._reader_task is not None:
            self._reader_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._reader_task
            self._reader_task = None
        exc = RpcError("client closed")
        while self._pending:
            _, future = self._pending.popitem()
            if not future.done():
                future.set_exception(exc)
        await self._transport.aclose()

    async def request(self, method: str, params: Mapping[str, object] | None = None) -> object:
        """Send an RPC request and return the response ``result``.

        Raises:
            RpcError: If the client is closed or the transport failed.
            RemoteError: If the plugin answered with an error object.
            ResponseTimeoutError: If no response arrived in time.
        """
        if self._closed:
            raise RpcError("client is closed")
        request_id = str(self._next_id)
        self._next_id += 1

        loop = asyncio.get_running_loop()
        future: asyncio.Future[Mapping[str, object]] = loop.create_future()
        self._pending[request_id] = future
        payload: dict[str, object] = {
            "method": method,
            "id": request_id,
            "params": dict(params or {}),
        }
        try:
            await self._transport.send(payload)
            done, _ = await asyncio.wait({future}, timeout=self._timeout)
            if future not in done:
                raise ResponseTimeoutError(f"no response for {method} within {self._timeout}s")
            response = future.result()
        except TransportError as exc:
            raise RpcError(f"failed to send {method} request: {exc}") from exc
        finally:
            self._pending.pop(request_id, None)

        if "error" in response:
            error = response["error"]
            assert isinstance(error, Mapping)
            code = error.get("code")
            message = error.get("message")
            raise RemoteError(
                int(code) if isinstance(code, (int, str)) else -1,
                str(message),
                error.get("data") if isinstance(error.get("data"), Mapping) else None,
            )
        return response.get("result")

    async def initialize(
        self,
        *,
        protocol_version: str,
        capabilities: ProtocolCapabilities,
    ) -> HandshakeResult:
        """Send the ``initialize`` handshake and return its outcome."""
        from flowforge_contracts.protocol import HandshakeResult

        params: dict[str, object] = {
            "protocol_version": protocol_version,
            "capabilities": capabilities.to_mapping(),
        }
        try:
            result = await self.request("initialize", params)
        except RemoteError as exc:
            return HandshakeResult(capabilities=None, manifest=None, error=exc.message)
        if not isinstance(result, Mapping):
            return HandshakeResult(capabilities=None, manifest=None, error="empty handshake")
        try:
            return HandshakeResult.from_mapping(result)
        except ValueError as exc:
            return HandshakeResult(capabilities=None, manifest=None, error=str(exc))

    async def execute(self, request: ExecuteRequest) -> ExecuteResult:
        """Send an ``execute`` request and return its result."""
        from flowforge_contracts.protocol import ExecuteResult

        result = await self.request("execute", request.to_mapping())
        if not isinstance(result, Mapping):
            raise RemoteError(-1, "execute returned a non-object result")
        return ExecuteResult.from_mapping(result)

    async def validate(self, request: ValidateRequest) -> ValidateResult:
        """Send a ``validate`` request and return its result."""
        from flowforge_contracts.protocol import ValidateResult

        result = await self.request("validate", request.to_mapping())
        if not isinstance(result, Mapping):
            raise RemoteError(-1, "validate returned a non-object result")
        return ValidateResult.from_mapping(result)

    async def cancel(self, execution_id: str, correlation_id: str | None = None) -> None:
        """Ask the plugin to cancel work it is running.

        With a ``correlation_id`` only that one logical node operation is
        cancelled; without it the whole execution is. The field is omitted
        entirely when unset so a plugin that predates it sees the old shape.
        """
        params: dict[str, object] = {"execution_id": execution_id}
        if correlation_id is not None:
            params["correlation_id"] = correlation_id
        await self.request("cancel", params)

    async def heartbeat(self) -> None:
        """Send a liveness heartbeat and await the plugin's acknowledgment."""
        import time

        await self.request("heartbeat", {"timestamp": time.time()})

    async def shutdown(self) -> None:
        """Send the ``shutdown`` request to the plugin."""
        try:
            await self.request("shutdown", {})
        except (RemoteError, ResponseTimeoutError) as exc:
            logger.debug("plugin shutdown returned an error: %s", exc)

    async def _reader_loop(self) -> None:
        while not self._closed:
            try:
                message = await self._transport.recv()
            except TransportError as exc:
                self._fail_all_pending(exc)
                return
            except asyncio.CancelledError:
                return
            if message is None:
                self._fail_all_pending(RpcError("transport closed"))
                return
            if "id" in message:
                request_id = str(message["id"])
                future = self._pending.pop(request_id, None)
                if future is not None:
                    future.set_result(message)
                else:
                    self._dispatch_notification("unknown_message", message)
            elif "type" in message:
                params_raw = message.get("params")
                params = params_raw if isinstance(params_raw, Mapping) else {}
                self._dispatch_notification(str(message["type"]), params)
            else:
                self._dispatch_notification("unknown_message", message)

    def _dispatch_notification(self, type_: str, params: Mapping[str, object]) -> None:
        if self._handler is None:
            return
        future: asyncio.Future[None] = asyncio.ensure_future(self._handler(type_, params))

        def _on_done(completed: asyncio.Future[None]) -> None:
            if completed.cancelled():
                return
            exc = completed.exception()
            if exc is not None:
                logger.warning("notification handler failed: %s", exc)

        future.add_done_callback(_on_done)

    def _fail_all_pending(self, exc: Exception) -> None:
        self._closed = True
        self._closed_event.set()
        while self._pending:
            _, future = self._pending.popitem()
            if not future.done():
                future.set_exception(exc)
