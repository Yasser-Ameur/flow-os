"""Out-of-process plugin runtime entry point.

Spawned by :class:`~flowforge.infrastructure.plugins.process_host.ProcessPluginHost`
as ``python -m flowforge.infrastructure.plugins.process_plugin``, this module
runs inside a dedicated operating-system process. It speaks the plugin
protocol over stdio (newline-delimited JSON) using the same transport and RPC
server the in-process runtime uses, and dispatches requests to the same
entry-point node runners
(:class:`~flowforge.infrastructure.registry.EntryPointNodeRegistry`).

The runtime is generic: it loads every installed ``flowforge.nodes`` entry
point, serves all of them, and reports a synthesized
:class:`~flowforge_contracts.capability.CapabilityManifest` during the
``initialize`` handshake.

Stdio notes
-----------
The standard handles a process inherits cannot be attached to proactor pipe
transports on Windows (``WinError 6``). This runtime therefore bridges stdio
to asyncio with a reader thread and a background writer task that perform
blocking ``os.read`` / ``os.write``. The transport surface stays identical
(an :class:`asyncio.StreamReader` plus the ``ByteWriter`` protocol), so
:class:`~flowforge.infrastructure.protocol.transport.MessageTransport` and
:class:`~flowforge.infrastructure.protocol.server.RpcServer` are reused as-is.

Standard output carries RPC frames only. :func:`main` duplicates the protocol
pipe onto a private descriptor and repoints file descriptor 1 at stderr before
serving, so accidental ``print`` output (plugin startup, imports, third-party
libraries, debug statements) is diverted to the diagnostics stream instead of
corrupting the protocol. The transport writes through the private descriptor;
``sys.stdout`` and ``os.write(1, ...)`` both land in the host's stderr pipe.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
import threading
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from flowforge.infrastructure.protocol.server import RpcRequestError, RpcServer
from flowforge.infrastructure.protocol.transport import MessageTransport
from flowforge.infrastructure.registry import EntryPointNodeRegistry
from flowforge_contracts.capability import CapabilityManifest, NodeContract, RuntimeKind
from flowforge_contracts.protocol import (
    MAX_MESSAGE_SIZE_BYTES,
    PROTOCOL_VERSION,
    ErrorCode,
    ExecuteRequest,
    ExecuteResult,
    ExecutionStatus,
    HandshakeResult,
    ProtocolCapabilities,
    RpcMethod,
    ValidateRequest,
    ValidateResult,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

    from flowforge.application.ports import NodeRegistry, NodeRunner
    from flowforge_sdk import NodeContext, NodeResult

logger = logging.getLogger(__name__)


class _StdioWriter:
    """``ByteWriter`` bridging asyncio writes to a blocking file descriptor.

    The proactor loop cannot attach a pipe transport to the stdio handle a
    process inherits on Windows, so frames are written on an executor thread
    through the event loop's default pool, in FIFO order.
    """

    def __init__(self, loop: asyncio.AbstractEventLoop, fd: int) -> None:
        self._loop = loop
        self._fd = fd
        self._queue: asyncio.Queue[bytes | None] = asyncio.Queue()
        self._drained = asyncio.Event()
        self._drained.set()
        self._closed = False
        self._task = loop.create_task(self._pump())

    def write(self, data: bytes) -> None:
        """Queue *data* for transmission; writes after close are dropped."""
        if self._closed:
            return
        if self._queue.empty():
            self._drained.clear()
        self._queue.put_nowait(bytes(data))

    async def drain(self) -> None:
        """Wait until every queued payload has been written."""
        await self._drained.wait()

    def is_closing(self) -> bool:
        """Return whether the writer has been closed."""
        return self._closed

    def close(self) -> None:
        """Flush queued payloads, then stop the pump."""
        if self._closed:
            return
        self._closed = True
        self._queue.put_nowait(None)

    async def wait_closed(self) -> None:
        """Wait for the pump to drain and finish."""
        await self._task

    async def _pump(self) -> None:
        while True:
            data = await self._queue.get()
            if data is None:
                return
            await self._loop.run_in_executor(None, _write_all, self._fd, data)
            if self._queue.empty():
                self._drained.set()


def _write_all(fd: int, data: bytes) -> None:
    """Write *data* fully to *fd*, tolerating partial writes and broken pipes."""
    view = memoryview(data)
    while view:
        try:
            written = os.write(fd, view)
        except OSError:
            return
        view = view[written:]


def _feed(
    loop: asyncio.AbstractEventLoop, reader: asyncio.StreamReader, data: bytes | None
) -> bool:
    """Push *data* (or EOF) to *reader* from the reader thread.

    Returns ``False`` when the event loop is gone and the thread should stop.
    """
    try:
        if data is None:
            loop.call_soon_threadsafe(reader.feed_eof)
        else:
            loop.call_soon_threadsafe(reader.feed_data, data)
    except RuntimeError:
        return False
    return True


def _pump_stdin(loop: asyncio.AbstractEventLoop, reader: asyncio.StreamReader, fd: int) -> None:
    """Blocking read loop feeding complete frames into *reader*.

    Runs on a daemon thread because the inherited stdio handle cannot be
    registered with the proactor's IOCP on Windows; reads are plain blocking
    ``os.read``. Blank frames are skipped, mirroring the transport.
    """
    buffer = bytearray()
    try:
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            buffer.extend(chunk)
            while True:
                newline = buffer.find(b"\n")
                if newline < 0:
                    break
                line = bytes(buffer[:newline])
                del buffer[: newline + 1]
                if not line:
                    continue
                if not _feed(loop, reader, line + b"\n"):
                    return
    except OSError:
        pass
    _feed(loop, reader, None)


def connect_stdio(
    loop: asyncio.AbstractEventLoop,
    *,
    read_fd: int = 0,
    write_fd: int = 1,
) -> tuple[asyncio.StreamReader, _StdioWriter]:
    """Return a ``(StreamReader, ByteWriter)`` pair bound to *read_fd*/*write_fd*."""
    reader = asyncio.StreamReader(limit=MAX_MESSAGE_SIZE_BYTES + 1)
    threading.Thread(
        target=_pump_stdin,
        args=(loop, reader, read_fd),
        name="plugin-stdin",
        daemon=True,
    ).start()
    return reader, _StdioWriter(loop, write_fd)


def _build_context(request: ExecuteRequest) -> NodeContext:
    from flowforge_sdk import NodeContext

    return NodeContext(
        workflow_id=_to_uuid(request.trace_id) or uuid4(),
        execution_id=_to_uuid(request.execution_id) or uuid4(),
        node_id=request.node_type,
        node_name=request.node_type,
        attempt=1,
        config=request.config,
        inputs=request.inputs,
        credentials=request.credentials,
    )


def _to_uuid(value: str | None) -> UUID | None:
    if value is None:
        return None
    try:
        return UUID(value)
    except ValueError:
        return None


class PluginRuntimeHandler:
    """Serves the plugin protocol from a node registry.

    Mirrors
    :class:`~flowforge.infrastructure.plugins.inprocess.InProcessPluginHost`
    request handling: ``execute`` builds an SDK :class:`NodeContext`, runs the
    resolved runner, and translates the outcome back to a protocol result.
    """

    def __init__(self, registry: NodeRegistry) -> None:
        self._registry = registry

    async def handle(self, method: str, params: Mapping[str, object]) -> Mapping[str, object]:
        if method == RpcMethod.INITIALIZE.value:
            return self._initialize(params)
        if method == RpcMethod.EXECUTE.value:
            result = await self._execute(ExecuteRequest.from_mapping(params))
            return result.to_mapping()
        if method == RpcMethod.VALIDATE.value:
            request = ValidateRequest.from_mapping(params)
            return ValidateResult(
                node_type=request.node_type,
                valid=request.node_type in self._registry,
            ).to_mapping()
        if method == RpcMethod.CANCEL.value:
            return {}
        if method == RpcMethod.HEARTBEAT.value:
            return {}
        if method == RpcMethod.SHUTDOWN.value:
            return {}
        raise KeyError(method)

    def _initialize(self, params: Mapping[str, object]) -> Mapping[str, object]:
        version = params.get("protocol_version")
        if version != PROTOCOL_VERSION:
            raise RpcRequestError(
                ErrorCode.UNSUPPORTED_VERSION.value,
                f"unsupported protocol version {version!r}",
            )
        return HandshakeResult(
            capabilities=ProtocolCapabilities(),
            manifest=self._manifest(),
        ).to_mapping()

    def _manifest(self) -> CapabilityManifest:
        contracts = tuple(NodeContract.from_manifest(item) for item in self._registry.list())
        return CapabilityManifest(
            id="flowforge.process",
            namespace="flowforge.process",
            display_name="FlowOS process plugin runtime",
            version="0.1.0",
            supported_runtime=RuntimeKind.PROCESS,
            nodes=contracts,
        )

    async def _execute(self, request: ExecuteRequest) -> ExecuteResult:
        try:
            runner: NodeRunner = self._registry.get(request.node_type)
        except KeyError:
            raise RpcRequestError(
                ErrorCode.CAPABILITY_NOT_FOUND.value,
                f"capability {request.node_type!r} is not provided by this plugin",
            ) from None
        context = _build_context(request)
        result: NodeResult = await runner.run(context)
        execution_id = request.execution_id or str(context.execution_id)
        if result.succeeded:
            return ExecuteResult(
                execution_id=execution_id,
                status=ExecutionStatus.COMPLETED,
                sync=True,
                outputs=result.outputs,
            )
        return ExecuteResult(
            execution_id=execution_id,
            status=ExecutionStatus.FAILED,
            sync=True,
            outputs={},
            error_code=ErrorCode.INTERNAL,
            error=result.error,
        )


async def serve(
    *,
    read_fd: int = 0,
    write_fd: int = 1,
    registry: NodeRegistry | None = None,
) -> None:
    """Serve host requests over stdio until the host closes the transport."""
    loop = asyncio.get_running_loop()
    reader, writer = connect_stdio(loop, read_fd=read_fd, write_fd=write_fd)
    transport = MessageTransport(reader, writer, name="process-plugin")
    handler = PluginRuntimeHandler(registry=registry or EntryPointNodeRegistry())
    server = RpcServer(transport, handler, name="process-plugin")
    try:
        await server.serve()
    finally:
        await transport.aclose()


def main() -> None:
    """Entry point for ``python -m flowforge.infrastructure.plugins.process_plugin``.

    Keeps stdout protocol-only: the protocol pipe is duplicated onto a private
    descriptor and file descriptor 1 is repointed at stderr, so any stray
    output written to stdout by the runtime, plugin imports, or third-party
    libraries reaches the host's diagnostics stream rather than the RPC pipe.
    """
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    protocol_fd = os.dup(1)
    try:
        os.dup2(2, 1)
    except OSError:
        os.close(protocol_fd)
        protocol_fd = 1
    try:
        asyncio.run(serve(write_fd=protocol_fd))
    finally:
        if protocol_fd != 1:
            os.close(protocol_fd)


if __name__ == "__main__":
    main()
