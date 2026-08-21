"""Out-of-process plugin runtime entry point.

Spawned by :class:`~flowforge.infrastructure.plugins.process_host.ProcessPluginHost`
as::

    python -m flowforge.infrastructure.plugins.process_plugin \\
        --distribution <installed-distribution> --capability <capability-id>

this module runs inside a dedicated operating-system process. It speaks the
plugin protocol over stdio (newline-delimited JSON) using the same transport
and RPC server the in-process runtime uses.

Isolation
---------

The runtime is **not** generic. It serves exactly one capability of exactly one
installed distribution, resolved through
:func:`~flowforge.infrastructure.plugins.isolation.load_capability_runtime`:

* only entry points published by ``--distribution`` are loaded, so unrelated
  plugins installed in the same environment are never imported or exposed;
* only node types the resolved capability manifest declares are served, so
  ``execute`` answers ``CAPABILITY_NOT_FOUND`` for anything else;
* a manifest that declares a node the distribution does not implement aborts
  startup with a non-zero exit, so the divergence is a bounded start failure
  rather than a runtime surprise.

The ``initialize`` handshake reports the plugin's *own* manifest, so the host
can reconcile what it discovered against what the process actually provides.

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

import argparse
import asyncio
import logging
import os
import sys
import threading
from typing import TYPE_CHECKING

from flowforge.infrastructure.plugins.isolation import (
    PluginIsolationError,
    load_capability_runtime,
)
from flowforge.infrastructure.plugins.node_context import build_node_context, to_execute_result
from flowforge.infrastructure.protocol.server import RpcRequestError, RpcServer
from flowforge.infrastructure.protocol.transport import MessageTransport
from flowforge_contracts.protocol import (
    MAX_MESSAGE_SIZE_BYTES,
    PROTOCOL_VERSION,
    RUNTIME_FEATURES,
    CancelRequest,
    CancelResult,
    ErrorCode,
    ExecuteRequest,
    ExecuteResult,
    HandshakeResult,
    ProtocolCapabilities,
    RpcMethod,
    ValidateRequest,
    ValidateResult,
    is_protocol_compatible,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from flowforge.application.ports import NodeRegistry, NodeRunner
    from flowforge_contracts.capability import CapabilityManifest
    from flowforge_sdk import NodeResult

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


class PluginRuntimeHandler:
    """Serves the plugin protocol for exactly one capability.

    The handler owns a capability manifest and a registry scoped to that
    manifest's node types. It reports the manifest verbatim during
    ``initialize`` — never a synthesized one — so the host can reconcile what
    it discovered against what this process actually provides, and it refuses
    to execute any node type the manifest does not declare.

    Args:
        manifest: The capability this process serves.
        registry: Registry scoped to *manifest*'s node types.
    """

    def __init__(self, manifest: CapabilityManifest, registry: NodeRegistry) -> None:
        self._manifest = manifest
        self._registry = registry
        #: execution id -> in-flight task -> the correlation it is serving.
        #:
        #: Cancellation asks about one of two things, and they are different
        #: sizes: a whole execution, or one logical node operation whose
        #: attempt was cancelled. Keeping the correlation beside each task is
        #: what lets the second question be answered without answering the
        #: first -- the siblings of a timed-out node are running here too,
        #: under the same execution id.
        self._executions: dict[str, dict[asyncio.Task[object], str | None]] = {}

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
            return self._cancel(CancelRequest.from_mapping(params)).to_mapping()
        if method == RpcMethod.HEARTBEAT.value:
            return {}
        if method == RpcMethod.SHUTDOWN.value:
            self._cancel_all()
            return {}
        raise KeyError(method)

    def _initialize(self, params: Mapping[str, object]) -> Mapping[str, object]:
        version = params.get("protocol_version")
        if not isinstance(version, str) or not is_protocol_compatible(
            version, minimum=self._manifest.min_protocol_version
        ):
            raise RpcRequestError(
                ErrorCode.UNSUPPORTED_VERSION.value,
                f"unsupported protocol version {version!r}; capability "
                f"{self._manifest.id!r} requires >= "
                f"{self._manifest.min_protocol_version} (runtime speaks {PROTOCOL_VERSION})",
            )
        return HandshakeResult(
            capabilities=ProtocolCapabilities(
                protocol_version=PROTOCOL_VERSION, features=RUNTIME_FEATURES
            ),
            manifest=self._manifest,
        ).to_mapping()

    async def _execute(self, request: ExecuteRequest) -> ExecuteResult:
        try:
            runner: NodeRunner = self._registry.get(request.node_type)
        except KeyError:
            raise RpcRequestError(
                ErrorCode.CAPABILITY_NOT_FOUND.value,
                f"node type {request.node_type!r} is not provided by capability "
                f"{self._manifest.id!r}",
            ) from None
        context = build_node_context(request)
        task = asyncio.current_task()
        assert task is not None
        active = self._executions.setdefault(request.execution_id, {})
        active[task] = request.correlation_id
        try:
            result: NodeResult = await runner.run(context)
        except asyncio.CancelledError:
            raise RpcRequestError(
                ErrorCode.CANCELLED.value,
                f"execution {request.execution_id} was cancelled",
            ) from None
        finally:
            active.pop(task, None)
            if not active:
                self._executions.pop(request.execution_id, None)
        return to_execute_result(request, context, result)

    def _cancel(self, request: CancelRequest) -> CancelResult:
        """Cancel in-flight node requests, at the scope the request names.

        A ``correlation_id`` names one logical node operation and cancels only
        that; without one the whole execution is cancelled, which is both the
        older wire shape and what a genuine execution cancellation means.
        """
        active = self._executions.get(request.execution_id, {})
        wanted = request.correlation_id
        for task, correlation in tuple(active.items()):
            if wanted is None or correlation == wanted:
                task.cancel()
        return CancelResult(execution_id=request.execution_id)

    def _cancel_all(self) -> None:
        """Cancel all in-flight work during runtime shutdown."""
        for tasks in tuple(self._executions.values()):
            for task in tuple(tasks):
                task.cancel()


async def serve(
    *,
    read_fd: int = 0,
    write_fd: int = 1,
    manifest: CapabilityManifest,
    registry: NodeRegistry,
) -> None:
    """Serve host requests over stdio until the host closes the transport."""
    loop = asyncio.get_running_loop()
    reader, writer = connect_stdio(loop, read_fd=read_fd, write_fd=write_fd)
    transport = MessageTransport(reader, writer, name="process-plugin")
    handler = PluginRuntimeHandler(manifest, registry)
    server = RpcServer(transport, handler, name="process-plugin")
    try:
        await server.serve()
    finally:
        await transport.aclose()


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse the runtime's command line.

    Both arguments are required: a plugin process without an explicit identity
    would have to guess what to serve, and guessing is exactly the isolation
    failure this runtime exists to prevent.
    """
    parser = argparse.ArgumentParser(
        prog="flowforge-process-plugin",
        description="Serve one FlowOS capability of one installed distribution over stdio.",
    )
    parser.add_argument(
        "--distribution",
        required=True,
        help="Name of the installed distribution that publishes the capability.",
    )
    parser.add_argument(
        "--capability",
        required=True,
        help="Dotted id of the capability to serve.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point for ``python -m flowforge.infrastructure.plugins.process_plugin``.

    Keeps stdout protocol-only: the protocol pipe is duplicated onto a private
    descriptor and file descriptor 1 is repointed at stderr, so any stray
    output written to stdout by the runtime, plugin imports, or third-party
    libraries reaches the host's diagnostics stream rather than the RPC pipe.

    Returns the process exit code: ``0`` on a clean shutdown, ``2`` when the
    requested capability cannot be loaded, so a mis-declared plugin fails
    startup instead of serving nothing.
    """
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = parse_args(argv)
    try:
        runtime = load_capability_runtime(args.distribution, args.capability)
    except PluginIsolationError as exc:
        logger.error("plugin runtime failed to start: %s", exc)
        return 2
    logger.info(
        "serving capability %s from %s (%d node type(s))",
        runtime.manifest.id,
        args.distribution,
        len(runtime.manifest.nodes),
    )
    protocol_fd = os.dup(1)
    try:
        os.dup2(2, 1)
    except OSError:
        os.close(protocol_fd)
        protocol_fd = 1
    try:
        asyncio.run(
            serve(
                write_fd=protocol_fd,
                manifest=runtime.manifest,
                registry=runtime.registry,
            )
        )
    finally:
        if protocol_fd != 1:
            os.close(protocol_fd)
    return 0


if __name__ == "__main__":
    sys.exit(main())
