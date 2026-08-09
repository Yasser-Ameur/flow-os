"""Out-of-process plugin host.

Plugins whose manifest declares ``supported_runtime: process`` run as separate
operating-system processes. :class:`ProcessPluginHost` spawns each plugin with
the configured command, connects to it over stdio with the newline-delimited
JSON transport, and speaks the plugin protocol through an
:class:`~flowforge.infrastructure.protocol.client.RpcClient`.

The session is small and injectable: tests provide a
:class:`PluginSession` backed by an in-memory transport instead of a real
subprocess.
"""

from __future__ import annotations

import asyncio
import logging
import sys
from collections.abc import Awaitable, Callable, Sequence
from typing import TYPE_CHECKING

from flowforge.domain.ids import PluginId
from flowforge.infrastructure.protocol.client import NotificationHandler, RpcClient
from flowforge.infrastructure.protocol.transport import MessageTransport
from flowforge_contracts.capability import CapabilityManifest
from flowforge_contracts.protocol import (
    ExecuteResult,
    HandshakeResult,
    ProtocolCapabilities,
)

if TYPE_CHECKING:
    from flowforge_contracts.protocol import ExecuteRequest

logger = logging.getLogger(__name__)


class PluginSession:
    """A live plugin process and its RPC client.

    Args:
        client: RPC client connected to the plugin.
        process: Underlying subprocess, when spawned out of process.
    """

    def __init__(
        self,
        client: RpcClient,
        *,
        process: asyncio.subprocess.Process | None = None,
    ) -> None:
        self.client = client
        self._process = process

    def is_alive(self) -> bool:
        """Return whether the plugin is still running."""
        return not self.client.is_closed and (
            self._process is None or self._process.returncode is None
        )

    async def aclose(self) -> None:
        """Send ``shutdown``, stop the client, and reap the process."""
        await self.client.shutdown()
        await self.client.close()
        if self._process is not None:
            if self._process.returncode is None:
                self._process.terminate()
            try:
                await asyncio.wait_for(self._process.wait(), timeout=5)
            except TimeoutError:
                self._process.kill()
                await self._process.wait()


#: Signature of the optional session factory injected by tests.
SessionFactory = Callable[[PluginId, CapabilityManifest], Awaitable[PluginSession]]


class ProcessPluginHost:
    """Manages one plugin process per :class:`PluginId`.

    Args:
        command: Subprocess argv used to launch a plugin. Defaults to running
            the ``flowforge.infrastructure.plugins.process_plugin`` module
            with the current interpreter.
        request_timeout: Seconds to wait for an RPC response before failing.
        notification_handler: Optional handler for plugin-initiated
            notifications (progress, logs, completion, ...).
        session_factory: Injectable session constructor for tests; when given,
            it replaces subprocess spawning entirely.
    """

    def __init__(
        self,
        *,
        command: Sequence[str] | None = None,
        request_timeout: float = 30.0,
        notification_handler: NotificationHandler | None = None,
        session_factory: SessionFactory | None = None,
    ) -> None:
        self._command = (
            tuple(command)
            if command is not None
            else (
                sys.executable,
                "-m",
                "flowforge.infrastructure.plugins.process_plugin",
            )
        )
        self._timeout = request_timeout
        self._handler = notification_handler
        self._factory = session_factory
        self._sessions: dict[PluginId, PluginSession] = {}

    async def start(self, plugin_id: PluginId, manifest: CapabilityManifest) -> None:
        """Spawn the plugin process and begin its transport session.

        Raises:
            OSError: If the plugin is already running or its transport cannot
                be established.
        """
        if plugin_id in self._sessions:
            raise OSError(f"plugin {plugin_id} is already started")
        session = await self._spawn(plugin_id, manifest)
        self._sessions[plugin_id] = session

    async def initialize(
        self, plugin_id: PluginId, manifest: CapabilityManifest
    ) -> HandshakeResult:
        """Send the ``initialize`` handshake and return the plugin's response."""
        session = self._require(plugin_id)
        return await session.client.initialize(
            protocol_version="1.0",
            capabilities=ProtocolCapabilities(),
        )

    async def execute(self, plugin_id: PluginId, request: ExecuteRequest) -> ExecuteResult:
        """Send an ``execute`` request to the plugin and await its result."""
        return await self._require(plugin_id).client.execute(request)

    async def cancel(self, plugin_id: PluginId, execution_id: str) -> None:
        """Ask the plugin to cancel the given execution."""
        await self._require(plugin_id).client.cancel(execution_id)

    async def shutdown(self, plugin_id: PluginId) -> None:
        """Stop the plugin session and remove it from the host."""
        session = self._sessions.pop(plugin_id, None)
        if session is not None:
            await session.aclose()

    async def is_alive(self, plugin_id: PluginId) -> bool:
        """Return whether the plugin session is still running."""
        session = self._sessions.get(plugin_id)
        return session.is_alive() if session is not None else False

    def _require(self, plugin_id: PluginId) -> PluginSession:
        session = self._sessions.get(plugin_id)
        if session is None:
            raise KeyError(f"plugin {plugin_id} has not been started")
        return session

    async def _spawn(self, plugin_id: PluginId, manifest: CapabilityManifest) -> PluginSession:
        if self._factory is not None:
            return await self._factory(plugin_id, manifest)
        return await self._spawn_process(plugin_id)

    async def _spawn_process(self, plugin_id: PluginId) -> PluginSession:
        process = await asyncio.create_subprocess_exec(
            *self._command,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        reader = process.stdout
        writer = process.stdin
        if reader is None or writer is None:
            if process.returncode is None:
                process.kill()
            raise OSError(f"failed to open stdio pipes for plugin {plugin_id}")
        transport = MessageTransport(reader, writer, name=f"plugin-{plugin_id}")
        client = RpcClient(
            transport,
            request_timeout=self._timeout,
            notification_handler=self._handler,
        )
        await client.start()
        return PluginSession(client, process=process)
