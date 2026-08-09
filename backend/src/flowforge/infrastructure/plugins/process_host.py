"""Out-of-process plugin host.

Plugins whose manifest declares ``supported_runtime: process`` run as separate
operating-system processes. :class:`ProcessPluginHost` spawns each plugin with
the configured command, connects to it over stdio with the newline-delimited
JSON transport, and speaks the plugin protocol through an
:class:`~flowforge.infrastructure.protocol.client.RpcClient`.

The session is small and injectable: tests provide a
:class:`PluginSession` backed by an in-memory transport instead of a real
subprocess.

Robustness contract
-------------------

The host guarantees three things about process hygiene:

* **No orphaned processes.** A handshake that times out or fails tears the
  session down; a plugin that dies on its own is reaped by the watch task.
* **Bounded shutdown.** The ``shutdown`` RPC is capped at
  ``shutdown_timeout`` seconds and the process reap at the same bound, so
  :meth:`ProcessPluginHost.shutdown` always returns.
* **Crash detection.** A background watch task notices an unexpected process
  exit (or a stdio EOF from a still-running plugin) and reports the
  ``PluginId`` to the ``on_crash`` callback so the application layer can mark
  the plugin failed and unbind its capabilities.

Security note: the plugin is a full peer of the host process with access to
whatever the host's user can access. Treat plugin packages as untrusted input;
deploy them in an isolated environment (container, dedicated user) and only
install packages you trust.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import sys
from collections.abc import Awaitable, Callable, Sequence
from typing import TYPE_CHECKING

from flowforge.domain.ids import PluginId
from flowforge.infrastructure.protocol.client import NotificationHandler, RpcClient, RpcError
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

#: Default seconds to allow for the ``initialize`` handshake to complete.
DEFAULT_HANDSHAKE_TIMEOUT = 10.0
#: Default seconds to allow for the ``shutdown`` RPC and process reap.
DEFAULT_SHUTDOWN_TIMEOUT = 5.0


class PluginSession:
    """A live plugin process and its RPC client.

    Args:
        client: RPC client connected to the plugin.
        process: Underlying subprocess, when spawned out of process.
        shutdown_timeout: Seconds to allow for the ``shutdown`` RPC before
            the process is terminated.
    """

    def __init__(
        self,
        client: RpcClient,
        *,
        process: asyncio.subprocess.Process | None = None,
        shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT,
    ) -> None:
        self.client = client
        self._process = process
        self._shutdown_timeout = shutdown_timeout

    @property
    def process(self) -> asyncio.subprocess.Process | None:
        """Return the underlying subprocess, when spawned out of process."""
        return self._process

    def is_alive(self) -> bool:
        """Return whether the plugin is still running."""
        return not self.client.is_closed and (
            self._process is None or self._process.returncode is None
        )

    async def aclose(self) -> None:
        """Gracefully shut the plugin down: bounded ``shutdown`` RPC, then reap.

        The ``shutdown`` request is given :attr:`shutdown_timeout` seconds to
        answer; if it hangs or the plugin is already gone, the client is
        closed and the process reaped anyway, so shutdown always completes
        within the bounds.
        """
        try:
            await asyncio.wait_for(self.client.shutdown(), timeout=self._shutdown_timeout)
        except BaseException as exc:
            if isinstance(exc, asyncio.CancelledError):
                raise
            logger.debug("plugin shutdown exchange failed: %s", exc)
        await self.client.close()
        await self._reap()

    async def force_stop(self) -> None:
        """Stop the client and reap the process without a ``shutdown`` RPC.

        Used when the plugin is known to be dead or unresponsive (crash
        detection, failed handshake).
        """
        await self.client.close()
        await self._reap()

    async def _reap(self) -> None:
        if self._process is None:
            return
        if self._process.returncode is None:
            self._process.terminate()
        try:
            await asyncio.wait_for(self._process.wait(), timeout=self._shutdown_timeout)
        except TimeoutError:
            logger.warning("plugin process did not exit after terminate; killing")
            with contextlib.suppress(ProcessLookupError):
                self._process.kill()
            await self._process.wait()


#: Signature of the optional session factory injected by tests.
SessionFactory = Callable[[PluginId, CapabilityManifest], Awaitable[PluginSession]]

#: Signature of the crash notification callback: ``(plugin_id)``.
CrashHandler = Callable[[PluginId], Awaitable[None]]


class ProcessPluginHost:
    """Manages one plugin process per :class:`PluginId`.

    Args:
        command: Subprocess argv used to launch a plugin. Defaults to running
            the ``flowforge.infrastructure.plugins.process_plugin`` module
            with the current interpreter.
        request_timeout: Seconds to wait for an RPC response before failing.
        handshake_timeout: Seconds to allow the ``initialize`` handshake; a
            timeout tears the session down and reports ``FAILED``.
        shutdown_timeout: Seconds to allow the ``shutdown`` RPC and process
            reap before force-killing the plugin.
        notification_handler: Optional handler for plugin-initiated
            notifications (progress, logs, completion, ...).
        session_factory: Injectable session constructor for tests; when given,
            it replaces subprocess spawning entirely.
        on_crash: Optional coroutine invoked with the ``PluginId`` whenever a
            plugin process dies unexpectedly. Prefer :meth:`attach_crash_handler`
            when the handler is only available after construction.
    """

    def __init__(
        self,
        *,
        command: Sequence[str] | None = None,
        request_timeout: float = 30.0,
        handshake_timeout: float = DEFAULT_HANDSHAKE_TIMEOUT,
        shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT,
        notification_handler: NotificationHandler | None = None,
        session_factory: SessionFactory | None = None,
        on_crash: CrashHandler | None = None,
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
        self._handshake_timeout = handshake_timeout
        self._shutdown_timeout = shutdown_timeout
        self._handler = notification_handler
        self._factory = session_factory
        self._sessions: dict[PluginId, PluginSession] = {}
        self._watch_tasks: dict[PluginId, asyncio.Task[None]] = {}
        self._stderr_tasks: dict[PluginId, asyncio.Task[None]] = {}
        self._on_crash = on_crash

    def attach_crash_handler(self, handler: CrashHandler) -> None:
        """Register a coroutine called when a plugin process dies unexpectedly."""
        self._on_crash = handler

    async def start(self, plugin_id: PluginId, manifest: CapabilityManifest) -> None:
        """Spawn the plugin process and begin its transport session.

        Raises:
            OSError: If the plugin is already running or its transport cannot
                be established.
        """
        if plugin_id in self._sessions:
            raise OSError(f"plugin {plugin_id} is already started")
        logger.info("plugin %s: starting process", plugin_id)
        session = await self._spawn(plugin_id, manifest)
        self._sessions[plugin_id] = session
        if session.process is not None:
            self._watch_tasks[plugin_id] = asyncio.create_task(
                self._watch(plugin_id, session), name=f"watch-{plugin_id}"
            )

    async def initialize(
        self, plugin_id: PluginId, manifest: CapabilityManifest
    ) -> HandshakeResult:
        """Send the ``initialize`` handshake and return the plugin's response.

        The handshake is bounded by :attr:`handshake_timeout`. If it times out
        or fails, the session is torn down so no orphaned process is left
        behind and the returned :class:`HandshakeResult` carries the error.
        """
        session = self._require(plugin_id)
        try:
            result = await asyncio.wait_for(
                session.client.initialize(
                    protocol_version="1.0",
                    capabilities=ProtocolCapabilities(),
                ),
                timeout=self._handshake_timeout,
            )
        except TimeoutError:
            await self._teardown(plugin_id, session)
            return HandshakeResult(
                capabilities=None,
                manifest=None,
                error=f"initialize timed out after {self._handshake_timeout}s",
            )
        except Exception as exc:
            await self._teardown(plugin_id, session)
            return HandshakeResult(
                capabilities=None,
                manifest=None,
                error=f"initialize failed: {exc}",
            )
        if not result.ok:
            logger.warning("plugin %s: initialize failed: %s", plugin_id, result.error)
            await self._teardown(plugin_id, session)
            return result
        logger.info("plugin %s: ready", plugin_id)
        return result

    async def execute(self, plugin_id: PluginId, request: ExecuteRequest) -> ExecuteResult:
        """Send an ``execute`` request to the plugin and await its result."""
        logger.debug("plugin %s: executing %s", plugin_id, request.node_type)
        try:
            return await self._require(plugin_id).client.execute(request)
        except RpcError as exc:
            logger.warning("plugin %s: execution failed: %s", plugin_id, exc)
            raise

    async def cancel(self, plugin_id: PluginId, execution_id: str) -> None:
        """Ask the plugin to cancel the given execution."""
        await self._require(plugin_id).client.cancel(execution_id)

    async def shutdown(self, plugin_id: PluginId) -> None:
        """Stop the plugin session and remove it from the host."""
        session = self._sessions.pop(plugin_id, None)
        if session is None:
            return
        logger.info("plugin %s: stopping", plugin_id)
        await self._stop_background_tasks(plugin_id)
        await session.aclose()
        logger.info("plugin %s: stopped", plugin_id)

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
            stderr=asyncio.subprocess.PIPE,
        )
        reader = process.stdout
        writer = process.stdin
        if reader is None or writer is None:
            if process.returncode is None:
                process.kill()
            raise OSError(f"failed to open stdio pipes for plugin {plugin_id}")
        stderr = process.stderr
        if stderr is not None:
            self._stderr_tasks[plugin_id] = asyncio.create_task(
                self._drain_stderr(plugin_id, stderr), name=f"stderr-{plugin_id}"
            )
        transport = MessageTransport(reader, writer, name=f"plugin-{plugin_id}")
        client = RpcClient(
            transport,
            request_timeout=self._timeout,
            notification_handler=self._handler,
        )
        await client.start()
        return PluginSession(
            client,
            process=process,
            shutdown_timeout=self._shutdown_timeout,
        )

    async def _watch(self, plugin_id: PluginId, session: PluginSession) -> None:
        """Reap a plugin that died on its own and report the crash.

        Watches both the process exit and the client's transport. A client
        that closes while the process is still running means the plugin closed
        its stdio (e.g. it died on a thread); the process is then terminated
        explicitly.
        """
        process = session.process
        if process is None:
            return
        proc_waiter = asyncio.create_task(process.wait())
        closed_waiter = asyncio.create_task(session.client.wait_closed())
        try:
            done, _ = await asyncio.wait(
                {proc_waiter, closed_waiter},
                return_when=asyncio.FIRST_COMPLETED,
            )
            await asyncio.gather(*done, return_exceptions=True)
        except asyncio.CancelledError:
            raise
        finally:
            proc_waiter.cancel()
            closed_waiter.cancel()

        if plugin_id not in self._sessions:
            return
        self._sessions.pop(plugin_id, None)
        stderr = self._stderr_tasks.pop(plugin_id, None)
        if stderr is not None:
            stderr.cancel()
        logger.error("plugin %s terminated unexpectedly; unregistering", plugin_id)
        try:
            await session.force_stop()
        except Exception as exc:
            logger.warning("failed to reap crashed plugin %s: %s", plugin_id, exc)
        await self._invoke_crash(plugin_id)

    async def _drain_stderr(self, plugin_id: PluginId, stderr: asyncio.StreamReader) -> None:
        """Read and log a plugin's stderr so the process never blocks on it."""
        try:
            while True:
                chunk = await stderr.read(4096)
                if not chunk:
                    return
                text = chunk.decode("utf-8", errors="replace").rstrip()
                if text:
                    logger.warning("plugin %s stderr: %s", plugin_id, text)
        except asyncio.CancelledError:
            return
        except Exception as exc:
            logger.warning("failed to read plugin %s stderr: %s", plugin_id, exc)

    async def _teardown(self, plugin_id: PluginId, session: PluginSession) -> None:
        """Remove *session* and its background tasks, then force-stop it."""
        self._sessions.pop(plugin_id, None)
        await self._stop_background_tasks(plugin_id)
        await session.force_stop()

    async def _stop_background_tasks(self, plugin_id: PluginId) -> None:
        tasks: list[asyncio.Task[None]] = []
        for registry in (self._watch_tasks, self._stderr_tasks):
            task = registry.pop(plugin_id, None)
            if task is not None:
                task.cancel()
                tasks.append(task)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _invoke_crash(self, plugin_id: PluginId) -> None:
        if self._on_crash is None:
            return
        try:
            await self._on_crash(plugin_id)
        except Exception as exc:
            logger.exception("crash handler failed for plugin %s: %s", plugin_id, exc)
