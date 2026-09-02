"""Capability routing registry.

:class:`CapabilityRegistry` maps capability ids and node types to the plugin
sessions that provide them, so the executor can route an ``execute`` request
for a node type to the right plugin host. It is the infrastructure counterpart
of the application layer's lifecycle registry: the application layer decides
*which* plugins to start and their lifecycle state; this registry remembers
*where* a node type lives for dispatch.

This is the platform's **single execution authority**. The registry satisfies
the application layer's :class:`NodeRegistry` port — :meth:`get`,
``__contains__``, :meth:`list`, and :meth:`requirements` — so ``GET /nodes``,
workflow validation, the scheduler, the executor, and credential resolution all
resolve node types through one place and cannot disagree about what a node is.

A node type resolves the same way regardless of where it runs: in-process
bindings dispatch to an SDK runner directly, hosted bindings dispatch through a
:class:`PluginHost`. :meth:`execute` forwards a raw
:class:`ExecuteRequest` to the plugin that owns a node type for callers that
speak the protocol rather than the SDK contract.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from dataclasses import dataclass
from time import perf_counter
from typing import TYPE_CHECKING, Protocol

from flowforge.domain.errors import IndeterminateOutcomeError
from flowforge.domain.policies import NodeEffect, node_effect_from_wire
from flowforge.domain.resources import PluginResourcePolicy
from flowforge.infrastructure.protocol.client import RemoteError, RpcError
from flowforge_contracts.protocol import ExecuteRequest, ExecuteResult, ExecutionStatus

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence
    from contextlib import AbstractAsyncContextManager

    from flowforge.application.ports import NodeRunner, PluginHost
    from flowforge.domain.ids import PluginId
    from flowforge.domain.resources import ResourceLimits
    from flowforge_contracts.capability import (
        CapabilityManifest,
        CredentialRequirement,
        NodeContract,
    )
    from flowforge_sdk import NodeContext, NodeManifest, NodeResult

logger = logging.getLogger(__name__)


@contextlib.asynccontextmanager
async def _null_admission() -> AsyncIterator[None]:
    """Admission context for a capability with no concurrency limit."""
    yield


class PluginExecutionObserver(Protocol):
    """Records the outcome and duration of one plugin dispatch.

    Satisfied by :meth:`flowforge.observability.metrics.Metrics.observe_plugin_execution`;
    the registry stays free of any dependency on the metrics implementation.
    """

    def __call__(
        self,
        *,
        capability: str,
        node_type: str,
        outcome: str,
        duration_seconds: float,
    ) -> None:
        """Record one dispatch."""
        ...


@dataclass(frozen=True, slots=True)
class PluginBinding:
    """A live plugin binding usable for dispatch.

    Attributes:
        plugin_id: The plugin that owns the binding.
        manifest: The capability the plugin exposes.
        host: The host hosting the plugin, or ``None`` for in-process
            bindings that dispatch to an SDK runner directly.
    """

    plugin_id: PluginId
    manifest: CapabilityManifest
    host: PluginHost | None


class _HostRunner:
    """Host-backed :class:`NodeRunner` adapter.

    Lets the registry satisfy the ``NodeRunner`` port for bindings hosted
    behind a :class:`PluginHost`: :meth:`run` translates the SDK
    :class:`NodeContext` into an
    :class:`~flowforge_contracts.protocol.ExecuteRequest`, forwards it to the
    host, and maps the returned
    :class:`~flowforge_contracts.protocol.ExecuteResult` back into an SDK
    :class:`NodeResult`.

    Every dispatch is timed and counted, so an operator can see per-capability
    throughput, failure rate, and latency without the plugin cooperating.
    """

    def __init__(
        self,
        *,
        plugin_id: PluginId,
        host: PluginHost,
        node_type: str,
        capability_id: str,
        manifest: NodeManifest,
        observer: PluginExecutionObserver | None = None,
        gate: asyncio.Semaphore | None = None,
        request_timeout: float | None = None,
    ) -> None:
        self._plugin_id = plugin_id
        self._host = host
        self._node_type = node_type
        self._capability_id = capability_id
        self._observer = observer
        # One semaphore per capability, shared by all of its node runners: the
        # limit bounds the plugin, not any single node type.
        self._gate = gate
        self._request_timeout = request_timeout
        self.manifest = manifest

    async def run(self, context: NodeContext) -> NodeResult:
        from flowforge_sdk import NodeResult

        request = ExecuteRequest(
            node_type=self._node_type,
            inputs=context.inputs,
            execution_id=str(context.execution_id),
            config=context.config,
            credentials=context.credentials,
            trace_id=context.trace_id,
            workflow_id=str(context.workflow_id),
            node_id=context.node_id,
            node_name=context.node_name,
            attempt=context.attempt,
            iteration=context.iteration,
            workflow_inputs=context.workflow_inputs,
            correlation_id=context.correlation_id,
        )
        started = perf_counter()
        outcome = "errored"
        dispatched = False
        try:
            async with self._admission():
                dispatched = True
                result = await self._dispatch(request)
            if result.status is ExecutionStatus.SUSPENDED:
                outcome = "suspended"
            else:
                outcome = "succeeded" if result.ok else "failed"
        except asyncio.CancelledError:
            outcome = "cancelled"
            if dispatched:
                # Cancelling the local RPC waiter alone does not stop work in
                # the plugin, so the cancellation has to be forwarded. What was
                # cancelled is *this attempt* -- most often by its own timeout
                # -- so the request names this node operation and not the
                # execution: the siblings of a parallel batch are running in
                # the same plugin under the same execution id, and taking them
                # down with it would make one slow node fail its whole batch.
                # A whole-execution cancellation reaches every node anyway,
                # because the executor cancels each attempt in turn.
                with contextlib.suppress(Exception):
                    await asyncio.shield(
                        self._host.cancel(
                            self._plugin_id,
                            str(context.execution_id),
                            context.correlation_id,
                        )
                    )
            raise
        except RemoteError:
            # The plugin answered, and its answer was an error. That is a
            # definite outcome: the node did not silently succeed behind our
            # back, so ordinary retry rules apply.
            outcome = "failed"
            raise
        except (RpcError, KeyError) as exc:
            # No answer ever arrived — the request timed out, the transport
            # closed, or the session is gone because the process died. The
            # work may have completed, partly completed, or never started.
            # Saying "failed" here would licence a retry that could duplicate
            # a payment or a notification.
            outcome = "indeterminate"
            raise IndeterminateOutcomeError(
                f"capability {self._capability_id} node {self._node_type} did not answer "
                f"for execution {context.execution_id} attempt {context.attempt}: "
                f"{exc.__class__.__name__}: {exc}"
            ) from exc
        finally:
            self._observe(outcome, perf_counter() - started)
        if result.status is ExecutionStatus.SUSPENDED:
            reason = result.extra.get("reason") if result.extra else None
            return NodeResult.suspend(reason=reason if isinstance(reason, str) else None)
        if result.ok:
            return NodeResult.success(result.outputs)
        detail = result.error or (
            f"{result.error_code.value} execution failed" if result.error_code else "node failed"
        )
        logger.warning(
            "capability %s node %s failed for execution %s: %s",
            self._capability_id,
            self._node_type,
            context.execution_id,
            detail,
        )
        return NodeResult.failure(detail)

    def _admission(self) -> AbstractAsyncContextManager[None]:
        """Acquire this capability's concurrency slot, if one is configured.

        Waiting here is deliberate rather than rejecting: the executor already
        bounds a node attempt in time, so a plugin under load produces slow
        nodes that eventually time out, not a thundering herd the plugin has to
        absorb. Note that the wait happens *before* dispatch, so a timeout
        while queued is a clean failure and stays safely retryable.
        """
        if self._gate is None:
            return _null_admission()
        return self._gate

    async def _dispatch(self, request: ExecuteRequest) -> ExecuteResult:
        """Send the request, bounded by the plugin's own execution deadline."""
        if self._request_timeout is None:
            return await self._host.execute(self._plugin_id, request)
        try:
            return await asyncio.wait_for(
                self._host.execute(self._plugin_id, request), timeout=self._request_timeout
            )
        except TimeoutError as exc:
            # The request was already on the wire, so the outcome is unknown
            # rather than failed; the executor consults the node effect.
            raise IndeterminateOutcomeError(
                f"capability {self._capability_id} node {self._node_type} exceeded its "
                f"{self._request_timeout}s execution limit without answering"
            ) from exc

    def _observe(self, outcome: str, duration: float) -> None:
        if self._observer is None:
            return
        try:
            self._observer(
                capability=self._capability_id,
                node_type=self._node_type,
                outcome=outcome,
                duration_seconds=duration,
            )
        except Exception:  # pragma: no cover - telemetry must never break dispatch
            logger.exception("failed to record plugin execution metrics")


class CapabilityRegistry:
    """Maps capability ids and node types to :class:`PluginBinding` objects.

    A capability may be bound once per id, and each of its node types must be
    globally unique across all bound plugins. Every bound node type resolves
    to a :class:`NodeRunner`: the SDK runner itself for in-process bindings,
    or a host-backed adapter for bindings hosted behind a plugin host.
    """

    def __init__(
        self,
        *,
        observer: PluginExecutionObserver | None = None,
        resources: PluginResourcePolicy | None = None,
    ) -> None:
        self._observer = observer
        self._resources = resources or PluginResourcePolicy()
        self._by_id: dict[str, PluginBinding] = {}
        self._by_node_type: dict[str, PluginBinding] = {}
        self._runners: dict[str, NodeRunner] = {}
        self._gates: dict[str, asyncio.Semaphore] = {}

    def limits_for(self, capability_id: str) -> ResourceLimits:
        """Return the resource limits governing *capability_id*."""
        return self._resources.for_capability(capability_id)

    def bind(
        self,
        plugin_id: PluginId,
        manifest: CapabilityManifest,
        host: PluginHost | None = None,
        *,
        runner: NodeRunner | None = None,
    ) -> None:
        """Bind *manifest* so its nodes become dispatchable.

        Pass exactly one of *host* or *runner*:

        * ``host``: the capability lives behind a :class:`PluginHost`
          (typically out-of-process). Each node type resolves to a
          host-backed adapter that dispatches through the host.
        * ``runner``: the capability runs in-process as an SDK
          :class:`NodeRunner`. *manifest* must declare exactly one node whose
          ``node_type`` matches ``runner.manifest.node_type``.

        Raises:
            ValueError: If neither or both of *host*/*runner* are given, the
                capability id or any node type is already bound, a runner
                binding does not match the manifest's single node, or a node
                contract cannot be adapted to an SDK manifest.

        Binding is atomic. Every runner is constructed into a staging map
        first and the registry is mutated only once all of them succeed, so a
        manifest that turns out to be malformed part-way through leaves the
        registry exactly as it was rather than half-registered.
        """
        if (host is None) == (runner is None):
            raise ValueError("bind() requires exactly one of host or runner")
        if manifest.id in self._by_id:
            raise ValueError(f"capability {manifest.id!r} is already bound")
        if runner is not None:
            if len(manifest.nodes) != 1:
                raise ValueError(
                    "runner bindings require a manifest with exactly one node, "
                    f"got {len(manifest.nodes)}"
                )
            node = manifest.nodes[0]
            if node.node_type != runner.manifest.node_type:
                raise ValueError(
                    f"runner node type {runner.manifest.node_type!r} does not match "
                    f"manifest node {node.node_type!r}"
                )
        for node in manifest.nodes:
            if node.node_type in self._by_node_type:
                raise ValueError(
                    f"node type {node.node_type!r} is already provided by "
                    f"{self._by_node_type[node.node_type].manifest.id!r}"
                )
        binding = PluginBinding(plugin_id=plugin_id, manifest=manifest, host=host)
        limits = self._resources.for_capability(manifest.id)
        # One gate per capability so the limit bounds the plugin as a whole,
        # not each of its node types independently. Rebuilt on every bind so a
        # restarted plugin gets a clean slot count rather than inheriting
        # permits held by requests to the dead instance.
        gate = (
            asyncio.Semaphore(limits.max_concurrent_executions)
            if limits.max_concurrent_executions is not None
            else None
        )
        staged: dict[str, NodeRunner] = {}
        for node in manifest.nodes:
            if runner is not None:
                staged[node.node_type] = runner
                continue
            assert host is not None
            from flowforge_sdk import NodeManifest

            try:
                node_manifest = NodeManifest.from_mapping(node.to_mapping())
            except ValueError as exc:
                raise ValueError(
                    f"capability {manifest.id!r} node {node.node_type!r} "
                    f"is not a valid node manifest: {exc}"
                ) from None
            staged[node.node_type] = _HostRunner(
                plugin_id=plugin_id,
                host=host,
                node_type=node.node_type,
                capability_id=manifest.id,
                manifest=node_manifest,
                observer=self._observer,
                gate=gate,
                request_timeout=limits.execution_timeout_seconds,
            )
        for node_type, dispatch in staged.items():
            self._by_node_type[node_type] = binding
            self._runners[node_type] = dispatch
        if gate is not None:
            self._gates[manifest.id] = gate
        self._by_id[manifest.id] = binding

    def unbind(self, plugin_id: PluginId) -> None:
        """Remove every binding owned by *plugin_id*."""
        for capability_id, binding in list(self._by_id.items()):
            if binding.plugin_id == plugin_id:
                del self._by_id[capability_id]
                self._gates.pop(capability_id, None)
                for node in binding.manifest.nodes:
                    self._by_node_type.pop(node.node_type, None)
                    self._runners.pop(node.node_type, None)

    def get(self, node_type: str) -> NodeRunner:
        """Return the runner registered for *node_type*.

        Raises:
            KeyError: If no bound plugin provides *node_type*.
        """
        try:
            return self._runners[node_type]
        except KeyError:
            raise KeyError(f"no plugin provides node type {node_type!r}") from None

    def __contains__(self, node_type: object) -> bool:
        """Return whether a runner is registered for *node_type*."""
        return node_type in self._runners

    def list(self) -> Sequence[NodeManifest]:
        """Return the manifest of every bound node type, in sorted order."""
        return tuple(
            self._runners[node_type].manifest for node_type in sorted(self._runners, key=str)
        )

    def requirements(self, node_type: str) -> Sequence[CredentialRequirement]:
        """Return the credential requirements declared for *node_type*.

        Delegates to the binding's :class:`NodeContract`; an unbound node type
        returns an empty sequence so credential resolution stays lenient.
        """
        contract = self._contract_for(node_type)
        return contract.required_credentials if contract is not None else ()

    def effect(self, node_type: str) -> NodeEffect:
        """Return the effect declared for *node_type*.

        An unbound node type reports ``UNSAFE``. Leniency is right for
        credential lookup and wrong here: not knowing what a node does must
        never be read as "safe to run twice".
        """
        contract = self._contract_for(node_type)
        if contract is None:
            return NodeEffect.UNSAFE
        return node_effect_from_wire(contract.effect)

    def _contract_for(self, node_type: str) -> NodeContract | None:
        binding = self._by_node_type.get(node_type)
        if binding is None:
            return None
        for node in binding.manifest.nodes:
            if node.node_type == node_type:
                return node
        return None

    async def execute(self, node_type: str, request: ExecuteRequest) -> ExecuteResult:
        """Dispatch *request* to the plugin that provides *node_type*.

        Resolves the binding and forwards the request to its plugin host. This
        is the protocol-level entry point; workflow execution goes through
        :meth:`get` and the ``NodeRunner`` contract instead.

        Raises:
            KeyError: If no bound plugin provides *node_type*.
            ValueError: If the node type is bound in-process (no plugin host).
        """
        binding = self.binding_for(node_type)
        if binding.host is None:
            raise ValueError(f"node type {node_type!r} is bound in-process and has no plugin host")
        return await binding.host.execute(binding.plugin_id, request)

    def host_for(self, node_type: str) -> PluginHost:
        """Return the host of the plugin providing *node_type*.

        Raises:
            KeyError: If no bound plugin provides *node_type*, or the binding
                is in-process without a plugin host.
        """
        binding = self.binding_for(node_type)
        if binding.host is None:
            raise KeyError(f"node type {node_type!r} is bound in-process without a plugin host")
        return binding.host

    def binding_for(self, node_type: str) -> PluginBinding:
        """Return the binding of the plugin providing *node_type*.

        Raises:
            KeyError: If no bound plugin provides *node_type*.
        """
        try:
            return self._by_node_type[node_type]
        except KeyError:
            raise KeyError(f"no plugin provides node type {node_type!r}") from None

    def capability(self, capability_id: str) -> PluginBinding | None:
        """Return the binding for *capability_id*, or ``None`` if unbound."""
        return self._by_id.get(capability_id)

    def bindings(self) -> Sequence[PluginBinding]:
        """Return every binding, ordered by capability id."""
        return tuple(self._by_id[key] for key in sorted(self._by_id, key=str))

    def node_types(self) -> Sequence[str]:
        """Return every dispatchable node type, in sorted order."""
        return tuple(sorted(self._by_node_type, key=str))
