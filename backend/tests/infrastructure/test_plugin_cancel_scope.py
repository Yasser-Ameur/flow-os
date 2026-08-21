"""What a cancelled node request cancels inside a plugin.

The executor races every node attempt against a timeout and against the
execution's cancel event, and cancels the losing task either way. Inside the
host runner that arrives as ``asyncio.CancelledError``, and the runner
forwards a cancel to the plugin -- because dropping the local RPC waiter does
not stop work already running in the plugin process.

The forwarded cancel names the *execution*. The plugin runtime then cancels
every in-flight node request belonging to it.

For a whole-execution cancellation that is exactly right. It is also what
happens when a single node hits its own per-attempt timeout, and then it is
not: the other nodes of a parallel batch are running in the same plugin under
the same ``execution_id``, and they are cancelled too. One slow node in a
fan-out takes its siblings down, on one worker, with no duplicate delivery
involved. Add duplicate delivery and it reaches further still -- a stale
worker unwinding cancels the plugin work of the worker that owns the job.

A node request already has a name on the wire. ``correlation_id`` identifies
one logical node operation -- one node, one loop iteration, stable across its
retries -- which is exactly the granularity a cancelled attempt means.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

import pytest

from flowforge.infrastructure.plugins.isolation import CapabilityNodeRegistry
from flowforge.infrastructure.plugins.process_plugin import PluginRuntimeHandler
from flowforge.infrastructure.protocol.server import RpcRequestError
from flowforge_contracts.capability import CapabilityManifest, NodeContract
from flowforge_contracts.protocol import (
    FEATURE_SCOPED_CANCEL,
    RUNTIME_FEATURES,
    CancelRequest,
    ErrorCode,
    ExecuteRequest,
    ProtocolCapabilities,
    RpcMethod,
)
from flowforge_sdk import BaseNode, NodeContext, NodeManifest, NodeResult

if TYPE_CHECKING:
    from collections.abc import Mapping

EXECUTION = "run-1"


class _Blocking(BaseNode):
    """A node that reports when it starts and when it is torn down."""

    manifest = NodeManifest(node_type="acme.blocking", display_name="Blocking")

    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.cancelled = asyncio.Event()

    async def run(self, context: NodeContext) -> NodeResult:
        self.started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled.set()
            raise
        return NodeResult.success({})


class _Slow(_Blocking):
    manifest = NodeManifest(node_type="acme.slow", display_name="Slow")


class _Sibling(_Blocking):
    manifest = NodeManifest(node_type="acme.sibling", display_name="Sibling")


def _handler(*nodes: _Blocking) -> PluginRuntimeHandler:
    manifest = CapabilityManifest(
        id="acme",
        namespace="acme",
        display_name="Acme",
        version="1.0.0",
        nodes=tuple(
            NodeContract(node_type=node.manifest.node_type, display_name=node.manifest.node_type)
            for node in nodes
        ),
    )
    registry = CapabilityNodeRegistry(manifest, {node.manifest.node_type: node for node in nodes})
    return PluginRuntimeHandler(manifest, registry)


def _execute(node: _Blocking, *, correlation_id: str) -> Mapping[str, object]:
    return ExecuteRequest(
        node_type=node.manifest.node_type,
        execution_id=EXECUTION,
        node_id=node.manifest.node_type,
        correlation_id=correlation_id,
    ).to_mapping()


async def _two_in_flight_nodes() -> tuple[PluginRuntimeHandler, _Blocking, _Blocking, list]:
    """Two nodes of one execution, both dispatched and both running."""
    slow = _Slow()
    sibling = _Sibling()
    handler = _handler(slow, sibling)
    tasks = [
        asyncio.create_task(
            handler.handle(
                RpcMethod.EXECUTE.value, _execute(slow, correlation_id=f"{EXECUTION}:slow")
            )
        ),
        asyncio.create_task(
            handler.handle(
                RpcMethod.EXECUTE.value,
                _execute(sibling, correlation_id=f"{EXECUTION}:sibling"),
            )
        ),
    ]
    await asyncio.wait_for(slow.started.wait(), timeout=1)
    await asyncio.wait_for(sibling.started.wait(), timeout=1)
    return handler, slow, sibling, tasks


async def _drain(handler: PluginRuntimeHandler, tasks: list) -> None:
    """Stop whatever is still running, so no test leaves a task pending.

    The runtime answers a cancelled node request with a CANCELLED error rather
    than letting ``CancelledError`` escape, which is what makes the plugin's
    answer legible to the host.
    """
    if not tasks:
        return
    await handler.handle(RpcMethod.CANCEL.value, {"execution_id": EXECUTION})
    for task in tasks:
        with pytest.raises(RpcRequestError):
            await task


async def test_cancelling_one_node_leaves_its_siblings_running() -> None:
    """The defect, stated as the invariant it breaks.

    One node's attempt was cancelled. Nobody said anything about the others.
    """
    handler, slow, sibling, tasks = await _two_in_flight_nodes()

    await handler.handle(
        RpcMethod.CANCEL.value,
        CancelRequest(execution_id=EXECUTION, correlation_id=f"{EXECUTION}:slow").to_mapping(),
    )
    await asyncio.wait_for(slow.cancelled.wait(), timeout=1)

    assert not sibling.cancelled.is_set(), (
        "cancelling one node's request cancelled a sibling node of the same "
        "execution; one slow node in a fan-out takes the whole batch down"
    )
    with pytest.raises(RpcRequestError) as failure:
        await tasks[0]
    assert failure.value.code == ErrorCode.CANCELLED.value

    await _drain(handler, tasks[1:])


async def test_cancelling_the_execution_still_stops_every_node() -> None:
    """The negative control: an unscoped cancel keeps its old meaning.

    A whole-execution cancellation, and a host that predates the scoped form,
    both send no correlation. Both must still stop everything.
    """
    handler, slow, sibling, tasks = await _two_in_flight_nodes()

    await handler.handle(RpcMethod.CANCEL.value, {"execution_id": EXECUTION})

    await asyncio.wait_for(slow.cancelled.wait(), timeout=1)
    await asyncio.wait_for(sibling.cancelled.wait(), timeout=1)
    for task in tasks:
        with pytest.raises(RpcRequestError):
            await task


async def test_cancelling_an_unknown_correlation_stops_nothing() -> None:
    """Naming something that is not running is a no-op, not a wildcard."""
    handler, slow, sibling, tasks = await _two_in_flight_nodes()

    result = await handler.handle(
        RpcMethod.CANCEL.value,
        CancelRequest(execution_id=EXECUTION, correlation_id="run-1:absent").to_mapping(),
    )

    assert result["execution_id"] == EXECUTION
    await asyncio.sleep(0)
    assert not slow.cancelled.is_set()
    assert not sibling.cancelled.is_set()
    await _drain(handler, tasks)


def test_the_scoped_cancel_field_round_trips() -> None:
    request = CancelRequest(execution_id=EXECUTION, correlation_id="run-1:node")

    assert CancelRequest.from_mapping(request.to_mapping()) == request


def test_a_cancel_without_a_correlation_still_parses() -> None:
    """A peer that predates the field sends the old shape."""
    assert CancelRequest.from_mapping({"execution_id": EXECUTION}).correlation_id is None


def test_the_runtime_advertises_scoped_cancellation() -> None:
    """Additive feature flags are how a peer learns it can rely on this."""
    assert FEATURE_SCOPED_CANCEL in RUNTIME_FEATURES
    assert ProtocolCapabilities().supports(FEATURE_SCOPED_CANCEL)
