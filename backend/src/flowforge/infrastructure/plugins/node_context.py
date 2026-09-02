"""Translation between the plugin protocol and the SDK node contract.

Both hosting modes — in-process and out-of-process — must present a node with
the *same* :class:`~flowforge_sdk.NodeContext`, otherwise the same plugin
behaves differently depending on where it happens to run. This module is the
single place that translation lives, so the two runtimes cannot drift.

Missing context fields fall back to safe defaults rather than failing: a host
that predates the ``execution-context`` protocol feature omits them, and a
plugin must still run.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import UUID, uuid4

if TYPE_CHECKING:
    from flowforge_contracts.protocol import ExecuteRequest, ExecuteResult
    from flowforge_sdk import NodeContext, NodeResult


def to_uuid(value: str | None) -> UUID | None:
    """Return *value* parsed as a UUID, or ``None`` when absent or malformed."""
    if value is None:
        return None
    try:
        return UUID(value)
    except ValueError:
        return None


def build_node_context(request: ExecuteRequest) -> NodeContext:
    """Build the SDK context a node runs with from an ``execute`` request.

    ``node_id`` falls back to the node type when the host did not send one, so
    :attr:`~flowforge_sdk.NodeContext.correlation_id` stays deterministic for
    older hosts instead of becoming random.
    """
    from flowforge_sdk import NodeContext

    node_id = request.node_id or request.node_type
    return NodeContext(
        workflow_id=to_uuid(request.workflow_id) or uuid4(),
        execution_id=to_uuid(request.execution_id) or uuid4(),
        node_id=node_id,
        node_name=request.node_name or node_id,
        attempt=request.attempt,
        iteration=request.iteration,
        config=request.config,
        inputs=request.inputs,
        workflow_inputs=request.workflow_inputs,
        credentials=request.credentials,
        trace_id=request.trace_id,
    )


def to_execute_result(
    request: ExecuteRequest, context: NodeContext, result: NodeResult
) -> ExecuteResult:
    """Translate a node's outcome back into a protocol result.

    ``suspended`` is checked before ``succeeded``: a suspended
    :class:`NodeResult` has no error, so ``succeeded`` is also ``True`` for
    it (see the SDK's own docstring on that property), and checking
    ``succeeded`` first would report a process-hosted pause as a completed
    result with empty outputs -- exactly the outcome
    :class:`ExecutionStatus.SUSPENDED` exists to distinguish.
    """
    from flowforge_contracts.protocol import ErrorCode, ExecuteResult, ExecutionStatus

    execution_id = request.execution_id or str(context.execution_id)
    if result.suspended:
        return ExecuteResult(
            execution_id=execution_id,
            status=ExecutionStatus.SUSPENDED,
            sync=True,
            outputs={},
            extra={"reason": result.reason} if result.reason is not None else {},
        )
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
