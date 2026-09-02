"""Workflow CRUD endpoints."""

from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, status

from flowforge.application.ports import ExecutionRepository, NodeRegistry, WorkflowRepository
from flowforge.application.workflow_validation import WorkflowSemanticValidator
from flowforge.domain.errors import WorkflowValidationError, WorkflowVersionMismatchError
from flowforge.domain.execution import ExecutionState, workflow_snapshot_data
from flowforge.domain.identity import Permission, User
from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
from flowforge.domain.workflow import (
    Edge,
    InputAggregation,
    JoinPolicy,
    LoopExhaustion,
    LoopPolicy,
    Node,
    Workflow,
)
from flowforge.presentation.api.dependencies import (
    get_execution_repository,
    get_node_registry,
    get_workflow_repository,
    require_permission,
)
from flowforge.presentation.api.schemas import (
    EdgeModel,
    ErrorRead,
    ExecutionRead,
    NodeModel,
    WorkflowCreate,
    WorkflowRead,
    WorkflowSummary,
    WorkflowUpdate,
)

router = APIRouter(prefix="/workflows", tags=["workflows"])


@router.get("", response_model=list[WorkflowSummary])
async def list_workflows(
    _: User = Depends(require_permission(Permission.WORKFLOW_READ)),
    repo: WorkflowRepository = Depends(get_workflow_repository),
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> list[WorkflowSummary]:
    """List stored workflows, in insertion order, paged by ``limit``/``offset``."""
    return [
        WorkflowSummary(id=workflow.id, name=workflow.name, version=workflow.version)
        for workflow in await repo.list(limit=limit, offset=offset)
    ]


@router.post(
    "",
    response_model=WorkflowRead,
    status_code=status.HTTP_201_CREATED,
)
async def create_workflow(
    body: WorkflowCreate,
    _: User = Depends(require_permission(Permission.WORKFLOW_WRITE)),
    repo: WorkflowRepository = Depends(get_workflow_repository),
    registry: NodeRegistry = Depends(get_node_registry),
) -> WorkflowRead:
    """Create a new workflow from its node/edge definition."""
    workflow_id = WorkflowId(uuid4())
    await _validate_error_workflow(body.error_workflow_id, workflow_id, repo)
    try:
        workflow = Workflow.create(
            workflow_id=workflow_id,
            name=body.name,
            description=body.description,
            nodes=[_to_node(node) for node in body.nodes],
            edges=[_to_edge(edge) for edge in body.edges],
            webhook_secret=body.webhook_secret,
            error_workflow_id=(
                WorkflowId(body.error_workflow_id) if body.error_workflow_id is not None else None
            ),
            max_duration_seconds=body.max_duration_seconds,
        )
    except WorkflowValidationError as exc:
        raise HTTPException(status_code=422, detail=_validation_detail(exc)) from exc
    _validate_semantics(workflow, registry)
    await repo.save(workflow)
    return _read(workflow)


@router.get("/{workflow_id}", response_model=WorkflowRead)
async def get_workflow(
    workflow_id: WorkflowId,
    _: User = Depends(require_permission(Permission.WORKFLOW_READ)),
    repo: WorkflowRepository = Depends(get_workflow_repository),
) -> WorkflowRead:
    """Return the workflow with the given id."""
    try:
        workflow = await repo.get(workflow_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="workflow not found") from None
    return _read(workflow)


@router.put("/{workflow_id}", response_model=WorkflowRead)
async def update_workflow(
    workflow_id: WorkflowId,
    body: WorkflowUpdate,
    _: User = Depends(require_permission(Permission.WORKFLOW_WRITE)),
    repo: WorkflowRepository = Depends(get_workflow_repository),
    registry: NodeRegistry = Depends(get_node_registry),
) -> WorkflowRead:
    """Replace the definition of the workflow with the given id.

    The id is preserved and the version is incremented, so every stored
    definition is a monotonic revision of the workflow.
    """
    try:
        existing = await repo.get(workflow_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="workflow not found") from None
    if existing.version != body.expected_version:
        raise _version_mismatch(body.expected_version, existing.version)
    await _validate_error_workflow(body.error_workflow_id, workflow_id, repo)
    try:
        workflow = Workflow.create(
            workflow_id=workflow_id,
            name=body.name,
            description=body.description,
            nodes=[_to_node(node) for node in body.nodes],
            edges=[_to_edge(edge) for edge in body.edges],
            webhook_secret=body.webhook_secret,
            error_workflow_id=(
                WorkflowId(body.error_workflow_id) if body.error_workflow_id is not None else None
            ),
            max_duration_seconds=body.max_duration_seconds,
            version=body.expected_version + 1,
        )
    except WorkflowValidationError as exc:
        raise HTTPException(status_code=422, detail=_validation_detail(exc)) from exc
    _validate_semantics(workflow, registry)
    try:
        await repo.save(workflow, expected_version=body.expected_version)
    except WorkflowVersionMismatchError as exc:
        raise _version_mismatch(exc.expected_version, exc.actual_version) from exc
    except KeyError:
        raise HTTPException(status_code=404, detail="workflow not found") from None
    return _read(workflow)


@router.delete("/{workflow_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_workflow(
    workflow_id: WorkflowId,
    _: User = Depends(require_permission(Permission.WORKFLOW_DELETE)),
    repo: WorkflowRepository = Depends(get_workflow_repository),
) -> None:
    """Delete the workflow with the given id.

    Refused while another workflow still names this one as its
    ``error_workflow_id``: deleting it would leave that reference dangling,
    silently disarming the other workflow's failure handling.
    """
    referencing = next(
        (workflow for workflow in await repo.list() if workflow.error_workflow_id == workflow_id),
        None,
    )
    if referencing is not None:
        raise HTTPException(
            status_code=409,
            detail=(
                f"workflow {workflow_id} is still the error workflow of "
                f"{referencing.id} ({referencing.name}); update or delete that "
                "workflow first"
            ),
        )
    try:
        await repo.delete(workflow_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="workflow not found") from None


@router.get("/{workflow_id}/executions", response_model=list[ExecutionRead])
async def list_workflow_executions(
    workflow_id: WorkflowId,
    _: User = Depends(require_permission(Permission.EXECUTION_READ)),
    workflows: WorkflowRepository = Depends(get_workflow_repository),
    executions: ExecutionRepository = Depends(get_execution_repository),
) -> list[ExecutionRead]:
    """List every execution of the given workflow."""
    try:
        await workflows.get(workflow_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="workflow not found") from None
    states = await executions.list(workflow_id=workflow_id)
    return [_execution_read(state) for state in states]


def _to_node(node: NodeModel) -> Node:
    return Node(
        id=NodeId(node.id),
        node_type=node.node_type,
        name=node.name,
        config=node.config,
        join_policy=JoinPolicy(node.join_policy),
        join_threshold=node.join_threshold,
    )


def _to_edge(edge: EdgeModel) -> Edge:
    return Edge(
        id=EdgeId(edge.id),
        source=NodeId(edge.source),
        target=NodeId(edge.target),
        condition=edge.condition,
        data_key=edge.data_key,
        input_key=edge.input_key,
        aggregation=(InputAggregation(edge.aggregation) if edge.aggregation is not None else None),
        loop=(
            LoopPolicy(
                max_iterations=edge.loop.max_iterations,
                on_exhaustion=LoopExhaustion(edge.loop.on_exhaustion),
            )
            if edge.loop is not None
            else None
        ),
    )


def _read(workflow: Workflow) -> WorkflowRead:
    return WorkflowRead(
        id=workflow.id,
        name=workflow.name,
        version=workflow.version,
        description=workflow.description,
        nodes=[
            NodeModel(
                id=node.id,
                node_type=node.node_type,
                name=node.name,
                config=dict(node.config),
                join_policy=node.join_policy.value,
                join_threshold=node.join_threshold,
            )
            for node in workflow.nodes.values()
        ],
        edges=[
            EdgeModel(
                id=edge.id,
                source=edge.source,
                target=edge.target,
                condition=edge.condition,
                data_key=edge.data_key,
                input_key=edge.input_key,
                aggregation=edge.aggregation.value if edge.aggregation is not None else None,
                loop=(
                    {
                        "max_iterations": edge.loop.max_iterations,
                        "on_exhaustion": edge.loop.on_exhaustion.value,
                    }
                    if edge.loop is not None
                    else None
                ),
            )
            for edge in workflow.edges
        ],
        webhook_enabled=workflow.webhook_secret is not None,
        error_workflow_id=workflow.error_workflow_id,
        max_duration_seconds=workflow.max_duration_seconds,
    )


def _validation_detail(exc: WorkflowValidationError) -> list[dict[str, object]]:
    return [
        {
            "severity": issue.severity.value,
            "code": issue.code.value,
            "message": issue.message,
            "node_id": issue.node_id,
            "edge_id": issue.edge_id,
        }
        for issue in exc.issues
    ]


async def _validate_error_workflow(
    error_workflow_id: UUID | None, workflow_id: WorkflowId, repo: WorkflowRepository
) -> None:
    """Reject an ``error_workflow_id`` that is unknown or self-referential."""
    if error_workflow_id is None:
        return
    target = WorkflowId(error_workflow_id)
    if target == workflow_id:
        raise HTTPException(
            status_code=422,
            detail="error_workflow_id must not reference the workflow itself",
        )
    try:
        await repo.get(target)
    except KeyError:
        raise HTTPException(
            status_code=422,
            detail=f"error_workflow_id references unknown workflow {target}",
        ) from None


def _validate_semantics(workflow: Workflow, registry: NodeRegistry) -> None:
    issues = WorkflowSemanticValidator(registry).validate(workflow)
    if issues:
        exc = WorkflowValidationError(issues)
        raise HTTPException(status_code=422, detail=_validation_detail(exc)) from exc


def _version_mismatch(expected_version: int, actual_version: int) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail={
            "code": "version_mismatch",
            "message": (
                f"workflow version changed: expected {expected_version}, "
                f"current version is {actual_version}"
            ),
            "expected_version": expected_version,
            "actual_version": actual_version,
        },
    )


def _execution_read(state: ExecutionState) -> ExecutionRead:
    error = None
    if state.error is not None:
        error = ErrorRead(
            kind=state.error.kind.value,
            message=state.error.message,
            node_id=state.error.node_id,
            attempt=state.error.attempt,
        )
    return ExecutionRead(
        execution_id=state.execution_id,
        workflow_id=state.workflow_id,
        workflow_version=state.workflow_version,
        workflow_snapshot=workflow_snapshot_data(state.workflow_snapshot),
        status=state.status.value,
        started_at=state.started_at,
        finished_at=state.finished_at,
        error=error,
    )
