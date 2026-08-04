"""Workflow CRUD endpoints."""

from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, status

from flowforge.application.ports import ExecutionRepository, WorkflowRepository
from flowforge.domain.errors import WorkflowValidationError
from flowforge.domain.execution import ExecutionState
from flowforge.domain.identity import Permission, User
from flowforge.domain.ids import EdgeId, NodeId, WorkflowId
from flowforge.domain.workflow import Edge, Node, Workflow
from flowforge.presentation.api.dependencies import (
    get_execution_repository,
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
)

router = APIRouter(prefix="/workflows", tags=["workflows"])


@router.get("", response_model=list[WorkflowSummary])
async def list_workflows(
    _: User = Depends(require_permission(Permission.WORKFLOW_READ)),
    repo: WorkflowRepository = Depends(get_workflow_repository),
) -> list[WorkflowSummary]:
    """List every stored workflow."""
    return [
        WorkflowSummary(id=workflow.id, name=workflow.name, version=workflow.version)
        for workflow in await repo.list()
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
) -> WorkflowRead:
    """Create a new workflow from its node/edge definition."""
    try:
        workflow = Workflow.create(
            workflow_id=WorkflowId(uuid4()),
            name=body.name,
            description=body.description,
            nodes=[_to_node(node) for node in body.nodes],
            edges=[_to_edge(edge) for edge in body.edges],
            webhook_secret=body.webhook_secret,
        )
    except WorkflowValidationError as exc:
        raise HTTPException(status_code=422, detail=_validation_detail(exc)) from exc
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
    body: WorkflowCreate,
    _: User = Depends(require_permission(Permission.WORKFLOW_WRITE)),
    repo: WorkflowRepository = Depends(get_workflow_repository),
) -> WorkflowRead:
    """Replace the definition of the workflow with the given id.

    The id is preserved and the version is incremented, so every stored
    definition is a monotonic revision of the workflow.
    """
    try:
        existing = await repo.get(workflow_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="workflow not found") from None
    try:
        workflow = Workflow.create(
            workflow_id=workflow_id,
            name=body.name,
            description=body.description,
            nodes=[_to_node(node) for node in body.nodes],
            edges=[_to_edge(edge) for edge in body.edges],
            webhook_secret=body.webhook_secret,
            version=existing.version + 1,
        )
    except WorkflowValidationError as exc:
        raise HTTPException(status_code=422, detail=_validation_detail(exc)) from exc
    await repo.save(workflow)
    return _read(workflow)


@router.delete("/{workflow_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_workflow(
    workflow_id: WorkflowId,
    _: User = Depends(require_permission(Permission.WORKFLOW_DELETE)),
    repo: WorkflowRepository = Depends(get_workflow_repository),
) -> None:
    """Delete the workflow with the given id."""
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
    )


def _to_edge(edge: EdgeModel) -> Edge:
    return Edge(
        id=EdgeId(edge.id),
        source=NodeId(edge.source),
        target=NodeId(edge.target),
        condition=edge.condition,
        data_key=edge.data_key,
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
            )
            for edge in workflow.edges
        ],
        webhook_enabled=workflow.webhook_secret is not None,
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
        status=state.status.value,
        started_at=state.started_at,
        finished_at=state.finished_at,
        error=error,
    )
