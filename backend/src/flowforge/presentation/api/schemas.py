"""Request and response models for the FlowForge API."""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field


class WorkflowSummary(BaseModel):
    """A compact workflow listing entry."""

    id: UUID
    name: str
    version: int


class NodeModel(BaseModel):
    """A node in a workflow definition."""

    id: str
    node_type: str
    name: str
    config: dict[str, Any] = Field(default_factory=dict)


class EdgeModel(BaseModel):
    """A directed edge in a workflow definition."""

    id: str
    source: str
    target: str
    condition: str | None = None
    data_key: str | None = None


class WorkflowCreate(BaseModel):
    """Payload for creating a workflow."""

    name: str
    description: str | None = None
    nodes: list[NodeModel] = Field(min_length=1)
    edges: list[EdgeModel] = Field(default_factory=list)


class WorkflowRead(BaseModel):
    """A fully serialized workflow definition."""

    id: UUID
    name: str
    version: int
    description: str | None = None
    nodes: list[NodeModel]
    edges: list[EdgeModel]


class ErrorRead(BaseModel):
    """A failure recorded during an execution."""

    kind: str
    message: str
    node_id: str | None = None
    attempt: int | None = None


class ExecutionRead(BaseModel):
    """A serialized execution snapshot."""

    execution_id: UUID
    workflow_id: UUID
    status: str
    started_at: datetime
    finished_at: datetime | None = None
    error: ErrorRead | None = None


class RunRequest(BaseModel):
    """Payload for manually triggering a workflow."""

    payload: dict[str, Any] = Field(default_factory=dict)


class RunRead(BaseModel):
    """Acknowledgment of a queued workflow run."""

    job_id: str
    workflow_id: UUID
    status: Literal["queued"] = "queued"


class NodeManifestRead(BaseModel):
    """Serialized plugin manifest for a node type."""

    node_type: str
    display_name: str
    description: str = ""
    category: str = "core"
    icon: str = ""
    version: str = "1.0.0"
    input_keys: list[str] = Field(default_factory=list)
    output_keys: list[str] = Field(default_factory=list)
    config_schema: dict[str, Any] = Field(default_factory=dict)
