"""Request and response models for the FlowOS API."""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field

from flowforge.domain.credentials import CredentialType
from flowforge.domain.identity import Role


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
    webhook_secret: str | None = Field(default=None, min_length=1)


class WorkflowRead(BaseModel):
    """A fully serialized workflow definition.

    ``webhook_enabled`` reports whether the public webhook trigger is armed;
    the secret itself is never serialized.
    """

    id: UUID
    name: str
    version: int
    description: str | None = None
    nodes: list[NodeModel]
    edges: list[EdgeModel]
    webhook_enabled: bool = False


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
    resume_from: UUID | None = Field(
        default=None,
        description=(
            "Execution id to continue from its latest checkpoint instead of "
            "starting fresh; the payload is ignored when set."
        ),
    )


class RunRead(BaseModel):
    """Acknowledgment of a queued workflow run."""

    job_id: str
    workflow_id: UUID
    execution_id: UUID
    status: Literal["queued"] = "queued"


class CredentialCreate(BaseModel):
    """Payload for storing a new credential.

    ``payload`` carries the secret key/value pairs. The plaintext is accepted
    only here; responses always return masked placeholders.
    """

    name: str = Field(min_length=1)
    credential_type: CredentialType
    payload: dict[str, str] = Field(min_length=1)


class CredentialSummary(BaseModel):
    """A compact credential listing entry (never contains secrets)."""

    credential_id: UUID
    name: str
    credential_type: str


class CredentialRead(BaseModel):
    """A serialized credential with masked payload."""

    credential_id: UUID
    name: str
    credential_type: str
    payload: dict[str, str]
    created_at: datetime
    updated_at: datetime


class AuditEventRead(BaseModel):
    """A serialized audit log entry."""

    audit_id: UUID
    actor_id: UUID | None = None
    action: str
    resource_type: str
    resource_id: str | None = None
    outcome: str
    detail: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime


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


class LoginRequest(BaseModel):
    """Credentials for the login endpoint."""

    email: str
    password: str


class UserCreate(BaseModel):
    """Payload for creating a user account (admin-only endpoint)."""

    email: str
    password: str = Field(min_length=8)
    roles: list[Role] = Field(default_factory=list)


class BootstrapRequest(BaseModel):
    """Payload for seeding the first account on an empty deployment."""

    email: str
    password: str = Field(min_length=8)


class UserRead(BaseModel):
    """A serialized user account."""

    id: UUID
    email: str
    roles: list[Role]


class TokenRead(BaseModel):
    """A signed bearer token plus the authenticated user."""

    token: str
    token_type: Literal["bearer"] = "bearer"
    user: UserRead


class OAuth2TokenRead(BaseModel):
    """The OAuth2 password-flow token response."""

    access_token: str
    token_type: Literal["bearer"] = "bearer"
