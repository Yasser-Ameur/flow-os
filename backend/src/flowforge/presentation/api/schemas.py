"""Request and response models for the FlowOS API."""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field, model_validator

from flowforge.domain.credentials import CredentialType
from flowforge.domain.identity import Role
from flowforge.infrastructure.ssrf_guard import assert_safe_url

_OAUTH2_REQUIRED_KEYS = ("token_url", "client_id", "client_secret")
_OAUTH2_AUTH_CODE_REQUIRED_KEYS = ("authorization_url", "token_url", "client_id", "client_secret")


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
    join_policy: Literal["all", "any", "quorum"] = "all"
    join_threshold: int | None = Field(default=None, ge=1)


class LoopModel(BaseModel):
    """A bounded feedback edge policy.

    ``on_exhaustion`` declares what reaching ``max_iterations`` with the
    condition still true means: ``continue`` keeps the historical behaviour of
    carrying on with the last value, ``fail`` treats a loop that never
    converged as an error rather than a result.
    """

    max_iterations: int = Field(ge=1, le=1000)
    on_exhaustion: Literal["continue", "fail"] = "continue"


class EdgeModel(BaseModel):
    """A directed edge in a workflow definition."""

    id: str
    source: str
    target: str
    condition: str | None = None
    data_key: str | None = None
    input_key: str | None = None
    aggregation: Literal["list"] | None = None
    loop: LoopModel | None = None


class WorkflowCreate(BaseModel):
    """Payload for creating a workflow."""

    name: str
    description: str | None = None
    nodes: list[NodeModel] = Field(min_length=1)
    edges: list[EdgeModel] = Field(default_factory=list)
    webhook_secret: str | None = Field(default=None, min_length=1)
    error_workflow_id: UUID | None = Field(default=None)
    """Workflow started automatically when a run of this workflow fails.

    Must reference an existing workflow and must not be this workflow's own
    id; both are enforced by the endpoint, not by this schema.
    """
    max_duration_seconds: float | None = Field(default=None, gt=0)
    """Wall-clock budget for one run attempt; node timeouts do not bound a graph."""


class WorkflowUpdate(WorkflowCreate):
    """Replacement payload guarded by the revision the author edited."""

    expected_version: int = Field(ge=1)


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
    error_workflow_id: UUID | None = None
    max_duration_seconds: float | None = None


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
    workflow_version: int | None = None
    workflow_snapshot: dict[str, Any] = Field(default_factory=dict)
    status: str
    started_at: datetime
    finished_at: datetime | None = None
    error: ErrorRead | None = None
    trigger: str = "manual"
    payload: dict[str, Any] = Field(default_factory=dict)
    resume_token: str | None = Field(
        default=None,
        description=(
            "Single-use bearer credential for POST .../resume via "
            "X-FlowOS-Resume-Token, shown only while status is paused and "
            "only to a caller holding the execute permission."
        ),
    )
    resume_url: str | None = Field(
        default=None,
        description=(
            "POST target to resume this execution, present under the same "
            "conditions as resume_token."
        ),
    )
    resume_form_url: str | None = Field(
        default=None,
        description=(
            "GET target rendering a self-contained HTML resume form for a caller "
            "without a platform login, present under the same conditions as "
            "resume_token."
        ),
    )
    cancel_requested_at: datetime | None = Field(
        default=None,
        description=(
            "When a cancel was requested for a pending or running execution; "
            "honoured by whichever worker next touches the run."
        ),
    )
    resume_deadline: datetime | None = Field(
        default=None,
        description=(
            "UTC instant past which a paused execution's wait is resumed or "
            "failed by the platform, per the wait node's on_timeout; null when "
            "the wait has no timeout or the execution is not paused."
        ),
    )
    parent_execution_id: UUID | None = Field(
        default=None,
        description=(
            "Execution that invoked this one as a sub-workflow via "
            "core.workflow.call; null for a top-level run."
        ),
    )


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

    @model_validator(mode="after")
    def _validate_oauth2_payload(self) -> "CredentialCreate":
        if self.credential_type is CredentialType.OAUTH2_CLIENT_CREDENTIALS:
            missing = [
                key for key in _OAUTH2_REQUIRED_KEYS if not self.payload.get(key, "").strip()
            ]
            if missing:
                raise ValueError(
                    f"oauth2_client_credentials payload missing required keys: {', '.join(missing)}"
                )
            try:
                assert_safe_url(self.payload["token_url"])
            except ValueError as exc:
                raise ValueError(f"invalid token_url: {exc}") from exc
            return self
        if self.credential_type is CredentialType.OAUTH2_AUTHORIZATION_CODE:
            missing = [
                key
                for key in _OAUTH2_AUTH_CODE_REQUIRED_KEYS
                if not self.payload.get(key, "").strip()
            ]
            if missing:
                raise ValueError(
                    f"oauth2_authorization_code payload missing required keys: {', '.join(missing)}"
                )
            for url_key in ("authorization_url", "token_url"):
                try:
                    assert_safe_url(self.payload[url_key])
                except ValueError as exc:
                    raise ValueError(f"invalid {url_key}: {exc}") from exc
            return self
        return self


class CredentialSummary(BaseModel):
    """A compact credential listing entry (never contains secrets)."""

    credential_id: UUID
    name: str
    credential_type: str


class CredentialRead(BaseModel):
    """A serialized credential with masked payload.

    ``connected`` is only meaningful for ``oauth2_authorization_code``
    credentials, where it reports whether the browser OAuth2 dance
    (``/credentials/{id}/oauth2/authorize`` -> ``/oauth2/callback``) has
    completed; it is ``None`` for every other credential type.
    """

    credential_id: UUID
    name: str
    credential_type: str
    payload: dict[str, str]
    created_at: datetime
    updated_at: datetime
    connected: bool | None = None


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


class CredentialRequirementRead(BaseModel):
    """A credential a node needs, as advertised to the editor."""

    name: str
    credential_type: str
    purpose: str = ""
    optional: bool = False


class NodeManifestRead(BaseModel):
    """Serialized plugin manifest for a node type.

    ``config_schema`` drives the editor's configuration form and
    ``required_credentials`` drives its credential selector, so a node is
    configurable without the UI knowing anything about the node type.
    """

    node_type: str
    display_name: str
    description: str = ""
    category: str = "core"
    icon: str = ""
    version: str = "1.0.0"
    input_keys: list[str] = Field(default_factory=list)
    output_keys: list[str] = Field(default_factory=list)
    config_schema: dict[str, Any] = Field(default_factory=dict)
    required_credentials: list[CredentialRequirementRead] = Field(default_factory=list)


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


class PluginNodeRead(BaseModel):
    """A node type a plugin provides."""

    node_type: str
    display_name: str
    description: str
    category: str
    version: str
    required_credentials: list[str]
    effect: str


class ResourceLimitRead(BaseModel):
    """One requested limit and whether the runtime actually applies it."""

    limit: str
    value: float | int | None
    enforcement: str
    detail: str


class PluginRead(BaseModel):
    """A discovered plugin, its lifecycle state, and what it provides.

    ``status`` is the lifecycle phase; ``bound`` is whether its node types are
    actually dispatchable; ``healthy`` requires both. A plugin can be READY but
    unbound when its capability lost a node-type conflict at startup.
    """

    plugin_id: UUID
    capability_id: str
    display_name: str
    distribution: str
    version: str
    description: str
    runtime: str
    status: str
    healthy: bool
    bound: bool
    error: str | None
    discovered_at: datetime
    initialized_at: datetime | None
    ready_at: datetime | None
    stopped_at: datetime | None
    finished_at: datetime | None
    active_executions: int
    restart_count: int
    consecutive_failures: int
    last_crash_at: datetime | None
    restart_at: datetime | None
    permissions: list[str]
    limits: list[ResourceLimitRead]
    nodes: list[PluginNodeRead]
