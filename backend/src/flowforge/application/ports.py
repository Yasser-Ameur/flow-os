"""Ports (interfaces) the engine depends on.

Following hexagonal architecture, the application layer defines the seams that
infrastructure implements:

* :class:`NodeRunner` and :class:`NodeRegistry` — how node implementations are
  discovered and invoked.
* :class:`JobQueue` — durable scheduling of workflow jobs.
* :class:`WorkflowRepository` and :class:`ExecutionRepository` — persistence
  of workflows and execution history.
* :class:`UserRepository`, :class:`PasswordHasher`, and :class:`TokenService`
  — accounts, credential hashing, and signed bearer tokens.
* :class:`AuditLogRepository` — an append-only security audit trail.
* :class:`CredentialRepository` — storage of workflow credentials.
* :class:`RateLimiter` — throttling of public and authentication endpoints.

Concrete implementations live in ``flowforge.infrastructure``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, ClassVar, Protocol

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from flowforge.domain.audit import AuditAction, AuditEvent
    from flowforge.domain.credentials import Credential
    from flowforge.domain.execution import ExecutionState
    from flowforge.domain.identity import User
    from flowforge.domain.ids import CredentialId, ExecutionId, UserId, WorkflowId
    from flowforge.domain.workflow import Workflow
    from flowforge_sdk import NodeContext, NodeManifest, NodeResult


class NodeRunner(Protocol):
    """A single runnable node implementation.

    Structural type: any object with a :attr:`manifest` class attribute and an
    async :meth:`run` satisfies it, so SDK plugins conform without importing
    this module.
    """

    manifest: ClassVar[NodeManifest]

    async def run(self, context: NodeContext) -> NodeResult:
        """Execute the node and return its result."""
        ...


class NodeRegistry(Protocol):
    """Resolves node type keys to :class:`NodeRunner` implementations.

    Implementations typically load plugins via entry points at startup and
    cache the resolved runners.
    """

    def get(self, node_type: str) -> NodeRunner:
        """Return the runner registered for ``node_type``.

        Raises:
            KeyError: If no runner is registered for ``node_type``.
        """
        ...

    def __contains__(self, node_type: object) -> bool:
        """Return whether a runner is registered for ``node_type``."""
        ...

    def list(self) -> Sequence[NodeManifest]:
        """Return the manifest of every registered node type, in a stable order."""
        ...


class JobQueue(Protocol):
    """A durable queue of workflow jobs.

    Contract:

    * ``enqueue`` adds a job for delivery.
    * ``claim`` returns the next undelivered job, or ``None`` when the queue is
      empty. A claimed job is hidden from subsequent claims.
    * ``ack`` marks a claimed job as processed and removes it permanently.
    * ``nack`` requeues a claimed job for another delivery attempt.

    At-least-once semantics: a job claimed but never acknowledged (or whose
    visibility window expires) must eventually become claimable again.
    """

    async def enqueue(self, job: Job) -> None:
        """Add ``job`` to the queue."""
        ...

    async def claim(self, *, visibility_seconds: int = 60) -> Job | None:
        """Claim the next available job, or return ``None`` if the queue is empty."""
        ...

    async def ack(self, job_id: str) -> None:
        """Mark the claimed ``job_id`` as processed."""
        ...

    async def nack(self, job_id: str) -> None:
        """Requeue the claimed ``job_id`` for another delivery attempt."""
        ...


class WorkflowProvider(Protocol):
    """Resolves workflow definitions by id for the scheduler.

    Infrastructure implementations typically load workflows from a repository
    or a REST store.
    """

    async def get(self, workflow_id: WorkflowId) -> Workflow:
        """Return the workflow with the given id.

        Raises:
            KeyError: If the workflow is unknown.
        """
        ...


class WorkflowRepository(WorkflowProvider, Protocol):
    """Stores and resolves workflow definitions."""

    async def save(self, workflow: Workflow) -> None:
        """Upsert ``workflow``; later versions replace earlier ones."""
        ...

    async def list(self) -> Sequence[Workflow]:
        """Return every stored workflow, in insertion order."""
        ...

    async def delete(self, workflow_id: WorkflowId) -> None:
        """Remove the workflow with the given id.

        Raises:
            KeyError: If the workflow is unknown.
        """
        ...


class ExecutionRepository(Protocol):
    """Stores execution snapshots for history and observability.

    ``save`` is an upsert: resuming an execution replaces the previous
    snapshot, so the store always holds the latest checkpoint per execution.
    """

    async def save(self, state: ExecutionState) -> None:
        """Upsert ``state`` as the latest snapshot for its execution."""
        ...

    async def get(self, execution_id: ExecutionId) -> ExecutionState:
        """Return the latest snapshot for ``execution_id``.

        Raises:
            KeyError: If no snapshot is stored for ``execution_id``.
        """
        ...

    async def list(self, *, workflow_id: WorkflowId | None = None) -> Sequence[ExecutionState]:
        """Return snapshots, newest first, optionally filtered by workflow."""
        ...


class PasswordHasher(Protocol):
    """Hashes and verifies account passwords."""

    def hash(self, password: str) -> str:
        """Return a self-describing encoded hash for ``password``."""
        ...

    def verify(self, password: str, encoded: str) -> bool:
        """Return whether ``password`` matches the encoded hash."""
        ...


class TokenService(Protocol):
    """Issues and verifies signed bearer tokens."""

    def issue(self, *, user_id: UserId) -> str:
        """Return a signed token carrying ``user_id``."""
        ...

    def verify(self, token: str) -> UserId | None:
        """Return the token's user id, or ``None`` if invalid or expired."""
        ...


class UserRepository(Protocol):
    """Stores user accounts together with their password hashes."""

    async def save(self, user: User, *, password_hash: str) -> None:
        """Upsert ``user`` together with the encoded ``password_hash``."""
        ...

    async def get(self, user_id: UserId) -> User:
        """Return the user with the given id.

        Raises:
            KeyError: If the user is unknown.
        """
        ...

    async def get_by_email(self, email: str) -> User | None:
        """Return the user with the given (normalized) email, if any."""
        ...

    async def credentials(self, email: str) -> tuple[User, str] | None:
        """Return ``(user, password_hash)`` for the email, if the account exists."""
        ...

    async def list(self) -> Sequence[User]:
        """Return every stored user, in insertion order."""
        ...


class CredentialRepository(Protocol):
    """Stores and resolves workflow credentials.

    Credentials hold secret material; adapters should never log or expose
    payload values, and serialization must go through
    :func:`flowforge.domain.credentials.mask`.
    """

    async def save(self, credential: Credential) -> None:
        """Upsert ``credential``; later versions replace earlier ones."""
        ...

    async def get(self, credential_id: CredentialId) -> Credential:
        """Return the credential with the given id.

        Raises:
            KeyError: If the credential is unknown.
        """
        ...

    async def delete(self, credential_id: CredentialId) -> None:
        """Remove the credential with the given id.

        Raises:
            KeyError: If the credential is unknown.
        """
        ...

    async def list(self) -> Sequence[Credential]:
        """Return every stored credential, in insertion order."""
        ...


class AuditLogRepository(Protocol):
    """Stores and queries immutable audit entries."""

    async def record(self, event: AuditEvent) -> None:
        """Append ``event`` to the log."""
        ...

    async def list(
        self,
        *,
        action: AuditAction | None = None,
        actor_id: UserId | None = None,
        resource_type: str | None = None,
        limit: int = 100,
    ) -> Sequence[AuditEvent]:
        """Return matching entries, newest first, capped at ``limit``."""
        ...


class RateLimiter(Protocol):
    """Throttles how often a caller may act within a sliding window.

    Keys are per-caller identifiers (typically the client IP address), so
    every caller gets an independent budget. Implementations must be safe to
    share across concurrent requests.
    """

    def allow(self, key: str, *, limit: int, window_seconds: float) -> bool:
        """Return whether ``key`` may act now under the given policy.

        A ``True`` result consumes one hit from the caller's budget; a
        ``False`` result leaves the budget untouched.
        """
        ...


@dataclass(frozen=True, slots=True)
class Job:
    """A unit of work awaiting execution by the scheduler.

    Attributes:
        job_id: Stable identifier used for acknowledgment.
        workflow_id: Workflow to execute.
        trigger: How the job was scheduled (``manual``, ``cron``, ``webhook``).
        payload: JSON-like inputs to the workflow.
        execution_id: Client-assigned identifier for the resulting execution;
            when omitted the scheduler generates one at run time.
        created_at: When the job was enqueued.
    """

    job_id: str
    workflow_id: WorkflowId
    trigger: str = "manual"
    payload: Mapping[str, object] = field(default_factory=dict)
    execution_id: ExecutionId | None = None
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
