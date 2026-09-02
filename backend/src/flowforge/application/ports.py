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
* :class:`PluginDiscovery` — finding plugin entry points on disk.
* :class:`PluginHost` — starting, stopping, and communicating with plugins.
* :class:`CredentialProvider` — resolving scoped credentials for a node.
* :class:`SecretStore` — storing and retrieving secret material.
* :class:`WorkflowInvoker` — submitting and observing a sub-workflow run,
  consumed by ``core.workflow.call``.

Concrete implementations live in ``flowforge.infrastructure``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from contextlib import AbstractContextManager

    from flowforge.domain.audit import AuditAction, AuditEvent
    from flowforge.domain.checkpoint import ExecutionCheckpoint
    from flowforge.domain.credentials import Credential
    from flowforge.domain.execution import ExecutionError, ExecutionState, ExecutionStatus
    from flowforge.domain.identity import User
    from flowforge.domain.ids import (
        CredentialId,
        ExecutionId,
        PluginId,
        UserId,
        WorkflowId,
    )
    from flowforge.domain.policies import NodeEffect
    from flowforge.domain.workflow import Workflow
    from flowforge_contracts.capability import CapabilityManifest, CredentialRequirement
    from flowforge_contracts.protocol import (
        ExecuteRequest,
        ExecuteResult,
        HandshakeResult,
    )
    from flowforge_sdk import NodeContext, NodeManifest, NodeResult


class NodeRunner(Protocol):
    """A single runnable node implementation.

    Structural type: any object with a :attr:`manifest` attribute (class or
    instance level) and an async :meth:`run` satisfies it, so SDK plugins
    conform without importing this module.
    """

    manifest: NodeManifest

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

    def requirements(self, node_type: str) -> Sequence[CredentialRequirement]:
        """Return the credential requirements declared for ``node_type``.

        Nodes that need no credentials return an empty sequence; an unknown
        node type behaves the same way so discovery remains lenient.
        """
        ...

    def effect(self, node_type: str) -> NodeEffect:
        """Return what ``node_type`` does to the outside world.

        Governs whether the executor may retry the node when its outcome was
        lost rather than reported. An unknown node type must return
        :attr:`~flowforge.domain.policies.NodeEffect.UNSAFE`: the runtime may
        never assume repetition is safe simply because it could not find out.
        """
        ...


class JobQueue(Protocol):
    """A durable queue of workflow jobs.

    Contract:

    * ``enqueue`` adds a job for delivery.
    * ``claim`` returns the next undelivered job, or ``None`` when the queue is
      empty. A claimed job is hidden from subsequent claims for the duration of
      its visibility window, and carries a :attr:`Job.lease` proving ownership.
    * ``ack`` marks a claimed job as processed and removes it permanently.
    * ``nack`` requeues a claimed job for another delivery attempt.

    At-least-once semantics: a job claimed but never acknowledged (or whose
    visibility window expires) must eventually become claimable again. A job
    that outlives its visibility window is therefore delivered more than once
    **by design** — the queue bounds duplication, it does not prevent it, and
    safety against repetition comes from node idempotency rather than from the
    queue.

    Ownership is fenced. ``ack`` and ``nack`` take the claimed :class:`Job` and
    are honoured only while its ``lease`` is still the current one. A worker
    that stalls past its visibility window loses the job to whoever claims it
    next, and its late ``ack`` or ``nack`` is refused rather than applied to
    the new owner's claim. Without that fence a stalled worker's ack deletes a
    job another worker is executing, which loses the job entirely and breaks
    the at-least-once guarantee above; and a stalled worker's nack strips a
    live lease, unhiding a job while it still runs.

    Both methods report whether they were honoured, so a caller can observe
    that it lost a lease instead of assuming its outcome was recorded, and
    ``owns`` exposes the same question on its own so a worker can check
    before mutating state that belongs to the run rather than to the queue.
    """

    async def enqueue(self, job: Job) -> None:
        """Add ``job`` to the queue."""
        ...

    async def claim(self, *, visibility_seconds: int = 60) -> Job | None:
        """Claim the next available job, or return ``None`` if the queue is empty.

        The returned job carries a fresh :attr:`Job.lease`.
        """
        ...

    async def ack(self, job: Job) -> bool:
        """Mark the claimed ``job`` as processed, if its lease is still current.

        Returns:
            ``True`` when the acknowledgment was applied; ``False`` when the
            job is unknown, already acknowledged, or held by someone else.
        """
        ...

    async def nack(self, job: Job) -> bool:
        """Requeue the claimed ``job`` for another delivery attempt.

        Returns:
            ``True`` when the job was requeued; ``False`` when the job is
            unknown, already acknowledged, or held by someone else.
        """
        ...

    async def owns(self, job: Job) -> bool:
        """Return whether ``job``'s claim is still the current one.

        The same question ``ack`` and ``nack`` answer before acting, asked
        without acting. A worker holds a claim for the length of its
        visibility window and no longer; everything it does on behalf of that
        job -- writing checkpoints, accepting a cancellation -- is only
        legitimate while this returns ``True``.

        It is a read of the present, not a reservation of the future: the
        lease can expire immediately afterwards, so a caller acting on the
        answer narrows the window in which it can mutate state it no longer
        owns, rather than closing it. Closing it entirely would need the
        fence to be part of each write, which the stores this fence protects
        are not addressed by.
        """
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

    async def save(self, workflow: Workflow, *, expected_version: int | None = None) -> None:
        """Store ``workflow``, optionally only over ``expected_version``.

        Raises:
            WorkflowVersionMismatchError: If the stored revision differs from
                ``expected_version``.
        """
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

    async def list(
        self,
        *,
        workflow_id: WorkflowId | None = None,
        parent_execution_id: ExecutionId | None = None,
    ) -> Sequence[ExecutionState]:
        """Return snapshots, newest first, optionally filtered by workflow or parent."""
        ...

    async def set_parent_execution_id(
        self, execution_id: ExecutionId, parent_execution_id: ExecutionId
    ) -> None:
        """Stamp ``parent_execution_id`` on an existing execution row.

        A single-column write, deliberately not folded into ``save``:
        :class:`~flowforge.application.workflow_calls.SchedulerWorkflowInvoker`
        calls this right after submitting the child job, and by then the
        child's own executor may already be running -- reading the row back
        and writing a whole ``ExecutionState`` here would race that executor's
        own saves (older ``schedule_sequence``, stale ``status``) and could
        lose or reject the update. Touching only this column is immune to
        that race.

        Raises:
            KeyError: If ``execution_id`` has no stored snapshot.
        """
        ...

    async def transition(
        self, execution_id: ExecutionId, *, expected: ExecutionStatus, to: ExecutionStatus
    ) -> bool:
        """Atomically move the stored status from ``expected`` to ``to``.

        A compare-and-swap on the row itself (``UPDATE ... WHERE status =
        :expected``), not a read-then-write: two concurrent callers race the
        same predicate, so at most one of them ever sees ``True``. This is
        the fence a ``PAUSED`` execution needs, because unlike a running one
        there is no in-memory worker holding a claim to fence on -- the
        stored row is the only shared truth two concurrent requests (two
        resumes, or a resume racing a cancel) can agree on.

        Only the ``status`` column moves; callers that also need to update
        other fields (timestamps, node state in a checkpoint) do so
        separately once they hold the ``True`` result, which is their proof
        of exclusive ownership of this transition.

        Returns:
            ``True`` if this call performed the transition; ``False`` when
            the execution does not exist or its stored status was not
            ``expected``.
        """
        ...

    async def request_cancel(self, execution_id: ExecutionId) -> bool:
        """Durably record a cancel request, independent of any worker.

        A compare-and-swap on the row's *status*, not a status change itself:
        it stamps ``cancel_requested_at`` with the current time only while the
        stored status is ``PENDING`` or ``RUNNING``, and leaves the status
        column alone either way. A ``PAUSED`` execution has no worker to
        notice the flag -- it is cancelled directly instead, via
        :meth:`transition` (``PAUSED`` -> ``CANCELLED``) -- and a terminal one
        has nothing left to cancel.

        This is what makes a cancel outlive the worker that received the
        request: a job claimed later, by this process or another replica,
        finds the flag on the row itself rather than needing to reach the
        worker that was running it when the request arrived.

        Returns:
            ``True`` if this call recorded the request; ``False`` when the
            execution does not exist or its stored status is not
            ``PENDING``/``RUNNING``.
        """
        ...

    async def list_expired_waits(self, now: datetime) -> Sequence[ExecutionState]:
        """Return ``PAUSED`` executions whose ``resume_deadline`` has passed.

        Only executions with a set ``resume_deadline`` at or before ``now``
        qualify; a wait with no deadline (``timeout_seconds`` unset) never
        appears here. Consumed by
        :class:`~flowforge.application.wait_deadlines.WaitDeadlineSweeper`,
        which claims each returned execution with :meth:`transition`
        (``PAUSED`` -> ``PENDING``) before acting on it, so that N sweepers
        polling the same store act on each expired wait exactly once.
        """
        ...

    async def prune(self, *, before: datetime | None, keep_latest: int | None) -> int:
        """Delete terminal executions matching either bound and return the count.

        Only ``SUCCEEDED``, ``FAILED``, and ``CANCELLED`` executions are ever
        eligible; ``PENDING``, ``RUNNING``, and ``PAUSED`` runs are never
        deleted regardless of age or count. ``before`` deletes terminal
        executions whose ``started_at`` predates it; ``keep_latest`` then
        deletes the oldest remaining terminal executions beyond that many,
        newest-first. Either bound may be ``None`` to skip that pass. Deleting
        an execution also deletes its durable event history and checkpoint in
        the same operation, so nothing outlives the row it was written for.
        """
        ...


class CheckpointStore(Protocol):
    """Durable storage of execution checkpoints for resume.

    ``save`` is an upsert keyed on the checkpoint's ``execution_id``; the store
    keeps only the *latest* checkpoint per execution. ``get`` raises
    ``KeyError`` when no checkpoint exists for an id, and unreadable or
    unsupported envelopes surface as
    :class:`~flowforge.domain.checkpoint.CheckpointError` so callers can fail
    safely instead of partially restoring state.

    The ordering mark is a second, far smaller fact about an execution, and it
    moves far more often than the frontier does: once per published event
    against once per batch. ``mark_sequence`` and ``ordering_floor`` are the
    pair that writes and reads it on its own. They belong to the port rather
    than to an adapter's discretion because the read has to see what the write
    left -- a store answering ``ordering_floor`` out of the envelope would
    report the last *frontier* after a crash, and the job redelivered from
    there would renumber over ids already emitted.
    """

    async def save(self, checkpoint: ExecutionCheckpoint) -> None:
        """Persist *checkpoint* as the latest checkpoint of its execution."""
        ...

    async def mark_sequence(self, checkpoint: ExecutionCheckpoint) -> None:
        """Record the checkpoint's ordering mark, leaving the envelope alone.

        The mark only moves forward, and an execution still runs one workflow
        at one version, so those bounds hold here as they do for ``save``. An
        execution with nothing stored yet is stored in full instead: the mark
        has nowhere to live until the execution does.

        Raises:
            ValueError: On the same terms as ``save``.
        """
        ...

    async def get(self, execution_id: ExecutionId) -> ExecutionCheckpoint:
        """Return the latest checkpoint for an execution.

        Raises:
            KeyError: If no checkpoint exists for the id.
        """
        ...

    async def ordering_floor(self, execution_id: ExecutionId) -> int:
        """Return the highest ordering mark recorded for an execution.

        Zero when the store holds nothing for the id: an execution that has
        emitted nothing bounds nothing. Unlike ``get`` this never reports a
        malformed envelope, because it does not read one -- a run that merely
        restarts should not be blocked from starting by an envelope only a
        resume needs to understand.
        """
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

    async def compare_and_swap_payload(
        self,
        credential_id: CredentialId,
        *,
        expected_access_token: str,
        payload: Mapping[str, str],
        updated_at: datetime,
    ) -> bool:
        """Replace ``payload``/``updated_at`` only if the stored ``access_token`` is unchanged.

        The fence a concurrent OAuth2 token refresh needs: two callers racing
        to refresh the same near-expiry access token both read the same
        starting ``access_token`` and both call the provider, but only
        whichever lands here first -- checked against the row as it actually
        is, not as it was read minutes-or-microseconds ago -- gets to persist
        its result. A ``False`` result tells the loser to re-read the
        credential and use the winner's tokens instead of spending a second,
        already-invalid refresh token on another provider round trip. See
        :class:`flowforge.application.oauth2.OAuth2ResolvingCredentialProvider`.

        Returns:
            ``True`` when this call applied the update; ``False`` when the
            credential is unknown or its stored ``access_token`` no longer
            equals ``expected_access_token``.
        """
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

    async def allow(self, key: str, *, limit: int, window_seconds: float) -> bool:
        """Return whether ``key`` may act now under the given policy.

        A ``True`` result consumes one hit from the caller's budget; a
        ``False`` result leaves the budget untouched.
        """
        ...


@dataclass(frozen=True, slots=True)
class PluginPackage:
    """An installed distribution together with the capability it publishes.

    Plugin *identity* (which installed package this is) and plugin *content*
    (what it claims to provide) are deliberately separate. A host launches a
    package; a registry binds a manifest. Keeping both means a runtime can be
    scoped to exactly one distribution, which is what makes plugin isolation
    enforceable rather than advisory.

    Attributes:
        distribution: Name of the installed distribution that publishes the
            capability, as it appears in packaging metadata.
        manifest: The capability manifest the distribution published.
    """

    distribution: str
    manifest: CapabilityManifest

    def __post_init__(self) -> None:
        if not self.distribution.strip():
            raise ValueError("distribution must not be blank")

    @property
    def capability_id(self) -> str:
        """Return the dotted id of the published capability."""
        return self.manifest.id


class PluginDiscovery(Protocol):
    """Finds available plugin packages by scanning configured directories.

    Implementations scan filesystem paths (or remote registries) for
    distributions that declare a ``flowforge.capabilities`` entry-point group
    and return them as :class:`PluginPackage` values. The application layer
    uses this to populate the plugin registry at startup.
    """

    async def discover(self, directories: Sequence[str]) -> Sequence[PluginPackage]:
        """Scan *directories* for plugin entry points and return their packages.

        Each returned manifest must be fully self-describing: the application
        layer validates it before registering the capability.
        """
        ...


class PluginHost(Protocol):
    """Manages the lifecycle of a single plugin process.

    The host is responsible for starting the plugin transport (stdio, TCP,
    or Unix socket), sending the ``initialize`` handshake, routing
    requests, and shutting the plugin down. The application layer owns the
    state machine; the host is the transport adapter.

    The host is given the whole :class:`PluginPackage`, not just its manifest,
    so it knows exactly which installed distribution it is launching and can
    scope the resulting runtime to that distribution alone.
    """

    async def start(self, plugin_id: PluginId, package: PluginPackage) -> None:
        """Start the plugin process and begin the transport session.

        Raises:
            OSError: If the transport cannot be established.
        """
        ...

    async def initialize(self, plugin_id: PluginId, package: PluginPackage) -> HandshakeResult:
        """Send the ``initialize`` handshake and return the plugin's response.

        The host must have been started via :meth:`start` first. The returned
        handshake is the plugin's own account of what it provides; the caller
        is responsible for reconciling it against ``package.manifest``.
        """
        ...

    async def execute(self, plugin_id: PluginId, request: ExecuteRequest) -> ExecuteResult:
        """Send an ``execute`` request to the plugin and await its result."""
        ...

    async def cancel(
        self, plugin_id: PluginId, execution_id: str, correlation_id: str | None = None
    ) -> None:
        """Ask the plugin to cancel work it is running.

        ``correlation_id`` names one logical node operation; without it the
        whole execution is cancelled. The two are different sizes and a caller
        must mean the one it asks for: a node attempt cancelled by its own
        timeout says nothing about the siblings running beside it under the
        same execution id.
        """
        ...

    async def shutdown(self, plugin_id: PluginId) -> None:
        """Send ``shutdown`` and wait for the plugin to exit cleanly."""
        ...

    async def is_alive(self, plugin_id: PluginId) -> bool:
        """Return whether the plugin process is still running."""
        ...


class PluginBindings(Protocol):
    """Registers a plugin's capabilities so the engine can route to them.

    The application layer binds a READY plugin's capabilities here; the
    registry owns the capability/node-type lookup tables. This is deliberately
    a narrow port: it only needs to accept a plugin's capabilities, never to
    introspect or query them.
    """

    def bind(
        self,
        plugin_id: PluginId,
        manifest: CapabilityManifest,
        host: PluginHost,
    ) -> None:
        """Register *manifest*'s capabilities, routing them through *host*.

        Raises:
            ValueError: If any capability id or node type is already bound.
        """
        ...


class CredentialProvider(Protocol):
    """Resolves scoped credentials for a node at execution time.

    Implementations look up the node's ``CredentialRequirement``, find the
    matching stored credential, and return only the fields the node is
    allowed to see (per the ``scopes`` list). The provider never exposes
    the full credential payload to the node.
    """

    async def resolve(
        self,
        credential_name: str,
        *,
        scopes: Sequence[str] = (),
        credential_type: str | None = None,
    ) -> Mapping[str, str]:
        """Return the scoped credential payload for *credential_name*.

        When *credential_type* is given, the stored credential must be of
        that type or the credential is treated as unavailable.

        Raises:
            KeyError: If no credential is available for *credential_name*.
        """
        ...


class PluginLifecycleObserver(Protocol):
    """Records plugin lifecycle transitions for telemetry.

    A narrow port so the lifecycle service can report readiness, restarts, and
    crashes without importing a metrics implementation. Every method must be
    non-throwing from the caller's point of view: telemetry never breaks
    supervision.
    """

    def plugin_ready(self, *, capability: str, restarted: bool) -> None:
        """A plugin instance reached READY, optionally after a restart."""
        ...

    def plugin_unavailable(self, *, capability: str) -> None:
        """A plugin stopped being able to accept work."""
        ...


class NodeTracer(Protocol):
    """Wraps a single node attempt in a distributed-trace span.

    The application layer knows *that* a node attempt is a traced unit of
    work; it never knows which tracing technology is attached. The context
    manager yields the W3C trace id of the active span (32 lowercase hex
    characters), or ``None`` when no tracer is configured — nodes then simply
    receive ``trace_id=None``.

    A trace id is a *trace* identifier and is deliberately unrelated to
    ``workflow_id``, ``execution_id`` and ``correlation_id``; see
    ``docs/observability.md``.
    """

    def attempt_span(
        self,
        *,
        node_type: str,
        node_id: str,
        node_name: str,
        workflow_id: str,
        execution_id: str,
        attempt: int,
    ) -> AbstractContextManager[str | None]:
        """Return a context manager yielding the active trace id, if any."""
        ...


class SecretStore(Protocol):
    """Stores and retrieves secret material (API keys, tokens, passwords).

    Adapters must encrypt secrets at rest and never log or expose payload
    values. The application layer accesses secrets only through this port;
    it has no knowledge of the underlying storage mechanism.
    """

    async def put(self, key: str, value: bytes) -> None:
        """Store *value* under *key*, encrypting at rest."""
        ...

    async def get(self, key: str) -> bytes:
        """Retrieve the secret stored under *key*.

        Raises:
            KeyError: If no secret is stored under *key*.
        """
        ...

    async def delete(self, key: str) -> None:
        """Remove the secret stored under *key*.

        Raises:
            KeyError: If no secret is stored under *key*.
        """
        ...

    async def list_keys(self) -> Sequence[str]:
        """Return every stored key, in a stable order."""
        ...


class WorkflowInvoker(Protocol):
    """Runs another workflow as a sub-workflow on behalf of ``core.workflow.call``.

    A node is constructed by the registry without arguments (see
    :class:`NodeRegistry`), so it cannot receive this port through its
    constructor the way the executor receives a :class:`CredentialProvider`.
    ``core.workflow.call`` instead reads it off a class-level injection point
    that the composition root sets once at startup -- see
    ``flowforge.infrastructure.nodes.workflow_call.WorkflowCallNode.invoker``.

    Deliberately a single method. An earlier design also polled a run's
    status and cancelled it through this port, but ``core.workflow.call``
    now suspends after submitting (see that module's docstring) rather than
    polling, and cancellation-on-timeout is handled generically by the
    scheduler for *any* waiting node's children (``Scheduler._cancel_children``),
    not by the node reaching back through this port -- so both would have
    been unused surface.
    """

    async def invoke(
        self,
        *,
        workflow_id: WorkflowId,
        payload: Mapping[str, object],
        parent_execution_id: ExecutionId,
        depth: int,
    ) -> ExecutionId:
        """Submit ``workflow_id`` as a child run and return its execution id.

        ``depth`` is the *caller's own* nesting depth (``0`` for a workflow
        with no parent); the child is recorded one level deeper. Submission
        never waits for the child to finish; waking the caller back up when
        it does is
        :class:`~flowforge.application.workflow_call_completion.WorkflowCallCompletion`'s
        job, not this port's.

        Raises:
            ValueError: If ``depth`` has already reached the platform's
                sub-workflow nesting limit.
        """
        ...


@dataclass(frozen=True, slots=True)
class Job:
    """A unit of work awaiting execution by the scheduler.

    Attributes:
        job_id: Stable identifier used for acknowledgment.
        workflow_id: Workflow to execute.
        trigger: How the job was scheduled (``manual``, ``cron``, ``webhook``,
            ``resume``, ``error``, ``workflow`` -- the last for a sub-workflow
            submitted by ``core.workflow.call``, see
            :class:`~flowforge.application.workflow_calls.SchedulerWorkflowInvoker`).
        payload: JSON-like inputs to the workflow.
        execution_id: Client-assigned identifier for the resulting execution;
            when omitted the scheduler generates one at run time.
        resume_from: Execution to resume from its latest checkpoint instead of
            starting fresh; when set, ``execution_id`` must reference the same
            execution.
        fail_error: Set by
            :class:`~flowforge.application.workflow_call_completion.WorkflowCallCompletion`
            on a resume job for a waiting node whose ``core.workflow.call``
            child failed or was cancelled (and ``fail_on_child_failure`` was
            not set to ``false``). Tells the scheduler to conclude the
            waiting node as ``FAILED`` with this error directly, no executor
            run, instead of applying ``payload`` as its output -- see
            :meth:`~flowforge.application.scheduler.Scheduler._finish_resume_failure`.
            A wait's own timeout no longer goes through a job at all (see
            :meth:`~flowforge.application.scheduler.Scheduler.fail_expired_wait`):
            a job queues behind whatever a single worker is already doing,
            which made a short ``timeout_seconds`` take as long as the
            worker's current attempt.
        created_at: When the job was enqueued.
        lease: Proof that the holder currently owns this job, minted afresh by
            every :meth:`JobQueue.claim` and ``None`` on a job that has not
            been claimed. It is what distinguishes worker A's claim of a job
            from worker B's later claim of the same job, which a ``job_id``
            alone cannot do.

            Excluded from equality: two jobs are the same *work* when they
            describe the same run, and which delivery of it you are holding is
            not part of that identity. This keeps a claimed job comparable to
            the job that was enqueued.
    """

    job_id: str
    workflow_id: WorkflowId
    trigger: str = "manual"
    payload: Mapping[str, object] = field(default_factory=dict)
    execution_id: ExecutionId | None = None
    resume_from: ExecutionId | None = None
    fail_error: ExecutionError | None = None
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    lease: str | None = field(default=None, compare=False)
