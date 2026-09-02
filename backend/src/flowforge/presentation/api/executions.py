"""Execution history endpoints."""

import hmac
import json
from collections.abc import Mapping, Sequence
from dataclasses import replace
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response, status
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.security import OAuth2PasswordBearer
from pydantic import BaseModel, Field, ValidationError

from flowforge.application.audit import AuditService
from flowforge.application.auth import AuthenticationError, AuthService
from flowforge.application.events import (
    KIND_EXECUTION_CANCELLED,
    ExecutionEvent,
    safe_debug_value,
)
from flowforge.application.ports import ExecutionRepository, RateLimiter
from flowforge.application.scheduler import Scheduler
from flowforge.domain.audit import AuditAction, AuditOutcome
from flowforge.domain.checkpoint import CheckpointError
from flowforge.domain.errors import InvalidTransitionError
from flowforge.domain.execution import (
    ExecutionState,
    ExecutionStatus,
    workflow_snapshot_data,
)
from flowforge.domain.identity import Permission, User
from flowforge.domain.ids import ExecutionId, WorkflowId
from flowforge.presentation.api.dependencies import (
    get_audit_service,
    get_auth_service,
    get_execution_repository,
    get_rate_limiter,
    get_scheduler,
    require_permission,
)
from flowforge.presentation.api.schemas import ErrorRead, ExecutionRead
from flowforge.presentation.api.wait_forms import (
    coerce_form_payload,
    render_form,
    render_message,
)
from flowforge.presentation.api.webhooks import WEBHOOK_RATE_LIMIT, WEBHOOK_RATE_WINDOW_SECONDS

_TERMINAL_EXECUTION_STATUSES = frozenset(
    {ExecutionStatus.SUCCEEDED, ExecutionStatus.FAILED, ExecutionStatus.CANCELLED}
)

#: Header a caller without a platform login presents instead of a JWT to
#: resume a paused execution -- see ``ExecutionState.resume_token``.
RESUME_TOKEN_HEADER = "X-FlowOS-Resume-Token"

#: The unauthenticated resume path shares the webhook route's own budget: both
#: are endpoints a caller without platform credentials can reach.
RESUME_TOKEN_RATE_LIMIT = WEBHOOK_RATE_LIMIT
RESUME_TOKEN_RATE_WINDOW_SECONDS = WEBHOOK_RATE_WINDOW_SECONDS

#: Optional bearer scheme for the resume route: unlike every other route here,
#: a missing ``Authorization`` header is not itself an error -- it means the
#: caller intends the ``X-FlowOS-Resume-Token`` path instead.
_optional_bearer = OAuth2PasswordBearer(tokenUrl="/auth/token", auto_error=False)

router = APIRouter(prefix="/executions", tags=["executions"])


class ResumeExecutionRequest(BaseModel):
    """Body of ``POST /executions/{execution_id}/resume``."""

    payload: dict[str, object] = Field(default_factory=dict)


class ResumeExecutionResponse(BaseModel):
    """Response of ``POST /executions/{execution_id}/resume``."""

    execution_id: UUID
    job_id: str


@router.get("", response_model=list[ExecutionRead])
async def list_executions(
    request: Request,
    workflow_id: WorkflowId | None = None,
    parent_execution_id: ExecutionId | None = None,
    user: User = Depends(require_permission(Permission.EXECUTION_READ)),
    repo: ExecutionRepository = Depends(get_execution_repository),
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> list[ExecutionRead]:
    """List execution snapshots, newest first, optionally filtered by workflow or parent execution.

    Paged by ``limit``/``offset``, applied after the newest-first ordering.
    """
    states = await repo.list(
        workflow_id=workflow_id,
        parent_execution_id=parent_execution_id,
        limit=limit,
        offset=offset,
    )
    return [_read(state, request=request, user=user) for state in states]


@router.get("/{execution_id}", response_model=ExecutionRead)
async def get_execution(
    execution_id: ExecutionId,
    request: Request,
    user: User = Depends(require_permission(Permission.EXECUTION_READ)),
    repo: ExecutionRepository = Depends(get_execution_repository),
) -> ExecutionRead:
    """Return the latest snapshot for the given execution."""
    try:
        state = await repo.get(execution_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="execution not found") from None
    return _read(state, request=request, user=user)


@router.post("/{execution_id}/cancel", status_code=status.HTTP_202_ACCEPTED)
async def cancel_execution(
    execution_id: ExecutionId,
    request: Request,
    _: User = Depends(require_permission(Permission.WORKFLOW_EXECUTE)),
    repo: ExecutionRepository = Depends(get_execution_repository),
    scheduler: Scheduler = Depends(get_scheduler),
) -> Response:
    """Request cancellation of a ``pending``, ``running``, or ``paused`` execution.

    A ``pending`` or ``running`` execution is cancelled durably: the request
    is recorded on the row itself (``ExecutionRepository.request_cancel``),
    which succeeds while a job claimed but never acknowledged, or claimed by
    a worker that has since died, can still see it -- a cancel is no longer
    unfulfillable just because this process does not currently hold the job's
    claim. ``scheduler.cancel`` is still attempted afterwards as a fast path,
    for the case where this process *is* the worker running it, but the
    response does not depend on whether that fast path hit: the durable
    request is what makes the ``202`` true.

    A ``paused`` execution has no worker to ask, cooperatively or otherwise:
    it suspended itself at a ``core.wait`` node and is sitting in storage
    waiting for a resume. That case is handled entirely here, by the same
    compare-and-swap the resume route uses to fence itself -- ``PAUSED`` ->
    ``CANCELLED`` on the row -- so a resume racing this cancel loses the CAS
    and answers ``409 not_paused`` instead of running.
    """
    try:
        state = await repo.get(execution_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="execution not found") from None
    if state.status in _TERMINAL_EXECUTION_STATUSES:
        raise HTTPException(status_code=409, detail="execution is already finished")
    if state.status is ExecutionStatus.PAUSED:
        if not await repo.transition(
            execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.CANCELLED
        ):
            # Lost the race to a concurrent cancel or resume; the row is no
            # longer paused, so this request answers the same as it would if
            # it had arrived a moment later.
            raise HTTPException(status_code=409, detail="execution is already finished")
        await _cancel_paused_checkpoint(request, execution_id)
        await request.app.state.bus.publish(
            ExecutionEvent(
                kind=KIND_EXECUTION_CANCELLED,
                execution_id=execution_id,
                workflow_id=state.workflow_id,
            )
        )
        return Response(status_code=status.HTTP_202_ACCEPTED)
    if not await repo.request_cancel(execution_id):
        # Lost the race: the row moved to a terminal or paused status between
        # the read above and here, so this request answers the same as it
        # would if it had arrived a moment later.
        raise HTTPException(status_code=409, detail="execution is already finished")
    # Best-effort fast path: if this process happens to be the worker running
    # the job right now, ask it to stop cooperatively too, so an in-flight
    # attempt aborts immediately instead of waiting for the next durable-flag
    # check. The response never depends on this succeeding -- the durable
    # request above is already accepted.
    await scheduler.cancel(execution_id)
    return Response(status_code=status.HTTP_202_ACCEPTED)


async def _cancel_paused_checkpoint(request: Request, execution_id: ExecutionId) -> None:
    """Best-effort: mark the checkpoint's waiting node ``CANCELLED`` too.

    The executions row (just moved by the compare-and-swap above) is already
    the fencing truth for any future resume or cancel of this execution, so a
    missing or unreadable checkpoint changes nothing about the outcome of
    *this* request -- it would only leave a later direct reader of the
    checkpoint looking at a stale ``PAUSED``/``WAITING`` snapshot instead of
    the ``CANCELLED`` one.
    """
    checkpoints = getattr(request.app.state, "checkpoints", None)
    if checkpoints is None:
        return
    try:
        checkpoint = await checkpoints.get(execution_id)
    except (KeyError, CheckpointError):
        return
    try:
        cancelled_state = checkpoint.state.transition(ExecutionStatus.CANCELLED)
        waiting_node_id = checkpoint.state.waiting_node_id
        if waiting_node_id is not None:
            cancelled_state = cancelled_state.with_node(
                checkpoint.state.nodes[waiting_node_id].cancel()
            )
    except InvalidTransitionError:
        return
    # The envelope's own `schedule_sequence` can lag the store's ordering
    # mark: `mark_sequence` bumps the mark on every published event between
    # full checkpoint saves, while the envelope itself is only rewritten at
    # batch boundaries. Writing this status/node update back with the
    # envelope's stale value would move the mark backwards and be refused by
    # both checkpoint stores -- this save makes no claim about how much of
    # the run has been observed, so it carries the current floor forward
    # instead of the envelope's possibly-older one.
    floor = await checkpoints.ordering_floor(execution_id)
    if cancelled_state.schedule_sequence < floor:
        cancelled_state = replace(cancelled_state, schedule_sequence=floor)
    await checkpoints.save(replace(checkpoint, state=cancelled_state))


def _waiting_node_config(state: ExecutionState) -> Mapping[str, object]:
    """Return the ``core.wait`` node's config from the run's own snapshot.

    ``workflow_snapshot`` is the exact compiled definition this run executed
    against (see ``Scheduler._workflow_snapshot``), so this is the same config
    the node itself suspended with -- not the workflow's current, possibly
    since-edited, definition.
    """
    waiting_node_id = state.waiting_node_id
    if waiting_node_id is None:
        return {}
    nodes = state.workflow_snapshot.get("nodes")
    if not isinstance(nodes, Sequence) or isinstance(nodes, (str, bytes)):
        return {}
    for node in nodes:
        if isinstance(node, Mapping) and node.get("id") == str(waiting_node_id):
            config = node.get("config")
            return config if isinstance(config, Mapping) else {}
    return {}


def _resume_form_action_url(request: Request, execution_id: ExecutionId) -> str:
    return f"{str(request.base_url).rstrip('/')}/executions/{execution_id}/resume"


def _workflow_name(state: ExecutionState) -> str:
    name = state.workflow_snapshot.get("name")
    return str(name) if isinstance(name, str) and name else "Workflow"


async def _resume_rate_limit_or_none(
    request: Request, limiter: RateLimiter, audit: AuditService
) -> HTTPException | None:
    """Check the shared unauthenticated-resume rate limit budget.

    Returns the ``429`` to raise, or ``None`` when the request is within
    budget. Shared by the POST token path and the GET form -- both are
    endpoints a caller without platform credentials can reach.
    """
    client = request.client
    key = client.host if client is not None else "unknown"
    if await limiter.allow(
        key, limit=RESUME_TOKEN_RATE_LIMIT, window_seconds=RESUME_TOKEN_RATE_WINDOW_SECONDS
    ):
        return None
    await audit.record(
        action=AuditAction.RATE_LIMITED,
        resource_type="endpoint",
        actor_id=None,
        resource_id=request.url.path,
        outcome=AuditOutcome.DENIED,
        detail={"key": key},
    )
    return HTTPException(
        status_code=429,
        detail="rate limit exceeded",
        headers={"Retry-After": str(int(RESUME_TOKEN_RATE_WINDOW_SECONDS))},
    )


@router.get("/{execution_id}/resume")
async def resume_form(
    execution_id: ExecutionId,
    request: Request,
    token: str | None = None,
    repo: ExecutionRepository = Depends(get_execution_repository),
    limiter: RateLimiter = Depends(get_rate_limiter),
    audit: AuditService = Depends(get_audit_service),
) -> Response:
    """Render the resume form for a caller without a platform login.

    Unauthenticated by design -- there is no ``Authorization: Bearer`` path
    here at all, unlike the POST route: this is exactly the link an operator
    without platform credentials opens, mirroring n8n's Wait node "form
    submitted" resume mode. Shares the POST token path's rate-limit budget and
    its single-use ``resume_token`` check; a wrong or missing token, or an
    execution that is not (or no longer) ``paused``, gets a plain HTML page
    rather than the form.
    """
    try:
        state = await repo.get(execution_id)
    except KeyError:
        return HTMLResponse(
            render_message(workflow_name="FlowOS", message="Execution not found."),
            status_code=404,
        )

    workflow_name = _workflow_name(state)

    rate_limited = await _resume_rate_limit_or_none(request, limiter, audit)
    if rate_limited is not None:
        return HTMLResponse(
            render_message(workflow_name=workflow_name, message="Too many requests."),
            status_code=429,
            headers=rate_limited.headers,
        )

    stored_token = state.resume_token if state.status is ExecutionStatus.PAUSED else None
    if stored_token is None or token is None or not hmac.compare_digest(token, stored_token):
        return HTMLResponse(
            render_message(
                workflow_name=workflow_name,
                message="This link is invalid or has expired.",
            ),
            status_code=401,
        )

    if state.status is not ExecutionStatus.PAUSED:
        return HTMLResponse(
            render_message(workflow_name=workflow_name, message="This run has already continued."),
            status_code=409,
        )

    config = _waiting_node_config(state)
    reason = config.get("reason")
    form = config.get("form")
    html = render_form(
        workflow_name=workflow_name,
        reason=reason if isinstance(reason, str) else None,
        form=form if isinstance(form, Mapping) else None,
        action_url=_resume_form_action_url(request, execution_id),
        token=token,
    )
    return HTMLResponse(html, status_code=200)


@router.post("/{execution_id}/resume")
async def resume_execution(
    execution_id: ExecutionId,
    request: Request,
    bearer_token: str | None = Depends(_optional_bearer),
    resume_token: str | None = Header(default=None, alias=RESUME_TOKEN_HEADER),
    repo: ExecutionRepository = Depends(get_execution_repository),
    scheduler: Scheduler = Depends(get_scheduler),
    auth: AuthService = Depends(get_auth_service),
    limiter: RateLimiter = Depends(get_rate_limiter),
    audit: AuditService = Depends(get_audit_service),
) -> Response:
    """Resume a paused execution with an external decision payload.

    The execution must currently be ``paused`` -- reached only by a node
    (``core.wait``) suspending itself. ``payload`` becomes that node's output,
    and the run continues downstream from there.

    Two ways in, mirroring n8n's Wait node letting an operator without a
    platform login resume a run:

    * An ``Authorization: Bearer`` JWT, checked exactly like every other
      route here (the same ``WORKFLOW_EXECUTE`` permission as triggering a
      run, since resuming continues one).
    * With no ``Authorization`` header at all, the single-use
      ``X-FlowOS-Resume-Token`` minted when the run paused (see
      ``ExecutionState.resume_token``), compared in constant time. A wrong or
      missing token this way is ``401``, and this path is rate limited like
      the webhook route -- both are endpoints a caller without platform
      credentials can reach.

    A JSON client posts ``application/json`` with ``{"payload": {...}}``
    (defaults to ``{}``) and gets the JSON contract below, unchanged. A
    browser submitting the form rendered by ``GET .../resume`` instead posts
    ``application/x-www-form-urlencoded`` -- ``token`` travels as a hidden
    field rather than the header, the wait node's ``form`` config says how to
    coerce each posted field into the payload, a required field left blank
    re-renders the form with ``422`` instead of resuming, and success renders
    a plain "thanks" page (``200``) instead of the JSON body.

    A resume is accepted only while the stored status is ``paused`` at request
    time: an execution that has already finished, is still running, or has
    already been resumed is refused with ``409 not_paused`` rather than being
    silently re-applied. This is a read-your-writes check, not a durable lock
    -- see the cancellation race documented in
    [failure semantics §9](../../docs/failure-semantics.md).
    """
    try:
        state = await repo.get(execution_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="execution not found") from None

    content_type = request.headers.get("content-type", "").split(";")[0].strip().lower()
    is_form = content_type == "application/x-www-form-urlencoded"
    form_fields: dict[str, str] = {}
    payload: dict[str, object] = {}
    if is_form:
        posted = await request.form()
        form_fields = {key: str(value) for key, value in posted.items()}
    else:
        raw = await request.body()
        if raw:
            try:
                parsed = json.loads(raw)
            except ValueError:
                raise HTTPException(status_code=422, detail="invalid JSON body") from None
            try:
                payload = ResumeExecutionRequest.model_validate(parsed).payload
            except ValidationError as exc:
                raise HTTPException(status_code=422, detail=exc.errors()) from None

    if bearer_token is not None:
        try:
            user = await auth.user_from_token(bearer_token)
        except AuthenticationError:
            raise HTTPException(
                status_code=401,
                detail="invalid or expired token",
                headers={"WWW-Authenticate": "Bearer"},
            ) from None
        if not user.has_permission(Permission.WORKFLOW_EXECUTE):
            await audit.record(
                action=AuditAction.ACCESS_DENIED,
                resource_type="permission",
                actor_id=user.id,
                resource_id=Permission.WORKFLOW_EXECUTE.value,
                outcome=AuditOutcome.DENIED,
            )
            raise HTTPException(
                status_code=403,
                detail=f"missing permission: {Permission.WORKFLOW_EXECUTE.value}",
            )
    else:
        if is_form:
            resume_token = form_fields.get("token")
        rate_limited = await _resume_rate_limit_or_none(request, limiter, audit)
        if rate_limited is not None:
            raise rate_limited
        stored_token = state.resume_token if state.status is ExecutionStatus.PAUSED else None
        if (
            stored_token is None
            or resume_token is None
            or not hmac.compare_digest(resume_token, stored_token)
        ):
            raise HTTPException(status_code=401, detail="invalid resume token")

    if state.status is not ExecutionStatus.PAUSED:
        raise HTTPException(
            status_code=409,
            detail={"code": "not_paused", "message": "execution is not paused"},
        )

    if is_form:
        config = _waiting_node_config(state)
        form = config.get("form")
        form = form if isinstance(form, Mapping) else None
        payload, errors, display_values = coerce_form_payload(form, form_fields)
        if errors:
            reason = config.get("reason")
            html = render_form(
                workflow_name=_workflow_name(state),
                reason=reason if isinstance(reason, str) else None,
                form=form,
                action_url=_resume_form_action_url(request, execution_id),
                token=resume_token or "",
                errors=errors,
                values=display_values,
            )
            return HTMLResponse(html, status_code=422)

    # Claim the row before enqueueing: two concurrent POSTs both read PAUSED
    # above, but the compare-and-swap admits only one to PENDING. The loser
    # gets 409 here instead of a second job silently applying the payload a
    # second time once both jobs are eventually claimed.
    if not await repo.transition(
        execution_id, expected=ExecutionStatus.PAUSED, to=ExecutionStatus.PENDING
    ):
        raise HTTPException(
            status_code=409,
            detail={"code": "not_paused", "message": "execution is not paused"},
        )
    job_id = await scheduler.submit(
        workflow_id=state.workflow_id,
        payload=payload,
        trigger="resume",
        resume_from=execution_id,
    )
    if is_form:
        html = render_message(
            workflow_name=_workflow_name(state),
            message="Thanks, the workflow continues.",
        )
        return HTMLResponse(html, status_code=200)
    return JSONResponse(
        status_code=202,
        content=ResumeExecutionResponse(execution_id=execution_id, job_id=job_id).model_dump(
            mode="json"
        ),
    )


def _read(state: ExecutionState, *, request: Request, user: User) -> ExecutionRead:
    error = None
    if state.error is not None:
        error = ErrorRead(
            kind=state.error.kind.value,
            message=state.error.message,
            node_id=state.error.node_id,
            attempt=state.error.attempt,
        )
    payload = safe_debug_value(dict(state.inputs))
    resume_token = None
    resume_url = None
    resume_form_url = None
    # The token is a bearer credential: it is shown only while it can still
    # be used (status paused) and only to a caller who could resume the run
    # anyway with a JWT (the execute permission), never to a read-only
    # viewer -- EXECUTION_READ alone must not leak a credential that skips
    # authentication entirely.
    if state.status is ExecutionStatus.PAUSED and user.has_permission(Permission.WORKFLOW_EXECUTE):
        resume_token = state.resume_token
        resume_url = f"{str(request.base_url).rstrip('/')}/executions/{state.execution_id}/resume"
        resume_form_url = f"{resume_url}?token={resume_token}"
    return ExecutionRead(
        execution_id=state.execution_id,
        workflow_id=state.workflow_id,
        workflow_version=state.workflow_version,
        workflow_snapshot=workflow_snapshot_data(state.workflow_snapshot),
        status=state.status.value,
        started_at=state.started_at,
        finished_at=state.finished_at,
        error=error,
        trigger=state.trigger,
        payload=payload if isinstance(payload, dict) else {},
        resume_token=resume_token,
        resume_url=resume_url,
        resume_form_url=resume_form_url,
        resume_deadline=(state.resume_deadline if state.status is ExecutionStatus.PAUSED else None),
        cancel_requested_at=state.cancel_requested_at,
        parent_execution_id=state.parent_execution_id,
    )
