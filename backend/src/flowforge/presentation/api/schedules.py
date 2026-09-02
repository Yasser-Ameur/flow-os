"""Cron schedule CRUD endpoints.

Schedules are nested under their workflow for creation and listing
(``/workflows/{workflow_id}/schedules``) and addressed directly by id for
everything else (``/schedules/{schedule_id}``), matching how the workflow
router nests executions.
"""

from dataclasses import replace
from datetime import UTC, datetime
from typing import Any, cast
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, HTTPException, Request, status
from pydantic import BaseModel, Field

from flowforge.application.ports import WorkflowRepository
from flowforge.application.schedules import ScheduleRepository
from flowforge.domain.identity import Permission, User
from flowforge.domain.ids import ScheduleId, WorkflowId
from flowforge.domain.schedule import Schedule
from flowforge.presentation.api.dependencies import get_workflow_repository, require_permission

router = APIRouter(tags=["schedules"])


class ScheduleCreate(BaseModel):
    """Request body to create a schedule."""

    cron: str
    timezone: str = "UTC"
    enabled: bool = True
    payload: dict[str, Any] = Field(default_factory=dict)


class ScheduleUpdate(BaseModel):
    """Request body to replace a schedule's definition."""

    cron: str
    timezone: str = "UTC"
    enabled: bool = True
    payload: dict[str, Any] = Field(default_factory=dict)


class ScheduleRead(BaseModel):
    """A stored schedule as returned by the API."""

    id: UUID
    workflow_id: UUID
    cron: str
    timezone: str
    enabled: bool
    payload: dict[str, Any]
    next_run_at: datetime | None
    last_run_at: datetime | None
    last_error: str | None
    last_failure_at: datetime | None
    created_at: datetime
    updated_at: datetime


def get_schedule_repository(request: Request) -> ScheduleRepository:
    """Return the configured schedule repository."""
    return cast("ScheduleRepository", request.app.state.schedules)


@router.get("/workflows/{workflow_id}/schedules", response_model=list[ScheduleRead])
async def list_schedules(
    workflow_id: WorkflowId,
    _: User = Depends(require_permission(Permission.WORKFLOW_READ)),
    workflows: WorkflowRepository = Depends(get_workflow_repository),
    repo: ScheduleRepository = Depends(get_schedule_repository),
) -> list[ScheduleRead]:
    """List every schedule attached to the given workflow."""
    try:
        await workflows.get(workflow_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="workflow not found") from None
    return [_read(schedule) for schedule in await repo.list(workflow_id=workflow_id)]


@router.post(
    "/workflows/{workflow_id}/schedules",
    response_model=ScheduleRead,
    status_code=status.HTTP_201_CREATED,
)
async def create_schedule(
    workflow_id: WorkflowId,
    body: ScheduleCreate,
    _: User = Depends(require_permission(Permission.WORKFLOW_WRITE)),
    workflows: WorkflowRepository = Depends(get_workflow_repository),
    repo: ScheduleRepository = Depends(get_schedule_repository),
) -> ScheduleRead:
    """Attach a new cron schedule to the given workflow."""
    try:
        await workflows.get(workflow_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="workflow not found") from None
    schedule = _build(workflow_id, body)
    await repo.save(schedule)
    return _read(schedule)


@router.get("/schedules/{schedule_id}", response_model=ScheduleRead)
async def get_schedule(
    schedule_id: ScheduleId,
    _: User = Depends(require_permission(Permission.WORKFLOW_READ)),
    repo: ScheduleRepository = Depends(get_schedule_repository),
) -> ScheduleRead:
    """Return the schedule with the given id."""
    try:
        schedule = await repo.get(schedule_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="schedule not found") from None
    return _read(schedule)


@router.put("/schedules/{schedule_id}", response_model=ScheduleRead)
async def update_schedule(
    schedule_id: ScheduleId,
    body: ScheduleUpdate,
    _: User = Depends(require_permission(Permission.WORKFLOW_WRITE)),
    repo: ScheduleRepository = Depends(get_schedule_repository),
) -> ScheduleRead:
    """Replace the cron, timezone, enabled flag, and payload of a schedule."""
    try:
        existing = await repo.get(schedule_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="schedule not found") from None
    updated = _build(
        existing.workflow_id, body, schedule_id=schedule_id, created_at=existing.created_at
    )
    updated = replace(
        updated,
        last_run_at=existing.last_run_at,
        last_error=existing.last_error,
        last_failure_at=existing.last_failure_at,
    )
    await repo.save(updated)
    return _read(updated)


@router.delete("/schedules/{schedule_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_schedule(
    schedule_id: ScheduleId,
    _: User = Depends(require_permission(Permission.WORKFLOW_WRITE)),
    repo: ScheduleRepository = Depends(get_schedule_repository),
) -> None:
    """Delete the schedule with the given id."""
    try:
        await repo.delete(schedule_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="schedule not found") from None


def _build(
    workflow_id: WorkflowId,
    body: ScheduleCreate | ScheduleUpdate,
    *,
    schedule_id: ScheduleId | None = None,
    created_at: datetime | None = None,
) -> Schedule:
    """Build a validated :class:`Schedule` with its next fire time computed.

    Invalid cron expressions and timezones surface as domain ``ValueError``s,
    mapped to 422 so the message reaches the caller.
    """
    now = datetime.now(UTC)
    try:
        schedule = Schedule(
            id=schedule_id if schedule_id is not None else ScheduleId(uuid4()),
            workflow_id=workflow_id,
            cron=body.cron,
            timezone=body.timezone,
            enabled=body.enabled,
            payload=body.payload,
            created_at=created_at if created_at is not None else now,
            updated_at=now,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if schedule.enabled:
        next_run_at = schedule.next_fire(now)
        schedule = replace(schedule, next_run_at=next_run_at)
    return schedule


def _read(schedule: Schedule) -> ScheduleRead:
    return ScheduleRead(
        id=schedule.id,
        workflow_id=schedule.workflow_id,
        cron=schedule.cron,
        timezone=schedule.timezone,
        enabled=schedule.enabled,
        payload=dict(schedule.payload),
        next_run_at=schedule.next_run_at,
        last_run_at=schedule.last_run_at,
        last_error=schedule.last_error,
        last_failure_at=schedule.last_failure_at,
        created_at=schedule.created_at,
        updated_at=schedule.updated_at,
    )
