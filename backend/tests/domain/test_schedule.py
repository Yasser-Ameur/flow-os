"""Tests for the cron schedule aggregate."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import pytest

from flowforge.domain.ids import ScheduleId, WorkflowId
from flowforge.domain.schedule import Schedule


def _schedule(**overrides: object) -> Schedule:
    defaults: dict[str, object] = {
        "id": ScheduleId(uuid4()),
        "workflow_id": WorkflowId(uuid4()),
        "cron": "*/5 * * * *",
    }
    defaults.update(overrides)
    return Schedule(**defaults)  # type: ignore[arg-type]


def test_schedule_defaults() -> None:
    schedule = _schedule()

    assert schedule.timezone == "UTC"
    assert schedule.enabled is True
    assert schedule.payload == {}
    assert schedule.next_run_at is None
    assert schedule.last_run_at is None
    assert schedule.created_at.tzinfo is not None
    assert schedule.updated_at.tzinfo is not None


def test_schedule_rejects_invalid_cron() -> None:
    with pytest.raises(ValueError, match="invalid cron expression"):
        _schedule(cron="not a cron")


def test_schedule_rejects_invalid_timezone() -> None:
    with pytest.raises(ValueError, match="invalid timezone"):
        _schedule(timezone="Not/AZone")


def test_schedule_rejects_naive_datetime() -> None:
    with pytest.raises(ValueError, match="must be timezone-aware"):
        _schedule(next_run_at=datetime(2026, 1, 1))


def test_next_fire_strictly_after_and_in_utc() -> None:
    schedule = _schedule(cron="*/5 * * * *")
    after = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)

    result = schedule.next_fire(after)

    assert result == datetime(2026, 1, 1, 0, 5, tzinfo=UTC)
    assert result.tzinfo is UTC


def test_next_fire_rejects_naive_after() -> None:
    schedule = _schedule()

    with pytest.raises(ValueError, match="must be timezone-aware"):
        schedule.next_fire(datetime(2026, 1, 1))


def test_next_fire_crosses_dst_spring_forward_in_zurich() -> None:
    # Europe/Zurich moves clocks from 02:00 to 03:00 on the last Sunday of
    # March; 2026-03-29 is that day. A schedule firing at 02:30 local time has
    # no 02:30 to fire at that day, so the next occurrence must land on the
    # following day rather than skipping the whole week.
    schedule = _schedule(cron="30 2 * * *", timezone="Europe/Zurich")
    # 2026-03-29 01:00 UTC is 2026-03-29 02:00 CET, just before the gap.
    after = datetime(2026, 3, 29, 1, 0, tzinfo=UTC)

    result = schedule.next_fire(after)

    # 2026-03-30 02:30 CEST (UTC+2) is 2026-03-30 00:30 UTC.
    assert result == datetime(2026, 3, 30, 0, 30, tzinfo=UTC)


def test_next_fire_crosses_dst_fall_back_in_zurich() -> None:
    # Zurich moves clocks from 03:00 back to 02:00 on the last Sunday of
    # October; 2026-10-25 is that day, so 02:30 local time occurs twice.
    # The first occurrence after the transition boundary must still be found.
    schedule = _schedule(cron="30 2 * * *", timezone="Europe/Zurich")
    after = datetime(2026, 10, 24, 12, 0, tzinfo=UTC)

    result = schedule.next_fire(after)

    # 2026-10-25 02:30 CEST (UTC+2, first occurrence) is 2026-10-25 00:30 UTC.
    assert result == datetime(2026, 10, 25, 0, 30, tzinfo=UTC)
