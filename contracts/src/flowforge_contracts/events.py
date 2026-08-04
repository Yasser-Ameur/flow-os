"""Structured event types plugins emit as notifications.

Plugin work is asynchronous: a long-running capability (a distributed search,
a training run) makes progress over time. Instead of logging free-form text,
plugins emit typed :class:`PluginEvent` objects so the host can persist,
route, and react to them. The ``type`` field is a stable discriminator drawn
from :class:`EventKind`; unknown values are rejected as contract violations
so a host never misroutes an event. New event *fields* round-trip through
``extra`` instead of failing, keeping older hosts able to read newer events.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING

from flowforge_contracts._wire import (
    as_int,
    as_mapping,
    as_str,
    freeze_mapping,
    strenum_from_wire,
    to_wire,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

#: Max length enforced for ``category`` and message strings, to bound memory.
_MAX_STRING_LENGTH = 4096


class EventSeverity(StrEnum):
    """Severity of a plugin event."""

    DEBUG = "debug"
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"


class EventKind(StrEnum):
    """Stable type discriminator for plugin events."""

    LOG = "log"
    PROGRESS = "progress"
    ERROR = "error"
    WARNING = "warning"
    COMPLETED = "completed"


def _as_bounded_str(value: object, *, field: str, default: str = "") -> str:
    text = as_str(value, field=field) or default
    if len(text) > _MAX_STRING_LENGTH:
        raise ValueError(f"{field} exceeds {_MAX_STRING_LENGTH} characters")
    return text


@dataclass(frozen=True, slots=True)
class PluginEvent:
    """A single structured event emitted by a plugin during execution.

    Attributes:
        type: The stable event type discriminator.
        severity: Severity for log-style events.
        message: Human-readable detail, when present.
        execution_id: The execution this event belongs to, when known.
        category: Free-form category (for example ``"search"``) for grouping.
        details: Machine-readable payload describing the event.
        extra: Forward-compat fields published by newer plugin versions.
    """

    type: EventKind
    severity: EventSeverity = EventSeverity.INFO
    message: str = ""
    execution_id: str | None = None
    category: str | None = None
    details: Mapping[str, object] = field(default_factory=dict)
    extra: Mapping[str, object] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "message", _as_bounded_str(self.message, field="message"))
        object.__setattr__(
            self, "category", _as_bounded_str(self.category or "", field="category") or None
        )
        object.__setattr__(self, "details", freeze_mapping(self.details))
        object.__setattr__(self, "extra", freeze_mapping(self.extra))

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        data: dict[str, object] = dict(self.extra)
        data.update(
            {
                "type": self.type.value,
                "severity": self.severity.value,
                "message": self.message,
            }
        )
        if self.execution_id is not None:
            data["execution_id"] = self.execution_id
        if self.category is not None:
            data["category"] = self.category
        if self.details:
            data["details"] = to_wire(self.details)
        return data

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> PluginEvent:
        """Build an event from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type or is too long.
        """
        raw = dict(mapping)
        known = {"type", "severity", "message", "execution_id", "category", "details"}
        extra = {key: value for key, value in raw.items() if key not in known}
        execution_id = as_str(raw.get("execution_id"), field="execution_id")
        details = as_mapping(raw.get("details"), field="details") or {}
        return cls(
            type=strenum_from_wire(EventKind, raw.get("type", EventKind.LOG.value)),
            severity=strenum_from_wire(
                EventSeverity, raw.get("severity", EventSeverity.INFO.value)
            ),
            message=_as_bounded_str(raw.get("message"), field="message"),
            execution_id=execution_id,
            category=as_str(raw.get("category"), field="category"),
            details=details,
            extra=extra,
        )


@dataclass(frozen=True, slots=True)
class Progress:
    """Numeric progress for long-running capability work.

    Attributes:
        work_done: Units of work completed so far.
        work_total: Total units of work, when known; ``None`` means
            indeterminate.
        unit: Label for the work unit (for example ``"queries"``).
        percent: Pre-computed completion percentage, when supplied by the
            plugin; derived from the ratio otherwise.
    """

    work_done: int = 0
    work_total: int | None = None
    unit: str = ""
    percent: float | None = None

    def __post_init__(self) -> None:
        if self.work_done < 0:
            raise ValueError(f"work_done must be >= 0, got {self.work_done}")
        if self.work_total is not None and self.work_total < 0:
            raise ValueError(f"work_total must be >= 0, got {self.work_total}")
        if self.percent is not None and (self.percent < 0.0 or self.percent > 100.0):
            raise ValueError(f"percent must be within [0, 100], got {self.percent}")

    @property
    def computed_percent(self) -> float | None:
        """Return the effective completion percentage, if knowable."""
        if self.percent is not None:
            return self.percent
        if self.work_total:
            return round(self.work_done / self.work_total * 100.0, 2)
        return None

    def to_mapping(self) -> dict[str, object]:
        """Serialize to the language-neutral JSON representation."""
        data: dict[str, object] = {"work_done": self.work_done}
        if self.work_total is not None:
            data["work_total"] = self.work_total
        if self.unit:
            data["unit"] = self.unit
        if self.percent is not None:
            data["percent"] = self.percent
        return data

    @classmethod
    def from_mapping(cls, mapping: Mapping[str, object]) -> Progress:
        """Build a progress from its JSON representation.

        Raises:
            ValueError: If a field has the wrong type or is out of range.
        """
        percent = mapping.get("percent")
        if percent is not None and (
            isinstance(percent, bool) or not isinstance(percent, (int, float))
        ):
            raise ValueError(f"percent must be a number, got {type(percent).__name__}")
        return cls(
            work_done=as_int(mapping.get("work_done"), field="work_done", default=0) or 0,
            work_total=as_int(mapping.get("work_total"), field="work_total"),
            unit=as_str(mapping.get("unit"), field="unit") or "",
            percent=None if percent is None else float(percent),
        )
