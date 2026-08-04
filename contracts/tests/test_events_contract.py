"""Tests for structured plugin events."""

from __future__ import annotations

import pytest

from flowforge_contracts.events import EventKind, EventSeverity, PluginEvent, Progress


class TestPluginEvent:
    def test_defaults(self) -> None:
        event = PluginEvent(type=EventKind.LOG)
        assert event.severity is EventSeverity.INFO
        assert event.message == ""
        assert event.execution_id is None
        assert event.category is None
        assert event.details == {}
        assert event.extra == {}

    def test_round_trip(self) -> None:
        event = PluginEvent(
            type=EventKind.PROGRESS,
            severity=EventSeverity.WARNING,
            message="halfway",
            execution_id="e1",
            category="search",
            details={"done": 5},
            extra={"new_field": 1},
        )
        restored = PluginEvent.from_mapping(event.to_mapping())
        assert restored == event
        assert restored.extra == {"new_field": 1}

    def test_round_trip_minimal(self) -> None:
        event = PluginEvent(type=EventKind.ERROR)
        assert PluginEvent.from_mapping(event.to_mapping()) == event

    def test_too_long_message_rejected(self) -> None:
        with pytest.raises(ValueError, match="message"):
            PluginEvent(type=EventKind.LOG, message="x" * 4097)

    def test_too_long_category_rejected(self) -> None:
        with pytest.raises(ValueError, match="category"):
            PluginEvent(type=EventKind.LOG, category="x" * 4097)

    def test_from_mapping_rejects_bad_severity(self) -> None:
        with pytest.raises(ValueError, match="EventSeverity"):
            PluginEvent.from_mapping({"type": "log", "severity": "urgent"})

    def test_unknown_type_rejected(self) -> None:
        with pytest.raises(ValueError, match="EventKind"):
            PluginEvent.from_mapping({"type": "something_new"})

    def test_details_frozen(self) -> None:
        event = PluginEvent(type=EventKind.LOG, details={"a": 1})
        with pytest.raises(TypeError):
            event.details["a"] = 2  # type: ignore[index]

    def test_known_fields_win_over_extra(self) -> None:
        event = PluginEvent(type=EventKind.LOG)
        mapping = dict(event.to_mapping())
        mapping["type"] = "error"
        mapping["message"] = "new"
        restored = PluginEvent.from_mapping(mapping)
        assert restored.type is EventKind.ERROR
        assert restored.message == "new"


class TestProgress:
    def test_negative_work_done_rejected(self) -> None:
        with pytest.raises(ValueError, match="work_done"):
            Progress(work_done=-1)

    def test_negative_work_total_rejected(self) -> None:
        with pytest.raises(ValueError, match="work_total"):
            Progress(work_done=1, work_total=-1)

    def test_percent_out_of_range_rejected(self) -> None:
        with pytest.raises(ValueError, match="percent"):
            Progress(percent=101.0)
        with pytest.raises(ValueError, match="percent"):
            Progress(percent=-0.5)

    def test_computed_percent_prefers_explicit(self) -> None:
        progress = Progress(work_done=5, work_total=10, percent=42.0)
        assert progress.computed_percent == 42.0

    def test_computed_percent_derived(self) -> None:
        progress = Progress(work_done=5, work_total=10)
        assert progress.computed_percent == 50.0

    def test_computed_percent_indeterminate(self) -> None:
        assert Progress(work_done=3).computed_percent is None

    def test_round_trip(self) -> None:
        progress = Progress(work_done=5, work_total=10, unit="queries", percent=50.0)
        assert Progress.from_mapping(progress.to_mapping()) == progress

    def test_round_trip_minimal(self) -> None:
        progress = Progress()
        assert Progress.from_mapping(progress.to_mapping()) == progress

    def test_from_mapping_rejects_bool_percent(self) -> None:
        with pytest.raises(ValueError, match="percent"):
            Progress.from_mapping({"percent": True})

    def test_from_mapping_rejects_string_percent(self) -> None:
        with pytest.raises(ValueError, match="percent"):
            Progress.from_mapping({"percent": "50"})

    def test_round_trip_drops_optional_fields(self) -> None:
        progress = Progress(work_done=1)
        mapping = progress.to_mapping()
        assert mapping == {"work_done": 1}
