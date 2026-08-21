"""Tests for resource limits and honest enforcement reporting.

The point of these types is not the numbers — it is refusing to claim a
guarantee the runtime cannot deliver. A platform that advertises a memory cap
it never applies is worse than one with no cap at all, because an operator
would size a deployment around it.
"""

from __future__ import annotations

import pytest

from flowforge.domain.resources import (
    ConcurrencyLimits,
    Enforcement,
    PluginResourcePolicy,
    ResourceLimits,
    enforcement_report,
)


class TestResourceLimits:
    def test_defaults_bound_the_axes_that_can_kill_a_worker(self) -> None:
        limits = ResourceLimits()

        assert limits.max_concurrent_executions is not None
        assert limits.max_request_bytes is not None
        assert limits.max_response_bytes is not None

    def test_defaults_leave_policy_choices_to_the_operator(self) -> None:
        """Timeouts and memory are deployment decisions, not runtime opinions."""
        limits = ResourceLimits()

        assert limits.execution_timeout_seconds is None
        assert limits.memory_bytes is None
        assert limits.cpu_cores is None

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("max_concurrent_executions", 0),
            ("max_request_bytes", 0),
            ("max_response_bytes", -1),
            ("memory_bytes", 0),
        ],
    )
    def test_non_positive_counts_are_rejected(self, field: str, value: int) -> None:
        with pytest.raises(ValueError, match=field):
            ResourceLimits(**{field: value})  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("execution_timeout_seconds", 0.0),
            ("startup_timeout_seconds", -1.0),
            ("shutdown_timeout_seconds", float("inf")),
            ("cpu_cores", 0.0),
        ],
    )
    def test_non_positive_durations_are_rejected(self, field: str, value: float) -> None:
        with pytest.raises(ValueError, match=field):
            ResourceLimits(**{field: value})  # type: ignore[arg-type]

    def test_no_limit_is_expressible(self) -> None:
        limits = ResourceLimits(max_concurrent_executions=None)
        assert limits.max_concurrent_executions is None


class TestEnforcementReport:
    def _report(self, limits: ResourceLimits) -> dict[str, Enforcement]:
        return {item.limit: item.enforcement for item in enforcement_report(limits)}

    def test_runtime_applied_limits_are_reported_as_enforced(self) -> None:
        report = self._report(ResourceLimits(execution_timeout_seconds=5.0))

        assert report["max_concurrent_executions"] is Enforcement.ENFORCED
        assert report["execution_timeout_seconds"] is Enforcement.ENFORCED
        assert report["max_request_bytes"] is Enforcement.ENFORCED

    def test_os_level_limits_are_reported_as_delegated_not_enforced(self) -> None:
        """The whole point: FlowOS must not claim a cap it does not apply."""
        report = self._report(ResourceLimits(memory_bytes=512 * 1024 * 1024, cpu_cores=1.5))

        assert report["memory_bytes"] is Enforcement.DELEGATED
        assert report["cpu_cores"] is Enforcement.DELEGATED

    def test_a_delegated_limit_says_where_to_apply_it(self) -> None:
        item = next(
            entry
            for entry in enforcement_report(ResourceLimits(memory_bytes=1024))
            if entry.limit == "memory_bytes"
        )

        assert "cgroups" in item.detail
        assert "cannot enforce" in item.detail

    def test_an_unrequested_limit_is_reported_as_unset(self) -> None:
        report = self._report(ResourceLimits())

        assert report["memory_bytes"] is Enforcement.UNSET
        assert report["execution_timeout_seconds"] is Enforcement.UNSET

    def test_every_limit_appears_exactly_once(self) -> None:
        entries = enforcement_report(ResourceLimits())
        names = [entry.limit for entry in entries]

        assert len(names) == len(set(names))
        assert set(names) == set(ResourceLimits.__slots__)


class TestConcurrencyLimits:
    def test_a_global_bound_is_on_by_default(self) -> None:
        """Unbounded fan-out is the default failure mode this prevents."""
        assert ConcurrencyLimits().max_concurrent_nodes is not None

    def test_the_bound_can_be_removed_explicitly(self) -> None:
        assert ConcurrencyLimits(max_concurrent_nodes=None).max_concurrent_nodes is None

    @pytest.mark.parametrize("field", ["max_concurrent_nodes", "max_concurrent_nodes_per_workflow"])
    def test_non_positive_bounds_are_rejected(self, field: str) -> None:
        with pytest.raises(ValueError, match=field):
            ConcurrencyLimits(**{field: 0})  # type: ignore[arg-type]


class TestPluginResourcePolicy:
    def test_a_capability_without_an_override_gets_the_default(self) -> None:
        default = ResourceLimits(max_concurrent_executions=4)
        policy = PluginResourcePolicy(default=default)

        assert policy.for_capability("anything") is default

    def test_an_override_wins_for_its_capability_only(self) -> None:
        tight = ResourceLimits(max_concurrent_executions=1)
        policy = PluginResourcePolicy(overrides={"notifly": tight})

        assert policy.for_capability("notifly") is tight
        assert policy.for_capability("pulse") is not tight
