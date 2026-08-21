"""Resource limits for plugins, and honest reporting of what is enforced.

Process isolation is not resource isolation. A plugin in its own process can
still exhaust memory, saturate a CPU, or flood an external API — the process
boundary bounds *node dispatch*, nothing else.

This module models limits as data plus an explicit statement of whether each
one is actually being enforced *in this environment*. That second half is the
important one. A platform that advertises a memory cap it cannot apply is
worse than one that admits it has none: an operator would size a deployment
around a guarantee that does not exist.

The split is therefore:

* :class:`ResourceLimits` — what an operator asked for.
* :class:`LimitEnforcement` — what this build, on this platform, can deliver.
* :func:`enforcement_report` — the honest answer, per limit.

Limits the runtime enforces itself (concurrency, timeouts, message size) are
enforced everywhere, because they are implemented in Python. Limits that need
the operating system (memory, CPU) are reported as unenforced until a deploy
layer supplies them; the abstraction leaves room for cgroups, containers, or
an orchestrator without any of that leaking into the runtime.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from enum import StrEnum


class Enforcement(StrEnum):
    """Whether a requested limit is actually applied."""

    ENFORCED = "enforced"
    """The runtime applies this limit itself."""

    DELEGATED = "delegated"
    """The limit is meaningful only if the deployment applies it.

    Used for controls FlowOS cannot implement portably — a memory cap needs
    cgroups, a job object, or a container runtime. Reported so an operator
    knows to configure it there rather than assuming FlowOS did.
    """

    UNSET = "unset"
    """No limit was requested, so nothing is applied."""


@dataclass(frozen=True, slots=True)
class ResourceLimits:
    """Bounds an operator places on a single plugin.

    Every field is optional; ``None`` means "no limit". Defaults are chosen so
    an unconfigured deployment is still bounded on the axes that can actually
    run a worker out of resources — concurrency and message size — while
    leaving policy decisions (timeouts, memory) to the operator.

    Attributes:
        max_concurrent_executions: In-flight executions allowed against this
            plugin. The most valuable limit here: without it a fan-out of a
            thousand nodes becomes a thousand simultaneous requests to one
            plugin process, and the plugin, not FlowOS, decides what happens.
        execution_timeout_seconds: Per-request deadline applied by the host,
            independent of any node-level timeout policy.
        startup_timeout_seconds: Time allowed for spawn plus handshake.
        shutdown_timeout_seconds: Time allowed for a graceful stop before the
            process is killed.
        max_request_bytes: Largest ``execute`` request accepted.
        max_response_bytes: Largest response accepted from the plugin.
        memory_bytes: Requested memory ceiling. **Delegated** — see the module
            docstring.
        cpu_cores: Requested CPU share. **Delegated**.
    """

    max_concurrent_executions: int | None = 16
    execution_timeout_seconds: float | None = None
    startup_timeout_seconds: float | None = 30.0
    shutdown_timeout_seconds: float | None = 10.0
    max_request_bytes: int | None = 10 * 1024 * 1024
    max_response_bytes: int | None = 10 * 1024 * 1024
    memory_bytes: int | None = None
    cpu_cores: float | None = None

    def __post_init__(self) -> None:
        for name in ("max_concurrent_executions", "max_request_bytes", "max_response_bytes"):
            value = getattr(self, name)
            if value is not None and value < 1:
                raise ValueError(f"{name} must be >= 1, got {value}")
        for name in (
            "execution_timeout_seconds",
            "startup_timeout_seconds",
            "shutdown_timeout_seconds",
            "cpu_cores",
        ):
            value = getattr(self, name)
            if value is not None and (not math.isfinite(value) or value <= 0):
                raise ValueError(f"{name} must be a finite positive number, got {value}")
        if self.memory_bytes is not None and self.memory_bytes < 1:
            raise ValueError(f"memory_bytes must be >= 1, got {self.memory_bytes}")


#: Limits FlowOS applies itself, in pure Python, on every platform.
_RUNTIME_ENFORCED = frozenset(
    {
        "max_concurrent_executions",
        "execution_timeout_seconds",
        "startup_timeout_seconds",
        "shutdown_timeout_seconds",
        "max_request_bytes",
        "max_response_bytes",
    }
)

#: Limits that require the deployment layer. FlowOS records the intent and
#: says plainly that it is not the one applying it.
_DELEGATED = frozenset({"memory_bytes", "cpu_cores"})


@dataclass(frozen=True, slots=True)
class LimitEnforcement:
    """How one requested limit is actually handled.

    Attributes:
        limit: Field name on :class:`ResourceLimits`.
        value: The requested value, or ``None`` when unset.
        enforcement: Whether the runtime applies it.
        detail: Why, in terms an operator can act on.
    """

    limit: str
    value: object
    enforcement: Enforcement
    detail: str = ""


def enforcement_report(limits: ResourceLimits) -> tuple[LimitEnforcement, ...]:
    """Return, per limit, whether it is genuinely enforced.

    This is deliberately exposed through the plugin management API. "Which of
    my limits are real?" is a question an operator must be able to answer
    before a deployment, not after an incident.
    """
    report: list[LimitEnforcement] = []
    for name in (
        "max_concurrent_executions",
        "execution_timeout_seconds",
        "startup_timeout_seconds",
        "shutdown_timeout_seconds",
        "max_request_bytes",
        "max_response_bytes",
        "memory_bytes",
        "cpu_cores",
    ):
        value = getattr(limits, name)
        if value is None:
            report.append(LimitEnforcement(name, None, Enforcement.UNSET, "no limit requested"))
        elif name in _RUNTIME_ENFORCED:
            report.append(
                LimitEnforcement(name, value, Enforcement.ENFORCED, "applied by the runtime")
            )
        else:
            report.append(
                LimitEnforcement(
                    name,
                    value,
                    Enforcement.DELEGATED,
                    "recorded only; apply it with cgroups, a container memory/CPU "
                    "limit, or your orchestrator — FlowOS cannot enforce this portably",
                )
            )
    return tuple(report)


@dataclass(frozen=True, slots=True)
class ConcurrencyLimits:
    """Bounds on how much work the engine runs at once.

    A workflow with a thousand-way fan-out otherwise creates a thousand
    concurrent tasks, each holding inputs, credentials, and a plugin request.
    That is how a worker dies: not from any single node, but from unbounded
    admission.

    Attributes:
        max_concurrent_nodes: Node attempts running simultaneously across the
            whole engine. ``None`` disables the bound, which is appropriate
            only when every node is cheap and local.
        max_concurrent_nodes_per_workflow: Additional per-execution cap, so one
            large run cannot monopolise the global budget while others starve.
    """

    max_concurrent_nodes: int | None = 64
    max_concurrent_nodes_per_workflow: int | None = None

    def __post_init__(self) -> None:
        for name in ("max_concurrent_nodes", "max_concurrent_nodes_per_workflow"):
            value = getattr(self, name)
            if value is not None and value < 1:
                raise ValueError(f"{name} must be >= 1, got {value}")


@dataclass(frozen=True, slots=True)
class PluginResourcePolicy:
    """Resource limits for every plugin, with per-capability overrides.

    Attributes:
        default: Limits applied to any capability without an override.
        overrides: Per-capability-id limits.
    """

    default: ResourceLimits = field(default_factory=ResourceLimits)
    overrides: dict[str, ResourceLimits] = field(default_factory=dict)

    def for_capability(self, capability_id: str) -> ResourceLimits:
        """Return the limits governing *capability_id*."""
        return self.overrides.get(capability_id, self.default)
