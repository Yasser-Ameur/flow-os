"""Plugin inventory and health endpoints.

Answers the questions an operator asks about a running deployment: which
plugins are installed, at which version, what they provide, whether they are
ready, and — when they are not — when and why they failed. Per-execution
counts, failure counts, and latencies are exported as Prometheus metrics
(``flowos_plugin_executions_total``, ``flowos_plugin_execution_duration_seconds``)
rather than duplicated here.

Nothing on this surface can expose credential material: the response is built
from manifests and lifecycle state, neither of which ever holds a secret.
"""

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException

from flowforge.application.lifecycle import PluginLifecycleService
from flowforge.domain.identity import Permission, User
from flowforge.domain.plugin import PluginState
from flowforge.domain.resources import ResourceLimits, enforcement_report
from flowforge.infrastructure.plugins.registry import CapabilityRegistry
from flowforge.presentation.api.dependencies import (
    get_capability_registry,
    get_plugin_lifecycle,
    require_permission,
)
from flowforge.presentation.api.schemas import (
    PluginNodeRead,
    PluginRead,
    ResourceLimitRead,
)

router = APIRouter(prefix="/plugins", tags=["plugins"])

#: Fallback when a non-capability registry is wired and no limits exist.
_DEFAULT_LIMITS = ResourceLimits()


@router.get("", response_model=list[PluginRead])
async def list_plugins(
    _: Annotated[User, Depends(require_permission(Permission.SYSTEM_READ))],
    lifecycle: Annotated[PluginLifecycleService, Depends(get_plugin_lifecycle)],
    registry: Annotated[CapabilityRegistry | None, Depends(get_capability_registry)],
) -> list[PluginRead]:
    """List every discovered plugin with its lifecycle state and capabilities."""
    return [_read(state, lifecycle, registry) for state in lifecycle.plugins]


@router.get("/{capability_id}", response_model=PluginRead)
async def get_plugin(
    capability_id: str,
    _: Annotated[User, Depends(require_permission(Permission.SYSTEM_READ))],
    lifecycle: Annotated[PluginLifecycleService, Depends(get_plugin_lifecycle)],
    registry: Annotated[CapabilityRegistry | None, Depends(get_capability_registry)],
) -> PluginRead:
    """Return one plugin by the capability id it publishes."""
    record = lifecycle.get_by_capability(capability_id)
    if record is None:
        raise HTTPException(status_code=404, detail="plugin not found")
    return _read(record.state, lifecycle, registry)


def _read(
    state: PluginState,
    lifecycle: PluginLifecycleService,
    registry: "CapabilityRegistry | None",
) -> PluginRead:
    record = lifecycle.get_by_capability(str(state.capability_id))
    manifest = record.manifest if record is not None else None
    distribution = record.package.distribution if record is not None else ""
    # "Bound" is the operational truth: a plugin can be READY yet unbound if
    # its capability lost a node-type conflict, and an operator needs to see
    # that difference rather than a status that merely looks healthy.
    bound = registry is not None and registry.capability(str(state.capability_id)) is not None
    return PluginRead(
        plugin_id=state.plugin_id,
        capability_id=str(state.capability_id),
        display_name=state.display_name,
        distribution=distribution,
        version=manifest.version if manifest is not None else "",
        description=manifest.description if manifest is not None else "",
        runtime=manifest.supported_runtime.value if manifest is not None else "",
        status=state.status.value,
        healthy=state.can_accept_work and bound,
        bound=bound,
        error=state.error,
        discovered_at=state.discovered_at,
        initialized_at=state.initialized_at,
        ready_at=state.ready_at,
        stopped_at=state.stopped_at,
        finished_at=state.finished_at,
        active_executions=state.active_executions,
        restart_count=state.restart_count,
        consecutive_failures=state.consecutive_failures,
        last_crash_at=state.last_crash_at,
        restart_at=state.restart_at,
        # Declared, for operator review before installation. Only
        # `credentials` is enforced; see PluginPermission.
        permissions=[permission.value for permission in (manifest.permissions if manifest else ())],
        # Reported with their enforcement status so an operator never mistakes
        # a recorded limit for an applied one.
        limits=[
            ResourceLimitRead(
                limit=item.limit,
                value=item.value,
                enforcement=item.enforcement.value,
                detail=item.detail,
            )
            for item in enforcement_report(
                registry.limits_for(str(state.capability_id))
                if registry is not None
                else _DEFAULT_LIMITS
            )
        ],
        nodes=[
            PluginNodeRead(
                node_type=node.node_type,
                display_name=node.display_name,
                description=node.description,
                category=node.category,
                version=node.version,
                required_credentials=[credential.name for credential in node.required_credentials],
                effect=node.effect.value,
            )
            for node in (manifest.nodes if manifest is not None else ())
        ],
    )
