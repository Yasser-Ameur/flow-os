"""Node registry endpoints."""

from fastapi import APIRouter, Depends, HTTPException

from flowforge.application.ports import NodeRegistry
from flowforge.domain.identity import Permission, User
from flowforge.presentation.api.dependencies import (
    get_node_registry,
    require_permission,
)
from flowforge.presentation.api.schemas import CredentialRequirementRead, NodeManifestRead
from flowforge_sdk import NodeManifest

router = APIRouter(prefix="/nodes", tags=["nodes"])


@router.get("", response_model=list[NodeManifestRead])
async def list_nodes(
    _: User = Depends(require_permission(Permission.SYSTEM_READ)),
    registry: NodeRegistry = Depends(get_node_registry),
) -> list[NodeManifestRead]:
    """List every registered node type and its manifest."""
    return [_read(manifest) for manifest in registry.list()]


@router.get("/{node_type}", response_model=NodeManifestRead)
async def get_node(
    node_type: str,
    _: User = Depends(require_permission(Permission.SYSTEM_READ)),
    registry: NodeRegistry = Depends(get_node_registry),
) -> NodeManifestRead:
    """Return the manifest for the given node type."""
    try:
        manifest = registry.get(node_type).manifest
    except KeyError:
        raise HTTPException(status_code=404, detail="node not found") from None
    return _read(manifest)


def _read(manifest: NodeManifest) -> NodeManifestRead:
    return NodeManifestRead(
        node_type=manifest.node_type,
        display_name=manifest.display_name,
        description=manifest.description,
        category=manifest.category,
        icon=manifest.icon,
        version=manifest.version,
        input_keys=list(manifest.input_keys),
        output_keys=list(manifest.output_keys),
        config_schema=dict(manifest.config_schema),
        required_credentials=[
            CredentialRequirementRead(
                name=requirement.name,
                credential_type=requirement.credential_type,
                purpose=requirement.purpose,
                optional=requirement.optional,
            )
            for requirement in manifest.required_credentials
        ],
    )
