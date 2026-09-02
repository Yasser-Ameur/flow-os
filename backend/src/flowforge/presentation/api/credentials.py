"""Credential CRUD endpoints.

Credentials hold secret material. Plaintext payloads are accepted on create
only; every response is masked via
:func:`flowforge.domain.credentials.mask` so secret values never cross the
API boundary.
"""

from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, status

from flowforge.application.audit import AuditService
from flowforge.application.ports import CredentialRepository
from flowforge.domain.audit import AuditAction
from flowforge.domain.credentials import Credential, CredentialType, mask
from flowforge.domain.identity import Permission, User
from flowforge.domain.ids import CredentialId
from flowforge.presentation.api.dependencies import (
    get_audit_service,
    get_credential_repository,
    require_permission,
)
from flowforge.presentation.api.schemas import (
    CredentialCreate,
    CredentialRead,
    CredentialSummary,
)

router = APIRouter(prefix="/credentials", tags=["credentials"])


@router.get("", response_model=list[CredentialSummary])
async def list_credentials(
    _: User = Depends(require_permission(Permission.CREDENTIAL_READ)),
    repo: CredentialRepository = Depends(get_credential_repository),
) -> list[CredentialSummary]:
    """List stored credentials (masked, no secret values)."""
    return [
        CredentialSummary(
            credential_id=credential.credential_id,
            name=credential.name,
            credential_type=credential.credential_type.value,
        )
        for credential in await repo.list()
    ]


@router.post(
    "",
    response_model=CredentialRead,
    status_code=status.HTTP_201_CREATED,
)
async def create_credential(
    body: CredentialCreate,
    current_user: User = Depends(require_permission(Permission.CREDENTIAL_WRITE)),
    repo: CredentialRepository = Depends(get_credential_repository),
    audit: AuditService = Depends(get_audit_service),
) -> CredentialRead:
    """Store a new credential, returning only its masked payload."""
    credential = Credential(
        credential_id=CredentialId(uuid4()),
        name=body.name,
        credential_type=body.credential_type,
        payload=body.payload,
    )
    await repo.save(credential)
    await audit.record(
        action=AuditAction.CREDENTIAL_CREATE,
        resource_type="credential",
        actor_id=current_user.id,
        resource_id=str(credential.credential_id),
        detail={"name": credential.name},
    )
    return _read(credential)


@router.get("/{credential_id}", response_model=CredentialRead)
async def get_credential(
    credential_id: CredentialId,
    _: User = Depends(require_permission(Permission.CREDENTIAL_READ)),
    repo: CredentialRepository = Depends(get_credential_repository),
) -> CredentialRead:
    """Return the credential with the given id (masked payload)."""
    try:
        credential = await repo.get(credential_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="credential not found") from None
    return _read(credential)


@router.delete("/{credential_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_credential(
    credential_id: CredentialId,
    current_user: User = Depends(require_permission(Permission.CREDENTIAL_WRITE)),
    repo: CredentialRepository = Depends(get_credential_repository),
    audit: AuditService = Depends(get_audit_service),
) -> None:
    """Delete the credential with the given id."""
    try:
        await repo.delete(credential_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="credential not found") from None
    await audit.record(
        action=AuditAction.CREDENTIAL_DELETE,
        resource_type="credential",
        actor_id=current_user.id,
        resource_id=str(credential_id),
    )


def _read(credential: Credential) -> CredentialRead:
    connected = None
    if credential.credential_type is CredentialType.OAUTH2_AUTHORIZATION_CODE:
        connected = "access_token" in credential.payload
    return CredentialRead(
        credential_id=credential.credential_id,
        name=credential.name,
        credential_type=credential.credential_type.value,
        payload=mask(credential.payload),
        created_at=credential.created_at,
        updated_at=credential.updated_at,
        connected=connected,
    )
