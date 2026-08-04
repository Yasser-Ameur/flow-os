"""Credential resolution service.

The credential service resolves scoped credentials for nodes at execution
time. It operates exclusively through the :class:`CredentialProvider` and
:class:`SecretStore` ports — it has no knowledge of how credentials are stored,
encrypted, or retrieved.

The service enforces the principle of least privilege: a node receives only the
fields listed in its ``CredentialRequirement.scopes``. When scopes are empty,
the full credential payload is returned. When scopes are specified, only those
keys are included.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from flowforge.application.ports import CredentialProvider
    from flowforge_contracts.capability import CredentialRequirement


class CredentialResolutionError(Exception):
    """Raised when a credential cannot be resolved for a node."""


async def resolve_credentials(
    provider: CredentialProvider,
    requirements: Sequence[CredentialRequirement],
) -> Mapping[str, Mapping[str, str]]:
    """Resolve all credential requirements for a node.

    Args:
        provider: The credential provider port.
        requirements: The node's declared credential requirements.

    Returns:
        A mapping from requirement name to the scoped credential payload.
        Missing optional credentials are omitted; required credentials that
        cannot be resolved raise :class:`CredentialResolutionError`.

    Raises:
        CredentialResolutionError: If a required credential cannot be resolved.
    """
    resolved: dict[str, Mapping[str, str]] = {}
    for req in requirements:
        try:
            payload = await provider.resolve(req.name, scopes=req.scopes)
            resolved[req.name] = payload
        except KeyError:
            if req.optional:
                continue
            raise CredentialResolutionError(
                f"required credential {req.name!r} (type={req.credential_type!r}) is not available"
            ) from None
    return resolved
