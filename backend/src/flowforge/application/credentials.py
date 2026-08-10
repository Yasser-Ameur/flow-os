"""Credential resolution service.

The credential service resolves scoped credentials for nodes at execution
time. It operates exclusively through the :class:`CredentialProvider` and
:class:`SecretStore` ports — it has no knowledge of how credentials are stored,
encrypted, or retrieved.

The service enforces the principle of least privilege: a node receives only the
fields listed in its ``CredentialRequirement.scopes``. When scopes are empty,
the full credential payload is returned. When scopes are specified, only those
keys are included.

Nodes select which stored credential to use through the ``config["credential"]``
convention:

* a string names the stored credential for a node with a single requirement;
* a mapping ``{requirement_name: stored_credential_name}`` names one stored
  credential per requirement;
* absent, the requirement's own ``name`` is used as the stored credential name.

Resolved credentials are returned to the caller and injected into the node's
``NodeContext``; they are never written to checkpoints or audit records.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge.application.ports import CredentialProvider
    from flowforge_contracts.capability import CredentialRequirement


class CredentialResolutionError(Exception):
    """Raised when a credential cannot be resolved for a node."""


def credential_reference(
    requirements: Sequence[CredentialRequirement],
    config: Mapping[str, object],
) -> dict[str, str]:
    """Map each requirement to the stored credential name that satisfies it.

    Implements the ``config["credential"]`` convention: a string applies to the
    whole requirement list, a mapping names credentials per requirement name,
    and anything else falls back to the requirement's own ``name``. A blank
    string reference is treated as "no override", so a node can explicitly opt
    into the default naming with an empty value.

    Raises:
        CredentialResolutionError: If a requirement references a stored
            credential that is neither a non-blank string nor mapped.
    """
    configured = config.get("credential")
    if isinstance(configured, str):
        if not configured.strip():
            configured = None
        else:
            reference = configured.strip()
            return {requirement.name: reference for requirement in requirements}
    if isinstance(configured, Mapping):
        references: dict[str, str] = {}
        for requirement in requirements:
            selected = configured.get(requirement.name)
            if selected is None:
                references[requirement.name] = requirement.name
            elif isinstance(selected, str) and selected.strip():
                references[requirement.name] = selected.strip()
            else:
                raise CredentialResolutionError(
                    f"config 'credential' entry for requirement "
                    f"{requirement.name!r} must be a non-empty string"
                )
        return references
    if configured is not None:
        raise CredentialResolutionError(
            "config 'credential' must be a stored credential name or a mapping "
            "of requirement names to stored credential names"
        )
    return {requirement.name: requirement.name for requirement in requirements}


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
    references = {requirement.name: requirement.name for requirement in requirements}
    return await _resolve_by_reference(provider, requirements, references)


async def resolve_credentials_for_config(
    provider: CredentialProvider,
    requirements: Sequence[CredentialRequirement],
    *,
    config: Mapping[str, object],
) -> Mapping[str, Mapping[str, str]]:
    """Resolve requirements, honoring ``config["credential"]`` references.

    See :func:`credential_reference` for the convention. A node that requires
    credentials but has no way to name them (its requirements use a default
    name that no stored credential matches) fails with
    :class:`CredentialResolutionError`.
    """
    references = credential_reference(requirements, config)
    return await _resolve_by_reference(provider, requirements, references)


async def _resolve_by_reference(
    provider: CredentialProvider,
    requirements: Sequence[CredentialRequirement],
    references: Mapping[str, str],
) -> Mapping[str, Mapping[str, str]]:
    resolved: dict[str, Mapping[str, str]] = {}
    for req in requirements:
        stored_name = references[req.name]
        try:
            payload = await provider.resolve(
                stored_name, scopes=req.scopes, credential_type=req.credential_type
            )
            resolved[req.name] = payload
        except KeyError:
            if req.optional:
                continue
            raise CredentialResolutionError(
                f"required credential {req.name!r} (type={req.credential_type!r}) "
                f"is not available as {stored_name!r}"
            ) from None
    return resolved
