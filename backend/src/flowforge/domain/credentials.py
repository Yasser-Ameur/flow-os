"""Credential value objects.

Credentials hold the secrets a workflow needs to reach external services. The
payload is secret material and must never be serialized: responses render only
masked placeholders through :func:`mask`. The store keeps the value object
intact; masking happens at the API boundary.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from types import MappingProxyType
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

    from flowforge.domain.ids import CredentialId


class CredentialType(StrEnum):
    """Kinds of stored credentials."""

    API_KEY = "api_key"
    BEARER = "bearer"
    BASIC = "basic"
    OAUTH2_CLIENT_CREDENTIALS = "oauth2_client_credentials"
    OAUTH2_AUTHORIZATION_CODE = "oauth2_authorization_code"


def mask(payload: Mapping[str, str]) -> dict[str, str]:
    """Return ``payload`` with every value replaced by a placeholder.

    The key set is preserved so callers can see which fields exist without
    leaking the secrets themselves.
    """
    return dict.fromkeys(payload, "***")


@dataclass(frozen=True, slots=True)
class Credential:
    """An immutable named secret payload.

    Attributes:
        credential_id: Stable credential identifier.
        name: Human-readable label.
        credential_type: Kind of credential the payload conforms to.
        payload: Secret key/value pairs. Immutable, never serialized.
        created_at: When the credential was stored.
        updated_at: When the credential was last replaced.
    """

    credential_id: CredentialId
    name: str
    credential_type: CredentialType
    payload: Mapping[str, str] = field(default_factory=dict)
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    updated_at: datetime = field(default_factory=lambda: datetime.now(UTC))

    def __post_init__(self) -> None:
        name = self.name.strip()
        if not name:
            raise ValueError("credential name must not be empty")
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "payload", MappingProxyType(dict(self.payload)))
