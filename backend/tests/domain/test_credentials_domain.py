"""Tests for the credential value objects."""

from __future__ import annotations

import dataclasses
from datetime import UTC, datetime
from types import MappingProxyType
from uuid import uuid4

import pytest

from flowforge.domain.credentials import Credential, CredentialType, mask
from flowforge.domain.ids import CredentialId


def test_credential_defaults_and_types() -> None:
    credential = Credential(
        credential_id=CredentialId(uuid4()),
        name="github",
        credential_type=CredentialType.BEARER,
        payload={"token": "s3cret"},
    )

    assert credential.credential_type is CredentialType.BEARER
    assert isinstance(credential.payload, MappingProxyType)
    assert credential.payload == {"token": "s3cret"}
    assert credential.created_at <= datetime.now(UTC)
    assert credential.updated_at <= datetime.now(UTC)


def test_credential_trims_name_and_rejects_empty() -> None:
    credential = Credential(
        credential_id=CredentialId(uuid4()),
        name="  slack  ",
        credential_type=CredentialType.API_KEY,
        payload={"key": "k"},
    )

    assert credential.name == "slack"

    with pytest.raises(ValueError, match="must not be empty"):
        Credential(
            credential_id=CredentialId(uuid4()),
            name="   ",
            credential_type=CredentialType.API_KEY,
            payload={"key": "k"},
        )


def test_credential_is_frozen() -> None:
    credential = Credential(
        credential_id=CredentialId(uuid4()),
        name="github",
        credential_type=CredentialType.BASIC,
    )

    with pytest.raises(dataclasses.FrozenInstanceError):
        credential.name = "gitlab"


def test_credential_type_values() -> None:
    assert [member.value for member in CredentialType] == [
        "api_key",
        "bearer",
        "basic",
        "oauth2_client_credentials",
        "oauth2_authorization_code",
    ]


def test_mask_preserves_keys_and_hides_values() -> None:
    assert mask({"key": "s3cret", "token": "other"}) == {"key": "***", "token": "***"}
