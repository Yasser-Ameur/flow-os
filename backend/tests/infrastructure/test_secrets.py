"""Tests for Fernet-based credential payload encryption at rest."""

from __future__ import annotations

import pytest
from cryptography.fernet import Fernet

from flowforge.infrastructure.secrets import (
    CIPHERTEXT_FIELD,
    FernetSecretCipher,
    SecretEncryptionError,
)

KEY = "4zRaDQdNzbGm8MCLEkQ0Qvq1GDA3GkXloi4p-EMvQ7M="
OTHER_KEY = "MOwZkkuCjY_7etbaVuyKQpGyp3bRJW76D2pHUvceMRA="


def test_encrypt_decrypt_roundtrip() -> None:
    cipher = FernetSecretCipher(KEY)
    payload = {"token": "s3cret", "url": "https://example.com"}

    envelope = cipher.encrypt_payload(payload)

    assert list(envelope) == [CIPHERTEXT_FIELD]
    assert cipher.decrypt_payload(envelope) == payload


def test_encryption_is_never_reproducible() -> None:
    cipher = FernetSecretCipher(KEY)

    first = cipher.encrypt_payload({"token": "x"})
    second = cipher.encrypt_payload({"token": "x"})

    assert first != second
    assert cipher.decrypt_payload(first) == {"token": "x"}
    assert cipher.decrypt_payload(second) == {"token": "x"}


def test_wrong_key_cannot_decrypt() -> None:
    envelope = FernetSecretCipher(KEY).encrypt_payload({"token": "x"})

    with pytest.raises(SecretEncryptionError):
        FernetSecretCipher(OTHER_KEY).decrypt_payload(envelope)


def test_tampered_ciphertext_cannot_decrypt() -> None:
    envelope = FernetSecretCipher(KEY).encrypt_payload({"token": "x"})
    token = envelope[CIPHERTEXT_FIELD]
    tampered = token[:-1] + ("A" if token[-1] != "A" else "B")

    with pytest.raises(SecretEncryptionError):
        FernetSecretCipher(KEY).decrypt_payload({CIPHERTEXT_FIELD: tampered})


def test_plaintext_envelope_is_rejected() -> None:
    cipher = FernetSecretCipher(KEY)

    with pytest.raises(SecretEncryptionError, match="not encrypted"):
        cipher.decrypt_payload({"token": "x"})


def test_empty_envelope_is_rejected() -> None:
    cipher = FernetSecretCipher(KEY)

    with pytest.raises(SecretEncryptionError, match="not encrypted"):
        cipher.decrypt_payload({})


def test_non_string_token_is_rejected() -> None:
    cipher = FernetSecretCipher(KEY)

    with pytest.raises(SecretEncryptionError, match="malformed"):
        cipher.decrypt_payload({CIPHERTEXT_FIELD: 123})


def test_decrypt_rejects_non_string_payload() -> None:
    fernet = Fernet(KEY)
    token = fernet.encrypt(b'{"token": 123}').decode("ascii")

    with pytest.raises(SecretEncryptionError, match="string mapping"):
        FernetSecretCipher(KEY).decrypt_payload({CIPHERTEXT_FIELD: token})


def test_invalid_key_is_rejected() -> None:
    with pytest.raises(SecretEncryptionError, match="invalid"):
        FernetSecretCipher("not-a-fernet-key")
