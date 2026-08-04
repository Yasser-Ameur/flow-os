"""Fernet-based encryption for credential payloads at rest.

The SQL credential adapter stores each payload as a JSON envelope whose only
key is :data:`CIPHERTEXT_FIELD`, holding a Fernet token; plaintext never
reaches the database. The cipher is symmetric and keyed by a base64 Fernet key
(see ``FLOWOS_SECRET_ENCRYPTION_KEY``). Decryption fails closed with
:class:`SecretEncryptionError` when the key does not match or the ciphertext
was tampered with, so key rotation requires re-saving stored credentials.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

from cryptography.fernet import Fernet, InvalidToken

if TYPE_CHECKING:
    from collections.abc import Mapping

CIPHERTEXT_FIELD = "$ciphertext"


class SecretEncryptionError(Exception):
    """Raised when secret material cannot be encrypted or decrypted."""


class FernetSecretCipher:
    """Encrypts and decrypts credential payloads with the Fernet cipher.

    Args:
        key: A Fernet key as produced by ``cryptography.fernet.Fernet.generate_key()``.
    """

    def __init__(self, key: str) -> None:
        try:
            self._fernet = Fernet(key)
        except (TypeError, ValueError) as exc:
            raise SecretEncryptionError("invalid Fernet encryption key") from exc

    def encrypt_payload(self, payload: Mapping[str, str]) -> dict[str, str]:
        """Encrypt *payload* into a JSON envelope dict for at-rest storage."""
        plaintext = json.dumps(dict(payload), sort_keys=True).encode("utf-8")
        token = self._fernet.encrypt(plaintext)
        return {CIPHERTEXT_FIELD: token.decode("ascii")}

    def decrypt_payload(self, envelope: Mapping[str, object]) -> dict[str, str]:
        """Recover the original payload from an encrypted JSON envelope.

        Raises:
            SecretEncryptionError: If *envelope* is not an encrypted payload,
                or the ciphertext cannot be decrypted or deserialized.
        """
        token = envelope.get(CIPHERTEXT_FIELD)
        if token is None:
            raise SecretEncryptionError("credential payload is not encrypted")
        if not isinstance(token, str):
            raise SecretEncryptionError("credential payload envelope is malformed")
        try:
            plaintext = self._fernet.decrypt(token.encode("ascii"))
        except (InvalidToken, ValueError) as exc:
            raise SecretEncryptionError("credential payload cannot be decrypted") from exc
        try:
            data = json.loads(plaintext.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise SecretEncryptionError("credential payload is not valid JSON") from exc
        if not isinstance(data, dict) or not all(
            isinstance(key, str) and isinstance(value, str) for key, value in data.items()
        ):
            raise SecretEncryptionError("credential payload is not a string mapping")
        return data


__all__ = ["CIPHERTEXT_FIELD", "FernetSecretCipher", "SecretEncryptionError"]
