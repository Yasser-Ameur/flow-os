"""Password hashing and token signing built on the standard library.

* :class:`Pbkdf2PasswordHasher` stores self-describing PBKDF2-HMAC-SHA256
  hashes (``pbkdf2$<iterations>$<salt>$<digest>``).
* :class:`HmacTokenService` issues and verifies RFC 7519-style signed tokens
  (``header.payload.signature``) with HMAC-SHA256.

Both are deliberately dependency-free so the authentication slice runs
anywhere; swap them for a KMS-backed service behind the same ports when
deploying.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
from datetime import UTC, datetime
from uuid import UUID

from flowforge.domain.ids import UserId

_ALGORITHM = "HS256"


def _encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _decode(data: str) -> bytes:
    padding = "=" * (-len(data) % 4)
    return base64.urlsafe_b64decode(data + padding)


class Pbkdf2PasswordHasher:
    """PBKDF2-HMAC-SHA256 hashing with a random 128-bit salt.

    Hashing is deliberately slow (100k iterations) to resist brute force; use
    at least 8-character passwords.
    """

    _ITERATIONS = 100_000
    _HASH_NAME = "sha256"
    _SALT_BYTES = 16

    def hash(self, password: str) -> str:
        """Return a self-describing encoded hash for ``password``."""
        salt = secrets.token_bytes(self._SALT_BYTES)
        digest = hashlib.pbkdf2_hmac(
            self._HASH_NAME,
            password.encode("utf-8"),
            salt,
            self._ITERATIONS,
        )
        return f"pbkdf2${self._ITERATIONS}${_encode(salt)}${_encode(digest)}"

    def verify(self, password: str, encoded: str) -> bool:
        """Return whether ``password`` matches the encoded hash."""
        try:
            scheme, iterations, salt_b64, digest_b64 = encoded.split("$")
            if scheme != "pbkdf2":
                return False
            salt = _decode(salt_b64)
            expected = _decode(digest_b64)
            actual = hashlib.pbkdf2_hmac(
                self._HASH_NAME,
                password.encode("utf-8"),
                salt,
                int(iterations),
            )
        except (ValueError, TypeError):
            return False
        return hmac.compare_digest(actual, expected)


class HmacTokenService:
    """Issues and verifies HMAC-SHA256 signed bearer tokens.

    Args:
        secret: Key used for signing; keep it confidential and rotate it.
        ttl_seconds: Lifetime of issued tokens in seconds.
    """

    def __init__(self, *, secret: str, ttl_seconds: int = 3600) -> None:
        self._secret = secret.encode("utf-8")
        self._ttl_seconds = ttl_seconds

    def issue(self, *, user_id: UserId) -> str:
        """Return a signed token carrying ``user_id``."""
        now = int(datetime.now(UTC).timestamp())
        header = {"alg": _ALGORITHM, "typ": "JWT"}
        payload = {"sub": str(user_id), "iat": now, "exp": now + self._ttl_seconds}
        signing_input = (
            f"{_encode(json.dumps(header).encode())}.{_encode(json.dumps(payload).encode())}"
        )
        signature = hmac.new(self._secret, signing_input.encode("ascii"), hashlib.sha256).digest()
        return f"{signing_input}.{_encode(signature)}"

    def verify(self, token: str) -> UserId | None:
        """Return the token's user id, or ``None`` if invalid or expired."""
        parts = token.split(".")
        if len(parts) != 3:
            return None
        header_b64, payload_b64, signature_b64 = parts
        signing_input = f"{header_b64}.{payload_b64}"
        try:
            expected = hmac.new(
                self._secret,
                signing_input.encode("ascii"),
                hashlib.sha256,
            ).digest()
            if not hmac.compare_digest(expected, _decode(signature_b64)):
                return None
            header = json.loads(_decode(header_b64))
            payload = json.loads(_decode(payload_b64))
        except (ValueError, TypeError):
            return None
        if header.get("alg") != _ALGORITHM:
            return None
        exp = payload.get("exp")
        if not isinstance(exp, int) or exp < int(datetime.now(UTC).timestamp()):
            return None
        subject = payload.get("sub")
        if not isinstance(subject, str):
            return None
        try:
            return UserId(UUID(subject))
        except ValueError:
            return None
