"""Password hashing and token signing.

* :class:`Argon2PasswordHasher` stores Argon2id hashes (the recommended
  password hash) and still verifies legacy ``pbkdf2$`` hashes, enabling a
  rolling upgrade.
* :class:`Pbkdf2PasswordHasher` is the previous hasher, kept so existing
  hashes continue to verify.
* :class:`JwtTokenService` issues and verifies HS256 JSON Web Tokens through
  PyJWT.
* :class:`HmacTokenService` is the previous stdlib-only token service, kept so
  tokens issued before the PyJWT upgrade keep verifying (both produce standard
  HS256 JWTs signed with the same key).
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
from datetime import UTC, datetime
from uuid import UUID

import jwt
from argon2 import PasswordHasher as _Argon2PasswordHasher
from argon2.exceptions import Argon2Error
from jwt import InvalidTokenError

from flowforge.domain.ids import UserId

_ALGORITHM = "HS256"


def _encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _decode(data: str) -> bytes:
    padding = "=" * (-len(data) % 4)
    return base64.urlsafe_b64decode(data + padding)


class Argon2PasswordHasher:
    """Argon2id password hashing with per-hash random salts.

    Hashing is deliberately expensive (the Argon2id defaults) to resist brute
    force. ``verify`` also accepts hashes produced by :class:`Pbkdf2PasswordHasher`
    so accounts stored before the upgrade keep authenticating.

    Args:
        time_cost: Argon2 time cost (passes); raise it to increase the work
            factor. Keep the defaults in production.
        memory_cost: Argon2 memory cost in kibibytes; keep the defaults in
            production.
        parallelism: Argon2 degree of parallelism; keep the defaults in
            production.
    """

    def __init__(
        self,
        *,
        time_cost: int = 3,
        memory_cost: int = 65536,
        parallelism: int = 4,
    ) -> None:
        self._hasher = _Argon2PasswordHasher(
            time_cost=time_cost,
            memory_cost=memory_cost,
            parallelism=parallelism,
        )

    def hash(self, password: str) -> str:
        """Return an encoded Argon2id hash for ``password``."""
        return self._hasher.hash(password)

    def verify(self, password: str, encoded: str) -> bool:
        """Return whether ``password`` matches the encoded hash.

        Legacy ``pbkdf2$`` hashes are verified through
        :class:`Pbkdf2PasswordHasher`; malformed or unverifiable hashes return
        ``False``.
        """
        if encoded.startswith("pbkdf2$"):
            return Pbkdf2PasswordHasher().verify(password, encoded)
        try:
            return self._hasher.verify(encoded, password)
        except (Argon2Error, TypeError, ValueError):
            return False


class Pbkdf2PasswordHasher:
    """PBKDF2-HMAC-SHA256 hashing with a random 128-bit salt.

    Compatibility: retained so hashes stored before the Argon2 upgrade keep
    verifying; new hashes should use :class:`Argon2PasswordHasher`.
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


class JwtTokenService:
    """Issues and verifies HS256 JSON Web Tokens through PyJWT.

    Args:
        secret: Key used for signing; keep it confidential and rotate it.
        ttl_seconds: Lifetime of issued tokens in seconds.
    """

    def __init__(self, *, secret: str, ttl_seconds: int = 3600) -> None:
        self._secret = secret
        self._ttl_seconds = ttl_seconds

    def issue(self, *, user_id: UserId) -> str:
        """Return a signed token carrying ``user_id``."""
        now = int(datetime.now(UTC).timestamp())
        payload = {"sub": str(user_id), "iat": now, "exp": now + self._ttl_seconds}
        return jwt.encode(payload, self._secret, algorithm=_ALGORITHM)

    def verify(self, token: str) -> UserId | None:
        """Return the token's user id, or ``None`` if invalid or expired.

        The algorithm is allow-listed to ``HS256`` (rejecting ``none`` and
        other algorithms), and both ``exp`` and ``sub`` are required claims.
        Tokens issued by the legacy :class:`HmacTokenService` with the same
        secret verify here because both produce standard HS256 JWTs.
        """
        try:
            payload = jwt.decode(
                token,
                self._secret,
                algorithms=[_ALGORITHM],
                options={"require": ["exp", "sub"]},
            )
        except InvalidTokenError:
            return None
        subject = payload.get("sub")
        if not isinstance(subject, str):
            return None
        try:
            return UserId(UUID(subject))
        except ValueError:
            return None


class HmacTokenService:
    """Issues and verifies HMAC-SHA256 signed bearer tokens.

    Compatibility: retained so tokens issued before the PyJWT upgrade keep
    verifying; new tokens should use :class:`JwtTokenService`. Both produce
    standard HS256 JWTs signed with the same key.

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
