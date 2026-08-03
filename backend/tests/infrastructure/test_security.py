"""Tests for the stdlib-backed password hasher and token service."""

from __future__ import annotations

import hashlib
import hmac
import json
from datetime import UTC, datetime
from uuid import uuid4

from flowforge.domain.ids import UserId
from flowforge.infrastructure import security as security_module
from flowforge.infrastructure.security import HmacTokenService, Pbkdf2PasswordHasher


def _user_id() -> UserId:
    return UserId(uuid4())


def _signed_token(secret: str, *, alg: str = "HS256", payload: dict[str, object]) -> str:
    """Build a correctly signed token for the given payload."""
    header = {"alg": alg, "typ": "JWT"}
    encoded = (
        f"{security_module._encode(json.dumps(header).encode())}."
        f"{security_module._encode(json.dumps(payload).encode())}"
    )
    signature = hmac.new(secret.encode(), encoded.encode("ascii"), hashlib.sha256).digest()
    return f"{encoded}.{security_module._encode(signature)}"


def _future_expiry() -> int:
    return int(datetime.now(UTC).timestamp()) + 100


def test_hasher_roundtrip() -> None:
    hasher = Pbkdf2PasswordHasher()
    encoded = hasher.hash("hunter2")

    assert encoded.startswith("pbkdf2$")
    assert hasher.verify("hunter2", encoded)
    assert not hasher.verify("hunter3", encoded)


def test_hasher_salts_every_hash() -> None:
    hasher = Pbkdf2PasswordHasher()

    assert hasher.hash("same") != hasher.hash("same")


def test_hasher_rejects_malformed_input() -> None:
    hasher = Pbkdf2PasswordHasher()

    assert not hasher.verify("x", "not-a-hash")
    assert not hasher.verify("x", "md5$0$AA$AA")


def test_token_roundtrip() -> None:
    service = HmacTokenService(secret="unit-test-secret")
    user_id = _user_id()

    token = service.issue(user_id=user_id)

    assert service.verify(token) == user_id


def test_token_from_wrong_secret_is_rejected() -> None:
    issuer = HmacTokenService(secret="issuer-secret")
    verifier = HmacTokenService(secret="verifier-secret")

    token = issuer.issue(user_id=_user_id())

    assert verifier.verify(token) is None


def test_token_tampered_is_rejected() -> None:
    service = HmacTokenService(secret="unit-test-secret")
    token = service.issue(user_id=_user_id())

    mangled = token[:-2] + ("A" if token[-2] != "A" else "B") + token[-1]

    assert service.verify(mangled) is None


def test_token_expired_is_rejected() -> None:
    service = HmacTokenService(secret="unit-test-secret", ttl_seconds=-1)

    token = service.issue(user_id=_user_id())

    assert service.verify(token) is None


def test_token_malformed_is_rejected() -> None:
    service = HmacTokenService(secret="unit-test-secret")

    assert service.verify("not-a-token") is None
    assert service.verify("a.b") is None
    assert service.verify("a.b.c.d") is None


def test_token_with_wrong_algorithm_is_rejected() -> None:
    payload = {"sub": str(_user_id()), "exp": _future_expiry()}
    token = _signed_token("secret", alg="none", payload=payload)

    assert HmacTokenService(secret="secret").verify(token) is None


def test_token_with_non_integer_expiry_is_rejected() -> None:
    token = _signed_token("secret", payload={"sub": str(_user_id()), "exp": "later"})

    assert HmacTokenService(secret="secret").verify(token) is None


def test_token_with_non_string_subject_is_rejected() -> None:
    token = _signed_token("secret", payload={"sub": 12345, "exp": _future_expiry()})

    assert HmacTokenService(secret="secret").verify(token) is None


def test_token_with_invalid_uuid_subject_is_rejected() -> None:
    token = _signed_token("secret", payload={"sub": "not-a-uuid", "exp": _future_expiry()})

    assert HmacTokenService(secret="secret").verify(token) is None
