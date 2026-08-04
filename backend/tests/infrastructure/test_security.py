"""Tests for the password hashers and token services."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import uuid4

import jwt

from flowforge.domain.ids import UserId
from flowforge.infrastructure.security import (
    Argon2PasswordHasher,
    HmacTokenService,
    JwtTokenService,
    Pbkdf2PasswordHasher,
)


def _user_id() -> UserId:
    return UserId(uuid4())


def _future_expiry() -> int:
    return int(datetime.now(UTC).timestamp()) + 100


def _argon2() -> Argon2PasswordHasher:
    return Argon2PasswordHasher(time_cost=1, memory_cost=8, parallelism=1)


_SECRET = "unit-test-secret-0123456789abcdef"


def test_argon2_roundtrip() -> None:
    hasher = _argon2()

    encoded = hasher.hash("hunter2")

    assert encoded.startswith("$argon2id$")
    assert hasher.verify("hunter2", encoded)
    assert not hasher.verify("hunter3", encoded)


def test_argon2_salts_every_hash() -> None:
    hasher = _argon2()

    assert hasher.hash("same") != hasher.hash("same")


def test_argon2_verifies_legacy_pbkdf2_hash() -> None:
    encoded = Pbkdf2PasswordHasher().hash("hunter2")

    assert _argon2().verify("hunter2", encoded)
    assert not _argon2().verify("hunter3", encoded)


def test_argon2_rejects_malformed_input() -> None:
    hasher = _argon2()

    assert not hasher.verify("x", "not-a-hash")
    assert not hasher.verify("x", "$argon2id$broken")


def test_pbkdf2_roundtrip() -> None:
    hasher = Pbkdf2PasswordHasher()
    encoded = hasher.hash("hunter2")

    assert encoded.startswith("pbkdf2$")
    assert hasher.verify("hunter2", encoded)
    assert not hasher.verify("hunter3", encoded)


def test_pbkdf2_salts_every_hash() -> None:
    hasher = Pbkdf2PasswordHasher()

    assert hasher.hash("same") != hasher.hash("same")


def test_pbkdf2_rejects_malformed_input() -> None:
    hasher = Pbkdf2PasswordHasher()

    assert not hasher.verify("x", "not-a-hash")
    assert not hasher.verify("x", "md5$0$AA$AA")


def test_jwt_roundtrip() -> None:
    service = JwtTokenService(secret=_SECRET)
    user_id = _user_id()

    token = service.issue(user_id=user_id)

    assert service.verify(token) == user_id


def test_jwt_from_wrong_secret_is_rejected() -> None:
    issuer = JwtTokenService(secret="issuer-secret-0123456789abcdefgh")
    verifier = JwtTokenService(secret="verifier-secret-0123456789abcdefgh")

    token = issuer.issue(user_id=_user_id())

    assert verifier.verify(token) is None


def test_jwt_tampered_is_rejected() -> None:
    service = JwtTokenService(secret=_SECRET)
    token = service.issue(user_id=_user_id())

    mangled = token[:-2] + ("A" if token[-2] != "A" else "B") + token[-1]

    assert service.verify(mangled) is None


def test_jwt_expired_is_rejected() -> None:
    service = JwtTokenService(secret=_SECRET, ttl_seconds=-1)

    token = service.issue(user_id=_user_id())

    assert service.verify(token) is None


def test_jwt_malformed_is_rejected() -> None:
    service = JwtTokenService(secret=_SECRET)

    assert service.verify("not-a-token") is None
    assert service.verify("a.b") is None
    assert service.verify("a.b.c.d") is None


def test_jwt_with_wrong_algorithm_is_rejected() -> None:
    payload = {"sub": str(_user_id()), "exp": _future_expiry()}
    token = jwt.encode(payload, None, algorithm="none")

    assert JwtTokenService(secret=_SECRET).verify(token) is None


def test_jwt_with_missing_subject_is_rejected() -> None:
    token = jwt.encode({"exp": _future_expiry()}, _SECRET, algorithm="HS256")

    assert JwtTokenService(secret=_SECRET).verify(token) is None


def test_jwt_with_missing_expiry_is_rejected() -> None:
    token = jwt.encode({"sub": str(_user_id())}, _SECRET, algorithm="HS256")

    assert JwtTokenService(secret=_SECRET).verify(token) is None


def test_jwt_with_non_integer_expiry_is_rejected() -> None:
    token = jwt.encode({"sub": str(_user_id()), "exp": "later"}, _SECRET, algorithm="HS256")

    assert JwtTokenService(secret=_SECRET).verify(token) is None


def test_jwt_with_non_string_subject_is_rejected() -> None:
    token = jwt.encode({"sub": 12345, "exp": _future_expiry()}, _SECRET, algorithm="HS256")

    assert JwtTokenService(secret=_SECRET).verify(token) is None


def test_jwt_with_invalid_uuid_subject_is_rejected() -> None:
    token = jwt.encode({"sub": "not-a-uuid", "exp": _future_expiry()}, _SECRET, algorithm="HS256")

    assert JwtTokenService(secret=_SECRET).verify(token) is None


def test_jwt_verifies_legacy_hmac_token() -> None:
    secret = _SECRET
    user_id = _user_id()
    legacy_token = HmacTokenService(secret=secret).issue(user_id=user_id)

    assert JwtTokenService(secret=secret).verify(legacy_token) == user_id


def test_hmac_verifies_pyjwt_token() -> None:
    secret = _SECRET
    user_id = _user_id()
    token = JwtTokenService(secret=secret).issue(user_id=user_id)

    assert HmacTokenService(secret=secret).verify(token) == user_id


def test_token_roundtrip() -> None:
    service = HmacTokenService(secret=_SECRET)
    user_id = _user_id()

    token = service.issue(user_id=user_id)

    assert service.verify(token) == user_id


def test_token_from_wrong_secret_is_rejected() -> None:
    issuer = HmacTokenService(secret="issuer-secret")
    verifier = HmacTokenService(secret="verifier-secret")

    token = issuer.issue(user_id=_user_id())

    assert verifier.verify(token) is None


def test_token_tampered_is_rejected() -> None:
    service = HmacTokenService(secret=_SECRET)
    token = service.issue(user_id=_user_id())

    mangled = token[:-2] + ("A" if token[-2] != "A" else "B") + token[-1]

    assert service.verify(mangled) is None


def test_token_expired_is_rejected() -> None:
    service = HmacTokenService(secret=_SECRET, ttl_seconds=-1)

    token = service.issue(user_id=_user_id())

    assert service.verify(token) is None


def test_token_malformed_is_rejected() -> None:
    service = HmacTokenService(secret=_SECRET)

    assert service.verify("not-a-token") is None
    assert service.verify("a.b") is None
    assert service.verify("a.b.c.d") is None


def test_token_with_wrong_algorithm_is_rejected() -> None:
    token = jwt.encode({"sub": str(_user_id()), "exp": _future_expiry()}, None, algorithm="none")

    assert HmacTokenService(secret=_SECRET).verify(token) is None


def test_token_with_non_integer_expiry_is_rejected() -> None:
    token = jwt.encode({"sub": str(_user_id()), "exp": "later"}, _SECRET, algorithm="HS256")

    assert HmacTokenService(secret=_SECRET).verify(token) is None


def test_token_with_non_string_subject_is_rejected() -> None:
    token = jwt.encode({"sub": 12345, "exp": _future_expiry()}, _SECRET, algorithm="HS256")

    assert HmacTokenService(secret=_SECRET).verify(token) is None


def test_token_with_invalid_uuid_subject_is_rejected() -> None:
    token = jwt.encode({"sub": "not-a-uuid", "exp": _future_expiry()}, _SECRET, algorithm="HS256")

    assert HmacTokenService(secret=_SECRET).verify(token) is None
