"""Tests for the authentication service."""

from __future__ import annotations

from uuid import uuid4

import pytest

from flowforge.application.auth import AuthenticationError, AuthService
from flowforge.domain.identity import Role, User
from flowforge.domain.ids import UserId
from flowforge.infrastructure.repositories import InMemoryUserRepository
from flowforge.infrastructure.security import HmacTokenService, Pbkdf2PasswordHasher


def _service() -> AuthService:
    return AuthService(
        users=InMemoryUserRepository(),
        hasher=Pbkdf2PasswordHasher(),
        tokens=HmacTokenService(secret="app-test-secret"),
    )


async def test_create_authenticate_issue_roundtrip() -> None:
    service = _service()
    user = await service.create_user(
        email="alice@example.com",
        password="s3cret-password",
        roles=[Role.VIEWER],
    )
    token = service.issue_token(user_id=user.id)

    assert user.email == "alice@example.com"
    assert user.roles == frozenset({Role.VIEWER})
    assert await service.authenticate(email="alice@example.com", password="s3cret-password") is user
    assert await service.authenticate(email="alice@example.com", password="wrong-password") is None
    assert await service.user_from_token(token) is user


async def test_authenticate_unknown_email_returns_none() -> None:
    service = _service()

    assert await service.authenticate(email="nobody@example.com", password="whatever") is None


async def test_authenticate_rejects_deactivated_account() -> None:
    users = InMemoryUserRepository()
    service = AuthService(
        users=users,
        hasher=Pbkdf2PasswordHasher(),
        tokens=HmacTokenService(secret="s"),
    )
    user = await service.create_user(email="alice@example.com", password="s3cret-password")
    inactive = User(id=user.id, email=user.email, roles=user.roles, is_active=False)
    await users.save(inactive, password_hash="unused")

    assert await service.authenticate(email="alice@example.com", password="s3cret-password") is None


async def test_create_user_rejects_short_password() -> None:
    service = _service()

    with pytest.raises(ValueError, match="at least 8"):
        await service.create_user(email="a@b.com", password="short")


async def test_create_user_rejects_duplicate_email() -> None:
    service = _service()
    await service.create_user(email="a@b.com", password="s3cret-password")

    with pytest.raises(ValueError, match="already exists"):
        await service.create_user(email="a@b.com", password="s3cret-password")


async def test_has_users_reports_empty_then_populated() -> None:
    service = _service()
    assert await service.has_users() is False

    await service.create_user(email="a@b.com", password="s3cret-password")

    assert await service.has_users() is True


async def test_user_from_token_rejects_garbage() -> None:
    service = _service()

    with pytest.raises(AuthenticationError):
        await service.user_from_token("garbage")


async def test_user_from_token_rejects_unknown_account() -> None:
    service = _service()
    token = service.issue_token(user_id=UserId(uuid4()))

    with pytest.raises(AuthenticationError, match="no longer exists"):
        await service.user_from_token(token)


async def test_user_from_token_rejects_deactivated_account() -> None:
    users = InMemoryUserRepository()
    service = AuthService(
        users=users,
        hasher=Pbkdf2PasswordHasher(),
        tokens=HmacTokenService(secret="s"),
    )
    user = await service.create_user(email="alice@example.com", password="s3cret-password")
    token = service.issue_token(user_id=user.id)
    inactive = User(id=user.id, email=user.email, roles=user.roles, is_active=False)
    await users.save(inactive, password_hash="unused")

    with pytest.raises(AuthenticationError, match="deactivated"):
        await service.user_from_token(token)
