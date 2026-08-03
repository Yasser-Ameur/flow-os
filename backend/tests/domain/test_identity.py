"""Tests for identity and RBAC models."""

from __future__ import annotations

from uuid import uuid4

import pytest

from flowforge.domain.identity import ROLE_PERMISSIONS, Permission, Role, User, can
from flowforge.domain.ids import UserId


def _user(*, roles: set[Role] | None = None, active: bool = True) -> User:
    return User(
        id=UserId(uuid4()),
        email="alice@example.com",
        roles=frozenset(roles or set()),
        is_active=active,
    )


def test_viewer_permissions() -> None:
    assert ROLE_PERMISSIONS[Role.VIEWER] == frozenset(
        {
            Permission.WORKFLOW_READ,
            Permission.EXECUTION_READ,
            Permission.AUDIT_READ,
            Permission.SYSTEM_READ,
        }
    )


def test_operator_permissions_include_write_and_execute() -> None:
    permissions = ROLE_PERMISSIONS[Role.OPERATOR]
    assert Permission.WORKFLOW_WRITE in permissions
    assert Permission.WORKFLOW_EXECUTE in permissions
    assert Permission.CREDENTIAL_WRITE in permissions
    assert Permission.USER_MANAGE not in permissions


def test_admin_has_every_permission() -> None:
    assert ROLE_PERMISSIONS[Role.ADMIN] == frozenset(Permission)


def test_permissions_union_across_roles() -> None:
    user = _user(roles={Role.VIEWER, Role.OPERATOR})
    assert user.permissions() == ROLE_PERMISSIONS[Role.VIEWER] | ROLE_PERMISSIONS[Role.OPERATOR]


def test_user_without_roles_has_no_permissions() -> None:
    assert _user().permissions() == frozenset()


def test_has_permission() -> None:
    viewer = _user(roles={Role.VIEWER})
    assert viewer.has_permission(Permission.WORKFLOW_READ)
    assert not viewer.has_permission(Permission.WORKFLOW_WRITE)


def test_inactive_user_is_denied() -> None:
    viewer = _user(roles={Role.VIEWER}, active=False)
    assert not viewer.has_permission(Permission.WORKFLOW_READ)
    assert not viewer.has_role(Role.VIEWER)


def test_has_role() -> None:
    operator = _user(roles={Role.OPERATOR})
    assert operator.has_role(Role.OPERATOR)
    assert not operator.has_role(Role.ADMIN)


def test_can_helper_mirrors_has_permission() -> None:
    admin = _user(roles={Role.ADMIN})
    assert can(admin, Permission.USER_MANAGE)
    assert not can(_user(), Permission.USER_MANAGE)


def test_email_is_normalized() -> None:
    user = User(id=UserId(uuid4()), email="  Alice@Example.COM  ")
    assert user.email == "alice@example.com"


@pytest.mark.parametrize("email", ["", "   ", "not-an-email", "no-at-sign"])
def test_email_validation(email: str) -> None:
    with pytest.raises(ValueError, match="email"):
        User(id=UserId(uuid4()), email=email)


def test_with_roles_replaces_role_set() -> None:
    user = _user(roles={Role.VIEWER})
    updated = user.with_roles([Role.ADMIN])
    assert updated.roles == frozenset({Role.ADMIN})
    assert user.roles == frozenset({Role.VIEWER})
