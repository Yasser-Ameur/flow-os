"""Identity and role-based access control models.

Roles and permissions are closed enums; the mapping from roles to permissions
is a module constant so it can be audited in one place. :class:`User` is an
immutable value object and its authorization helpers are pure functions of the
user's current state.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable

    from flowforge.domain.ids import UserId


class Permission(StrEnum):
    """Granular capabilities that can be granted through roles."""

    WORKFLOW_READ = "workflow.read"
    WORKFLOW_WRITE = "workflow.write"
    WORKFLOW_EXECUTE = "workflow.execute"
    WORKFLOW_DELETE = "workflow.delete"
    EXECUTION_READ = "execution.read"
    CREDENTIAL_READ = "credential.read"
    CREDENTIAL_WRITE = "credential.write"
    USER_MANAGE = "user.manage"
    ROLE_MANAGE = "role.manage"
    AUDIT_READ = "audit.read"
    SYSTEM_READ = "system.read"


class Role(StrEnum):
    """Predefined roles with fixed permission sets."""

    VIEWER = "viewer"
    OPERATOR = "operator"
    ADMIN = "admin"


ROLE_PERMISSIONS: dict[Role, frozenset[Permission]] = {
    Role.VIEWER: frozenset(
        {
            Permission.WORKFLOW_READ,
            Permission.EXECUTION_READ,
            Permission.AUDIT_READ,
            Permission.SYSTEM_READ,
        }
    ),
    Role.OPERATOR: frozenset(
        {
            Permission.WORKFLOW_READ,
            Permission.EXECUTION_READ,
            Permission.AUDIT_READ,
            Permission.SYSTEM_READ,
            Permission.WORKFLOW_WRITE,
            Permission.WORKFLOW_EXECUTE,
            Permission.CREDENTIAL_READ,
            Permission.CREDENTIAL_WRITE,
        }
    ),
    Role.ADMIN: frozenset(permission for permission in Permission),
}


@dataclass(frozen=True, slots=True)
class User:
    """An immutable account that can act on workflows.

    Attributes:
        id: Stable user identifier.
        email: Normalized (lowercase, trimmed) email address.
        roles: Roles granted to this user.
        is_active: Deactivated users are denied every permission.
    """

    id: UserId
    email: str
    roles: frozenset[Role] = frozenset()
    is_active: bool = True

    def __post_init__(self) -> None:
        email = self.email.strip().lower()
        if not email or "@" not in email:
            raise ValueError(f"invalid email address: {self.email!r}")
        object.__setattr__(self, "email", email)

    def permissions(self) -> frozenset[Permission]:
        """Return every permission granted through the user's roles."""
        if not self.roles:
            return frozenset()
        return frozenset().union(*(ROLE_PERMISSIONS[role] for role in self.roles))

    def has_permission(self, permission: Permission) -> bool:
        """Return ``True`` when the active user holds the permission."""
        return self.is_active and permission in self.permissions()

    def has_role(self, role: Role) -> bool:
        """Return ``True`` when the active user holds the role."""
        return self.is_active and role in self.roles

    def with_roles(self, roles: Iterable[Role]) -> User:
        """Return a copy of this user with the given roles."""
        return User(id=self.id, email=self.email, roles=frozenset(roles), is_active=self.is_active)


def can(user: User, permission: Permission) -> bool:
    """Convenience predicate mirroring :meth:`User.has_permission`."""
    return user.has_permission(permission)
