"""Authentication service composing the account and credential ports.

The service is application-layer glue: it validates credentials against the
:class:`UserRepository`, verifies passwords through the :class:`PasswordHasher`
port, and issues and validates tokens through the :class:`TokenService` port.
The presentation layer maps its exceptions to HTTP responses.
"""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

from flowforge.domain.identity import User
from flowforge.domain.ids import UserId

if TYPE_CHECKING:
    from collections.abc import Sequence

    from flowforge.application.ports import PasswordHasher, TokenService, UserRepository
    from flowforge.domain.identity import Role


class AuthenticationError(Exception):
    """Raised when credentials or a token cannot be authenticated."""


class AuthService:
    """Orchestrates account creation, login, and token verification.

    Args:
        users: Account store keyed by id and email.
        hasher: Password hashing port.
        tokens: Signed-token port.
    """

    def __init__(
        self,
        *,
        users: UserRepository,
        hasher: PasswordHasher,
        tokens: TokenService,
    ) -> None:
        self._users = users
        self._hasher = hasher
        self._tokens = tokens

    async def create_user(
        self,
        *,
        email: str,
        password: str,
        roles: Sequence[Role] = (),
    ) -> User:
        """Create a user, or raise ``ValueError`` for invalid input.

        The email is normalized by the :class:`User` value object and the
        password is stored only as a hash.
        """
        if len(password) < 8:
            raise ValueError("password must be at least 8 characters")
        if await self._users.get_by_email(email) is not None:
            raise ValueError(f"a user already exists for {email}")
        user = User(id=UserId(uuid4()), email=email, roles=frozenset(roles))
        await self._users.save(user, password_hash=self._hasher.hash(password))
        return user

    async def authenticate(self, *, email: str, password: str) -> User | None:
        """Return the user for valid credentials, or ``None`` otherwise.

        Inactive accounts and unknown emails are treated identically to a wrong
        password so callers cannot distinguish valid emails from invalid ones.
        """
        credentials = await self._users.credentials(email)
        if credentials is None:
            return None
        user, password_hash = credentials
        if not user.is_active:
            return None
        if not self._hasher.verify(password, password_hash):
            return None
        return user

    def issue_token(self, *, user_id: UserId) -> str:
        """Issue a signed bearer token for ``user_id``."""
        return self._tokens.issue(user_id=user_id)

    async def user_from_token(self, token: str) -> User:
        """Resolve a token to its current, active user.

        Raises:
            AuthenticationError: If the token is invalid, expired, or the
                account is missing or deactivated.
        """
        user_id = self._tokens.verify(token)
        if user_id is None:
            raise AuthenticationError("invalid or expired token")
        try:
            user = await self._users.get(user_id)
        except KeyError:
            raise AuthenticationError("account no longer exists") from None
        if not user.is_active:
            raise AuthenticationError("account is deactivated")
        return user

    async def has_users(self) -> bool:
        """Return ``True`` when at least one account exists.

        The bootstrap flow uses this to keep ``POST /auth/users`` admin-only:
        the first account is created through ``POST /auth/bootstrap`` instead.
        """
        return bool(await self._users.list())

    async def list_users(self) -> Sequence[User]:
        """Return every stored user, in insertion order."""
        return await self._users.list()
