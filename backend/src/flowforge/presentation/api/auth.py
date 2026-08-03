"""Authentication endpoints.

``POST /auth/users`` is intentionally open in this slice so a first account can
be created; user management hardening (admin-seeded bootstrap, protected
creation) is a planned follow-up. ``GET /auth/users`` demonstrates role-based
access control through :func:`require_permission`.
"""

from fastapi import APIRouter, Depends, HTTPException, status

from flowforge.application.auth import AuthService
from flowforge.domain.identity import Permission, User
from flowforge.presentation.api.dependencies import (
    get_auth_service,
    get_current_user,
    require_permission,
)
from flowforge.presentation.api.schemas import LoginRequest, TokenRead, UserCreate, UserRead

router = APIRouter(prefix="/auth", tags=["auth"])


@router.post("/login", response_model=TokenRead)
async def login(
    body: LoginRequest,
    auth: AuthService = Depends(get_auth_service),
) -> TokenRead:
    """Authenticate credentials and return a signed bearer token."""
    user = await auth.authenticate(email=body.email, password=body.password)
    if user is None:
        raise HTTPException(status_code=401, detail="invalid credentials")
    token = auth.issue_token(user_id=user.id)
    return TokenRead(token=token, user=_read_user(user))


@router.post("/users", response_model=UserRead, status_code=status.HTTP_201_CREATED)
async def create_user(
    body: UserCreate,
    auth: AuthService = Depends(get_auth_service),
) -> UserRead:
    """Create a user account from an email, password, and role list."""
    try:
        user = await auth.create_user(
            email=body.email,
            password=body.password,
            roles=body.roles,
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return _read_user(user)


@router.get("/users", response_model=list[UserRead])
async def list_users(
    _: User = Depends(require_permission(Permission.USER_MANAGE)),
    auth: AuthService = Depends(get_auth_service),
) -> list[UserRead]:
    """List every account; requires the ``user.manage`` permission."""
    users = await auth.list_users()
    return [_read_user(user) for user in users]


@router.get("/me", response_model=UserRead)
async def me(current_user: User = Depends(get_current_user)) -> UserRead:
    """Return the account backing the presented token."""
    return _read_user(current_user)


def _read_user(user: User) -> UserRead:
    return UserRead(
        id=user.id,
        email=user.email,
        roles=sorted(user.roles, key=lambda role: role.value),
    )
