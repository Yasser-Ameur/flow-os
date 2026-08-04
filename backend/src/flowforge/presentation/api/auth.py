"""Authentication endpoints.

``POST /auth/token`` is the OAuth2 password flow: it accepts form-encoded
credentials and returns an access token for the ``Bearer`` scheme used by the
rest of the API. ``POST /auth/login`` is the JSON equivalent for API clients.
``POST /auth/bootstrap`` seeds the first account — which is granted the
``admin`` role — and only succeeds while the deployment has no accounts, so
``POST /auth/users`` can require the ``user.manage`` permission for creating
further accounts. ``GET /auth/users`` demonstrates role-based access control
through :func:`require_permission`.
"""

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status
from fastapi.security import OAuth2PasswordRequestForm

from flowforge.application.audit import AuditService
from flowforge.application.auth import AuthService
from flowforge.domain.audit import AuditAction, AuditOutcome
from flowforge.domain.identity import Permission, Role, User
from flowforge.presentation.api.dependencies import (
    get_audit_service,
    get_auth_service,
    get_current_user,
    rate_limited,
    require_permission,
)
from flowforge.presentation.api.schemas import (
    BootstrapRequest,
    LoginRequest,
    OAuth2TokenRead,
    TokenRead,
    UserCreate,
    UserRead,
)

router = APIRouter(prefix="/auth", tags=["auth"])

LOGIN_RATE_LIMIT = 5
LOGIN_RATE_WINDOW_SECONDS = 60


async def _authenticate(
    *,
    auth: AuthService,
    audit: AuditService,
    email: str,
    password: str,
) -> User:
    """Authenticate credentials, audit the attempt, and return the user.

    Raises:
        HTTPException: 401 with a ``WWW-Authenticate`` header when the
            credentials are invalid.
    """
    user = await auth.authenticate(email=email, password=password)
    if user is None:
        await audit.record(
            action=AuditAction.LOGIN,
            resource_type="auth",
            actor_id=None,
            outcome=AuditOutcome.FAILURE,
            detail={"email": email},
        )
        raise HTTPException(
            status_code=401,
            detail="invalid credentials",
            headers={"WWW-Authenticate": "Bearer"},
        )
    await audit.record(
        action=AuditAction.LOGIN,
        resource_type="auth",
        actor_id=user.id,
        resource_id=str(user.id),
        outcome=AuditOutcome.SUCCESS,
    )
    return user


@router.post("/token", response_model=OAuth2TokenRead)
async def oauth2_token(
    form: Annotated[OAuth2PasswordRequestForm, Depends()],
    _: None = Depends(
        rate_limited(limit=LOGIN_RATE_LIMIT, window_seconds=LOGIN_RATE_WINDOW_SECONDS)
    ),
    auth: AuthService = Depends(get_auth_service),
    audit: AuditService = Depends(get_audit_service),
) -> OAuth2TokenRead:
    """OAuth2 password flow: exchange credentials for a bearer access token."""
    user = await _authenticate(
        auth=auth,
        audit=audit,
        email=form.username,
        password=form.password,
    )
    return OAuth2TokenRead(access_token=auth.issue_token(user_id=user.id))


@router.post("/login", response_model=TokenRead)
async def login(
    body: LoginRequest,
    _: None = Depends(
        rate_limited(limit=LOGIN_RATE_LIMIT, window_seconds=LOGIN_RATE_WINDOW_SECONDS)
    ),
    auth: AuthService = Depends(get_auth_service),
    audit: AuditService = Depends(get_audit_service),
) -> TokenRead:
    """Authenticate credentials and return a signed bearer token."""
    user = await _authenticate(auth=auth, audit=audit, email=body.email, password=body.password)
    return TokenRead(token=auth.issue_token(user_id=user.id), user=_read_user(user))


@router.post("/bootstrap", response_model=UserRead, status_code=status.HTTP_201_CREATED)
async def bootstrap(
    body: BootstrapRequest,
    auth: AuthService = Depends(get_auth_service),
) -> UserRead:
    """Seed the first account (an ``admin``) on an empty deployment.

    Rejected with ``409`` once any account exists, so the endpoint cannot be
    used to gain privileges after initialization.
    """
    if await auth.has_users():
        raise HTTPException(status_code=409, detail="bootstrap already complete")
    try:
        user = await auth.create_user(
            email=body.email,
            password=body.password,
            roles=[Role.ADMIN],
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    return _read_user(user)


@router.post("/users", response_model=UserRead, status_code=status.HTTP_201_CREATED)
async def create_user(
    body: UserCreate,
    _: User = Depends(require_permission(Permission.USER_MANAGE)),
    auth: AuthService = Depends(get_auth_service),
) -> UserRead:
    """Create a user account; requires the ``user.manage`` permission."""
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
