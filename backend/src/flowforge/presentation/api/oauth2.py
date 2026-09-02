"""OAuth2 authorization-code grant endpoints (RFC 6749 section 4.1).

Two routes drive the browser-redirect flow that
``flowforge.application.oauth2`` cannot: an operator asks
``POST /credentials/{id}/oauth2/authorize`` for a URL to send the end user to,
the user authenticates with the provider and is redirected back to
``GET /oauth2/callback`` with a ``code`` (or an ``error``), and the callback
exchanges the code for tokens and stores them on the credential.

The callback has no JWT auth: the browser lands there directly from the
provider's redirect and cannot carry a bearer token. Its own protection is the
one-time, TTL-bound ``state`` value minted by the authorize call, plus PKCE
(RFC 7636) so a leaked authorization code is useless without the matching
``code_verifier``.
"""

import base64
import hashlib
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import cast
from urllib.parse import quote, urlencode

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request, status
from fastapi.responses import RedirectResponse

from flowforge.application.audit import AuditService
from flowforge.application.oauth2 import _basic_auth_header
from flowforge.application.ports import CredentialRepository
from flowforge.config import Settings
from flowforge.domain.audit import AuditAction
from flowforge.domain.credentials import CredentialType
from flowforge.domain.identity import Permission, User
from flowforge.domain.ids import CredentialId, UserId
from flowforge.infrastructure.ssrf_guard import assert_safe_url
from flowforge.presentation.api.dependencies import (
    get_audit_service,
    get_credential_repository,
    require_permission,
)

router = APIRouter(tags=["oauth2"])

_STATE_TTL_SECONDS = 600.0


@dataclass(slots=True)
class _PendingAuthorization:
    credential_id: CredentialId
    code_verifier: str
    actor_id: UserId
    expires_at: float


class PendingAuthorizationStore:
    """In-process, TTL-bound store of ``state`` -> pending authorize-call state.

    Known limitation: this is in-process only. A multi-worker or
    multi-instance deployment needs a shared store (e.g. Redis) so a callback
    landing on a different worker than the one that issued the authorize
    request can still find its pending state. Expired entries are evicted
    lazily, on the next ``put`` or ``pop``.
    """

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._pending: dict[str, _PendingAuthorization] = {}

    def put(
        self, state: str, *, credential_id: CredentialId, code_verifier: str, actor_id: UserId
    ) -> None:
        self._evict_expired()
        self._pending[state] = _PendingAuthorization(
            credential_id=credential_id,
            code_verifier=code_verifier,
            actor_id=actor_id,
            expires_at=self._clock() + _STATE_TTL_SECONDS,
        )

    def pop(self, state: str) -> _PendingAuthorization | None:
        self._evict_expired()
        return self._pending.pop(state, None)

    def _evict_expired(self) -> None:
        now = self._clock()
        expired = [key for key, pending in self._pending.items() if pending.expires_at <= now]
        for key in expired:
            del self._pending[key]


_default_store = PendingAuthorizationStore()


def get_pending_authorization_store() -> PendingAuthorizationStore:
    """Return the process-wide pending-authorization store."""
    return _default_store


def get_oauth2_http_transport() -> httpx.AsyncBaseTransport | None:
    """Return the transport used for the token-exchange HTTP call.

    ``None`` selects httpx's real network transport; tests override this
    dependency with an ``httpx.MockTransport``.
    """
    return None


def get_settings(request: Request) -> Settings:
    """Return the ``Settings`` the application was created with.

    ``create_app`` stores the exact object it was given (or its
    ``Settings.from_env()`` default) on ``app.state.settings``; reading it
    from there rather than calling ``Settings.from_env()`` again here means a
    caller-supplied ``Settings`` (as tests pass) is actually honored instead
    of being silently re-read from the environment on every request.
    """
    return cast("Settings", request.app.state.settings)


def _redirect_uri(settings: Settings) -> str:
    return f"{settings.public_url}/oauth2/callback"


def _code_challenge(code_verifier: str) -> str:
    digest = hashlib.sha256(code_verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def _frontend_redirect(settings: Settings, path_and_query: str) -> RedirectResponse:
    return RedirectResponse(
        url=f"{settings.public_url}/credentials?{path_and_query}",
        status_code=status.HTTP_302_FOUND,
    )


@router.post("/credentials/{credential_id}/oauth2/authorize")
async def authorize(
    credential_id: CredentialId,
    current_user: User = Depends(require_permission(Permission.CREDENTIAL_WRITE)),
    repo: CredentialRepository = Depends(get_credential_repository),
    store: PendingAuthorizationStore = Depends(get_pending_authorization_store),
    settings: Settings = Depends(get_settings),
) -> dict[str, str]:
    """Build the provider authorization URL for an ``oauth2_authorization_code`` credential.

    ``credential.write`` is required (rather than ``read``) since this call
    provisions the credential — it is part of connecting it, not just
    inspecting it. The authenticated user is stored alongside the pending
    ``state`` so the callback (which has no auth of its own) can still audit
    the eventual connection under the operator who actually started it.
    """
    try:
        credential = await repo.get(credential_id)
    except KeyError:
        raise HTTPException(status_code=404, detail="credential not found") from None
    if credential.credential_type is not CredentialType.OAUTH2_AUTHORIZATION_CODE:
        raise HTTPException(
            status_code=422,
            detail="credential is not an oauth2_authorization_code credential",
        )

    payload = credential.payload
    state = secrets.token_urlsafe(32)
    code_verifier = secrets.token_urlsafe(64)
    store.put(
        state,
        credential_id=credential_id,
        code_verifier=code_verifier,
        actor_id=current_user.id,
    )

    params = {
        "response_type": "code",
        "client_id": payload["client_id"],
        "redirect_uri": _redirect_uri(settings),
        "state": state,
        "code_challenge": _code_challenge(code_verifier),
        "code_challenge_method": "S256",
    }
    if payload.get("scope"):
        params["scope"] = payload["scope"]
    return {"authorization_url": f"{payload['authorization_url']}?{urlencode(params)}"}


@router.get("/oauth2/callback")
async def callback(
    request: Request,
    repo: CredentialRepository = Depends(get_credential_repository),
    store: PendingAuthorizationStore = Depends(get_pending_authorization_store),
    transport: httpx.AsyncBaseTransport | None = Depends(get_oauth2_http_transport),
    settings: Settings = Depends(get_settings),
    audit: AuditService = Depends(get_audit_service),
) -> RedirectResponse:
    """Complete the authorization-code dance and redirect back to the frontend.

    No JWT auth: the browser arrives here straight from the provider. An
    ``error`` query parameter is a normal OAuth2 failure the user should see,
    so it redirects rather than raising; an unknown or expired ``state`` is
    treated as a protocol violation and answered with ``400``.
    """
    query = request.query_params
    error = query.get("error")
    if error is not None:
        return _frontend_redirect(settings, f"error={quote(error)}")

    code = query.get("code")
    state = query.get("state")
    if not code or not state:
        raise HTTPException(status_code=400, detail="missing code or state")

    pending = store.pop(state)
    if pending is None:
        raise HTTPException(status_code=400, detail="unknown or expired state")

    try:
        credential = await repo.get(pending.credential_id)
    except KeyError:
        raise HTTPException(status_code=400, detail="credential no longer exists") from None

    payload = credential.payload
    token_url = payload["token_url"]
    try:
        assert_safe_url(token_url)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"invalid token_url: {exc}") from None

    data = {
        "grant_type": "authorization_code",
        "code": code,
        "redirect_uri": _redirect_uri(settings),
        "code_verifier": pending.code_verifier,
    }
    auth_header = _basic_auth_header(payload["client_id"], payload["client_secret"])
    try:
        async with httpx.AsyncClient(transport=transport, timeout=10.0) as client:
            response = await client.post(
                token_url, data=data, headers={"Authorization": auth_header}
            )
    except httpx.HTTPError:
        return _frontend_redirect(settings, "error=token_exchange_failed")

    if response.status_code < 200 or response.status_code >= 300:
        return _frontend_redirect(settings, "error=token_exchange_failed")

    try:
        body = response.json()
    except ValueError:
        return _frontend_redirect(settings, "error=token_exchange_failed")

    access_token = body.get("access_token") if isinstance(body, dict) else None
    if not isinstance(access_token, str) or not access_token:
        return _frontend_redirect(settings, "error=token_exchange_failed")

    now = datetime.now(UTC)
    new_payload = dict(payload)
    new_payload["access_token"] = access_token
    refresh_token = body.get("refresh_token")
    if isinstance(refresh_token, str) and refresh_token:
        new_payload["refresh_token"] = refresh_token
    expires_in = body.get("expires_in")
    if isinstance(expires_in, (int, float)):
        new_payload["expires_at"] = (now + timedelta(seconds=float(expires_in))).isoformat()
    new_payload["connected_at"] = now.isoformat()

    updated = replace(credential, payload=new_payload, updated_at=now)
    await repo.save(updated)
    await audit.record(
        action=AuditAction.CREDENTIAL_CONNECT,
        resource_type="credential",
        actor_id=pending.actor_id,
        resource_id=str(credential.credential_id),
        detail={"name": credential.name},
    )

    return _frontend_redirect(settings, f"connected={credential.credential_id}")


__all__ = ["PendingAuthorizationStore", "router"]
