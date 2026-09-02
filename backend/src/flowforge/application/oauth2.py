"""OAuth2 client-credentials and authorization-code grant support (RFC 6749).

FlowOS credentials are static secrets by default (api key, bearer, basic).
This module adds two OAuth2 grants on top of that: client credentials (no
browser redirect needed) and authorization code (needs a browser redirect and
a callback, handled by :mod:`flowforge.presentation.api.oauth2`; this module
only handles refreshing an already-connected authorization-code credential).

:class:`ClientCredentialsExchanger` performs the client-credentials token
exchange and caches the result in-process until it is close to expiry, so a
node that runs on every tick of a schedule does not re-authenticate on every
run.

:class:`AuthorizationCodeTokenRefresher` performs the authorization-code
grant's refresh-token exchange (RFC 6749 section 6) when a stored access
token is at or near expiry.

:class:`OAuth2ResolvingCredentialProvider` is the injection seam: it wraps the
:class:`~flowforge.application.ports.CredentialProvider` used today and, for
credentials of type ``oauth2_client_credentials`` or
``oauth2_authorization_code``, resolves a live access token before handing the
node its resolved payload. Every other credential type is delegated to the
wrapped provider unchanged.
"""

from __future__ import annotations

import asyncio
import base64
import time
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING
from urllib.parse import quote

import httpx

from flowforge.application.credentials import CredentialResolutionError
from flowforge.domain.credentials import CredentialType
from flowforge.infrastructure.http_client import resolve_transport
from flowforge.infrastructure.ssrf_guard import assert_safe_url

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

    from flowforge.application.ports import CredentialProvider, CredentialRepository
    from flowforge.domain.credentials import Credential
    from flowforge.domain.ids import CredentialId

_DEFAULT_TOKEN_TYPE = "Bearer"
_EXPIRY_SAFETY_MARGIN_SECONDS = 30.0
_DEFAULT_CACHE_SECONDS = 60.0


def _basic_auth_header(client_id: str, client_secret: str) -> str:
    """Build the RFC 6749 section 2.3.1 HTTP Basic ``Authorization`` header.

    ``client_id`` and ``client_secret`` must each be encoded as
    ``application/x-www-form-urlencoded`` before joining with ``:`` and
    base64-encoding — a raw join would corrupt (or silently misinterpret) a
    secret containing ``:``, ``+``, ``&``, ``=``, or a space.
    """
    encoded_id = quote(client_id, safe="")
    encoded_secret = quote(client_secret, safe="")
    token = base64.b64encode(f"{encoded_id}:{encoded_secret}".encode("ascii")).decode("ascii")
    return f"Basic {token}"


class _CachedToken:
    __slots__ = ("access_token", "expires_at", "token_type")

    def __init__(self, access_token: str, token_type: str, expires_at: float) -> None:
        self.access_token = access_token
        self.token_type = token_type
        self.expires_at = expires_at


class ClientCredentialsExchanger:
    """Exchanges stored client credentials for an access token, with caching.

    A token is reused until ``expires_in - 30`` seconds have elapsed since it
    was issued; a response without ``expires_in`` is cached for 60 seconds.
    The cache is keyed by ``credential_id`` and lives only in this process.
    """

    def __init__(
        self,
        transport: httpx.AsyncBaseTransport | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._transport = transport
        self._clock = clock
        self._cache: dict[CredentialId, _CachedToken] = {}
        self._locks: dict[CredentialId, asyncio.Lock] = {}

    async def access_token(self, credential: Credential) -> tuple[str, str]:
        """Return ``(access_token, token_type)`` for *credential*, using the cache.

        Concurrent cold calls for the same credential share one exchange: the
        second caller waits on a per-credential lock and then reuses whatever
        the first caller cached, instead of also hitting the token endpoint.

        Raises:
            CredentialResolutionError: If the token endpoint cannot be reached,
                returns a non-2xx status, or its body carries no access token.
                The message names the credential and status but never the
                secret or the issued token.
        """
        cached = self._cache.get(credential.credential_id)
        now = self._clock()
        if cached is not None and now < cached.expires_at:
            return cached.access_token, cached.token_type

        lock = self._locks.setdefault(credential.credential_id, asyncio.Lock())
        async with lock:
            cached = self._cache.get(credential.credential_id)
            now = self._clock()
            if cached is not None and now < cached.expires_at:
                return cached.access_token, cached.token_type

            token, token_type, ttl = await self._exchange(credential)
            expires_at = now + (
                ttl - _EXPIRY_SAFETY_MARGIN_SECONDS if ttl is not None else _DEFAULT_CACHE_SECONDS
            )
            self._cache[credential.credential_id] = _CachedToken(token, token_type, expires_at)
            return token, token_type

    async def _exchange(self, credential: Credential) -> tuple[str, str, float | None]:
        payload = credential.payload
        data: dict[str, str] = {"grant_type": "client_credentials"}
        if payload.get("scope"):
            data["scope"] = payload["scope"]
        if payload.get("audience"):
            data["audience"] = payload["audience"]

        body = await _post_token_request(
            token_url=payload["token_url"],
            data=data,
            client_id=payload["client_id"],
            client_secret=payload["client_secret"],
            transport=self._transport,
            credential_name=credential.name,
            action="token exchange",
        )
        access_token, token_type = _require_access_token(
            body, credential_name=credential.name, action="token exchange"
        )
        expires_in = body.get("expires_in")
        ttl = float(expires_in) if isinstance(expires_in, (int, float)) else None
        return access_token, token_type, ttl


def _require_access_token(
    body: dict[str, object], *, credential_name: str, action: str
) -> tuple[str, str]:
    """Extract and validate ``access_token``/``token_type`` from a token response body."""
    access_token = body.get("access_token")
    if not isinstance(access_token, str) or not access_token:
        raise CredentialResolutionError(
            f"{action} for credential {credential_name!r} returned no access_token"
        )
    token_type = body.get("token_type") or _DEFAULT_TOKEN_TYPE
    if not isinstance(token_type, str) or not token_type:
        token_type = _DEFAULT_TOKEN_TYPE
    return access_token, token_type


async def _post_token_request(
    *,
    token_url: str,
    data: Mapping[str, str],
    client_id: str,
    client_secret: str,
    transport: httpx.AsyncBaseTransport | None,
    credential_name: str,
    action: str,
) -> dict[str, object]:
    """POST a form-encoded RFC 6749 token request with Basic client authentication.

    Shared by the client-credentials exchange and the authorization-code
    refresh: both differ only in the grant-specific ``data`` and in what they
    do with the parsed body afterwards.

    Raises:
        CredentialResolutionError: If ``token_url`` fails the SSRF guard, its
            host cannot be resolved to a permitted address, the request fails
            at the transport level, the response is not a 2xx, or the body is
            not JSON. The message names the credential and status but never
            the secret or any issued token.
    """
    try:
        assert_safe_url(token_url)
        resolved_transport = await resolve_transport(token_url, transport=transport)
    except ValueError as exc:
        raise CredentialResolutionError(
            f"credential {credential_name!r} has an invalid token_url: {exc}"
        ) from None

    auth_header = _basic_auth_header(client_id, client_secret)
    try:
        async with httpx.AsyncClient(transport=resolved_transport, timeout=10.0) as client:
            response = await client.post(
                token_url, data=data, headers={"Authorization": auth_header}
            )
    except httpx.HTTPError as exc:
        raise CredentialResolutionError(
            f"{action} for credential {credential_name!r} failed: {type(exc).__name__}"
        ) from None

    if response.status_code < 200 or response.status_code >= 300:
        raise CredentialResolutionError(
            f"{action} for credential {credential_name!r} failed with status {response.status_code}"
        )

    try:
        body = response.json()
    except ValueError:
        raise CredentialResolutionError(
            f"{action} for credential {credential_name!r} returned a non-JSON response"
        ) from None
    if not isinstance(body, dict):
        raise CredentialResolutionError(
            f"{action} for credential {credential_name!r} returned a non-JSON response"
        )
    return body


class AuthorizationCodeTokenRefresher:
    """Refreshes an ``oauth2_authorization_code`` credential's access token.

    Performs the RFC 6749 section 6 refresh-token grant against the
    credential's ``token_url``, authenticating the same way the
    client-credentials grant does (HTTP Basic, per section 2.3.1). It does not
    read or write any credential state itself — that is
    :class:`OAuth2ResolvingCredentialProvider`'s job — it only knows how to
    turn a stored refresh token into a fresh one.
    """

    def __init__(self, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._transport = transport

    async def refresh(self, credential: Credential) -> tuple[str, str, str | None, float | None]:
        """Return ``(access_token, token_type, refresh_token, ttl_seconds)``.

        ``refresh_token`` is ``None`` when the provider did not rotate it, in
        which case the caller keeps the previously stored one. ``ttl_seconds``
        is ``None`` when the provider omitted ``expires_in``.

        Raises:
            CredentialResolutionError: If ``token_url`` fails the SSRF guard,
                the request fails, the response is not a 2xx, or the body
                carries no ``access_token``. The message names the credential
                but never the secret, refresh token, or issued token.
        """
        payload = credential.payload
        body = await _post_token_request(
            token_url=payload["token_url"],
            data={"grant_type": "refresh_token", "refresh_token": payload["refresh_token"]},
            client_id=payload["client_id"],
            client_secret=payload["client_secret"],
            transport=self._transport,
            credential_name=credential.name,
            action="token refresh",
        )
        access_token, token_type = _require_access_token(
            body, credential_name=credential.name, action="token refresh"
        )
        refresh_token = body.get("refresh_token")
        if not isinstance(refresh_token, str) or not refresh_token:
            refresh_token = None
        expires_in = body.get("expires_in")
        ttl = float(expires_in) if isinstance(expires_in, (int, float)) else None
        return access_token, token_type, refresh_token, ttl


class OAuth2ResolvingCredentialProvider:
    """Wraps a :class:`CredentialProvider`, resolving OAuth2 credentials at resolution time.

    Implements the :class:`CredentialProvider` port.

    For a stored credential of type ``oauth2_client_credentials`` this
    resolves the underlying credential from *repository*, exchanges it for an
    access token via *exchanger*, and returns the stored payload minus
    ``client_secret`` plus ``access_token`` and ``token_type``.

    For a stored credential of type ``oauth2_authorization_code`` this
    requires the credential to already have been connected via the
    ``/credentials/{id}/oauth2/authorize`` + ``/oauth2/callback`` flow (see
    :mod:`flowforge.presentation.api.oauth2`); resolving one that has never
    been connected raises :class:`CredentialResolutionError`. A connected
    credential whose ``access_token`` is at or within
    :data:`_EXPIRY_SAFETY_MARGIN_SECONDS` of ``expires_at`` is refreshed via
    *refresher* first, under a per-credential lock so concurrent resolutions
    don't race the persisted rotation, and the rotated token(s) are written
    back through *repository*. The returned payload drops ``client_secret``
    and ``refresh_token`` — the node has no legitimate use for either.

    Every other credential type is delegated unchanged to *inner*.
    """

    def __init__(
        self,
        inner: CredentialProvider,
        repository: CredentialRepository,
        exchanger: ClientCredentialsExchanger,
        *,
        refresher: AuthorizationCodeTokenRefresher | None = None,
    ) -> None:
        self._inner = inner
        self._repository = repository
        self._exchanger = exchanger
        self._refresher = refresher if refresher is not None else AuthorizationCodeTokenRefresher()
        self._refresh_locks: dict[CredentialId, asyncio.Lock] = {}

    async def resolve(
        self,
        credential_name: str,
        *,
        scopes: Sequence[str] = (),
        credential_type: str | None = None,
    ) -> Mapping[str, str]:
        if credential_type is None or credential_type in (
            CredentialType.OAUTH2_CLIENT_CREDENTIALS.value,
            CredentialType.OAUTH2_AUTHORIZATION_CODE.value,
        ):
            stored = await self._find_by_name(credential_name)
            if stored is not None:
                if stored.credential_type is CredentialType.OAUTH2_CLIENT_CREDENTIALS:
                    return await self._resolve_oauth2(stored, scopes=scopes)
                if stored.credential_type is CredentialType.OAUTH2_AUTHORIZATION_CODE:
                    return await self._resolve_authorization_code(stored, scopes=scopes)
        return await self._inner.resolve(
            credential_name, scopes=scopes, credential_type=credential_type
        )

    async def _resolve_oauth2(
        self, credential: Credential, *, scopes: Sequence[str]
    ) -> Mapping[str, str]:
        access_token, token_type = await self._exchanger.access_token(credential)
        payload = {
            key: value for key, value in credential.payload.items() if key != "client_secret"
        }
        payload["access_token"] = access_token
        payload["token_type"] = token_type
        if not scopes:
            return payload
        return {key: payload[key] for key in scopes if key in payload}

    async def _resolve_authorization_code(
        self, credential: Credential, *, scopes: Sequence[str]
    ) -> Mapping[str, str]:
        if "access_token" not in credential.payload:
            raise CredentialResolutionError(f"credential {credential.name!r} is not connected")

        if self._needs_refresh(credential.payload.get("expires_at")):
            credential = await self._refresh_and_persist(credential)

        payload = {
            key: value
            for key, value in credential.payload.items()
            if key not in ("client_secret", "refresh_token")
        }
        payload.setdefault("token_type", _DEFAULT_TOKEN_TYPE)
        if not scopes:
            return payload
        return {key: payload[key] for key in scopes if key in payload}

    @staticmethod
    def _needs_refresh(expires_at_raw: object) -> bool:
        if not isinstance(expires_at_raw, str) or not expires_at_raw:
            return False
        try:
            expires_at = datetime.fromisoformat(expires_at_raw)
        except ValueError:
            return True
        return datetime.now(UTC) >= expires_at - timedelta(seconds=_EXPIRY_SAFETY_MARGIN_SECONDS)

    async def _refresh_and_persist(self, credential: Credential) -> Credential:
        # The lock only helps within this process (avoids two local coroutines
        # both spending the refresh token); it does nothing for a second
        # replica doing the same thing at the same time. Cross-process safety
        # comes from the compare-and-swap in _attempt_refresh below.
        lock = self._refresh_locks.setdefault(credential.credential_id, asyncio.Lock())
        async with lock:
            # Re-read: another caller may have already refreshed and persisted
            # while this one waited on the lock.
            current = await self._repository.get(credential.credential_id)
            if not self._needs_refresh(current.payload.get("expires_at")):
                return current
            return await self._attempt_refresh(current, allow_retry=True)

    async def _attempt_refresh(self, credential: Credential, *, allow_retry: bool) -> Credential:
        """Refresh *credential* and persist it with a compare-and-swap.

        A refresh_token is single-use for most providers: two replicas racing
        to refresh the same near-expiry access token can both call the
        provider, but only one of them may ever win the write. The other's
        refresh call itself may fail outright (the provider already consumed
        its refresh_token) or it may succeed but lose the swap because the row
        moved underneath it. Either way the loser re-reads the row: if the
        winner's token is fresh, that is used as-is with no further provider
        call; otherwise (a same-process race that started before the winner
        landed, or a genuinely failed refresh) one retry is attempted against
        whatever is now stored, and only that retry's failure is raised.
        """
        expected_access_token = credential.payload["access_token"]
        try:
            access_token, token_type, refresh_token, ttl = await self._refresher.refresh(credential)
        except CredentialResolutionError:
            if not allow_retry:
                raise
            latest = await self._repository.get(credential.credential_id)
            if latest.payload.get(
                "access_token"
            ) != expected_access_token and not self._needs_refresh(
                latest.payload.get("expires_at")
            ):
                return latest  # a concurrent refresh already won; its token is fresh
            return await self._attempt_refresh(latest, allow_retry=False)

        new_payload = dict(credential.payload)
        new_payload["access_token"] = access_token
        new_payload["token_type"] = token_type
        if refresh_token is not None:
            new_payload["refresh_token"] = refresh_token
        if ttl is not None:
            new_payload["expires_at"] = (datetime.now(UTC) + timedelta(seconds=ttl)).isoformat()
        updated_at = datetime.now(UTC)

        applied = await self._repository.compare_and_swap_payload(
            credential.credential_id,
            expected_access_token=expected_access_token,
            payload=new_payload,
            updated_at=updated_at,
        )
        if applied:
            return replace(credential, payload=new_payload, updated_at=updated_at)
        # Lost the race: someone else already persisted a newer access_token
        # while our provider call was in flight. Use their result instead of
        # writing over it (or making a second, redundant provider call).
        return await self._repository.get(credential.credential_id)

    async def _find_by_name(self, credential_name: str) -> Credential | None:
        for stored in await self._repository.list():
            if stored.name == credential_name:
                return stored
        return None


__all__ = [
    "AuthorizationCodeTokenRefresher",
    "ClientCredentialsExchanger",
    "OAuth2ResolvingCredentialProvider",
]
