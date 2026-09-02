"""OAuth2 client-credentials grant support (RFC 6749 section 4.4).

FlowOS credentials are static secrets by default (api key, bearer, basic).
This module adds the one OAuth2 grant that needs no browser redirect: client
credentials. The authorization-code grant is out of scope — it requires a
user-facing redirect and a callback endpoint FlowOS does not have.

:class:`ClientCredentialsExchanger` performs the token exchange and caches the
result in-process until it is close to expiry, so a node that runs on every
tick of a schedule does not re-authenticate on every run.

:class:`OAuth2ResolvingCredentialProvider` is the injection seam: it wraps the
:class:`~flowforge.application.ports.CredentialProvider` used today and, only
for credentials of type ``oauth2_client_credentials``, exchanges the stored
client id/secret for an access token before handing the node its resolved
payload. Every other credential type is delegated to the wrapped provider
unchanged.
"""

from __future__ import annotations

import asyncio
import base64
import time
from typing import TYPE_CHECKING
from urllib.parse import quote

import httpx

from flowforge.application.credentials import CredentialResolutionError
from flowforge.domain.credentials import CredentialType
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
        token_url = payload["token_url"]
        try:
            assert_safe_url(token_url)
        except ValueError as exc:
            raise CredentialResolutionError(
                f"credential {credential.name!r} has an invalid token_url: {exc}"
            ) from None

        data: dict[str, str] = {"grant_type": "client_credentials"}
        if payload.get("scope"):
            data["scope"] = payload["scope"]
        if payload.get("audience"):
            data["audience"] = payload["audience"]

        auth_header = _basic_auth_header(payload["client_id"], payload["client_secret"])
        try:
            async with httpx.AsyncClient(transport=self._transport, timeout=10.0) as client:
                response = await client.post(
                    token_url,
                    data=data,
                    headers={"Authorization": auth_header},
                )
        except httpx.HTTPError as exc:
            raise CredentialResolutionError(
                f"token exchange for credential {credential.name!r} failed: {type(exc).__name__}"
            ) from None

        if response.status_code < 200 or response.status_code >= 300:
            raise CredentialResolutionError(
                f"token exchange for credential {credential.name!r} failed with "
                f"status {response.status_code}"
            )

        try:
            body = response.json()
        except ValueError:
            raise CredentialResolutionError(
                f"token exchange for credential {credential.name!r} returned a non-JSON response"
            ) from None

        access_token = body.get("access_token") if isinstance(body, dict) else None
        if not isinstance(access_token, str) or not access_token:
            raise CredentialResolutionError(
                f"token exchange for credential {credential.name!r} returned no access_token"
            )
        token_type = body.get("token_type") or _DEFAULT_TOKEN_TYPE
        if not isinstance(token_type, str) or not token_type:
            token_type = _DEFAULT_TOKEN_TYPE
        expires_in = body.get("expires_in")
        ttl = float(expires_in) if isinstance(expires_in, (int, float)) else None
        return access_token, token_type, ttl


class OAuth2ResolvingCredentialProvider:
    """Wraps a :class:`CredentialProvider`, exchanging client-credentials at resolution time.

    Implements the :class:`CredentialProvider` port. For a stored credential of
    type ``oauth2_client_credentials`` this resolves the underlying credential
    from *repository*, exchanges it for an access token via *exchanger*, and
    returns the stored payload minus ``client_secret`` plus ``access_token``
    and ``token_type``. Every other credential type is delegated unchanged to
    *inner*.
    """

    def __init__(
        self,
        inner: CredentialProvider,
        repository: CredentialRepository,
        exchanger: ClientCredentialsExchanger,
    ) -> None:
        self._inner = inner
        self._repository = repository
        self._exchanger = exchanger

    async def resolve(
        self,
        credential_name: str,
        *,
        scopes: Sequence[str] = (),
        credential_type: str | None = None,
    ) -> Mapping[str, str]:
        if (
            credential_type is None
            or credential_type == CredentialType.OAUTH2_CLIENT_CREDENTIALS.value
        ):
            stored = await self._find_by_name(credential_name)
            if (
                stored is not None
                and stored.credential_type is CredentialType.OAUTH2_CLIENT_CREDENTIALS
            ):
                return await self._resolve_oauth2(stored, scopes=scopes)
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

    async def _find_by_name(self, credential_name: str) -> Credential | None:
        for stored in await self._repository.list():
            if stored.name == credential_name:
                return stored
        return None


__all__ = ["ClientCredentialsExchanger", "OAuth2ResolvingCredentialProvider"]
