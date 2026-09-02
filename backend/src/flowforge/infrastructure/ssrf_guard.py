"""Shared SSRF guard for outbound requests the runtime makes on a user's behalf.

The ``core.http.request`` node, the declarative connectors, OAuth2 token
exchange, and the SMTP node all target hosts supplied through workflow or
credential configuration. Two layers guard every one of them:

* :func:`assert_safe_url` is a cheap, synchronous, literal check: it rejects a
  bad scheme and a URL whose host is *already* a loopback/private/etc. IP
  address or an obvious ``localhost`` spelling. It says nothing about a
  hostname that only *resolves* to such an address.
* :func:`resolve_pinned_address` is the real guard against DNS rebinding: it
  actually resolves the host (both address families), rejects it if *any*
  resolved address is non-public, and returns one address to pin the
  connection to — so the transport that ends up making the request cannot be
  handed a different answer by a second DNS lookup. See
  ``infrastructure/http_client.py`` for how the pinned address is wired into
  the outgoing request without losing the ``Host``/SNI hostname.
"""

from __future__ import annotations

import asyncio
import socket
from ipaddress import ip_address
from typing import TYPE_CHECKING
from urllib.parse import urlparse

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

_ALLOWED_SCHEMES = frozenset({"http", "https"})


def assert_safe_url(url: str) -> None:
    """Reject URLs that could target non-public network ranges (SSRF guard).

    A literal, synchronous pre-check only: it catches a URL whose host is
    already a bad IP address or ``localhost`` spelling, but a hostname that
    merely *resolves* to a private address passes here and must still go
    through :func:`resolve_pinned_address` before anything connects to it.
    """
    parsed = urlparse(url)
    scheme = parsed.scheme.lower()
    if scheme not in _ALLOWED_SCHEMES:
        raise ValueError(f"unsupported URL scheme: {parsed.scheme!r}")
    host = (parsed.hostname or "").rstrip(".").lower()
    if not host:
        raise ValueError("URL must include a host")
    if host == "localhost" or host.endswith(".localhost"):
        raise ValueError("loopback hostnames are not allowed")
    if is_non_public_address(host):
        raise ValueError(f"non-public address not allowed: {host}")


def is_non_public_address(host: str) -> bool:
    """Return whether *host* is a literal IP in a non-public range.

    ``False`` for anything that is not a literal IP address (a hostname is
    neither confirmed safe nor unsafe by this check alone).
    """
    try:
        address = ip_address(host)
    except ValueError:
        return False
    return (
        address.is_loopback
        or address.is_link_local
        or address.is_private
        or address.is_multicast
        or address.is_reserved
        or address.is_unspecified
    )


async def resolve_addresses(host: str, port: int) -> list[str]:
    """Resolve *host* via ``getaddrinfo``, both address families.

    The real DNS/network call; :func:`resolve_pinned_address` takes a
    ``resolver`` override of this shape so tests can substitute a fake
    resolver instead of touching the network or DNS.
    """
    loop = asyncio.get_running_loop()
    infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return [info[4][0] for info in infos]


async def resolve_pinned_address(
    host: str,
    port: int,
    *,
    allow_private: bool = False,
    resolver: Callable[[str, int], Awaitable[list[str]]] | None = None,
) -> str:
    """Resolve *host*, validate every returned address, and return one to pin to.

    Every address ``getaddrinfo`` returns for *host* is checked — not just the
    one ultimately used — because a DNS-rebinding attacker can answer with a
    mix of public and private addresses and hope only the first is inspected.
    *allow_private* (set when *host* is in an operator-configured allowlist)
    skips that refusal but still resolves and pins, so an allowlisted internal
    host is reachable without disabling the pin itself.

    Raises:
        ValueError: If resolution fails, returns no addresses, or (absent
            ``allow_private``) any resolved address is loopback, link-local,
            private, reserved, multicast, or unspecified.
    """
    resolve = resolver or resolve_addresses
    try:
        addresses = await resolve(host, port)
    except OSError as exc:
        raise ValueError(f"could not resolve host {host!r}: {exc}") from exc
    if not addresses:
        raise ValueError(f"could not resolve host {host!r}: no addresses returned")
    if not allow_private:
        for address in addresses:
            if is_non_public_address(address):
                raise ValueError(f"non-public address not allowed: {address}")
    return addresses[0]
