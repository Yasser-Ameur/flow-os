"""Shared SSRF guard for outbound requests the runtime makes on a user's behalf.

Both the ``core.http.request`` node and OAuth2 token exchange target URLs
supplied through workflow or credential configuration, so both must refuse to
reach loopback, link-local, private, reserved, or multicast addresses.
"""

from __future__ import annotations

from ipaddress import ip_address
from urllib.parse import urlparse

_ALLOWED_SCHEMES = frozenset({"http", "https"})


def assert_safe_url(url: str) -> None:
    """Reject URLs that could target non-public network ranges (SSRF guard)."""
    parsed = urlparse(url)
    scheme = parsed.scheme.lower()
    if scheme not in _ALLOWED_SCHEMES:
        raise ValueError(f"unsupported URL scheme: {parsed.scheme!r}")
    host = (parsed.hostname or "").rstrip(".").lower()
    if not host:
        raise ValueError("URL must include a host")
    if host == "localhost" or host.endswith(".localhost"):
        raise ValueError("loopback hostnames are not allowed")
    try:
        address = ip_address(host)
    except ValueError:
        return
    if (
        address.is_loopback
        or address.is_link_local
        or address.is_private
        or address.is_multicast
        or address.is_reserved
        or address.is_unspecified
    ):
        raise ValueError(f"non-public address not allowed: {host}")
