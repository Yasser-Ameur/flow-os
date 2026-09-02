"""Tests for the shared HTTP request plumbing's SSRF pinning."""

from __future__ import annotations

import httpx
import pytest

from flowforge.infrastructure import ssrf_guard
from flowforge.infrastructure.http_client import (
    HostPinningTransport,
    resolve_transport,
    send_request,
)


def _mock_transport(handler: object) -> httpx.MockTransport:
    return httpx.MockTransport(handler)  # type: ignore[arg-type]


async def test_host_pinning_transport_rewrites_target_and_keeps_host_header() -> None:
    seen: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["host"] = request.url.host
        seen["host_header"] = request.headers.get("host")
        seen["sni_hostname"] = request.extensions.get("sni_hostname")
        return httpx.Response(200, json={"ok": True})

    transport = HostPinningTransport(
        _mock_transport(handler), host="api.example.com", pinned_ip="8.8.8.8"
    )
    async with httpx.AsyncClient(transport=transport) as client:
        response = await client.get("https://api.example.com/orders")

    assert response.status_code == 200
    # The transport connects to the pinned IP, not the hostname...
    assert seen["host"] == "8.8.8.8"
    # ...while the Host header and SNI hostname still carry the original name.
    assert seen["host_header"] == "api.example.com"
    assert seen["sni_hostname"] == "api.example.com"


async def test_host_pinning_transport_does_not_follow_redirects() -> None:
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.host or "")
        return httpx.Response(302, headers={"Location": "https://attacker.example.com/steal"})

    transport = HostPinningTransport(
        _mock_transport(handler), host="api.example.com", pinned_ip="8.8.8.8"
    )
    async with httpx.AsyncClient(transport=transport) as client:
        response = await client.get("https://api.example.com/orders")

    assert response.status_code == 302
    # Exactly one call: httpx's default (`follow_redirects=False`) means the
    # redirect is returned as-is, never chased to the unvalidated second host.
    assert calls == ["8.8.8.8"]


async def test_host_pinning_transport_leaves_other_hosts_unrewritten() -> None:
    seen: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["host"] = request.url.host
        return httpx.Response(200)

    transport = HostPinningTransport(
        _mock_transport(handler), host="api.example.com", pinned_ip="8.8.8.8"
    )
    async with httpx.AsyncClient(transport=transport) as client:
        await client.get("https://other.example.com/path")

    assert seen["host"] == "other.example.com"


async def test_resolve_transport_skips_resolution_when_transport_given() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    injected = _mock_transport(handler)
    resolved = await resolve_transport("https://example.com/", transport=injected)
    assert resolved is injected


async def test_resolve_transport_pins_when_transport_is_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_resolver(host: str, port: int) -> list[str]:
        return ["8.8.8.8"]

    monkeypatch.setattr(ssrf_guard, "resolve_addresses", fake_resolver)
    transport = await resolve_transport("https://api.example.com/x", transport=None)
    assert isinstance(transport, HostPinningTransport)
    await transport.aclose()


async def test_resolve_transport_rejects_private_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_resolver(host: str, port: int) -> list[str]:
        return ["127.0.0.1"]

    monkeypatch.setattr(ssrf_guard, "resolve_addresses", fake_resolver)
    with pytest.raises(ValueError, match="not allowed"):
        await resolve_transport("https://internal.example.com/x", transport=None)


async def test_resolve_transport_allows_private_when_allowed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_resolver(host: str, port: int) -> list[str]:
        return ["10.0.0.5"]

    monkeypatch.setattr(ssrf_guard, "resolve_addresses", fake_resolver)
    transport = await resolve_transport(
        "https://internal.example.com/x", transport=None, allow_private_address=True
    )
    assert isinstance(transport, HostPinningTransport)
    await transport.aclose()


async def test_send_request_rejects_dns_rebinding_when_no_transport_given(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With no injected transport, `send_request` resolves and validates first."""

    async def rebinding_resolver(host: str, port: int) -> list[str]:
        return ["127.0.0.1"]

    monkeypatch.setattr(ssrf_guard, "resolve_addresses", rebinding_resolver)
    with pytest.raises(ValueError, match="not allowed"):
        await send_request(
            method="GET",
            url="https://internal.example.com/",
            headers=None,
            timeout_seconds=5.0,
            transport=None,
        )
