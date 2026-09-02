"""Tests for the SSRF guard: the literal check and the DNS-resolution pin."""

from __future__ import annotations

import pytest

from flowforge.infrastructure.ssrf_guard import (
    assert_safe_url,
    is_non_public_address,
    resolve_pinned_address,
)


def test_assert_safe_url_rejects_bad_scheme() -> None:
    with pytest.raises(ValueError, match="scheme"):
        assert_safe_url("ftp://example.com/file")


def test_assert_safe_url_rejects_literal_private_ip() -> None:
    with pytest.raises(ValueError, match="not allowed"):
        assert_safe_url("http://127.0.0.1/")


def test_assert_safe_url_rejects_localhost_spelling() -> None:
    with pytest.raises(ValueError, match="loopback"):
        assert_safe_url("http://localhost/")
    with pytest.raises(ValueError, match="loopback"):
        assert_safe_url("http://sub.localhost/")


def test_assert_safe_url_allows_a_plain_hostname() -> None:
    assert_safe_url("https://api.example.com/orders")


def test_is_non_public_address_true_for_private_ranges() -> None:
    assert is_non_public_address("127.0.0.1")
    assert is_non_public_address("10.0.0.1")
    assert is_non_public_address("169.254.169.254")
    assert is_non_public_address("::1")


def test_is_non_public_address_false_for_public_ip_or_hostname() -> None:
    assert not is_non_public_address("8.8.8.8")
    assert not is_non_public_address("api.example.com")


async def test_resolve_pinned_address_rejects_private_resolution() -> None:
    """A fake resolver returning a private address is refused (DNS rebinding guard)."""

    async def fake_resolver(host: str, port: int) -> list[str]:
        return ["169.254.169.254"]

    with pytest.raises(ValueError, match="not allowed"):
        await resolve_pinned_address("metadata.internal", 80, resolver=fake_resolver)


async def test_resolve_pinned_address_rejects_if_any_resolved_address_is_private() -> None:
    """Every resolved address is checked, not just the one ultimately used."""

    async def fake_resolver(host: str, port: int) -> list[str]:
        return ["8.8.8.8", "10.0.0.1"]

    with pytest.raises(ValueError, match="not allowed"):
        await resolve_pinned_address("mixed.example.com", 80, resolver=fake_resolver)


async def test_resolve_pinned_address_returns_public_address() -> None:
    async def fake_resolver(host: str, port: int) -> list[str]:
        return ["8.8.8.8"]

    pinned = await resolve_pinned_address("api.example.com", 443, resolver=fake_resolver)
    assert pinned == "8.8.8.8"


async def test_resolve_pinned_address_allows_private_when_allowlisted() -> None:
    """An allowlisted host still resolves and pins; it only skips the refusal."""

    async def fake_resolver(host: str, port: int) -> list[str]:
        return ["10.0.0.5"]

    pinned = await resolve_pinned_address(
        "internal.example.com", 80, allow_private=True, resolver=fake_resolver
    )
    assert pinned == "10.0.0.5"


async def test_resolve_pinned_address_raises_on_empty_resolution() -> None:
    async def fake_resolver(host: str, port: int) -> list[str]:
        return []

    with pytest.raises(ValueError, match="could not resolve"):
        await resolve_pinned_address("nowhere.example.com", 80, resolver=fake_resolver)


async def test_resolve_pinned_address_raises_on_resolution_error() -> None:
    async def fake_resolver(host: str, port: int) -> list[str]:
        raise OSError("name or service not known")

    with pytest.raises(ValueError, match="could not resolve"):
        await resolve_pinned_address("broken.example.com", 80, resolver=fake_resolver)
