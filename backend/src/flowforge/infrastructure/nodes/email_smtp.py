"""The ``core.email.smtp`` node: sends an email over SMTP.

Configuration strings are interpolated by the engine before the node runs, so
``host``, ``from``, ``to``, ``subject``, and the body fields may reference run
data via ``{{ workflow.key }}`` placeholders. Authentication comes from a
stored ``basic`` credential (see ``config["credential"]`` in
:mod:`flowforge.application.credentials`), which supplies the SMTP username
and password; it is required, there is no plaintext fallback.

The send runs the stdlib ``smtplib`` in a worker thread (``asyncio.to_thread``)
with a 30 second timeout. ``host`` passes the same layered SSRF guard as
``core.http.request``: a literal loopback/link-local/private/reserved/
multicast address is refused outright (unless declared in
``FLOWOS_SMTP_ALLOWED_HOSTS``), and a hostname is additionally resolved via
DNS before connecting, with every resolved address checked the same way — the
guard against a hostname that only *becomes* one of those addresses after
this check runs (DNS rebinding). ``smtplib`` then connects to the resolved,
validated address directly; the original hostname is restored onto the
client immediately afterward so STARTTLS still verifies the certificate
against the hostname, not the IP.

This node declares ``effect=NodeEffect.UNSAFE``, so a per-attempt timeout or a
cancelled run that reaches the executor while the send is in flight ends the
node at ``NodeStatus.UNKNOWN`` / ``ErrorKind.INDETERMINATE`` and is never
retried by the engine (see ``docs/failure-semantics.md`` and
``application/executor.py``'s ``_is_unrepeatable``). ``run`` additionally
passes the worker thread a cancellation flag it checks immediately before
``login`` and before ``sendmail``, so a cancellation that arrives before the
send has actually talked to the server keeps it from doing so at all.
"""

from __future__ import annotations

import asyncio
import os
import smtplib
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from email.message import EmailMessage
from email.utils import make_msgid
from ipaddress import ip_address

from flowforge.infrastructure.ssrf_guard import resolve_pinned_address
from flowforge_sdk import (
    BaseNode,
    CredentialRequirementSpec,
    NodeContext,
    NodeEffect,
    NodeManifest,
    NodeResult,
)

_DEFAULT_PORT = 587
_TIMEOUT_SECONDS = 30.0

#: Extra SMTP hosts the operator allows a workflow to target, comma-separated,
#: mirroring ``MINIGOOGLE_ALLOWED_HOSTS`` / ``NOTIFLY_ALLOWED_HOSTS``.
_ALLOWED_HOSTS = frozenset(
    part.strip().rstrip(".").lower()
    for part in os.environ.get("FLOWOS_SMTP_ALLOWED_HOSTS", "").split(",")
    if part.strip()
)

_CREDENTIAL_REQUIREMENT = CredentialRequirementSpec(
    name="credential",
    credential_type="basic",
    purpose="SMTP username and password",
    scopes=("username", "password"),
)


@dataclass(frozen=True, slots=True)
class _EmailSpec:
    """Validated parameters for a single SMTP send."""

    host: str
    port: int
    use_tls: bool
    username: str
    password: str
    from_addr: str
    to_addrs: tuple[str, ...]
    message: EmailMessage
    message_id: str


class SmtpEmailNode(BaseNode):
    """Sends the configured email over SMTP and reports delivery per recipient.

    Args:
        smtp_factory: Callable returning an ``smtplib.SMTP``-compatible client,
            used instead of ``smtplib.SMTP``. Intended for tests.
    """

    manifest = NodeManifest(
        node_type="core.email.smtp",
        display_name="Send Email (SMTP)",
        description="Sends an email over SMTP.",
        category="core",
        icon="mail",
        version="1.0.0",
        output_keys=("message_id", "accepted", "refused"),
        required_credentials=(_CREDENTIAL_REQUIREMENT,),
        config_schema={
            "host": {"type": "string", "description": "SMTP server hostname."},
            "port": {
                "type": "number",
                "description": "SMTP server port (default 587).",
            },
            "use_tls": {
                "type": "boolean",
                "description": "Upgrade the connection with STARTTLS (default true).",
            },
            "credential": {
                "type": "string",
                "description": "Stored 'basic' credential naming the SMTP username and password.",
            },
            "from": {"type": "string", "description": "Sender address."},
            "to": {
                "type": ["string", "array"],
                "description": "Recipient address, comma-separated addresses, or a "
                "list of addresses.",
            },
            "subject": {"type": "string", "description": "Email subject line."},
            "body_text": {"type": "string", "description": "Plain-text body."},
            "body_html": {
                "type": "string",
                "description": "Optional HTML body, sent alongside body_text.",
            },
        },
        effect=NodeEffect.UNSAFE,
    )

    def __init__(self, *, smtp_factory: Callable[..., smtplib.SMTP] | None = None) -> None:
        self._smtp_factory = smtp_factory or smtplib.SMTP

    async def run(self, context: NodeContext) -> NodeResult:
        try:
            spec = _spec_from_config(context.config, context.credentials)
        except ValueError as exc:
            return NodeResult.failure(str(exc))

        normalized_host = spec.host.rstrip(".").lower()
        try:
            pinned_ip = await resolve_pinned_address(
                normalized_host, spec.port, allow_private=normalized_host in _ALLOWED_HOSTS
            )
        except ValueError as exc:
            return NodeResult.failure(str(exc))

        # The send runs in a real OS thread: cancelling the asyncio task this
        # coroutine is awaited from (a per-attempt timeout, or the run being
        # cancelled) unblocks `await` immediately, but a thread cannot be
        # forcibly stopped, so the thread keeps running `_send` in the
        # background regardless. `cancel_flag` gives it a chance to notice and
        # bail out *before* `login`/`sendmail` actually talk to the network,
        # which is the only thing a cooperative check can do — it cannot
        # un-send an email already in flight.
        #
        # That race is exactly what NodeEffect.UNSAFE exists for. The engine
        # never lets an ambiguous outcome here look like a clean failure:
        # WorkflowExecutor marks any attempt dispatched to an UNSAFE node's
        # `run()` and then lost — timed out or cancelled, whether this
        # cooperative check won the race or not — NodeStatus.UNKNOWN /
        # ErrorKind.INDETERMINATE, and never retries it (see
        # `_is_unrepeatable` in application/executor.py and
        # docs/failure-semantics.md). This node does not duplicate that
        # bookkeeping; it only reduces how often the ambiguity is real.
        cancel_flag = threading.Event()
        try:
            accepted, refused = await asyncio.to_thread(
                _send, spec, pinned_ip, self._smtp_factory, cancel_flag
            )
        except asyncio.CancelledError:
            cancel_flag.set()
            raise
        except (smtplib.SMTPException, OSError) as exc:
            return NodeResult.failure(f"smtp send failed: {exc}")

        return NodeResult.success(
            {"message_id": spec.message_id, "accepted": accepted, "refused": refused}
        )


class _SendAbortedError(Exception):
    """Raised inside the worker thread when cancellation beat it to the network.

    Never observed by :meth:`SmtpEmailNode.run`: by the time this is raised,
    the coroutine awaiting the thread has already unblocked with
    ``CancelledError`` (see the comment in ``run``), so nothing reads this
    thread's result or exception. It exists only to unwind out of ``_send``
    without calling ``login``/``sendmail``.
    """


def _send(
    spec: _EmailSpec,
    pinned_ip: str,
    factory: Callable[..., smtplib.SMTP],
    cancel_flag: threading.Event,
) -> tuple[list[str], list[str]]:
    # Connect to the pre-resolved, validated address directly (the SSRF pin),
    # then restore the original hostname onto the client before STARTTLS: a
    # real smtplib.SMTP records the address it connected to as `_host` and
    # hands that to `ssl.SSLContext.wrap_socket(server_hostname=...)`, so
    # leaving it as the IP would make certificate verification check the
    # wrong name (or fail outright) instead of checking the hostname the
    # operator actually configured.
    server = factory(pinned_ip, spec.port, timeout=_TIMEOUT_SECONDS)
    setattr(server, "_host", spec.host)  # noqa: B010
    try:
        if spec.use_tls:
            server.starttls()
        if cancel_flag.is_set():
            raise _SendAbortedError
        server.login(spec.username, spec.password)
        if cancel_flag.is_set():
            raise _SendAbortedError
        refused = server.sendmail(spec.from_addr, list(spec.to_addrs), spec.message.as_string())
    finally:
        server.quit()
    accepted = [addr for addr in spec.to_addrs if addr not in refused]
    return accepted, list(refused)


def _spec_from_config(
    config: Mapping[str, object], credentials: Mapping[str, object]
) -> _EmailSpec:
    host = _string(config, "host")
    _assert_safe_host(host)

    raw_port = config.get("port", _DEFAULT_PORT)
    if isinstance(raw_port, bool) or not isinstance(raw_port, (int, float)):
        raise ValueError("config key 'port' must be a number")
    port = int(raw_port)
    if not (0 < port <= 65535):
        raise ValueError("config key 'port' must be between 1 and 65535")

    raw_use_tls = config.get("use_tls", True)
    if not isinstance(raw_use_tls, bool):
        raise ValueError("config key 'use_tls' must be a boolean")

    username, password = _credential(credentials)

    from_addr = _string(config, "from")
    to_addrs = _addresses(config.get("to"))
    subject = _string(config, "subject")
    body_text = _string(config, "body_text")
    body_html = config.get("body_html")
    if body_html is not None and not isinstance(body_html, str):
        raise ValueError("config key 'body_html' must be a string")

    message = EmailMessage()
    message["Subject"] = subject
    message["From"] = from_addr
    message["To"] = ", ".join(to_addrs)
    message_id = make_msgid()
    message["Message-ID"] = message_id
    message.set_content(body_text)
    if body_html:
        message.add_alternative(body_html, subtype="html")

    return _EmailSpec(
        host=host,
        port=port,
        use_tls=raw_use_tls,
        username=username,
        password=password,
        from_addr=from_addr,
        to_addrs=to_addrs,
        message=message,
        message_id=message_id,
    )


def _string(config: Mapping[str, object], key: str) -> str:
    value = config.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"config key {key!r} must be a non-empty string")
    return value


def _addresses(raw: object) -> tuple[str, ...]:
    if isinstance(raw, str):
        parts = [part.strip() for part in raw.split(",")]
    elif isinstance(raw, Sequence) and not isinstance(raw, (bytes, bytearray)):
        parts = [str(item).strip() for item in raw]
    else:
        raise ValueError("config key 'to' must be a string or an array of strings")
    addresses = tuple(part for part in parts if part)
    if not addresses:
        raise ValueError("config key 'to' must name at least one recipient")
    return addresses


def _credential(credentials: Mapping[str, object]) -> tuple[str, str]:
    credential = credentials.get("credential")
    if not isinstance(credential, Mapping):
        raise ValueError("credential 'credential' is required")
    username = credential.get("username")
    password = credential.get("password")
    if not isinstance(username, str) or not username.strip():
        raise ValueError("credential 'credential' is missing 'username'")
    if not isinstance(password, str) or not password.strip():
        raise ValueError("credential 'credential' is missing 'password'")
    return username, password


def _assert_safe_host(host: str) -> None:
    """Reject an SMTP host in a non-public network range (SSRF guard).

    Mirrors :func:`flowforge.infrastructure.ssrf_guard.assert_safe_url`'s
    address checks, minus the URL scheme, since SMTP has no scheme of its own.
    """
    normalized = host.rstrip(".").lower()
    if normalized in _ALLOWED_HOSTS:
        return
    if normalized == "localhost" or normalized.endswith(".localhost"):
        raise ValueError("loopback hosts are not allowed")
    try:
        address = ip_address(normalized)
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
        raise ValueError(f"non-public address not allowed: {normalized}")
