"""Tests for the ``core.email.smtp`` node."""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, ClassVar
from uuid import uuid4

import pytest

from flowforge.application.compiler import compile_workflow
from flowforge.application.executor import WorkflowExecutor
from flowforge.domain.execution import ErrorKind, NodeStatus
from flowforge.domain.ids import NodeId, WorkflowId
from flowforge.domain.policies import NodeEffect, RetryPolicy, TimeoutPolicy
from flowforge.domain.workflow import Node, Workflow
from flowforge.infrastructure import ssrf_guard
from flowforge.infrastructure.nodes.email_smtp import SmtpEmailNode
from flowforge_contracts.capability import CredentialRequirement
from flowforge_sdk import NodeContext, NodeManifest

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from flowforge.application.compiler import CompiledExecutionPlan


@pytest.fixture(autouse=True)
def _stub_dns_resolution(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make host resolution an identity function for every test in this file.

    ``core.email.smtp`` now resolves and pins its configured host (see
    :func:`flowforge.infrastructure.ssrf_guard.resolve_pinned_address`) before
    connecting, which would otherwise mean a real DNS lookup for hostnames
    like ``smtp.example.com`` in every test below. Returning the host itself
    keeps every existing assertion (``instance.host == "smtp.example.com"``,
    literal-IP rejection/allowlisting) valid without touching the network;
    ``test_smtp_dns_rebinding_*`` below installs a different resolver to
    exercise the DNS-rebinding guard itself.
    """

    async def _identity(host: str, port: int) -> list[str]:
        return [host]

    monkeypatch.setattr(ssrf_guard, "resolve_addresses", _identity)


def _context(**kwargs: object) -> NodeContext:
    return NodeContext(
        workflow_id=uuid4(),
        execution_id=uuid4(),
        node_id="n1",
        node_name="node",
        attempt=1,
        **kwargs,
    )


class _FakeSmtp:
    """Records calls in place of a real SMTP connection."""

    instances: ClassVar[list[_FakeSmtp]] = []

    def __init__(self, host: str, port: int, *, timeout: float) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.started_tls = False
        self.login_args: tuple[str, str] | None = None
        self.sent: tuple[str, list[str], str] | None = None
        self.quit_called = False
        self.refused: dict[str, tuple[int, bytes]] = {}
        _FakeSmtp.instances.append(self)

    def starttls(self) -> None:
        self.started_tls = True

    def login(self, username: str, password: str) -> None:
        self.login_args = (username, password)

    def sendmail(self, from_addr: str, to_addrs: list[str], message: str) -> dict[str, object]:
        self.sent = (from_addr, to_addrs, message)
        return self.refused

    def quit(self) -> None:
        self.quit_called = True


def _factory() -> type[_FakeSmtp]:
    _FakeSmtp.instances = []
    return _FakeSmtp


_BASIC_CREDENTIAL = {"credential": {"username": "smtp-user", "password": "smtp-pass"}}


async def test_smtp_sends_and_reports_accepted() -> None:
    fake_cls = _factory()
    node = SmtpEmailNode(smtp_factory=fake_cls)
    result = await node.run(
        _context(
            config={
                "host": "smtp.example.com",
                "from": "sender@example.com",
                "to": "a@example.com",
                "subject": "Hi",
                "body_text": "Hello there",
            },
            credentials=_BASIC_CREDENTIAL,
        )
    )
    assert result.succeeded
    assert result.outputs["accepted"] == ["a@example.com"]
    assert result.outputs["refused"] == []
    assert result.outputs["message_id"]

    (instance,) = fake_cls.instances
    assert instance.host == "smtp.example.com"
    assert instance.port == 587
    assert instance.started_tls is True
    assert instance.login_args == ("smtp-user", "smtp-pass")
    assert instance.quit_called is True
    from_addr, to_addrs, message = instance.sent
    assert from_addr == "sender@example.com"
    assert to_addrs == ["a@example.com"]
    assert "Subject: Hi" in message
    assert "Hello there" in message


async def test_smtp_supports_list_of_recipients_and_html_body() -> None:
    fake_cls = _factory()
    node = SmtpEmailNode(smtp_factory=fake_cls)
    result = await node.run(
        _context(
            config={
                "host": "smtp.example.com",
                "from": "sender@example.com",
                "to": ["a@example.com", "b@example.com"],
                "subject": "Hi",
                "body_text": "plain",
                "body_html": "<p>rich</p>",
            },
            credentials=_BASIC_CREDENTIAL,
        )
    )
    assert result.succeeded
    (instance,) = fake_cls.instances
    _, to_addrs, message = instance.sent
    assert to_addrs == ["a@example.com", "b@example.com"]
    assert "<p>rich</p>" in message


async def test_smtp_reports_refused_recipients() -> None:
    fake_cls = _factory()
    node = SmtpEmailNode(smtp_factory=fake_cls)

    async def run() -> object:
        return await node.run(
            _context(
                config={
                    "host": "smtp.example.com",
                    "from": "sender@example.com",
                    "to": "a@example.com,b@example.com",
                    "subject": "Hi",
                    "body_text": "hi",
                },
                credentials=_BASIC_CREDENTIAL,
            )
        )

    # Preload the refusal onto the instance the factory is about to create by
    # wrapping the class so __init__ still runs first.
    original_init = _FakeSmtp.__init__

    def init_with_refusal(self: _FakeSmtp, host: str, port: int, *, timeout: float) -> None:
        original_init(self, host, port, timeout=timeout)
        self.refused = {"b@example.com": (550, b"no such user")}

    _FakeSmtp.__init__ = init_with_refusal  # type: ignore[method-assign]
    try:
        result = await run()
    finally:
        _FakeSmtp.__init__ = original_init  # type: ignore[method-assign]

    assert result.succeeded  # type: ignore[union-attr]
    assert result.outputs["accepted"] == ["a@example.com"]  # type: ignore[union-attr]
    assert result.outputs["refused"] == ["b@example.com"]  # type: ignore[union-attr]


async def test_smtp_can_disable_starttls() -> None:
    fake_cls = _factory()
    node = SmtpEmailNode(smtp_factory=fake_cls)
    result = await node.run(
        _context(
            config={
                "host": "smtp.example.com",
                "use_tls": False,
                "from": "sender@example.com",
                "to": "a@example.com",
                "subject": "Hi",
                "body_text": "hi",
            },
            credentials=_BASIC_CREDENTIAL,
        )
    )
    assert result.succeeded
    (instance,) = fake_cls.instances
    assert instance.started_tls is False


async def test_smtp_requires_credential() -> None:
    node = SmtpEmailNode(smtp_factory=_factory())
    result = await node.run(
        _context(
            config={
                "host": "smtp.example.com",
                "from": "sender@example.com",
                "to": "a@example.com",
                "subject": "Hi",
                "body_text": "hi",
            },
        )
    )
    assert not result.succeeded
    assert "credential" in (result.error or "")


async def test_smtp_rejects_missing_host() -> None:
    node = SmtpEmailNode(smtp_factory=_factory())
    result = await node.run(
        _context(
            config={
                "from": "sender@example.com",
                "to": "a@example.com",
                "subject": "Hi",
                "body_text": "hi",
            },
            credentials=_BASIC_CREDENTIAL,
        )
    )
    assert not result.succeeded
    assert "host" in (result.error or "")


async def test_smtp_rejects_private_host() -> None:
    node = SmtpEmailNode(smtp_factory=_factory())
    result = await node.run(
        _context(
            config={
                "host": "127.0.0.1",
                "from": "sender@example.com",
                "to": "a@example.com",
                "subject": "Hi",
                "body_text": "hi",
            },
            credentials=_BASIC_CREDENTIAL,
        )
    )
    assert not result.succeeded
    assert "not allowed" in (result.error or "")


async def test_smtp_allows_private_host_when_allowlisted(monkeypatch: object) -> None:
    import flowforge.infrastructure.nodes.email_smtp as email_smtp

    monkeypatch.setattr(email_smtp, "_ALLOWED_HOSTS", frozenset({"127.0.0.1"}))  # type: ignore[attr-defined]
    fake_cls = _factory()
    node = SmtpEmailNode(smtp_factory=fake_cls)
    result = await node.run(
        _context(
            config={
                "host": "127.0.0.1",
                "from": "sender@example.com",
                "to": "a@example.com",
                "subject": "Hi",
                "body_text": "hi",
            },
            credentials=_BASIC_CREDENTIAL,
        )
    )
    assert result.succeeded


async def test_smtp_dns_rebinding_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    """A hostname that *resolves* to a private address is refused, not just a literal one."""

    async def _rebind_to_private(host: str, port: int) -> list[str]:
        return ["10.0.0.5"]

    monkeypatch.setattr(ssrf_guard, "resolve_addresses", _rebind_to_private)
    node = SmtpEmailNode(smtp_factory=_factory())
    result = await node.run(
        _context(
            config={
                "host": "smtp.public.example.com",
                "from": "sender@example.com",
                "to": "a@example.com",
                "subject": "Hi",
                "body_text": "hi",
            },
            credentials=_BASIC_CREDENTIAL,
        )
    )
    assert not result.succeeded
    assert "not allowed" in (result.error or "")


async def test_smtp_pins_resolved_address_and_keeps_hostname_for_tls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The client connects to the resolved address; the hostname is restored for STARTTLS."""

    async def _resolve_public(host: str, port: int) -> list[str]:
        return ["8.8.4.4"]

    monkeypatch.setattr(ssrf_guard, "resolve_addresses", _resolve_public)
    fake_cls = _factory()
    node = SmtpEmailNode(smtp_factory=fake_cls)
    result = await node.run(
        _context(
            config={
                "host": "smtp.example.com",
                "from": "sender@example.com",
                "to": "a@example.com",
                "subject": "Hi",
                "body_text": "hi",
            },
            credentials=_BASIC_CREDENTIAL,
        )
    )
    assert result.succeeded
    (instance,) = fake_cls.instances
    assert instance.host == "8.8.4.4"
    assert instance._host == "smtp.example.com"


async def test_smtp_rejects_missing_recipient() -> None:
    node = SmtpEmailNode(smtp_factory=_factory())
    result = await node.run(
        _context(
            config={
                "host": "smtp.example.com",
                "from": "sender@example.com",
                "to": "",
                "subject": "Hi",
                "body_text": "hi",
            },
            credentials=_BASIC_CREDENTIAL,
        )
    )
    assert not result.succeeded
    assert "to" in (result.error or "")


def test_smtp_manifest() -> None:
    manifest = SmtpEmailNode.manifest
    assert isinstance(manifest, NodeManifest)
    assert manifest.node_type == "core.email.smtp"
    assert manifest.output_keys == ("message_id", "accepted", "refused")
    assert manifest.effect.value == "unsafe"
    (requirement,) = manifest.required_credentials
    assert requirement.name == "credential"
    assert requirement.credential_type == "basic"
    assert requirement.optional is False


# --- indeterminate outcome on timeout ---------------------------------------
#
# core.email.smtp declares NodeEffect.UNSAFE. The engine's own contract for an
# unsafe node whose answer is lost — a per-attempt timeout that fires after
# the node was dispatched — is NodeStatus.UNKNOWN / ErrorKind.INDETERMINATE,
# never a retry (application/executor.py's `_is_unrepeatable`, exercised
# generically by test_indeterminate_outcomes.py::TestTimeoutAmbiguity). These
# tests exercise that same contract through the real WorkflowExecutor and the
# real SmtpEmailNode, with a fake SMTP whose `sendmail` blocks past the node's
# timeout, to confirm the node does not need to duplicate that bookkeeping.


class _BlockingFakeSmtp:
    """A fake SMTP client whose `sendmail` blocks until explicitly released."""

    instances: ClassVar[list[_BlockingFakeSmtp]] = []
    release: ClassVar[threading.Event] = threading.Event()

    def __init__(self, host: str, port: int, *, timeout: float) -> None:
        self.login_called = False
        self.sendmail_called = False
        _BlockingFakeSmtp.instances.append(self)

    def starttls(self) -> None:
        pass

    def login(self, username: str, password: str) -> None:
        self.login_called = True

    def sendmail(self, from_addr: str, to_addrs: list[str], message: str) -> dict[str, object]:
        self.sendmail_called = True
        _BlockingFakeSmtp.release.wait()
        return {}

    def quit(self) -> None:
        pass


class _Registry:
    """Minimal NodeRegistry double, mirroring test_indeterminate_outcomes.py."""

    def __init__(
        self,
        runners: Mapping[str, object],
        *,
        effects: Mapping[str, NodeEffect] | None = None,
        requirements: Mapping[str, Sequence[CredentialRequirement]] | None = None,
    ) -> None:
        self._runners = runners
        self._effects = effects or {}
        self._requirements = requirements or {}

    def get(self, node_type: str) -> object:
        return self._runners[node_type]

    def __contains__(self, node_type: object) -> bool:
        return node_type in self._runners

    def list(self) -> Sequence[object]:
        return ()

    def requirements(self, node_type: str) -> Sequence[CredentialRequirement]:
        return self._requirements.get(node_type, ())

    def effect(self, node_type: str) -> NodeEffect:
        return self._effects.get(node_type, NodeEffect.UNSAFE)


class _CredentialProvider:
    async def resolve(
        self,
        credential_name: str,
        *,
        scopes: Sequence[str] = (),
        credential_type: str | None = None,
    ) -> Mapping[str, str]:
        return {"username": "smtp-user", "password": "smtp-pass"}


def _smtp_plan(*, retry: RetryPolicy, timeout: TimeoutPolicy) -> CompiledExecutionPlan:
    workflow = Workflow.create(
        workflow_id=WorkflowId(uuid4()),
        name="wf",
        nodes=[
            Node(
                id=NodeId("a"),
                node_type="core.email.smtp",
                name="send",
                config={
                    "host": "smtp.example.com",
                    "from": "sender@example.com",
                    "to": "a@example.com",
                    "subject": "Hi",
                    "body_text": "hi",
                },
                retry_policy=retry,
                timeout_policy=timeout,
            )
        ],
        edges=[],
    )
    return compile_workflow(workflow)


async def test_smtp_timeout_mid_send_ends_unknown_and_is_not_retried() -> None:
    _BlockingFakeSmtp.instances = []
    _BlockingFakeSmtp.release = threading.Event()
    node = SmtpEmailNode(smtp_factory=_BlockingFakeSmtp)

    plan = _smtp_plan(
        retry=RetryPolicy(max_attempts=3, base_delay_seconds=0.0),
        timeout=TimeoutPolicy(timeout_seconds=0.05),
    )
    registry = _Registry(
        {"core.email.smtp": node},
        effects={"core.email.smtp": NodeEffect.UNSAFE},
        requirements={
            "core.email.smtp": (
                CredentialRequirement(
                    name="credential", credential_type="basic", scopes=("username", "password")
                ),
            )
        },
    )

    try:
        state = await WorkflowExecutor(
            plan=plan, registry=registry, credential_provider=_CredentialProvider()
        ).execute()

        node_exec = state.nodes[NodeId("a")]
        assert node_exec.status is NodeStatus.UNKNOWN
        assert len(node_exec.attempts) == 1
        assert state.error is not None
        assert state.error.kind is ErrorKind.INDETERMINATE
        # The blocked send was dispatched exactly once; the engine did not
        # start a second attempt while the first was still in flight.
        assert len(_BlockingFakeSmtp.instances) == 1
        assert _BlockingFakeSmtp.instances[0].sendmail_called is True
    finally:
        # Release the orphaned thread so it does not linger past the test.
        _BlockingFakeSmtp.release.set()
